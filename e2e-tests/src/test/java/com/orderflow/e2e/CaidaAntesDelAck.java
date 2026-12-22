package com.orderflow.e2e;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;

import org.aopalliance.intercept.MethodInterceptor;
import org.aopalliance.intercept.MethodInvocation;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.connection.ChannelProxy;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.beans.factory.config.BeanPostProcessor;

import com.orderflow.messaging.listener.ManualAckDispatcher;
import com.rabbitmq.client.Channel;

/**
 * El consumidor muere después de comitear el efecto y antes de confirmar el mensaje
 * (docs/PLAN.md §7.3, ADR-018).
 *
 * <p>Esa ventana dura microsegundos y desde fuera del proceso no se puede acertar. Por eso el fallo
 * se mete justo ahí: este {@code BeanPostProcessor} envuelve el {@link ManualAckDispatcher} de cada
 * contexto de la pila. Cuando un test lo arma, le pasa al dispatcher un canal cuyo {@code basicAck}
 * para ese mensaje <b>aborta el canal físico</b> en vez de confirmar. Todo lo demás es código de
 * producción: el listener, el {@code IdempotentHandler}, el commit y el propio dispatcher.
 *
 * <p>Para el broker es lo mismo que la muerte del proceso: un canal que se cierra con una entrega sin
 * ack. La devuelve a la cola marcada {@code redelivered} y otro consumidor la recibe. Lo que no
 * reproduce es el resto de la muerte: el publicador del outbox y los demás consumidores del servicio
 * siguen vivos.
 *
 * <p>Desarmado no cambia nada, y así corre en {@code HappyPathIT} y {@code CompensationIT}: ni
 * cambia el canal ni registra entregas. Se arma para un solo mensaje y deja de apuntar a él al
 * tragarse su ack, pero sigue registrando entregas hasta {@link #desarmar()} para que el test vea
 * llegar la reentrega.
 */
final class CaidaAntesDelAck implements BeanPostProcessor {

    /**
     * Si cambia la firma, la pila no arranca. Un interceptor que dejara de casar con el método
     * seguiría desarmado para siempre, y el test de la caída pasaría sin haber caído nada.
     */
    private static final Method DISPATCH = metodoDispatch();

    /** Una entrega que pasó por un dispatcher: con esto se ve que el mensaje volvió del broker. */
    record Entrega(String consumer, String messageId, boolean redelivered) {}

    private record Objetivo(String consumer, Predicate<Message> mensaje) {}

    private final AtomicReference<Objetivo> armado = new AtomicReference<>();
    private final AtomicReference<String> caido = new AtomicReference<>();
    private final AtomicBoolean registrando = new AtomicBoolean();
    private final List<Entrega> entregas = new CopyOnWriteArrayList<>();

    /**
     * La próxima entrega de {@code consumer} que cumpla {@code mensaje} se procesa entera y no se
     * confirma. Olvida lo que registró antes.
     */
    void armar(String consumer, Predicate<Message> mensaje) {
        entregas.clear();
        caido.set(null);
        registrando.set(true);
        armado.set(new Objetivo(consumer, mensaje));
    }

    void desarmar() {
        armado.set(null);
        registrando.set(false);
        entregas.clear();
    }

    /** El {@code message_id} cuyo ack se tragó, si ya pasó. */
    Optional<String> mensajeCaido() {
        return Optional.ofNullable(caido.get());
    }

    /** Las entregas de un mensaje a un consumidor desde que se armó, en orden de llegada. */
    List<Entrega> entregasDe(String consumer, String messageId) {
        return entregas.stream()
                // un mensaje sin message_id también se registra: no puede romper la búsqueda
                .filter(e -> e.consumer().equals(consumer) && messageId.equals(e.messageId()))
                .toList();
    }

    @Override
    public Object postProcessAfterInitialization(Object bean, String beanName) {
        if (!(bean instanceof ManualAckDispatcher)) {
            return bean;
        }
        ProxyFactory fabrica = new ProxyFactory(bean);
        // ManualAckDispatcher es una clase sin interfaz: el proxy tiene que ser una subclase
        fabrica.setProxyTargetClass(true);
        fabrica.addAdvice((MethodInterceptor) this::alDespachar);
        return fabrica.getProxy(bean.getClass().getClassLoader());
    }

    private Object alDespachar(MethodInvocation invocacion) throws Throwable {
        if (!DISPATCH.equals(invocacion.getMethod())) {
            return invocacion.proceed();
        }
        Object[] argumentos = invocacion.getArguments();
        String consumer = (String) argumentos[0];
        Message message = (Message) argumentos[1];
        MessageProperties propiedades = message.getMessageProperties();
        if (registrando.get()) {
            entregas.add(new Entrega(
                    consumer, propiedades.getMessageId(), Boolean.TRUE.equals(propiedades.getRedelivered())));
        }

        Objetivo objetivo = armado.get();
        if (objetivo != null
                && objetivo.consumer().equals(consumer)
                && objetivo.mensaje().test(message)
                // dos hilos del mismo consumidor podrían casar a la vez: solo uno se lo queda
                && armado.compareAndSet(objetivo, null)) {
            // El array de argumentos es el de la invocación: cambiarlo cambia lo que recibe
            // dispatch(), según el contrato de MethodInvocation#getArguments
            argumentos[2] = canalQueMuereAlConfirmar(
                    (Channel) argumentos[2], propiedades.getDeliveryTag(), propiedades.getMessageId());
        }
        return invocacion.proceed();
    }

    /** Un canal igual al real salvo en una cosa: el ack de esa entrega cierra el canal de verdad. */
    private Channel canalQueMuereAlConfirmar(Channel canal, long deliveryTag, String messageId) {
        InvocationHandler manejador = (proxy, metodo, args) -> {
            if (metodo.getName().equals("basicAck") && (long) args[0] == deliveryTag) {
                caido.set(messageId);
                // El canal que da Spring es un proxy de caché: su close() lo devuelve a la caché
                // y lo deja abierto, con la entrega todavía sin ack. Hay que cerrar el de debajo.
                Channel fisico = canal instanceof ChannelProxy cacheado ? cacheado.getTargetChannel() : canal;
                fisico.abort();
                return null;
            }
            try {
                return metodo.invoke(canal, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        };
        return (Channel)
                Proxy.newProxyInstance(Channel.class.getClassLoader(), new Class<?>[] {Channel.class}, manejador);
    }

    private static Method metodoDispatch() {
        try {
            return ManualAckDispatcher.class.getMethod(
                    "dispatch", String.class, Message.class, Channel.class, ManualAckDispatcher.MessageHandler.class);
        } catch (NoSuchMethodException e) {
            throw new IllegalStateException(
                    "ManualAckDispatcher.dispatch cambió de firma: actualiza CaidaAntesDelAck (ADR-018)", e);
        }
    }
}
