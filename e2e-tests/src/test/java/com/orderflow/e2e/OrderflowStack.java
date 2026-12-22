package com.orderflow.e2e;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import javax.sql.DataSource;

import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.listener.RabbitListenerEndpointRegistry;
import org.springframework.boot.Banner;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.web.client.RestTemplateBuilder;
import org.springframework.boot.web.servlet.context.ServletWebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.EnumerablePropertySource;
import org.springframework.core.env.PropertySource;
import org.springframework.core.io.FileSystemResource;
import org.springframework.jdbc.core.JdbcTemplate;

import com.orderflow.inventory.InventoryServiceApplication;
import com.orderflow.messaging.retry.RetryProperties;
import com.orderflow.notification.NotificationServiceApplication;
import com.orderflow.order.OrderServiceApplication;
import com.orderflow.payment.PaymentServiceApplication;
import com.orderflow.testing.ContainerLifecycle;
import com.orderflow.testing.MailpitProbe;
import com.orderflow.testing.SharedContainers;
import com.orderflow.testing.SharedMailpit;

import io.micrometer.core.instrument.MeterRegistry;

/**
 * Los tres servicios de la saga y el consumidor de notificaciones (desde la 4.4) corriendo a la vez
 * contra el mismo Postgres, el mismo RabbitMQ y el mismo Mailpit, para que un test pueda hacer un
 * POST y comprobar que la orden avanza sola y que el cliente recibe sus avisos.
 *
 * <p><b>Contextos separados, no uno compartido.</b> Cada servicio arranca su propia
 * {@code SpringApplication} con SU base de datos y SU usuario: {@code e2e_order},
 * {@code e2e_inventory}, {@code e2e_payment} y {@code e2e_notification}, distintas dentro del mismo
 * contenedor. Es lo mismo que hace {@code infra/postgres/init-databases.sh} en el despliegue real,
 * y se replica aquí a propósito: si los contextos se conectaran con el superusuario del
 * contenedor —lo cómodo—, un servicio que leyera la base de otro pasaría el e2e en verde y el invariante 5 se
 * estaría dando por bueno sin comprobarlo. Con el {@code REVOKE CONNECT} de abajo, la
 * separación la impone Postgres y no la configuración.
 *
 * <p>Es lo que hace concluyente el resultado: si el flujo llega a CONFIRMED es porque los
 * eventos viajaron por el broker, no porque tres servicios compartieran una tabla.
 *
 * <p><b>Lo que cuesta meterlos en la misma JVM.</b> Los tres classpaths se funden en uno, y con
 * ellos dos recursos que en producción viven separados:
 *
 * <ul>
 *   <li>{@code application.yml} — solo el primero de la ruta gana, así que los tres contextos
 *       leerían la configuración de un único servicio. Aquí se carga a mano el fichero de cada
 *       módulo y se inyecta como propiedades por defecto, con {@code spring.config.location}
 *       apuntado a un directorio que no existe para que el del classpath no se cuele.
 *   <li>{@code db/migration} — Flyway escanea TODAS las entradas del classpath y encontraría
 *       tres {@code V1__esquema_inicial.sql}: aborta con "Found more than one migration with
 *       version 1". Se le da la ruta del módulo, no el classpath.
 * </ul>
 *
 * Esas dos existen para restaurar una separación que fuera del test ya está dada. Hay una tercera
 * diferencia, la de la traza (ADR-019): el envío OTLP a Jaeger se apaga y cada contexto exporta sus
 * spans a {@link TrazasEnMemoria}. Sin eso, la suite dependería de que hubiera un Jaeger escuchando, o
 * llenaría de errores de exportación el log del CI. El muestreo se fija al 100 % por lo mismo: el
 * resultado no puede depender de una variable de entorno. El interceptor de la suite de caos no cuenta como
 * diferencia: mientras ningún test lo arme, deja pasar cada llamada tal cual. Lo que NO cubre este
 * enfoque es el empaquetado: que las imágenes arranquen con su {@code docker-compose} lo verifica
 * la demo de la tarea 4.6.
 *
 * <p>Se levanta una vez por JVM, como los contenedores: arrancar tres contextos de Spring por
 * clase de test costaría más que todo lo que se está probando.
 *
 * <p><b>Lo que la suite de caos rompe (ADR-018).</b> Los contenedores los para
 * {@link ContainerLifecycle}. {@code payment-service} se puede apagar y volver a levantar contra la
 * misma base, o dejar vivo sin consumir. Cada contexto lleva instalado {@link CaidaAntesDelAck},
 * inerte hasta que un test lo arma. Quien rompa algo llama a {@link #restaurar()} al terminar: la
 * pila es de toda la JVM.
 */
public final class OrderflowStack {

    /** Los servicios no comparten base ni bajo test (invariante 5). */
    private static final String BD_ORDER = "e2e_order";

    private static final String BD_INVENTORY = "e2e_inventory";
    private static final String BD_PAYMENT = "e2e_payment";
    private static final String BD_NOTIFICATION = "e2e_notification";

    private static OrderflowStack instancia;

    private final CaidaAntesDelAck caidaAntesDelAck = new CaidaAntesDelAck();
    /** Una para los tres contextos, y sobrevive al reinicio de payment-service */
    private final TrazasEnMemoria trazas = new TrazasEnMemoria();

    private final ConfigurableApplicationContext order;
    private final ConfigurableApplicationContext inventory;
    /** El único que se reemplaza: la saga estancada lo apaga y lo vuelve a levantar. */
    private volatile ConfigurableApplicationContext payment;
    /** El consumidor del fan-out (tarea 4.4): avisa por email a un Mailpit de verdad (ADR-022). */
    private final ConfigurableApplicationContext notification;

    private final TestRestTemplate http;
    private final RabbitTemplate rabbit;

    /** Levanta la pila la primera vez que se pide y la reutiliza en el resto de la suite. */
    public static synchronized OrderflowStack levantada() {
        if (instancia == null) {
            SharedContainers.ensureStarted();
            // No se registra ningún hook de cierre: SpringApplication ya instala el suyo y
            // cierra los tres contextos al terminar la JVM. Añadir otro solo consigue que dos
            // hilos se repartan los cierres a la vez.
            instancia = new OrderflowStack();
        }
        return instancia;
    }

    private OrderflowStack() {
        // El de órdenes primero: es el que da la API a los tests. Los otros dos solo sirven
        // actuator (ADR-021), y el orden entre ellos da igual — la topología la declara
        // cualquiera que arranque, así que ninguno pierde mensajes por llegar tarde.
        this.order = arrancar(OrderServiceApplication.class, "order", BD_ORDER);
        this.inventory = arrancar(InventoryServiceApplication.class, "inventory", BD_INVENTORY);
        this.payment = arrancarPaymentService();
        // El SMTP, solo a este contexto. Los cuatro comparten classpath y con él el starter de mail:
        // con spring.mail.host puesto, los otros tres crearían un JavaMailSender que no tienen en
        // producción, y su health dependería de Mailpit.
        this.notification = arrancar(
                NotificationServiceApplication.class,
                "notification",
                BD_NOTIFICATION,
                "--spring.mail.host=" + SharedMailpit.smtpHost(),
                "--spring.mail.port=" + SharedMailpit.smtpPort());

        int puerto = puertoDe(order);
        // Con timeouts: `crearOrden` hace un POST bloqueante fuera de cualquier Awaitility, así
        // que un servicio colgado se comería el timeout del job de CI en vez de fallar aquí.
        this.http = new TestRestTemplate(new RestTemplateBuilder()
                .connectTimeout(Duration.ofSeconds(5))
                .readTimeout(Duration.ofSeconds(15))
                .rootUri("http://localhost:" + puerto));

        // Conexión propia del test, no la de un servicio: el test publica como un productor de
        // fuera, y lo que haga con ella no se mezcla con los canales ni con las métricas de nadie
        CachingConnectionFactory conexion = new CachingConnectionFactory(
                SharedContainers.RABBITMQ.getHost(), SharedContainers.RABBITMQ.getAmqpPort());
        conexion.setUsername(SharedContainers.RABBITMQ.getAdminUsername());
        conexion.setPassword(SharedContainers.RABBITMQ.getAdminPassword());
        this.rabbit = new RabbitTemplate(conexion);
    }

    // ---------- lo que usan los tests ----------

    /** Cliente HTTP ya apuntado a order-service: el único borde público del sistema. */
    public TestRestTemplate http() {
        return http;
    }

    public JdbcTemplate orderDb() {
        return jdbc(order);
    }

    public JdbcTemplate inventoryDb() {
        return jdbc(inventory);
    }

    /**
     * La base del payment-service que esté corriendo. Hay que pedirla cada vez: si el servicio se
     * reinició, la del contexto anterior tiene el pool cerrado.
     */
    public JdbcTemplate paymentDb() {
        return jdbc(payment);
    }

    public JdbcTemplate notificationDb() {
        return jdbc(notification);
    }

    /** El buzón al que notification-service manda los avisos (ADR-022). */
    public MailpitProbe mailpit() {
        return SharedMailpit.probe();
    }

    /** Para mirar el estado de las colas — sobre todo, que las DLQ estén vacías. */
    public RabbitAdmin rabbitAdmin() {
        return new RabbitAdmin(order.getBean(RabbitTemplate.class).getConnectionFactory());
    }

    /** Para publicar y leer como un cliente cualquiera del broker, sin pasar por ningún servicio. */
    public RabbitTemplate rabbit() {
        return rabbit;
    }

    /** Los TTL de los escalones, de los que salen los nombres de las colas de retry. */
    public List<Duration> escalonesDeRetry() {
        return order.getBean(RetryProperties.class).tiers();
    }

    public MeterRegistry orderMeters() {
        return order.getBean(MeterRegistry.class);
    }

    /** Las del payment-service que esté corriendo: si se reinició, los contadores empiezan de cero. */
    public MeterRegistry paymentMeters() {
        return payment.getBean(MeterRegistry.class);
    }

    /**
     * Lo que lee Prometheus de {@code /actuator/prometheus} en cada servicio, por nombre de servicio
     * (ADR-021). Por HTTP y no al registro: así falla también si un servicio deja de exponer el
     * endpoint o pierde su servidor web, que es lo que dejaría su target en {@code DOWN}.
     */
    public Map<String, String> scrapesDePrometheus() {
        Map<String, String> scrapes = new LinkedHashMap<>();
        try (HttpClient cliente =
                HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()) {
            for (ConfigurableApplicationContext contexto : List.of(order, inventory, payment, notification)) {
                String servicio = contexto.getEnvironment().getRequiredProperty("spring.application.name");
                HttpRequest peticion = HttpRequest.newBuilder(
                                URI.create("http://localhost:" + puertoDe(contexto) + "/actuator/prometheus"))
                        .timeout(Duration.ofSeconds(10))
                        .build();
                HttpResponse<String> respuesta = cliente.send(peticion, HttpResponse.BodyHandlers.ofString());
                if (respuesta.statusCode() != 200) {
                    throw new IllegalStateException(
                            "%s respondió %d en /actuator/prometheus".formatted(servicio, respuesta.statusCode()));
                }
                scrapes.put(servicio, respuesta.body());
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
        return scrapes;
    }

    private static int puertoDe(ConfigurableApplicationContext contexto) {
        return ((ServletWebServerApplicationContext) contexto).getWebServer().getPort();
    }

    /** Los spans que han exportado los servicios desde que arrancó la pila (ADR-019). */
    TrazasEnMemoria trazas() {
        return trazas;
    }

    // ---------- lo que rompe la suite de caos ----------

    CaidaAntesDelAck caidaAntesDelAck() {
        return caidaAntesDelAck;
    }

    /**
     * Apaga payment-service. Es un apagado ordenado, no un {@code kill -9}: los listeners acaban y
     * confirman lo que tienen entre manos (ADR-018). Los mensajes que lleguen después se acumulan en
     * su cola, que es durable.
     */
    public synchronized void detenerPayment() {
        if (payment.isActive()) {
            payment.close();
        }
    }

    /** Levanta otra vez payment-service contra la misma base, si está apagado. */
    public synchronized void arrancarPayment() {
        if (!payment.isActive()) {
            payment = arrancarPaymentService();
        }
    }

    /**
     * El servicio sigue vivo pero deja de consumir: sus mensajes se acumulan en la cola. Al parar,
     * los contenedores devuelven a la cola lo que tenían precargado sin procesar.
     */
    public void pausarConsumoDePayment() {
        payment.getBean(RabbitListenerEndpointRegistry.class).stop();
    }

    public void reanudarConsumoDePayment() {
        payment.getBean(RabbitListenerEndpointRegistry.class).start();
    }

    /**
     * Deja la pila como estaba: contenedores arriba y aceptando clientes, payment-service vivo y
     * consumiendo, el interceptor desarmado. Se puede llamar siempre, se haya roto algo o no.
     */
    public synchronized void restaurar() {
        caidaAntesDelAck.desarmar();
        ContainerLifecycle.start(SharedContainers.RABBITMQ);
        ContainerLifecycle.start(SharedContainers.POSTGRES);
        arrancarPayment();
        reanudarConsumoDePayment();
    }

    // ---------- arranque ----------

    private ConfigurableApplicationContext arrancarPaymentService() {
        return arrancar(PaymentServiceApplication.class, "payment", BD_PAYMENT);
    }

    /** {@code propias}: argumentos que solo lleva este servicio, detrás de los comunes. */
    private ConfigurableApplicationContext arrancar(
            Class<?> aplicacion, String servicio, String baseDeDatos, String... propias) {
        Path recursos = recursosDe(servicio);
        Credenciales duenio = prepararBase(baseDeDatos);
        List<String> argumentos = new ArrayList<>(List.of(argumentosComunes(recursos, baseDeDatos, duenio)));
        argumentos.addAll(List.of(propias));
        return new SpringApplicationBuilder(aplicacion)
                // Los cuatro, como en producción: los consumidores sirven actuator (ADR-021)
                .web(WebApplicationType.SERVLET)
                .bannerMode(Banner.Mode.OFF)
                // Antes del refresh, para que envuelva el dispatcher antes de que se inyecte en los
                // listeners. Desarmado no cambia nada (ADR-018).
                .initializers(contexto -> {
                    contexto.getBeanFactory().addBeanPostProcessor(caidaAntesDelAck);
                    // Boot cuelga del procesador de spans todos los SpanExporter del contexto (ADR-019)
                    contexto.getBeanFactory().registerSingleton("trazasEnMemoria", trazas);
                })
                // La configuración real del servicio, como propiedades por defecto: es la
                // precedencia más baja, así que los argumentos de abajo la sobrescriben.
                .properties(leerYaml(recursos.resolve("application.yml")))
                .run(argumentos.toArray(String[]::new));
    }

    private static String[] argumentosComunes(Path recursos, String baseDeDatos, Credenciales duenio) {
        return new String[] {
            // Un directorio inexistente marcado como opcional: apaga la carga normal
            // de config data sin que el arranque falle. Sin esto, el application.yml
            // de otro servicio ganaría por precedencia.
            "--spring.config.location=optional:classpath:/e2e-sin-config/",
            // Sustituye la ubicación, no la añade: si algún servicio llegara a
            // declarar `locations` propias, el e2e migraría distinto que producción.
            "--spring.flyway.locations=filesystem:" + recursos.resolve("db/migration"),
            "--spring.datasource.url=" + SharedContainers.jdbcUrlOf(baseDeDatos),
            "--spring.datasource.username=" + duenio.usuario(),
            "--spring.datasource.password=" + duenio.password(),
            "--spring.rabbitmq.host=" + SharedContainers.RABBITMQ.getHost(),
            "--spring.rabbitmq.port=" + SharedContainers.RABBITMQ.getAmqpPort(),
            "--spring.rabbitmq.username=" + SharedContainers.RABBITMQ.getAdminUsername(),
            "--spring.rabbitmq.password=" + SharedContainers.RABBITMQ.getAdminPassword(),
            // Puerto efímero: la suite no puede chocar con un servicio que el
            // desarrollador tenga levantado en el 8181.
            "--server.port=0",
            // Los spans van a TrazasEnMemoria, no al Jaeger del application.yml: en el CI no
            // hay nadie escuchando en el 4318 (ADR-019)
            "--management.otlp.tracing.export.enabled=false",
            // Fijo y no heredado de ORDERFLOW_TRACING_SAMPLING: la saga se muestrea entera o no se
            // muestrea, según caiga el POST (ADR-020), y con p < 1 TracePropagationIT pasaría a ratos
            "--management.tracing.sampling.probability=1.0"
        };
    }

    /**
     * Dónde quedaron los recursos de un servicio. Los pasa el build (ver
     * {@code e2e-tests/build.gradle.kts}), que es quien lo sabe; el respaldo al árbol de fuentes
     * es para poder lanzar el test desde el IDE, donde no hay propiedades de sistema.
     */
    private static Path recursosDe(String servicio) {
        String propiedad = System.getProperty("orderflow.e2e.resources." + servicio);
        if (propiedad != null) {
            Path delBuild = Path.of(propiedad);
            // Puesta pero inválida es un build a medias, no una ejecución desde el IDE. Caer al
            // respaldo aquí haría correr el test contra recursos sin procesar sin avisar.
            if (!Files.isDirectory(delBuild)) {
                throw new IllegalStateException(
                        "El build apuntó los recursos de %s-service a %s, que no existe".formatted(servicio, delBuild));
            }
            return delBuild;
        }
        Path fuentes = Path.of("..", "services", servicio + "-service", "src", "main", "resources");
        if (Files.isDirectory(fuentes)) {
            return fuentes;
        }
        throw new IllegalStateException(
                "No encuentro los recursos de %s-service. Ejecuta la suite con `./gradlew :e2e-tests:test`"
                        .formatted(servicio));
    }

    /** Aplana el YAML a pares clave/valor, incluidas las listas como {@code rules[0].then}. */
    private static Map<String, Object> leerYaml(Path fichero) {
        List<PropertySource<?>> fuentes;
        try {
            fuentes = new YamlPropertySourceLoader().load(fichero.toString(), new FileSystemResource(fichero));
        } catch (IOException e) {
            throw new UncheckedIOException("No se pudo leer la configuración " + fichero, e);
        }
        // Un PropertySource por documento YAML. Aplanarlos todos juntos ignoraría los
        // `spring.config.activate.on-profile` y aplicaría incondicionalmente bloques que en
        // producción solo valen para un perfil. Hoy ningún servicio parte su fichero; el día
        // que lo haga, que se entere aquí y no en una divergencia silenciosa.
        if (fuentes.size() != 1) {
            throw new IllegalStateException("%s tiene %d documentos YAML; el harness del e2e no resuelve perfiles"
                    .formatted(fichero, fuentes.size()));
        }
        Map<String, Object> plano = new LinkedHashMap<>();
        EnumerablePropertySource<?> fuente = (EnumerablePropertySource<?>) fuentes.get(0);
        for (String clave : fuente.getPropertyNames()) {
            plano.put(clave, fuente.getProperty(clave));
        }
        return plano;
    }

    /** Con qué se conecta un servicio a SU base. La contraseña se sortea en cada arranque. */
    private record Credenciales(String usuario, String password) {}

    /**
     * Crea la base y su dueño, y le quita el acceso a todo el mundo menos a él. Es la parte del
     * {@code infra/postgres/init-databases.sh} que hace falta para que el invariante 5 sea una
     * restricción y no una convención.
     *
     * <p>Ni {@code CREATE DATABASE} ni {@code CREATE USER} admiten parámetros —ni corren dentro
     * de una transacción—, así que los valores se concatenan: el nombre es una constante de esta
     * clase y la contraseña, un UUID. Nada entra de fuera.
     */
    private static Credenciales prepararBase(String nombre) {
        // Sin secreto en el repo (invariante 9): la contraseña vive lo que vive el contenedor.
        Credenciales credenciales =
                new Credenciales(nombre + "_user", UUID.randomUUID().toString());
        try (Connection conexion = DriverManager.getConnection(
                        SharedContainers.POSTGRES.getJdbcUrl(),
                        SharedContainers.POSTGRES.getUsername(),
                        SharedContainers.POSTGRES.getPassword());
                Statement sentencia = conexion.createStatement()) {
            // El rol y la base pueden existir ya si alguien reutiliza el contenedor a mano; la
            // contraseña se reescribe siempre porque la de la ejecución anterior se perdió.
            sentencia.executeUpdate(
                    existe(sentencia, "pg_roles", "rolname", credenciales.usuario())
                            ? "ALTER USER %s WITH PASSWORD '%s'"
                                    .formatted(credenciales.usuario(), credenciales.password())
                            : "CREATE USER %s WITH PASSWORD '%s'"
                                    .formatted(credenciales.usuario(), credenciales.password()));
            if (!existe(sentencia, "pg_database", "datname", nombre)) {
                sentencia.executeUpdate("CREATE DATABASE %s OWNER %s".formatted(nombre, credenciales.usuario()));
            }
            // Lo que convierte la separación en real: sin esto, cualquier rol del contenedor
            // —incluidos los otros dos servicios— podría conectarse a esta base.
            sentencia.executeUpdate("REVOKE CONNECT ON DATABASE " + nombre + " FROM PUBLIC");
        } catch (SQLException e) {
            throw new IllegalStateException("No se pudo preparar la base " + nombre, e);
        }
        return credenciales;
    }

    private static boolean existe(Statement sentencia, String catalogo, String columna, String valor)
            throws SQLException {
        try (ResultSet fila =
                sentencia.executeQuery("SELECT 1 FROM %s WHERE %s = '%s'".formatted(catalogo, columna, valor))) {
            return fila.next();
        }
    }

    private static JdbcTemplate jdbc(ConfigurableApplicationContext contexto) {
        return new JdbcTemplate(contexto.getBean(DataSource.class));
    }
}
