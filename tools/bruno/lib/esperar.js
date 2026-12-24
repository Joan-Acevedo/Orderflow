// Espera el desenlace de una orden antes de que salga el GET de la request (ADR-025).
//
// La saga cierra la orden por eventos, después del 201 del POST: un GET inmediato vería PENDING.
// Esto pide la orden cada 500 ms hasta que llega a un estado terminal o pasan 30 s, el mismo plazo
// que tools/demo/demo.sh. No afirma nada: el GET de la request sale después y sus aserciones
// comprueban el estado. Si el plazo se agota, ese GET trae el último estado y la aserción falla
// con él.
const TERMINALES = ['CONFIRMED', 'CANCELLED'];
const INTERVALO_MS = 500;
const PLAZO_MS = 30000;

async function esperarDesenlace(bru, url) {
  const inicio = Date.now();
  let estado;
  while (Date.now() - inicio < PLAZO_MS) {
    try {
      const respuesta = await bru.sendRequest({ method: 'GET', url });
      estado = respuesta.data && respuesta.data.status;
    } catch (error) {
      // Un 404 o la pila parada no se arreglan esperando: el GET de la request mostrará el error
      console.log(`esperar: ${url} falló (${error.message}); no se espera más`);
      return undefined;
    }
    if (TERMINALES.includes(estado)) {
      console.log(`esperar: ${estado} en ${Date.now() - inicio} ms`);
      return estado;
    }
    await bru.sleep(INTERVALO_MS);
  }
  console.log(`esperar: sin desenlace en ${PLAZO_MS / 1000} s; la orden sigue en ${estado}`);
  return estado;
}

module.exports = { esperarDesenlace };
