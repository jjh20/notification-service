// config/ibmmq.js -- Conexion a IBM MQ via API REST de mensajeria
// (mqweb). Mismo patron ya usado y probado en los demas microservicios
// del proyecto (banking-git, multimoneda, consulta-cuenta, reportes).

const IBM_MQ_REST_URL = process.env.IBM_MQ_REST_URL || 'https://ibm-mq-qa:9443';
const IBM_MQ_QMGR = process.env.IBM_MQ_QMGR || 'QM1';
const IBM_MQ_USUARIO = process.env.IBM_MQ_USUARIO || 'app';
const IBM_MQ_PASSWORD = process.env.IBM_MQ_PASSWORD || 'passw0rd123';
const WAIT_MS = 5000;

// Certificado autofirmado de la instalacion de desarrollo de IBM MQ.
process.env.NODE_TLS_REJECT_UNAUTHORIZED = '0';

function _authHeader() {
  const auth = Buffer.from(`${IBM_MQ_USUARIO}:${IBM_MQ_PASSWORD}`).toString('base64');
  return `Basic ${auth}`;
}

async function connectIBMMQ() {
  const respuesta = await fetch(`${IBM_MQ_REST_URL}/ibmmq/rest/v2/admin/installation`, {
    headers: { Authorization: _authHeader() },
  });
  if (respuesta.status >= 500) {
    throw new Error(`[IBM MQ] mqweb no responde (status ${respuesta.status})`);
  }
  console.log('[IBM MQ] Connected -- servidor mqweb responde en', IBM_MQ_REST_URL);
}

// Consume UN mensaje de la cola indicada, o null si estaba vacia dentro
// del tiempo de espera (long-poll).
async function consumirDeCola(nombreCola) {
  const url = `${IBM_MQ_REST_URL}/ibmmq/rest/v2/messaging/qmgr/${IBM_MQ_QMGR}/queue/${nombreCola}/message?wait=${WAIT_MS}`;

  const respuesta = await fetch(url, {
    method: 'DELETE',
    headers: {
      Authorization: _authHeader(),
      Accept: 'text/plain',
      'ibm-mq-rest-csrf-token': 'app-microservicio',
    },
  });

  if (respuesta.status === 200) {
    const texto = await respuesta.text();
    return JSON.parse(texto);
  }
  if (respuesta.status === 404 || respuesta.status === 204) {
    return null; // cola vacia dentro del tiempo de espera, normal
  }
  throw new Error(`[IBM MQ] Respuesta inesperada de la cola '${nombreCola}': ${respuesta.status}`);
}

// Arranca un "poller" en bucle infinito para UNA cola, con su propio
// callback de que hacer con cada mensaje recibido. Permite escuchar
// varias colas a la vez, cada una en su propio bucle independiente.
function iniciarConsumidor(nombreCola, onMensaje) {
  console.log(`[IBM MQ] Escuchando cola "${nombreCola}" (modo polling, wait=${WAIT_MS}ms)`);

  async function ciclo() {
    // eslint-disable-next-line no-constant-condition
    while (true) {
      try {
        const mensaje = await consumirDeCola(nombreCola);
        if (mensaje !== null) {
          onMensaje(mensaje);
        }
      } catch (err) {
        console.error(`[IBM MQ] Error consumiendo de '${nombreCola}':`, err.message);
        await new Promise((r) => setTimeout(r, 5000));
      }
    }
  }

  ciclo();
}

module.exports = { connectIBMMQ, iniciarConsumidor };
