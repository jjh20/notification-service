require('dotenv').config();
const express = require('express');
const { connectIBMMQ, iniciarConsumidor } = require('./config/ibmmq');

const app = express();
app.use(express.json());

const PUERTO = process.env.PORT || 3000;
const COLA_CUENTAS = process.env.IBM_MQ_QUEUE_CUENTAS || 'DEV.QUEUE.5';
const COLA_RETIROS = process.env.IBM_MQ_QUEUE_RETIROS || 'DEV.QUEUE.6';

// Historial en memoria de las ultimas notificaciones "enviadas" -- solo
// para poder confirmarlas facilmente en la demo via GET /notificaciones,
// sin necesitar una base de datos para algo tan simple.
const notificacionesEnviadas = [];
const MAX_HISTORIAL = 50;

function registrarNotificacion(tipo, mensaje) {
    const notificacion = {
        tipo,
        mensaje,
        enviadaEn: new Date().toISOString(),
    };
    notificacionesEnviadas.unshift(notificacion);
    if (notificacionesEnviadas.length > MAX_HISTORIAL) {
        notificacionesEnviadas.pop();
    }
    console.log(`[Notificacion] ${mensaje}`);
}

function manejarEventoCuenta(evento) {
    if (evento.routingKey !== 'transaction.cuenta') {
        console.log(`[Notificaciones] Evento ignorado en cola de cuentas: [${evento.routingKey}]`);
        return;
    }
    const mensaje =
        `SMS simulado a titular de cuenta ${evento.accountNumber} (${evento.owner}): ` +
        `"Su cuenta ha sido creada exitosamente con un balance inicial de ${evento.balance}."`;
    registrarNotificacion('CUENTA_CREADA', mensaje);
}

function manejarEventoRetiro(evento) {
    if (evento.routingKey !== 'transaction.withdraw') {
        console.log(`[Notificaciones] Evento ignorado en cola de retiros: [${evento.routingKey}]`);
        return;
    }
    const mensaje =
        `Correo simulado a titular de cuenta ${evento.accountNumber}: ` +
        `"Se ha procesado un retiro de ${evento.amount}. Su nuevo balance es ${evento.newBalance}."`;
    registrarNotificacion('RETIRO_PROCESADO', mensaje);
}

connectIBMMQ()
    .then(() => {
        iniciarConsumidor(COLA_CUENTAS, manejarEventoCuenta);
        iniciarConsumidor(COLA_RETIROS, manejarEventoRetiro);
        app.listen(PUERTO, () => console.log(`Servicio de notificaciones corriendo en puerto ${PUERTO}`));
    })
    .catch((err) => {
        console.error('[IBM MQ] Failed to connect, retrying in 5s...', err.message);
        setTimeout(() => {
            connectIBMMQ()
                .then(() => {
                    iniciarConsumidor(COLA_CUENTAS, manejarEventoCuenta);
                    iniciarConsumidor(COLA_RETIROS, manejarEventoRetiro);
                    app.listen(PUERTO, () => console.log(`Servicio de notificaciones corriendo en puerto ${PUERTO}`));
                })
                .catch((e) => console.error('[IBM MQ] Reintento fallido:', e.message));
        }, 5000);
    });

// Ruta de prueba
app.get('/test', (req, res) => res.json({ status: 'OK', message: 'Servicio de notificaciones operativo' }));

// Historial de notificaciones "enviadas" -- util para confirmar en la
// demo, sin tener que depender solo de los logs del pod.
app.get('/notificaciones', (req, res) => {
    res.json({ total: notificacionesEnviadas.length, notificaciones: notificacionesEnviadas });
});
