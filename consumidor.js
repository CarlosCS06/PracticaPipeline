const { Kafka } = require("kafkajs");

const id = process.env.CONSUMER_ID;
const kafka = new Kafka({
    clientId: id,
    brokers: process.env.KAFKA_BROKERS.split(","),
    connectionTimeout: 2000
});
const consumer = kafka.consumer({ groupId: "biblioteca-catalogadores", sessionTimeout: 10000 });

consumer.on(consumer.events.GROUP_JOIN, ({ payload }) => {
    console.log(JSON.stringify({ consumidor: id, evento: "asignacion", particiones: payload.memberAssignment }));
});

async function main() {
    await consumer.connect();
    await consumer.subscribe({ topic: process.env.KAFKA_TOPIC, fromBeginning: true });
    let obrasProcesadas = 0;
    await consumer.run({
        eachMessage: async ({ partition, message }) => {
            const obra = JSON.parse(message.value.toString());
            obrasProcesadas += 1;
            console.log(JSON.stringify({
                consumidor: id,
                particion: partition,
                offset: message.offset,
                clave: message.key.toString(),
                id: obra.id,
                titulo: obra.titulo,
                ediciones: obra.ediciones,
                obras_procesadas: obrasProcesadas
            }));
        }
    });
}

async function stop() {
    try {
        await consumer.disconnect();
    } catch (error) {
        console.error(error);
        process.exitCode = 1;
    }
}

process.once("SIGINT", stop);
process.once("SIGTERM", stop);

main().catch(async error => {
    console.error(error);
    process.exitCode = 1;
    await stop();
});
