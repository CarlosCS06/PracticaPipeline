const {Kafka, Partitioners} = require("kafkajs");

module.exports = {
    flowFile: "/opt/streaming/flows.json",
    uiPort: 1880,
    functionGlobalContext: {
        kafka: new Kafka({
            clientId: "nodered-biblioteca",
            brokers: process.env.KAFKA_BROKERS.split(","),
            connectionTimeout: 2000,
            requestTimeout: 6000
        }),
        partitioner: Partitioners.DefaultPartitioner
    }
};
