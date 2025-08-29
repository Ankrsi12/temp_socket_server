import { Kafka } from "kafkajs";

export const kafka = new Kafka({
  clientId: "event-server",
  brokers: [process.env.KAFKA_BROKER || "localhost:9092"],
});
