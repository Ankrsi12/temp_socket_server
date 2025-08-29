// sockets/handlers/locationHandler.ts
import { Socket } from "socket.io";
import { Producer } from "kafkajs";

export const locationHandler = (socket: Socket, kafkaProducer: Producer) => {
  socket.on("locationUpdateFromDriver", async (data) => {
    console.log("Driver location received:", data);

    try {
      await kafkaProducer.send({
        topic: "driver.location.updated",
        messages: [{ value: JSON.stringify(data) }],
      });
      console.log("Sent to Kafka topic: driver.location.updated");
    } catch (err) {
      console.error("Failed to send to Kafka:", err);
    }
  });
};
