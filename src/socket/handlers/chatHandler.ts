import { Socket } from "socket.io";
import { Producer } from "kafkajs";
import { generateChatId } from "../../utils/generateChatId";
import { getChatListForUser } from "../../utils/getChatListForUser";
import { redisClient } from "../../redis/redisClient";
import ChatMessage from "../../models/chats.model";
import {
  updateBulkMessagesInRedis,
  updateSingleMessageInRedis,
} from "../../utils/updateMessageStatus";

export const userSocketMap = new Map<string, string>();
export const userActiveChats = new Map<string, string>();

export const chatHandler = (socket: Socket, kafkaProducer: Producer) => {
  socket.on("registerUser", async ({ senderId }) => {
    userSocketMap.set(senderId, socket.id);
    console.log(`Registered user ${senderId} on socket ${socket.id}`);
    try {
      const chatList = await getChatListForUser(senderId);
      socket.emit("chat-list", chatList);
    } catch (err) {
      console.error("Failed to fetch chat list:", err);
    }
  });

  // .
  // .
  // .
  // Register User and Emit chat-list

  socket.on("activeChat", async ({ senderId, receiverId, app_code }) => {
    const chatId = generateChatId(app_code, senderId, receiverId);
    userActiveChats.set(senderId, chatId);
    const unreadKey = `chat:${chatId}:unread:${senderId}`;
    await ChatMessage.updateMany(
      {
        chatId,
        status: { $in: ["delivered", "sent"] },
      },
      { $set: { status: "read" } }
    );
    await updateBulkMessagesInRedis(chatId, "read");
    await redisClient.del(unreadKey);
  });

  socket.on("leaveChat", ({ senderId }) => {
    userActiveChats.delete(senderId);
    console.log(`👋 ${senderId} left active chat`);
  });

  socket.on("refreshChatList", async ({ senderId }) => {
    try {
      const chatList = await getChatListForUser(senderId);
      socket.emit("chat-list", chatList);
      console.log(`Chat list refreshed for ${senderId}`);
    } catch (err) {
      console.error("Failed to refresh chat list:", err);
    }
  });

  socket.on("privateMessage", async (msg) => {
    try {
      const chatId = generateChatId(msg.app_code, msg.senderId, msg.receiverId);
      const message = {
        messageId: msg.messageId,
        senderId: msg.senderId,
        receiverId: msg.receiverId,
        content: msg.content,
        timestamp: msg.timestamp,
        messageType: msg.messageType,
        chatId: chatId,
        status: msg.status || "sent",
      };
      // .// Send message to Kafka for async processing
      await kafkaProducer.send({
        topic: "user.chat.messages",
        messages: [{ value: JSON.stringify(message) }],
      });

      console.log(`Message sent → Kafka | ${msg.senderId} ➜ ${msg.receiverId}`);
    } catch (err) {
      console.error("Kafka message publish error:", err);
    }
  });

  socket.on("markAsRead", async ({ messageId, senderId, chatId }) => {
    await updateSingleMessageInRedis(messageId, "read", chatId);

    const senderSocketId = userSocketMap.get(senderId);
    if (senderSocketId) {
      await kafkaProducer.send({
        topic: "user.chat.messages.read",
        messages: [{ value: JSON.stringify({ messageId, senderId, chatId }) }],
      });
    }
    console.log(`Message ${messageId} marked as read send by user ${senderId}`);
  });

  socket.on("markAsDelivered", async ({ messageId, senderId, chatId }) => {
    await updateSingleMessageInRedis(messageId, "delivered", chatId);

    const senderSocketId = userSocketMap.get(senderId);
    if (senderSocketId) {
      await kafkaProducer.send({
        topic: "user.chat.messages.delivered",
        messages: [{ value: JSON.stringify({ messageId, senderId, chatId }) }],
      });
    }
    console.log(
      `Message ${messageId} marked as delivered send by user ${senderId}`
    );
  });

  socket.on("disconnect", () => {
    const disconnectedEntry = [...userSocketMap.entries()].find(
      ([_, socketId]) => socketId === socket.id
    );

    if (disconnectedEntry) {
      const [userId] = disconnectedEntry;
      userSocketMap.delete(userId);
      userActiveChats.delete(userId);
      console.log(`Disconnected user ${userId}`);
    }
  });
};
