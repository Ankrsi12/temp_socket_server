import { kafka } from "./kafkaClient";
import { redisPublisher, redisClient } from "../redis/redisClient";
import { userSocketMap, userActiveChats } from "../socket/handlers/chatHandler";
import { sendChatFCMNotification } from "../services/chatFcm.service";
import ChatMessage from "../models/chats.model";

export interface IChatMessage {
  messageId: string;
  senderId: string;
  receiverId: string;
  content: string;
  timestamp: string;
  messageType: "text" | "image" | "video" | "location" | "audio" | "file";
  chatId: string;
  status: "sent" | "delivered" | "read";
  unreadCount?: number;
}

const FLUSH_INTERVAL_MS: number = parseInt(
  process.env.MESSAGE_BATCH_INTERVAL || "60000",
  10
);
const REDIS_EXPIRY_SECONDS = 30 * 60;
const FLUSH_THRESHOLD = 60;

export const consumeChatMessages = async () => {
  const consumer = kafka.consumer({
    groupId: "chat-group",
    retry: { retries: 10, initialRetryTime: 300 },
  });

  await consumer.connect();
  await consumer.subscribe({
    topic: "user.chat.messages",
    fromBeginning: false,
  });
  await consumer.subscribe({
    topic: "user.chat.messages.read",
    fromBeginning: false,
  });

  await consumer.run({
    eachMessage: async ({ topic, message }) => {
      try {
        if (topic === "user.chat.messages") {
          if (!message.value) return;
          const data: IChatMessage = JSON.parse(message.value.toString());
          console.log(data, "message after passing to kafka");
          const redisKey = `chat:${data.chatId}`;

          // 2. Register chat ID for sender and receiver
          await redisClient.sAdd(`user:${data.senderId}:chatIds`, data.chatId);
          await redisClient.sAdd(
            `user:${data.receiverId}:chatIds`,
            data.chatId
          );

          // 3. Update last message
          await redisClient.set(
            `chat:${data.chatId}:lastMessage`,
            JSON.stringify(data),
            {
              EX: REDIS_EXPIRY_SECONDS,
            }
          );

          // 4. Deliver message to socket (if online)
          const receiverSocketId = userSocketMap.get(data.receiverId);
          const activeChatId = userActiveChats.get(data.receiverId);

          if (receiverSocketId) {
            if (activeChatId === data.chatId) {
              // 1. Save message in Redis list
              await redisClient.rPush(
                redisKey,
                JSON.stringify({ ...data, status: "read" })
              );
              await redisClient.expire(redisKey, REDIS_EXPIRY_SECONDS);

              await redisPublisher.publish(
                `user:${data.receiverId}`,
                JSON.stringify({ ...data, status: "read" })
              );
            } else {
              // 1. Save message in Redis list
              await redisClient.rPush(
                redisKey,
                JSON.stringify({ ...data, status: "delivered" })
              );
              await redisClient.expire(redisKey, REDIS_EXPIRY_SECONDS);

              const unreadKey = `chat:${data.chatId}:unread:${data.receiverId}`;
              const newUnreadCount = await redisClient.incr(unreadKey);

              const lastMessage: IChatMessage = {
                messageId: data.messageId,
                senderId: data.senderId,
                receiverId: data.receiverId,
                content: data.content,
                timestamp: data.timestamp,
                messageType: data.messageType,
                chatId: data.chatId,
                unreadCount: newUnreadCount,
                status: "delivered",
              };

              redisPublisher.publish(
                `user:${data.receiverId}:chatListUpdate`,
                JSON.stringify(lastMessage)
              );

              // Also deliver message to pub/sub
              await redisPublisher.publish(
                `user:${data.receiverId}`,
                JSON.stringify({ ...data, status: "delivered" })
              );
            }
          } else {
            // ❌ Offline user → FCM fallback
            console.log(data.receiverId, "is Offline");
            console.log(data, "sent data when user was offline");

            await redisClient.rPush(redisKey, JSON.stringify(data));
            await redisClient.expire(redisKey, REDIS_EXPIRY_SECONDS);

            await sendChatFCMNotification(data.receiverId, data);

            const unreadKey = `chat:${data.chatId}:unread:${data.receiverId}`;
            await redisClient.incr(unreadKey);
          }

          console.log(
            `Kafka → Redis → ${data.receiverId} | Chat: ${data.chatId}`
          );
        }
        if (topic === "user.chat.messages.read") {
          if (!message.value) return;
          const data: { messageId: string; senderId: string; chatId: string } =
            JSON.parse(message?.value.toString());
          await redisPublisher.publish(
            `messageStatus:${data.senderId}`,
            JSON.stringify({ ...data })
          );
        }
      } catch (err) {
        console.error("Error processing Kafka message:", err);
      }
    },
  });

  setInterval(flushExpiredChatsToMongo, FLUSH_INTERVAL_MS);
};

const flushExpiredChatsToMongo = async () => {
  try {
    const keys: string[] = [];
    let cursor: string = "0";

    do {
      const result = await redisClient.scan(cursor, {
        MATCH: "chat:*",
        COUNT: 100,
      });
      cursor = result.cursor;
      const messageKeys = result.keys.filter(
        (k) => !k.includes(":lastMessage") && !k.includes(":unread:")
      );
      keys.push(...messageKeys);
    } while (cursor !== "0");

    for (const key of keys) {
      const ttl = await redisClient.ttl(key);
      if (ttl <= 0 || ttl > FLUSH_THRESHOLD) continue;

      const messages = await redisClient.lRange(key, 0, -1);
      if (messages.length === 0) continue;

      const chatId = key.split(":")[1];
      const batch: IChatMessage[] = messages.map((msg) => JSON.parse(msg));

      try {
        if (!Array.isArray(batch) || batch.length === 0) {
          console.log("No messages to store");
        }
        await ChatMessage.insertMany(batch, { ordered: false });
        console.log(`Flushed ${batch.length} messages (chatId: ${chatId})`);
        await redisClient.del(key);
      } catch (err: any) {
        console.error(
          `Failed to flush messages (chatId: ${chatId}):`,
          err.message
        );
      }
    }
  } catch (err) {
    console.error("Error during flush:", err);
  }
};
