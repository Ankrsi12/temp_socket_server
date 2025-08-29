import { Server } from "socket.io";
import { createServer } from "http";
import { redisSubscriber } from "../redis/redisClient";
import { kafka } from "../kafka/kafkaClient";
import {
  chatHandler,
  userActiveChats,
  userSocketMap,
} from "./handlers/chatHandler";
import { callHandler } from "./handlers/callHandler";
import { videoHandler } from "./handlers/videoHandler";
import { newCallHandler } from "./handlers/newCallHandler";

// .
// .
// .
// End of Import

export const startSocketServer = async () => {
  const httpServer = createServer();
  const io = new Server(httpServer, { cors: { origin: "*" } });

  // .
  // .
  // .
  // End of Initialization of Socket Server

  // io.use(async (socket, next) => {
  //   const token = socket.handshake.auth?.token;
  //   if (!token) return next(new Error("Authentication required"));
  //   try {
  //     const response = await axios.get(
  //       `${process.env.AUTH_SERVICE_BASE_URL}/api/v1/auth/verify-user`,
  //       {
  //         headers: {
  //           Authorization: `Bearer ${token}`,
  //           "x-internal-api-key": process.env.INTERNAL_API_KEY,
  //         },
  //       }
  //     );
  //     socket.user = response.data.data?.user;
  //     next();
  //   } catch (err: any) {
  //     console.error(
  //       "Failed to fetch user from auth-service:",
  //       err?.response?.data || err.message
  //     );
  //     throw new ApiError("Failed to authenticate user", 401);
  //   }
  // });

  // .
  // .
  // .
  // End of User Authentication using JWT for Socket connection

  const producer = kafka.producer();
  await producer.connect();
  // .
  // .
  // .
  // End of Connecting with Kafka

  io.on("connection", (socket) => {
    console.log("Client connected:", socket.id);

    // .
    // .
    // .
    // .

    chatHandler(socket, producer);
    newCallHandler(socket, io);
    videoHandler(socket, io);

    // .
    // .
    // .
    // End of Calling Chathandler Function

    socket.on("disconnect", () => {
      console.log("Client disconnected:", socket.id);
      for (const [senderId, sockId] of userSocketMap.entries()) {
        if (sockId === socket.id) {
          userSocketMap.delete(senderId);
          break;
        }
      }
    });
  });

  // .
  // .
  // .
  // End of Disconnection of Socket

  redisSubscriber.pSubscribe("user:*", async (message, channel) => {
    const userId = channel.split(":")[1];
    const chatMessage = JSON.parse(message);
    const socketId = userSocketMap.get(userId);
    const activeChatId = userActiveChats.get(userId);
    if (!socketId) return;
    io.to(socketId).emit("privateMessage", chatMessage);
    if (activeChatId !== chatMessage.chatId) {
      io.to(socketId).emit("chatListUpdate", chatMessage);
    }
  });

  // .
  // .
  // .
  // End of Subscribe of User Messages in Redis Pub Sub

  redisSubscriber.pSubscribe("messageStatus:*", async (message, channel) => {
    const userId = channel.split(":")[1];
    const messageDetails = JSON.parse(message);
    const socketId = userSocketMap.get(userId);
    const activeChatId = userActiveChats.get(userId);
    if (!socketId) return;
    if (activeChatId == messageDetails.chatId) {
      io.to(socketId).emit("messageRead", messageDetails);
    }
  });

  // .
  // .
  // .
  // End of Subscribe of Message Status in Redis Pub Sub

  const port = Number(process.env.SOCKET_PORT || 4022);
  httpServer.listen(port, () => {
    console.log(`WebSocket server running on port ${port}`);
  });

  // .
  // .
  // .
  // End of Socket Port Listening



};
