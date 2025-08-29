import { Request, Response } from "express";
import { redisClient } from "../../redis/redisClient";
import { asyncHandler } from "../../utils/asyncHandler";
import { ApiResponse } from "../../utils/apiResponse";
import ChatMessage, { IChatMessage } from "../../models/chats.model";
import { generateChatId } from "../../utils/generateChatId";
import { uploadToS3 } from "../../utils/s3Upload";

// export const storeChats = asyncHandler(async (req: Request, res: Response) => {
//   const messages = req.body.messages;
//   if (!Array.isArray(messages) || messages.length === 0) {
//     return res.status(400).json({ error: "No messages to store" });
//   }
//   await ChatMessage.insertMany(messages, { ordered: false });
//   return new ApiResponse(200, null, "chat stored successfully");
// });

export const getChatMessages = asyncHandler(
  async (req: Request, res: Response) => {
    const { appCode, senderId, receiverId } = req.params;
    const chatId = generateChatId(appCode, senderId, receiverId);
    const { before, limit = 30 } = req.query;
    const fetchLimit = Math.min(Number(limit), 100);

    let redisMessages: IChatMessage[] = [];
    const redisKey = `chat:${chatId}`;

    const data = await redisClient.lRange(redisKey, 0, -1);
    redisMessages = data
      .map((item) => {
        try {
          return JSON.parse(item);
        } catch {
          return null;
        }
      })
      .filter(Boolean);

    let filteredRedis = redisMessages;
    if (before) {
      const beforeTime = new Date(before as string).getTime();
      filteredRedis = redisMessages.filter(
        (msg) => new Date(msg.timestamp).getTime() < beforeTime
      );
    }

    const limitedRedis = filteredRedis
      .sort(
        (a, b) =>
          new Date(b.timestamp).getTime() - new Date(a.timestamp).getTime()
      )
      .slice(0, fetchLimit);

    const remaining = fetchLimit - limitedRedis.length;
    const redisIds = limitedRedis.map((msg) => msg.messageId);

    const mongoFilter: any = {
      chatId,
      messageId: { $nin: redisIds },
    };

    if (before) {
      mongoFilter.timestamp = { $lt: new Date(before as string) };
    }

    const mongoMessages = await ChatMessage.find(mongoFilter)
      .sort({ timestamp: -1 }) // newest first
      .limit(remaining)
      .lean();

    const merged = [...mongoMessages, ...limitedRedis].sort(
      (a, b) =>
        new Date(a.timestamp).getTime() - new Date(b.timestamp).getTime()
    );

    const uniqueMessages = merged.filter(
      (msg, index, self) =>
        index === self.findIndex((m) => m.messageId === msg.messageId)
    );

    return new ApiResponse(
      200,
      uniqueMessages,
      "Messages fetched successfully"
    );
  }
);

export const getLastMessages = asyncHandler(
  async (req: Request, res: Response) => {
    const { chatIds } = req.body;

    if (!Array.isArray(chatIds) || chatIds.length === 0) {
      return new ApiResponse(400, null, "chatIds array is required");
    }

    const lastMessages = await ChatMessage.aggregate([
      {
        $match: { chatId: { $in: chatIds } },
      },
      {
        $sort: { timestamp: -1 },
      },
      {
        $group: {
          _id: "$chatId",
          message: { $first: "$$ROOT" },
        },
      },
    ]);

    const result: Record<string, any> = {};

    for (const id of chatIds) {
      result[id] = null;
    }

    for (const entry of lastMessages) {
      result[entry._id] = entry.message;
    }

    return new ApiResponse(200, result, "Last messages fetched");
  }
);

export const chatIds = asyncHandler(async (req: Request, res: Response) => {
  const { senderId } = req.params;
  const dbChatIds = await ChatMessage.distinct("chatId", {
    $or: [{ senderId }, { receiverId: senderId }],
  });

  if (!dbChatIds || dbChatIds.length === 0) {
    return new ApiResponse(200, [], "No chatIds found for the user");
  }
  return new ApiResponse(200, dbChatIds, "chatIds fetched");
});

export const uploadImageInChat = asyncHandler(
  async (req: Request, res: Response) => {
    const file = req.file;
    const { appCode, senderId, receiverId } = req.params;
    const chatId = generateChatId(appCode, senderId, receiverId);
    if (!file) {
      return new ApiResponse(400, null, "No image is available to upload");
    }

    const uploadedUrl = await uploadToS3({
      file,
      folder: `chats/${chatId}/images`,
    });

    return new ApiResponse(
      200,
      { url: uploadedUrl },
      "image uploaded successfully"
    );
  }
);
export const uploadDocInChat = asyncHandler(
  async (req: Request, res: Response) => {
    const file = req.file;
    const { appCode, senderId, receiverId } = req.params;
    const chatId = generateChatId(appCode, senderId, receiverId);
    if (!file) {
      return new ApiResponse(400, null, "No document is available to upload");
    }

    const uploadedUrl = await uploadToS3({
      file,
      folder: `chats/${chatId}/documents`,
    });

    return new ApiResponse(
      200,
      { url: uploadedUrl },
      "image uploaded successfully"
    );
  }
);
