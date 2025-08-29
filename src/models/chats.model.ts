import mongoose, { Document, Schema } from "mongoose";

export interface IChatMessage extends Document {
  messageId: string;
  senderId: string;
  receiverId: string;
  content: string;
  timestamp: Date;
  messageType:
    | "text"
    | "image"
    | "video"
    | "location"
    | "audio"
    | "file"
    | "money";
  chatId: string;
  status: "sent" | "delivered" | "read";
  createdAt?: Date;
  updatedAt?: Date;
}

const chatMessageSchema: Schema = new Schema<IChatMessage>(
  {
    messageId: {
      type: String,
      required: true,
      unique: true,
    },
    senderId: {
      type: String,
      required: true,
    },
    receiverId: {
      type: String,
      required: true,
    },
    content: {
      type: String,
      required: true,
    },
    timestamp: {
      type: Date,
      required: true,
      default: () => new Date(),
    },
    messageType: {
      type: String,
      enum: ["text", "image", "video", "location", "audio", "file"],
      required: true,
      default: "text",
    },
    chatId: {
      type: String,
      required: true,
    },
    status: {
      type: String,
      enum: ["sent", "delivered", "read"],
      required: true,
      default: "sent",
    },
  },
  {
    timestamps: true,
  }
);

const ChatMessage = mongoose.model<IChatMessage>(
  "ChatMessage",
  chatMessageSchema
);

export default ChatMessage;
