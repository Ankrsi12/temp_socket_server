import axios from "axios";
import { IChatMessage } from "../kafka/chatConsumer";

export const sendChatFCMNotification = async (
  receiverId: string,
  message: IChatMessage
) => {
  try {
    const authServiceBaseURL = process.env.AUTH_SERVICE_BASE_URL!;
    const fcmServiceBaseURL = process.env.FCM_SERVICE_BASE_URL!;
    const internalApiKey = process.env.INTERNAL_API_KEY!;

    // Get all FCM tokens by phone number
    const { data: userResponse } = await axios.post(
      `${authServiceBaseURL}/api/v1/profile/get-fcm-by-phone`,
      {
        phone: receiverId,
      },
      {
        headers: {
          "x-internal-api-key": internalApiKey,
        },
      }
    );

    const fcmTokens: string[] = userResponse?.data?.token || [];
    const deviceType: string = userResponse?.data?.device_type || "android";

    if (!fcmTokens.length) {
      console.warn(`⚠️ No FCM tokens found for user ${receiverId}`);
      return { sent: false, message: "No FCM tokens found" };
    }

    const title = `New message from ${message.senderId}`;
    const body =
      message.messageType === "text"
        ? message.content.slice(0, 30) + "..."
        : `📎 ${message.messageType} message`;

    // Prepare payload for each token
    const payloads = fcmTokens.map((token) => ({
      token,
      notification: {
        title,
        body,
      },
      data: {
        screen: "chat_screen",
        type: "chat_message",
        messageId: message.messageId,
        senderId: message.senderId,
        receiverId: message.receiverId,
        content: message.content,
        timestamp: message.timestamp,
        messageType: message.messageType,
        chatId: message.chatId,
        status: message.status,
        app_code: "SP_MAIN", // adjust if needed
      },
      android: {
        priority: "high",
      },
      apns: {
        headers: {
          "apns-priority": "10",
        },
        payload: {
          aps: {
            alert: {
              title,
              body,
            },
            sound: "default",
          },
        },
      },
      device_type: deviceType,
    }));

    // Send notifications to all tokens (in parallel)
    await Promise.all(
      payloads.map((payload) =>
        axios.post(`${fcmServiceBaseURL}/api/v1/fcm/send`, payload, {
          headers: {
            "x-internal-api-key": internalApiKey,
          },
        })
      )
    );

    console.log(`📲 Chat FCM sent to ${fcmTokens.length} devices for user ${receiverId}`);
    return { sent: true, tokens: fcmTokens.length };
  } catch (error: any) {
    console.error(
      "❌ Chat FCM Notification Failed:",
      error?.response?.data || error.message
    );
    return { sent: false, message: error.message };
  }
};


