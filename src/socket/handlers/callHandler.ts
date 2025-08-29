import { Socket, Server } from "socket.io";
import { v4 as uuidv4 } from "uuid";
import { userSocketMap } from "./chatHandler"; // ✅ reuse same map
import Call from "../../models/call.model";

// Helper: find latest active call between two users if callId missing
async function findLatestActiveCall(callerId: any, receiverId: any) {
  return Call.findOne({
    $or: [
      { callerId, receiverId, status: { $in: ["ringing", "accepted"] } },
      { callerId: receiverId, receiverId: callerId, status: { $in: ["ringing", "accepted"] } }
    ]
  }).sort({ createdAt: -1 });
}

interface SocketWithTimeouts extends Socket {
  callTimeouts?: { [callId: string]: NodeJS.Timeout };
}

export const callHandler = (socket: SocketWithTimeouts, io: Server) => {
  // CREATE OFFER (caller)
  socket.on("call:offer", async ({ to, from, offer }) => {
    const callId = uuidv4();
    try {
      await Call.create({
        callId,
        callerId: from,
        receiverId: to,
        status: "ringing",
        startedAt: new Date(),
      });
    } catch (err) {
      console.error("DB error saving call (offer):", err);
    }

    const toSocketId = userSocketMap.get(to);
    if (!toSocketId) {
      // callee offline -> mark as missed
      socket.emit("call:unavailable", { to, callId });
      await Call.updateOne(
        { callId },
        { $set: { status: "missed", endedAt: new Date() } }
      );
      return;
    }

    // Pass callId forward so both sides reuse it
    io.to(toSocketId).emit("call:offer", { from, offer, callId });

    // Set timeout for 10 seconds for call to be answered
    const timeout = setTimeout(async () => {
      const doc = await Call.findOne({ callId });
      if (doc && doc.status === "ringing") {
        // Update call status to missed
        await Call.updateOne(
          { callId },
          { $set: { status: "missed", endedAt: new Date() } }
        );
        
        // Notify both users about the timeout
        const callerSocketId = userSocketMap.get(from);
        const calleeSocketId = userSocketMap.get(to);
        
        if (callerSocketId) {
          io.to(callerSocketId).emit("call:timeout", { callId });
        }
        if (calleeSocketId) {
          io.to(calleeSocketId).emit("call:timeout", { callId });
        }
      }
    }, 10000); // 10 seconds

    // Store timeout reference so we can clear it if the call is answered
    socket.callTimeouts = socket.callTimeouts || {};
    socket.callTimeouts[callId] = timeout;
  });

  // ANSWER (callee)
  socket.on("call:answer", async ({ to, from, answer, callId }) => {
    const toSocketId = userSocketMap.get(to);
    if (toSocketId) {
      io.to(toSocketId).emit("call:answer", { from, answer, callId });
    }

    // Clear the timeout since the call was answered
    if (socket.callTimeouts && socket.callTimeouts[callId]) {
      clearTimeout(socket.callTimeouts[callId]);
      delete socket.callTimeouts[callId];
    }

    // If callId missing, try to resolve; otherwise update directly
    if (!callId) {
      const doc = await findLatestActiveCall(to, from);
      if (doc) {
        await Call.updateOne(
          { callId: doc.callId },
          { $set: { status: "accepted" } }
        );
      }
    } else {
      await Call.updateOne({ callId }, { $set: { status: "accepted" } });
    }
  });

  // EXTRA RELIABILITY: when WebRTC actually connects (from either side)
  socket.on("call:connected", async ({ callId, callerId, receiverId }) => {
    if (!callId) {
      const doc = await findLatestActiveCall(callerId, receiverId);
      if (doc) {
        await Call.updateOne(
          { callId: doc.callId },
          { $set: { status: "accepted", connectedAt: new Date() } }
        );
      }
      return;
    }
    await Call.updateOne(
      { callId },
      { $set: { status: "accepted", connectedAt: new Date() } }
    );
  });

  // REJECT (callee)
  socket.on("call:reject", async ({ to, from, callId }) => {
    const toSocketId = userSocketMap.get(to);
    if (toSocketId) io.to(toSocketId).emit("call:reject", { from, callId });

    // Clear the timeout since the call was rejected
    if (socket.callTimeouts && socket.callTimeouts[callId]) {
      clearTimeout(socket.callTimeouts[callId]);
      delete socket.callTimeouts[callId];
    }

    if (!callId) {
      const doc = await findLatestActiveCall(to, from);
      if (doc)
        await Call.updateOne(
          { callId: doc.callId },
          { $set: { status: "rejected", endedAt: new Date() } }
        );
      return;
    }
    await Call.updateOne(
      { callId },
      { $set: { status: "rejected", endedAt: new Date() } }
    );
  });

  // END (either side)
  socket.on("call:end", async ({ to, from, callId }) => {
    const toSocketId = userSocketMap.get(to);
    if (toSocketId) io.to(toSocketId).emit("call:end", { from, callId });

    // Clear the timeout if the call ends before timeout
    if (callId && socket.callTimeouts && socket.callTimeouts[callId]) {
      clearTimeout(socket.callTimeouts[callId]);
      delete socket.callTimeouts[callId];
    }

    if (!callId) {
      // No callId? End the latest active call between these two users.
      let doc = await findLatestActiveCall(from, to);
      if (doc) {
        await Call.updateOne(
          { callId: doc.callId },
          { $set: { status: "ended", endedAt: new Date() } }
        );
      }
      return;
    }

    await Call.updateOne(
      { callId },
      { $set: { status: "ended", endedAt: new Date() } }
    );
  });

  // ICE relay
  socket.on("call:ice-candidate", ({ to, candidate }) => {
    const toSocketId = userSocketMap.get(to);
    if (toSocketId) io.to(toSocketId).emit("call:ice-candidate", { candidate });
  });

  // Clean up timeouts on disconnect
  socket.on("disconnect", () => {
    if (socket.callTimeouts) {
      Object.values(socket.callTimeouts).forEach(timeout => {
        clearTimeout(timeout);
      });
      socket.callTimeouts = {};
    }
  });
};