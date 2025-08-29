import { Socket, Server } from "socket.io";
import { v4 as uuidv4 } from "uuid";
import { userSocketMap } from "./chatHandler";
import Video from "../../models/video.model";

const activeCalls: Record<string, Set<string>> = {};

export const videoHandler = (socket: Socket, io: Server) => {
  // --- Start Call ---
  socket.on("start-call", async ({ from, to }) => {
    const targetSocketId = userSocketMap.get(to);
    if (!targetSocketId) return;

    const callId = uuidv4();
    activeCalls[callId] = new Set([from, to]);
    try {
      await Video.create({
        callId,
        callerId: from,
        receiverId: to,
        status: "ringing",
        startedAt: new Date(),
      });
    } catch (err) {
      console.error("DB error saving call (offer):", err);
    }

    io.to(targetSocketId).emit("incoming-call", { from, callId, to });
    // io.to(userSocketMap.get(from)!).emit("call-started", { callId, to });
  });

  // --- timmer ---
  socket.on("missed-call-timmer", async ({ from, callId, to }) => {
    setTimeout(async () => {
      const targetSocketId = userSocketMap.get(to) as string;
      let vid = await Video.findOne({ callId }).select("status");
      if (vid?.status != "accepted" && vid?.status != "rejected") {
        await Video.updateOne(
          { callId: callId },
          { $set: { status: "missed" } }
        );
        io.to(targetSocketId).emit("missed-call", { from, callId });
      }
    }, 10000);
  })

  // --- Accept call ---
  socket.on("accept-call", async ({ callId, from, to }) => {
    const fromSid = userSocketMap.get(from);
    const toSid = userSocketMap.get(to);
    await Video.updateOne(
      { callId: callId },
      { $set: { status: "accepted", connectedAt: new Date() } }
    );
    if (toSid) io.to(toSid).emit("call-accepted", { callId, from });
    if (fromSid) io.to(fromSid).emit("call-accepted", { callId, from: to });
    io.to(fromSid!).emit("call-started", { callId, to });
  });

  // ---reject-call---
  socket.on("reject-call", async ({ callId, from, to }) => {
    // const fromSid = userSocketMap.get(from);
    const toSid = userSocketMap.get(to);
    await Video.updateOne(
      { callId: callId },
      { $set: { status: "rejected" } }
    );
    // if (fromSid) io.to(fromSid).emit("call-accepted", { callId, from: to });
    if (toSid) io.to(toSid).emit("call-rejected", { callId, from });
  });

  // ---end-call---
  socket.on("end-call", async ({ callId }) => {
    await Video.updateOne(
      { callId: callId },
      { $set: { status: "ended" } }
    );
  });

  // --- Add user ---
  socket.on("add-user", ({ callId, from, username }) => {
    const targetSocketId = userSocketMap.get(username);
    if (!targetSocketId) return;

    activeCalls[callId].add(username);

    io.to(targetSocketId).emit("added-to-call", { callId, from });
    [...activeCalls[callId]].forEach(u => {
      if (u !== username) {
        const sid = userSocketMap.get(u);
        if (sid) io.to(sid).emit("user-joined", { username, callId });
      }
    });
  });

  // --- WebRTC signaling handlers ---
  socket.on("offer", ({ from, to, sdp }) => {
    const targetSocketId = userSocketMap.get(to);
    if (targetSocketId) io.to(targetSocketId).emit("offer", { from, sdp });
  });

  socket.on("answer", ({ from, to, sdp }) => {
    const targetSocketId = userSocketMap.get(to);
    if (targetSocketId) io.to(targetSocketId).emit("answer", { from, sdp });
  });

  socket.on("ice-candidate", ({ from, to, candidate }) => {
    const targetSocketId = userSocketMap.get(to);
    if (targetSocketId) io.to(targetSocketId).emit("ice-candidate", { from, candidate });
  });

  // --- remove user ---
  socket.on("remove-user", ({ username, callId }) => {
    activeCalls[callId].forEach((users) => {
      if(username!=users){
        let sid = userSocketMap.get(users);
        if (sid) io.to(sid).emit("user-remove", { username, callId });
      }
    })
  });
}
