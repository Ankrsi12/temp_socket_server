import { Socket, Server } from "socket.io";
import { userSocketMap } from "./chatHandler";
import { v4 as uuidv4 } from "uuid";

interface SocketWithTimeouts extends Socket {
    callTimeouts?: { [callId: string]: NodeJS.Timeout };
}

export const newCallHandler = (socket: SocketWithTimeouts, io: Server) => {
    socket.callTimeouts = {};

    // 1) Register is done in chatHandler
    // 2) Caller sends an OFFER to a target mobile number
    socket.on("call:offer", ({ from, to, offer }) => {
        const callId = uuidv4();
        const targetSocket = userSocketMap.get(to);
        console.log('>>offer', from, to, offer, targetSocket)
        if (!targetSocket) {
            socket.emit("call:unavailable", { callId, to });
            return;
        }
        io.to(targetSocket).emit("call:incoming", {callId, from, to, offer });

        const timeout = setTimeout(() => {
            socket.emit("call:released", { callId, from, reason: "no-answer" });
            io.to(targetSocket).emit("call:released", { from, reason: "no-answer" });
            delete socket.callTimeouts?.[callId];
        }, 25000);

        socket.callTimeouts![callId] = timeout;
    });

    // 3) ICE candidates exchange
    socket.on("call:ice-candidate", ({callId, from, to, candidate }) => {
        const targetSocket = userSocketMap.get(to);
        if (!targetSocket) return;
        io.to(targetSocket).emit("call:ice-candidate", {callId, from, candidate });
    });

    // 4) Callee answers with an ANSWER back to caller
    socket.on("call:answer", ({callId, from, to, answer }) => {
        const targetSocket = userSocketMap.get(to);
        if (!targetSocket) return;
        io.to(targetSocket).emit("call:answer", {callId, from, answer });
    });

    // 6) Call connected Stop Timmer
    socket.on("call:connect", ({ callId, to, from }) => {
        const targetSocket = userSocketMap.get(to);
        if (!targetSocket) return;
        io.to(targetSocket).emit("call:connected", {callId, from, to });
    });

    // 7) Stop Timmer call (either side)
    socket.on("call:stopTimer", ({callId, from, to }) => {
        if (socket.callTimeouts?.[callId]) {
            clearTimeout(socket.callTimeouts[callId]);
            delete socket.callTimeouts[callId];
            return
        }
    });

    // 8) End call (either side)
    socket.on("call:end", ({callId, from, to, reason }) => {
        const targetSocket = userSocketMap.get(to);
        if (targetSocket) io.to(targetSocket).emit("call:ended", {callId, from, reason });
        socket.emit("call:ended", { from, reason: reason || "ended" });
    });

    // 9) Busy / reject
    socket.on("call:reject", ({callId, from, to, reason }) => {
        const targetSocket = userSocketMap.get(to);
        if (targetSocket) io.to(targetSocket).emit("call:rejected", {callId, from, reason: reason || "rejected" });
    });
}