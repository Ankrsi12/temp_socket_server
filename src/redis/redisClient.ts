import { createClient } from "redis";

export const redisSubscriber = createClient({
  url: process.env.REDIS_URL,
  socket: {
    reconnectStrategy: (retries) => Math.min(retries * 50, 2000),
  },
});

export const redisPublisher = createClient({
  url: process.env.REDIS_URL,
  socket: {
    reconnectStrategy: (retries) => Math.min(retries * 50, 2000),
  },
});

export const redisClient = createClient({
  url: process.env.REDIS_URL,
  socket: {
    reconnectStrategy: (retries) => Math.min(retries * 50, 2000),
  },
});

// Handle connection errors
[redisSubscriber, redisPublisher, redisClient].forEach((client, index) => {
  client.on("error", (err: unknown) =>
    console.error(`Redis Client ${index + 1} Error:`, err)
  );
});

export const connectRedis = async () => {
  await Promise.all([
    redisSubscriber.connect(),
    redisPublisher.connect(),
    redisClient.connect(),
  ]);

  console.log("Redis clients connected");
};
