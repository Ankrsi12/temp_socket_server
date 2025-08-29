import express from "express";
import cors from "cors";
import helmet from "helmet";
import rateLimit from "express-rate-limit";
import hpp from "hpp";

// Global Error Handlers
import { ErrorHandler } from "./middlewares/errorHandler.middleware";
import { RouteErrorHandler } from "./middlewares/routeErrorHandler.middleware";
import fareQuoteController from "./controllers/fareQuote.controller";

// Routes
import helloWorldRouter from "./routes/hello.route";
import chatRouter from "./routes/chats.route";


// DB Connection
import { connectDB } from "./config/connectDB";
import { connectProducer } from "./kafka/kafkaProducer";
import { connectRedis } from "./redis/redisClient";
import { consumeLocationUpdates } from "./kafka/locationConsumer";
import { consumeChatMessages } from "./kafka/chatConsumer";
import { startSocketServer } from "./socket";
import { verifyUser } from "./middlewares/verifyUser";
import UsersRouter from "./routes/utility.route";
import VideoTokenRouter from "./routes/videoToken.route";
import { publishEvent } from "./controllers/event.controller";

const app = express();

// app.use(express.static("./public"));

//  Secure HTTP Headers
app.use(helmet());

// Remove X-Powered-By (hides Express info)
app.disable("x-powered-by");

// app.set('trust proxy', true);

// Secure CORS config (allow specific origin in production)
app.use(
  cors({
    origin: process.env.CORS_ORIGIN || "*",
    credentials: true,
  })
);

//  Prevent HTTP Parameter Pollution
app.use(hpp());

// Rate Limiting (basic - 100 requests per 15 minutes)
// const limiter = rateLimit({
//   windowMs: 15 * 60 * 1000, // 15 minutes
//   max: 500, // limit each IP
//   message: "Too many requests from this IP, please try again later",
//   standardHeaders: true,
//   legacyHeaders: false,
// });
// app.use(limiter);

// Body Parser & URL encoding
app.use(express.json({ limit: "5mb" }));
app.use(express.urlencoded({ extended: true }));

type CustomExpress = {
  run: () => void;
} & typeof app;

app.use((req, res, next) => {
  const timestamp = new Date().toISOString();
  console.log(`[${timestamp}] ${req.method} ${req.originalUrl}`);
  next();
});

const start = async () => {
  await connectProducer();
  await connectRedis();
  await consumeChatMessages();
  await consumeLocationUpdates();
  startSocketServer();
};

start();

//  Routes
app.use("/", helloWorldRouter);
app.use("/api/v1/chats", chatRouter);
app.use(fareQuoteController);
app.use('/api/v1/utility', UsersRouter);
app.use('/api/v1/token', VideoTokenRouter);
app.post("/api/v1/events/publish", publishEvent);

// Invalid Path Error Handler
app.use(RouteErrorHandler);

//  Global Error Handler
app.use(ErrorHandler);

//  Run method
(app as CustomExpress).run = async () => {
  try {
    await connectDB();
    app.listen(process.env.EVENT_PORT ?? 4021, () => {
      console.log(
        "⚙️",
        ` Server is running securely at port : ${
          process.env.EVENT_PORT ?? 4021
        }`
      );
    });
  } catch (err) {
    console.error((err as Error).message);
    process.exit(1);
  }
};

export default app as CustomExpress;
