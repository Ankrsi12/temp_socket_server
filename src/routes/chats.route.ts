import { Router } from "express";
import { verifyUser } from "../middlewares/verifyUser";
import { uploadDocument, uploadImage } from "../middlewares/upload.middeware";
import {
  chatIds,
  getChatMessages,
  getLastMessages,
  uploadDocInChat,
  uploadImageInChat,
} from "../controllers/chats/chats.controller";

const router = Router();

router.get(
  "/messages/:appCode/:senderId/:receiverId",
  //   verifyUser,
  getChatMessages
);
// router.post(
//   "/last-messages",
//   //  verifyUser,
//   getLastMessages
// );
router.get(
  "/chatIds/:senderId",
  //  verifyUser,
  chatIds
);

router.post(
  "/upload-image/:appCode/:senderId/:receiverId",
  verifyUser,
  uploadImage.single("image"),
  uploadImageInChat
);
router.post(
  "/upload-document/:appCode/:senderId/:receiverId",
  verifyUser,
  uploadDocument.single("document"),
  uploadDocInChat
);

export default router;
