import { Request, Response, NextFunction } from "express";
import axios from "axios";
import { ApiError } from "../utils/apiError";
import { asyncHandler } from "../utils/asyncHandler";

declare global {
  namespace Express {
    interface Request {
      user?: any;
    }
  }
}

export const verifyUser = asyncHandler(
  async (req: Request, res: Response, next: NextFunction) => {
    const { authorization } = req.headers;

    if (!authorization || !authorization.startsWith("Bearer ")) {
      throw new ApiError("Missing or invalid Authorization header", 401);
    }

    const idToken = authorization.split(" ")[1];

    try {
      const response = await axios.get(
        `${process.env.AUTH_SERVICE_BASE_URL}/api/v1/auth/verify-user`,
        {
          headers: {
            Authorization: `Bearer ${idToken}`,
            "x-internal-api-key": process.env.INTERNAL_API_KEY,
          },
        }
      );

      req.user = response.data.data?.user; // Attach user data to request object

      next();
    } catch (err: any) {
      console.error(
        "Failed to fetch user from auth-service:",
        err?.response?.data || err.message
      );
      throw new ApiError("Failed to authenticate user", 401);
    }
  }
);

export const verifySocketUser = asyncHandler(
  async (req: Request, res: Response, next: NextFunction) => {
    const { authorization } = req.headers;

    if (!authorization || !authorization.startsWith("Bearer ")) {
      throw new ApiError("Missing or invalid Authorization header", 401);
    }

    const idToken = authorization.split(" ")[1];

    try {
      const response = await axios.get(
        `${process.env.AUTH_SERVICE_BASE_URL}/api/v1/auth/verify-user`,
        {
          headers: {
            Authorization: `Bearer ${idToken}`,
            "x-internal-api-key": process.env.INTERNAL_API_KEY,
          },
        }
      );

      req.user = response.data.data?.user; // Attach user data to request object

      next();
    } catch (err: any) {
      console.error(
        "Failed to fetch user from auth-service:",
        err?.response?.data || err.message
      );
      throw new ApiError("Failed to authenticate user", 401);
    }
  }
);
