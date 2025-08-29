import express from 'express';
import { redisClient } from '../redis/redisClient';
import { ApiResponse } from '../utils/apiResponse';
import { asyncHandler } from '../utils/asyncHandler';

const router = express.Router();

const ttl = process.env.REDIS_TTL || 3600; // Default TTL of 1 hour

export const setPackageDetails = asyncHandler(async (req, res) => {
  const { package_id, data } = req.body;

  if (!package_id || !data) {
    return new ApiResponse(400, null, 'package_id and data are required fields');
  }

  let redisResponse = await redisClient.set(`package:${package_id}`, JSON.stringify(data), { EX: Number(ttl) });
  return new ApiResponse(200, redisResponse, 'Package details stored successfully');
});

export const getPackageDetails = asyncHandler(async (req, res) => {
  const userDetails = await redisClient.get(`package:${req.params.package_id}`);
  if (!userDetails) return new ApiResponse(404, userDetails, 'Data Not found');

  return new ApiResponse(200, JSON.parse(userDetails), 'Package details retrieved successfully');
});

export default router;