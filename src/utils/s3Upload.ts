import s3 from "../config/s3";


interface UploadParams {
  file: Express.Multer.File;
  folder?: string; // Optional: to specify a folder in the bucket
}
export const uploadToS3 = async ({ file, folder = '' }: UploadParams): Promise<string> => {
  if (!file) {
    throw new Error('No file provided for upload.');
  }
  const key = folder ? `${folder}/${Date.now()}-${file.originalname}` : `${Date.now()}-${file.originalname}`;
  const params = {
    Bucket: process.env.AWS_BUCKET_NAME!,
    Key: key,
    Body: file.buffer,
    ACL: 'public-read', // Set the file to be publicly readable
    ContentType: file.mimetype,
  };
  try {
    const data = await s3.upload(params).promise();
    return data.Location; // S3 file URL
  } catch (error) {
    throw new Error(`S3 upload failed: ${(error as Error).message}`);
  }
};






