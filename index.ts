// Poll event from SQS_3
// Check in File table in dynamodb if file already proccesed (if processing status is 2)
// If yes: delete message from SQS_3
// If no:
//  i> Get all segments status array (use height to only check valid arrays) from file item
//  ii> Check if all segment is marked processed (2)
//  iii> If no: delete message from SQS_3
//  iv> If yes:
//    a> Get presigned url for each segment from unstitched bucket
//    b> Generate the manifest text that will provided to ffmpeg for stitching which contains url for each segment
//    c> Run ffmpeg to stitch the segments
//    d> Stream the stitched file to stitched bucket (dont wait for the whole file to be processed)
//    e> Delete the message from SQS_3
// Dont mark anything in db. As for the requested height the proccesing status array is already true and we cant decide if all requested height is processed or not. So dont update the file table

import type { S3Event } from "aws-lambda";
import { getSignedUrl } from "@aws-sdk/s3-request-presigner";
import { S3Client, GetObjectCommand } from "@aws-sdk/client-s3";
import { spawn } from "node:child_process";
import { PassThrough } from "node:stream";
import { Upload } from "@aws-sdk/lib-storage";
import {
  SQSClient,
  ChangeMessageVisibilityCommand,
  DeleteMessageCommand,
  ReceiveMessageCommand,
} from "@aws-sdk/client-sqs";
import { DynamoDBClient } from "@aws-sdk/client-dynamodb";
import {
  DynamoDBDocumentClient,
  GetCommand,
  type GetCommandOutput,
} from "@aws-sdk/lib-dynamodb";

const sqsClient = new SQSClient({
  useQueueUrlAsEndpoint: false,
});
const s3client = new S3Client({});
const client = new DynamoDBClient({});
const docClient = DynamoDBDocumentClient.from(client);

const SQS3_CHECKER_QUEUE_URL = process.env.SQS3_CHECKER_QUEUE_URL;
const S3_PROCESSED_BUCKET_NAME = process.env.S3_PROCESSED_BUCKET_NAME;
const S3_UNSTITCHED_BUCKET_NAME = process.env.S3_UNSTITCHED_BUCKET_NAME;
const DB_FILES_TABLE_NAME = process.env.DB_FILES_TABLE_NAME;

let heartbeatIntervalId: NodeJS.Timeout;
let watchDogId: NodeJS.Timeout;
let exitCode = 0;

// 1 - message_generated
// 2 - completely_processed
interface IFileTableItemCommon {
  fileId: string;
  fileName: string;
  albumId: string;
  contentType: string;
  thumbnailKey?: string;
  ownerUserId: string;
  ownerUserName?: string;
  rawFileKey: string;
  rawFileSize: number;
  rawFileHeight: number;
  rawFileWidth: number;
  processingStatus: 1 | 2;
}

// 0 - initialized
// 1 - message_generated
// 2 - ffmpeg_processed
// 3 - __

interface IFileTableItemVideo extends IFileTableItemCommon {
  segmentDuration: number;
  totalSegments: number;
  totalResolutions: number;
  vid1080pKey?: string;
  vid1080pSize?: number;
  total1080pSegmentsStatus?: (0 | 1 | 2)[];
  vid720pKey?: string;
  vid720pSize?: number;
  total720pSegmentsStatus?: (0 | 1 | 2)[];
  vid480pKey?: string;
  vid480pSize?: number;
  total480pSegmentsStatus?: (0 | 1 | 2)[];
}

type requestedHeightType = "1080" | "720" | "480";

async function main() {
  if (
    !SQS3_CHECKER_QUEUE_URL ||
    !S3_PROCESSED_BUCKET_NAME ||
    !S3_UNSTITCHED_BUCKET_NAME ||
    !DB_FILES_TABLE_NAME
  ) {
    throw new Error("Missing required environment variables.");
  }

  const controller = new AbortController();
  const { signal } = controller;

  console.log("Stitcher worker started.");
  console.log(`Polling Queue: ${SQS3_CHECKER_QUEUE_URL}`);
  let shuttingDown = false;

  process.on("SIGTERM", () => {
    console.log("SIGTERM received. Shutting down gracefully.");
    shuttingDown = true;
  });

  while (!shuttingDown) {
    try {
      const receiveParams = {
        QueueUrl: SQS3_CHECKER_QUEUE_URL,
        MaxNumberOfMessages: 1,
        WaitTimeSeconds: 20,
      };

      const receiveCommand = new ReceiveMessageCommand(receiveParams);
      const { Messages } = await sqsClient.send(receiveCommand);

      if (!Messages || Messages.length === 0) {
        console.log("No messages received.");
        cleanupMessage(heartbeatIntervalId, watchDogId);
        continue;
      }

      const message = Messages[0];
      if (
        !message ||
        !message.Body ||
        message.Body.length === 0 ||
        !message.ReceiptHandle
      ) {
        console.log("Message body is empty or receipt handle is missing.");
        cleanupMessage(heartbeatIntervalId, watchDogId);
        continue;
      }

      const SQS_MESSAGE_RECEIPT_HANDLE = message.ReceiptHandle;
      heartbeatIntervalId = sendHeartBeatOnInterval(
        SQS_MESSAGE_RECEIPT_HANDLE,
        SQS3_CHECKER_QUEUE_URL,
      );
      watchDogId = runWatchDog(controller);

      const messageBody = JSON.parse(message.Body);
      console.log("Received message:", messageBody);

      if (messageBody?.Event === "s3:TestEvent") {
        console.log("S3 TestEvent received. Skipping processing.");
        deleteMessageFromQueue(
          SQS3_CHECKER_QUEUE_URL,
          SQS_MESSAGE_RECEIPT_HANDLE,
        );
        cleanupMessage(heartbeatIntervalId, watchDogId);
        continue;
      }

      if (
        !messageBody?.Records ||
        !Array.isArray(messageBody.Records) ||
        messageBody.Records.length === 0
      ) {
        console.warn(
          "Unknown or malformed SQS message, skipping:",
          messageBody,
        );
        deleteMessageFromQueue(
          SQS3_CHECKER_QUEUE_URL,
          SQS_MESSAGE_RECEIPT_HANDLE,
        );
        cleanupMessage(heartbeatIntervalId, watchDogId);
        continue;
      }

      const s3Records = (messageBody as S3Event).Records[0];

      if (!messageBody || !s3Records) {
        console.log("Message body is incomplete.");
        cleanupMessage(heartbeatIntervalId, watchDogId);
        continue;
      }

      const allowedEvents = new Set([
        "ObjectCreated:Put",
        "ObjectCreated:Post",
        "ObjectCreated:CompleteMultipartUpload",
      ]);

      if (!allowedEvents.has(s3Records.eventName)) {
        console.log(`Ignoring event: ${s3Records.eventName}`);
        cleanupMessage(heartbeatIntervalId, watchDogId);
        return;
      }

      const objectKey = s3Records.s3.object.key;
      const parts = objectKey.split("/").filter(Boolean);
      const albumId = parts[0];
      const fileId = parts[1];
      const requestedHeight = parts[2];

      if (
        !objectKey ||
        !parts ||
        parts.length < 4 ||
        !albumId ||
        !fileId ||
        !requestedHeight
      ) {
        console.warn("Invalid S3 object key format:", objectKey);
        cleanupMessage(heartbeatIntervalId, watchDogId);
        return;
      }

      const folderName = `${albumId}/${fileId}/${requestedHeight}`;

      const fileItem: GetCommandOutput = await docClient.send(
        new GetCommand({
          TableName: DB_FILES_TABLE_NAME,
          Key: {
            fileId,
          },
        }),
      );

      if (!fileItem.Item) {
        console.log("File item not found in the database.");
        cleanupMessage(heartbeatIntervalId, watchDogId);
        continue;
      }

      const fileItemVideo: IFileTableItemVideo =
        fileItem.Item as IFileTableItemVideo;

      if (fileItemVideo.processingStatus === 2) {
        console.log("File is already processed.");
        deleteMessageFromQueue(
          SQS3_CHECKER_QUEUE_URL,
          SQS_MESSAGE_RECEIPT_HANDLE,
        );
        cleanupMessage(heartbeatIntervalId, watchDogId);
        continue;
      }

      const totalSegments = fileItemVideo.totalSegments;

      const segmentStatusArray =
        fileItemVideo[
          `total${requestedHeight as requestedHeightType}pSegmentsStatus`
        ];

      if (!segmentStatusArray || segmentStatusArray.length === 0) {
        throw new Error("Segment status array not found in dynamoDB");
      }
      console.log("Segment status array:", segmentStatusArray);
      if (!segmentStatusArray.every((status) => status === 2)) {
        console.log("File is not processed completely.");
        cleanupMessage(heartbeatIntervalId, watchDogId);
        continue;
      }

      const signedUrls: string[] = [];

      await Promise.all(
        Array.from({ length: totalSegments }, async (_, i) => {
          const signedUrl = await generatePresignedUrl(
            S3_UNSTITCHED_BUCKET_NAME,
            `${folderName}/${i === 0 ? "init.mp4" : `segment_${i}.m4s`}`,
          );
          signedUrls.push(signedUrl);
        }),
      );

      const uploadStream = new PassThrough();

      const ffmpegPromise = new Promise((resolve, reject) => {
        const ffmpegArgs = [
          "-hide_banner",
          "-loglevel",
          "error",
          "-protocol_whitelist",
          "file,pipe,http,https,tcp,tls,crypto",
          "-f",
          "concat",
          "-safe",
          "0",
          "-i",
          "pipe:0",
          "-map",
          "0:v:0?",
          "-map",
          "0:a:0?",
          "-c",
          "copy",
          "-movflags",
          "frag_keyframe+empty_moov+default_base_moof",
          "-f",
          "mp4",
          "pipe:1",
        ];

        const ffmpeg = spawn("ffmpeg", ffmpegArgs, { signal: signal });
        ffmpeg.stdout.pipe(uploadStream);
        const manifest = buildConcatManifest(signedUrls);

        ffmpeg.stdin.write(manifest);
        ffmpeg.stdin.end();

        ffmpeg.stderr.on("data", (data) =>
          console.error(`FFmpeg Error: ${data}`),
        );

        ffmpeg.on("close", (code) => {
          if (code === 0) resolve(true);
          else {
            uploadStream.destroy();
            reject(new Error(`FFmpeg stitcher exited with code ${code}`));
          }
        });

        ffmpeg.on("error", (err) => {
          uploadStream.destroy();
          reject(err);
        });
      });

      const upload = new Upload({
        client: s3client,
        params: {
          Bucket: S3_PROCESSED_BUCKET_NAME,
          Key: `${albumId}/${fileId}/${requestedHeight}.mp4`,
          Body: uploadStream,
          ContentType: "video/mp4",
        },
        abortController: controller,
        leavePartsOnError: false,
      });

      await Promise.all([upload.done(), ffmpegPromise]);
      console.log(
        `Stitched file ${fileId} to S3 at ${albumId}/${fileId}/${requestedHeight}.mp4`,
      );

      stopHeartBeat(heartbeatIntervalId);

      deleteMessageFromQueue(
        SQS3_CHECKER_QUEUE_URL,
        SQS_MESSAGE_RECEIPT_HANDLE,
      );
      console.log("FFmpeg stitcher completed successfully.");
    } catch (error) {
      console.error("Error in stitching file:", error);
      cleanupMessage(heartbeatIntervalId, watchDogId);
    }
  }
}

main()
  .catch((error) => {
    console.error("Fatal error in Stitcher worker:", error);
    exitCode = 1;
  })
  .finally(() => {
    stopHeartBeat(heartbeatIntervalId);
    stopWatchDog(watchDogId);
    console.log("Stitcher worker exiting with exit code:", exitCode);
    process.exit(exitCode);
  });

async function generatePresignedUrl(
  bucket: string,
  objectKey: string,
  expiresIn: number = 3600, // Defualt 1hr
): Promise<string> {
  const command = new GetObjectCommand({
    Bucket: bucket,
    Key: objectKey,
  });
  const url = await getSignedUrl(s3client, command, { expiresIn: expiresIn });
  return url;
}

function buildConcatManifest(segmentUrls: string[]) {
  return segmentUrls.map((u) => `file '${u}'`).join("\n");
}

function sendHeartBeatOnInterval(
  receiptHandle: string,
  queueUrl: string,
  intervalMs: number = 90000, // 90 sec half of visibility timeout
  visibilityTimeoutSec: number = 180,
) {
  // Default every 90 seconds, extend by 3 minutes
  let sendingHeartbeat = false;
  const intervalId = setInterval(async () => {
    if (sendingHeartbeat) return;
    sendingHeartbeat = true;
    try {
      // Extend visibility timeout by another 3 minutes
      const changeVisibilityCommand = new ChangeMessageVisibilityCommand({
        QueueUrl: queueUrl,
        ReceiptHandle: receiptHandle,
        VisibilityTimeout: visibilityTimeoutSec,
      });
      await sqsClient.send(changeVisibilityCommand);
      console.log("Extended visibility timeout for message.");
    } catch (error) {
      console.error("Error extending visibility timeout:", error);
    } finally {
      sendingHeartbeat = false;
    }
  }, intervalMs);

  return intervalId;
}

function stopHeartBeat(intervalId: NodeJS.Timeout) {
  if (intervalId) clearInterval(intervalId);
}

function runWatchDog(
  controller: AbortController,
  timeoutMs: number = 15 * 60 * 1000,
) {
  // Default 15 minutes
  const watchDogId = setTimeout(() => {
    console.error("Watchdog timeout reached. Aborting work.");
    controller.abort(); // If uploaded does not stop message delete from queue
  }, timeoutMs);

  return watchDogId;
}

function stopWatchDog(watchDogId: NodeJS.Timeout) {
  if (watchDogId) clearTimeout(watchDogId);
}

function deleteMessageFromQueue(queueUrl: string, receiptHandle: string) {
  const deleteCommand = new DeleteMessageCommand({
    QueueUrl: queueUrl,
    ReceiptHandle: receiptHandle,
  });
  sqsClient.send(deleteCommand);
}

function cleanupMessage(
  heartbeatId?: NodeJS.Timeout,
  watchDogId?: NodeJS.Timeout,
) {
  if (heartbeatId) clearInterval(heartbeatId);
  if (watchDogId) clearTimeout(watchDogId);
}
