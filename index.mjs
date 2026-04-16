import {
  DynamoDBClient,
  QueryCommand,
  UpdateItemCommand,
} from "@aws-sdk/client-dynamodb";

const dynamoDb = new DynamoDBClient({});

const TABLE_NAME = process.env.TABLE_NAME;
const BUILD_ID_INDEX = process.env.BUILD_ID_INDEX || "buildId-index";

const TERMINAL = new Set(["SUCCEEDED", "FAILED"]);
const SUCCESS = new Set(["SUCCEEDED"]);
const FAILURE = new Set(["FAILED", "FAULT", "STOPPED", "TIMED_OUT"]);

export const handler = async (event) => {
  const detail = event?.detail ?? {};
  const rawBuildId = detail["build-id"];
  const buildId =
    typeof rawBuildId === "string" && rawBuildId.includes(":build/")
      ? rawBuildId.split(":build/")[1]
      : rawBuildId;
  const buildStatus = detail["build-status"];

  if (!buildId || !buildStatus) {
    console.log("Ignoring event with missing build-id or build-status", {
      detail,
    });
    return { ignored: true };
  }

  if (!SUCCESS.has(buildStatus) && !FAILURE.has(buildStatus)) {
    console.log("Ignoring event with non-terminal status", {
      buildId,
      buildStatus,
    });
    return { ignored: true };
  }

  const nextStatus = SUCCESS.has(buildStatus) ? "PARSED" : "FAILED";
  const now = Date.now().toString();

  const queryRes = await dynamoDb.send(
    new QueryCommand({
      TableName: TABLE_NAME,
      IndexName: BUILD_ID_INDEX,
      KeyConditionExpression: "buildId = :b",
      ExpressionAttributeValues: {
        ":b": { S: buildId },
      },
      Limit: 1,
    }),
  );

  const item = queryRes.Items?.[0];
  if (!item) {
    console.log("No upload job found for buildId", { buildId });
    return { updated: false, reason: "not_found" };
  }

  const uploadId = item.uploadId?.S;
  const currentStatus = item.status?.S;

  if (currentStatus && TERMINAL.has(currentStatus)) {
    console.log("Upload already terminal", { uploadId, currentStatus });
    return { updated: false, reason: "already_terminal" };
  }

  const isFailed = nextStatus === "FAILED";

  const updateExpr = isFailed
    ? "SET #s = :s, #u = :u, #e = :e"
    : "SET #s = :s, #u = :u REMOVE #e";

  try {
    await dynamoDb.send(
      new UpdateItemCommand({
        TableName: TABLE_NAME,
        Key: {
          uploadId: { S: uploadId },
        },
        UpdateExpression: updateExpr,
        ExpressionAttributeNames: {
          "#s": "status",
          "#u": "updatedAt",
          "#e": "lastError",
        },
        ExpressionAttributeValues: {
          ":s": { S: nextStatus },
          ":u": { N: now },
          ":building": { S: "BUILDING" },
          ":uploaded": { S: "UPLOADED" },
          ...(isFailed
            ? { ":e": { S: `CodeBuild status: ${buildStatus}` } }
            : {}),
        },
        ConditionExpression:
          "attribute_exists(uploadId) AND (#s = :building OR #s = :uploaded)",
      }),
    );
  } catch (err) {
    if (err?.name === "ConditionalCheckFailedException") {
      console.log("Skipping status update due to state transition race", {
        uploadId,
        currentStatus,
        attemptedStatus: nextStatus,
      });
      return { updated: false, reason: "state_race", uploadId, currentStatus };
    }
    throw err;
  }

  console.log("Upload status updated", {
    uploadId,
    buildId,
    buildStatus,
    nextStatus,
  });
  return { updated: true, uploadId, nextStatus };
};
