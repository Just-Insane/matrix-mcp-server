import { z } from "zod";
import { createConfiguredMatrixClient } from "../utils/server-helpers.js";
import { readRoomEvent, readRoomHistory } from "../matrix/room-lookup.js";
import { resolveDeviceId } from "../matrix/device-id.js";
import { ToolRegistrationFunction } from "../types/tool-types.js";
import { createHash, randomUUID } from "node:crypto";
import { closeSync, fsyncSync, mkdirSync, openSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import path from "node:path";

// A separate process and its own credentials are required for each identity.
// Request headers never select a Matrix identity, token, homeserver, or room.
function configuredRoom(): string {
  const room = process.env.MATRIX_COORDINATION_ROOM_ID;
  if (!room || !room.startsWith("!") || /\s/.test(room)) throw new Error("COORDINATION_ROOM_REQUIRED");
  return room;
}

type ThreadRelation = "m.thread" | "io.element.thread";

function configuredThreadRelation(value = process.env.MATRIX_COORDINATION_THREAD_RELATION): ThreadRelation {
  if (value === undefined || value === "m.thread") return "m.thread";
  if (value === "io.element.thread") return value;
  throw new Error("COORDINATION_THREAD_RELATION_INVALID");
}

async function clientForCoordination() {
  const homeserver = process.env.MATRIX_HOMESERVER_URL ?? "";
  const user = process.env.MATRIX_USER_ID ?? "";
  const token = process.env.MATRIX_ACCESS_TOKEN ?? "";
  const device = process.env.MATRIX_DEVICE_ID ?? "";
  if (!user || !token || !device || homeserver.replace(/\/+$/, "") !== "https://matrix.cloudhub.social" ||
      process.env.ENABLE_OAUTH === "true" || process.env.ENABLE_TOKEN_EXCHANGE === "true") {
    throw new Error("COORDINATION_CONFIG_INVALID");
  }
  await resolveDeviceId({ homeserverUrl: homeserver, userId: user, accessToken: token,
    expectedDeviceId: device, fetchFn: fetch });
  return createConfiguredMatrixClient(homeserver, user, token);
}

function hash(value: string) { return createHash("sha256").update(value).digest("hex"); }

/** Persist a reservation before sending. An interrupted send is deliberately held
 * until its outcome has been reconciled; replay never creates a second event. */
export async function sendCoordinationMessage(client: any, roomId: string, root: string, message: string,
  operationId: string, userId: string, dataDir: string, relation: ThreadRelation = "m.thread") {
  if (!operationId || operationId.length > 128 || !userId || !path.isAbsolute(dataDir)) throw new Error("INVALID_OPERATION");
  const rootEvent = await readRoomEvent(client, roomId, root);
  if (rootEvent.status !== "available" || rootEvent.threadRootEventId) throw new Error("INVALID_THREAD_ROOT");
  const content = {
    msgtype: "m.text", body: message,
    "m.relates_to": { rel_type: relation, event_id: root,
      "m.in_reply_to": { event_id: root }, is_falling_back: true },
  };
  return sendOnce(client, roomId, "m.room.message", content, operationId, userId, dataDir,
    hash(JSON.stringify([roomId, root, message])));
}

export async function acknowledgeCoordinationMessage(client: any, roomId: string, eventId: string,
  userId: string, dataDir: string) {
  if (!userId || !path.isAbsolute(dataDir)) throw new Error("INVALID_OPERATION");
  const target = await readRoomEvent(client, roomId, eventId);
  if (target.status !== "available" || target.sender === userId) throw new Error("INVALID_REACTION_TARGET");
  const annotation = { rel_type: "m.annotation", event_id: eventId, key: "👍" };
  const digest = hash(JSON.stringify([roomId, "m.reaction", annotation]));
  const result = await sendOnce(client, roomId, "m.reaction", { "m.relates_to": annotation },
    digest, userId, dataDir, digest, "coord_ack_");
  try {
    const event = await client.fetchRoomEvent(roomId, result.event_id);
    const relation = event.content?.["m.relates_to"];
    if ((event.room_id && event.room_id !== roomId) || event.event_id !== result.event_id ||
        event.type !== "m.reaction" || event.sender !== userId ||
        relation?.rel_type !== annotation.rel_type || relation?.event_id !== annotation.event_id ||
        relation?.key !== annotation.key) throw new Error("REACTION_MISMATCH");
  } catch { throw new Error("SEND_OUTCOME_UNCERTAIN"); }
  return { ...result, verified: true };
}

async function sendOnce(client: any, roomId: string, eventType: string, content: object,
  operationId: string, userId: string, dataDir: string, digest: string, prefix = "coord_") {
  const txnId = `${prefix}${hash(JSON.stringify([userId, operationId]))}`;
  const dir = path.join(dataDir, "coordination-operations");
  mkdirSync(dir, { recursive: true, mode: 0o700 });
  // Persist creation of the journal directory before relying on its entries.
  const parentFd = openSync(dataDir, "r");
  try { fsyncSync(parentFd); } finally { closeSync(parentFd); }
  const file = path.join(dir, `${txnId}.json`);
  let fd: number;
  try { fd = openSync(file, "wx", 0o600); }
  catch (error: any) {
    if (error.code !== "EEXIST") throw error;
    let prior: { digest?: string; eventId?: string };
    try { prior = JSON.parse(readFileSync(file, "utf8")); } catch { throw new Error("SEND_OUTCOME_UNCERTAIN"); }
    if (prior.digest !== digest) throw new Error("OPERATION_ID_CONFLICT");
    if (typeof prior.eventId === "string" && prior.eventId) return { event_id: prior.eventId, duplicate: true };
    throw new Error("SEND_OUTCOME_UNCERTAIN");
  }
  try { writeFileSync(fd, JSON.stringify({ digest })); fsyncSync(fd); } finally { closeSync(fd); }
  // Persist the directory entry before any network write.
  const dirFd = openSync(dir, "r");
  try { fsyncSync(dirFd); } finally { closeSync(dirFd); }
  let result: any;
  try {
    result = await client.sendEvent(roomId, eventType, content, txnId);
  } catch { throw new Error("SEND_OUTCOME_UNCERTAIN"); }
  if (!result || typeof result.event_id !== "string" || !result.event_id) throw new Error("SEND_OUTCOME_UNCERTAIN");
  try {
    const temp = `${file}.${randomUUID()}.tmp`;
    const out = openSync(temp, "wx", 0o600);
    try { writeFileSync(out, JSON.stringify({ digest, eventId: result.event_id })); fsyncSync(out); } finally { closeSync(out); }
    renameSync(temp, file);
    const doneDir = openSync(dir, "r");
    try { fsyncSync(doneDir); } finally { closeSync(doneDir); }
  } catch { throw new Error("SEND_OUTCOME_UNCERTAIN"); }
  return result;
}

export const registerCoordinationTools: ToolRegistrationFunction = (server) => {
  const roomId = configuredRoom();
  const threadRelation = configuredThreadRelation();
  const run = async (fn: (client: Awaited<ReturnType<typeof clientForCoordination>>) => Promise<unknown>) => {
    try {
      const client = await clientForCoordination();
      return { content: [{ type: "text" as const, text: JSON.stringify(await fn(client)) }] };
    } catch (error: any) {
      const code = ["SEND_OUTCOME_UNCERTAIN", "OPERATION_ID_CONFLICT"].includes(error?.message) ? error.message : "COORDINATION_FAILED";
      return { isError: true, content: [{ type: "text" as const, text: code === "SEND_OUTCOME_UNCERTAIN"
        ? "SEND_OUTCOME_UNCERTAIN: Reconcile this operation in the room before any further send. Do not retry with a new ID."
        : code === "OPERATION_ID_CONFLICT" ? "OPERATION_ID_CONFLICT: This operation ID is already bound to a different message."
        : "Coordination request failed. Check the configured identity, room membership, device and thread root." }] };
    }
  };
  server.registerTool("coordination-read", {
    title: "Read Agent Coordination",
    description: "Read a bounded page from the Agent Coordination room using this route's own Matrix identity.",
    inputSchema: { limit: z.number().int().min(1).max(100).default(20), from: z.string().min(1).optional() },
    annotations: { readOnlyHint: true, idempotentHint: true, openWorldHint: false },
  }, (args: { limit: number; from?: string }) => run(client => readRoomHistory(client, {
    roomId, limit: args.limit, from: args.from,
  })));
  server.registerTool("coordination-send-thread", {
    title: "Send Agent Coordination Thread Reply",
    description: "Send one text message in an existing Agent Coordination thread as this route's configured Matrix identity. " +
      "Reuse the same operationId for the exact same message. An uncertain operation is held: inspect room history " +
      "for the sender, thread and content, and investigate its outcome before any further send; do not use a new ID to retry.",
    inputSchema: { threadRootEventId: z.string().min(1), message: z.string().min(1).max(10000),
      operationId: z.string().min(1).max(128).describe("Unique stable ID for this exact message; reuse only for retries") },
    annotations: { readOnlyHint: false, idempotentHint: false, openWorldHint: true },
  }, (args: { threadRootEventId: string; message: string; operationId: string }) => run(client =>
    sendCoordinationMessage(client, roomId, args.threadRootEventId, args.message, args.operationId,
      process.env.MATRIX_USER_ID ?? "", process.env.MATRIX_DATA_DIR ?? "", threadRelation)));
  if (process.env.MATRIX_COORDINATION_ACKNOWLEDGE === "true") {
    server.registerTool("coordination-acknowledge", {
      title: "Acknowledge an Agent Coordination Message",
      description: "React 👍 once to an exact message in the fixed room as the configured assistant identity.",
      inputSchema: { eventId: z.string().startsWith("$").max(512) },
      annotations: { readOnlyHint: false, idempotentHint: true, openWorldHint: true },
    }, (args: { eventId: string }) => run(client => acknowledgeCoordinationMessage(
      client, roomId, args.eventId, process.env.MATRIX_USER_ID ?? "", process.env.MATRIX_DATA_DIR ?? "")));
  }

};
