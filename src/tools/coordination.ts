import { z } from "zod";
import { createConfiguredMatrixClient } from "../utils/server-helpers.js";
import { readRoomEvent, readRoomHistory } from "../matrix/room-lookup.js";
import { resolveDeviceId } from "../matrix/device-id.js";
import { ToolRegistrationFunction } from "../types/tool-types.js";
import { createHash, randomUUID } from "node:crypto";
import { closeSync, fsyncSync, mkdirSync, openSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { EventType, MsgType, RelationType, type ISendEventResponse, type MatrixClient } from "matrix-js-sdk";
import type { RoomMessageEventContent } from "matrix-js-sdk/lib/@types/events.js";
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
  return writeOnce(operationId, userId, dataDir, digest, prefix,
    async () => txnId => client.sendEvent(roomId, eventType, content, txnId));
}

async function writeOnce(operationId: string, userId: string, dataDir: string, digest: string,
  prefix: string, prepare: () => Promise<(txnId: string) => Promise<ISendEventResponse>>) {
  if (!operationId || operationId.length > 128 || !userId || !path.isAbsolute(dataDir)) throw new Error("INVALID_OPERATION");
  const txnId = `${prefix}${hash(JSON.stringify([userId, operationId]))}`;
  const dir = path.join(dataDir, "coordination-operations");
  const file = path.join(dir, `${txnId}.json`);
  const existing = () => {
    let prior: { digest?: string; eventId?: string };
    try { prior = JSON.parse(readFileSync(file, "utf8")); }
    catch (error: any) {
      if (error.code === "ENOENT") return undefined;
      throw new Error("SEND_OUTCOME_UNCERTAIN");
    }
    if (!prior || typeof prior.digest !== "string") throw new Error("SEND_OUTCOME_UNCERTAIN");
    if (prior.digest !== digest) throw new Error("OPERATION_ID_CONFLICT");
    if (typeof prior.eventId === "string" && prior.eventId) return { event_id: prior.eventId, duplicate: true };
    throw new Error("SEND_OUTCOME_UNCERTAIN");
  };
  const previous = existing();
  if (previous) return previous;
  const send = await prepare();
  mkdirSync(dir, { recursive: true, mode: 0o700 });
  // Persist creation of the journal directory before relying on its entries.
  const parentFd = openSync(dataDir, "r");
  try { fsyncSync(parentFd); } finally { closeSync(parentFd); }
  let fd: number;
  try { fd = openSync(file, "wx", 0o600); }
  catch (error: any) {
    if (error.code !== "EEXIST") throw error;
    const prior = existing();
    if (prior) return prior;
    throw new Error("SEND_OUTCOME_UNCERTAIN");
  }
  try { writeFileSync(fd, JSON.stringify({ digest })); fsyncSync(fd); } finally { closeSync(fd); }
  // Persist the directory entry before any network write.
  const dirFd = openSync(dir, "r");
  try { fsyncSync(dirFd); } finally { closeSync(dirFd); }
  let result: ISendEventResponse;
  try {
    result = await send(txnId);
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

type ScopedClient = Parameters<typeof readRoomEvent>[0] &
  Pick<MatrixClient, "sendEvent" | "redactEvent" | "getUserId" | "getCrypto">;
type ScopedBinding = { roomId: string; userId: string; dataDir: string; threadRelation: ThreadRelation };

export function createScopedMessageOperations(client: ScopedClient, binding: ScopedBinding) {
  const { roomId, userId, dataDir, threadRelation } = binding;
  if (!userId.startsWith("@") || client.getUserId() !== userId || !roomId.startsWith("!") || !path.isAbsolute(dataDir)) {
    throw new Error("COORDINATION_CONFIG_INVALID");
  }
  const read = async (eventId: string) => {
    const event = await readRoomEvent(client, roomId, eventId, userId);
    const redactedMessage = event.status === "redacted" &&
      (event.type === EventType.RoomMessage || event.type === EventType.RoomMessageEncrypted);
    if (event.sender !== userId || (event.status !== "available" && !redactedMessage)) {
      throw new Error("MESSAGE_UNAVAILABLE");
    }
    return event;
  };
  const writable = async (eventId: string) => {
    const event = await read(eventId);
    if (event.status !== "available" || event.replacesEventId) throw new Error("MESSAGE_UNAVAILABLE");
    return event;
  };
  const requireLiveRoom = () => {
    // The SDK can send without encryption when the room is absent from its live store.
    const room = client.getRoom(roomId);
    if (room?.getMyMembership() !== "join" || !room.hasEncryptionStateEvent()) {
      throw new Error("ROOM_ENCRYPTION_UNAVAILABLE");
    }
  };
  const prepareEncryptedSend = async (content: RoomMessageEventContent) => {
    if (!(await client.getCrypto()?.isEncryptionEnabledInRoom(roomId))) {
      throw new Error("ROOM_ENCRYPTION_UNAVAILABLE");
    }
    requireLiveRoom();
    return (txnId: string) => {
      requireLiveRoom();
      return client.sendEvent(roomId, EventType.RoomMessage, content, txnId);
    };
  };
  const write = (operationId: string, payload: unknown[], prepare: Parameters<typeof writeOnce>[5]) =>
    writeOnce(operationId, userId, dataDir, hash(JSON.stringify([roomId, ...payload])), "coord_crud_", prepare);

  return {
    read,
    create: (message: string, operationId: string, root?: string) =>
      write(operationId, ["create", root ?? null, message, threadRelation], async () => {
        const content = { msgtype: MsgType.Text as const, body: message };
        if (root) {
          const target = await readRoomEvent(client, roomId, root);
          if (target.status !== "available" || target.threadRootEventId || target.replacesEventId) {
            throw new Error("INVALID_THREAD_ROOT");
          }
          const relation = { rel_type: threadRelation, event_id: root,
            "m.in_reply_to": { event_id: root }, is_falling_back: true };
          // The SDK type omits the supported legacy Dendrite relation.
          const threaded = { ...content, "m.relates_to": relation } as RoomMessageEventContent;
          return prepareEncryptedSend(threaded);
        }
        return prepareEncryptedSend(content);
      }),
    edit: (eventId: string, message: string, operationId: string) =>
      write(operationId, ["edit", eventId, message], async () => {
        const event = await writable(eventId);
        if (event.messageType !== "m.text") throw new Error("MESSAGE_UNAVAILABLE");
        return prepareEncryptedSend({
          msgtype: MsgType.Text, body: `* ${message}`,
          // Matrix applies new content while retaining the original event's relationship.
          "m.new_content": { msgtype: MsgType.Text, body: message },
          "m.relates_to": { rel_type: RelationType.Replace, event_id: eventId },
        });
      }),
    redact: (eventId: string, operationId: string) =>
      write(operationId, ["redact", eventId], async () => {
        await writable(eventId);
        return txnId => client.redactEvent(roomId, eventId, txnId);
      }),
  };
}

export const registerCoordinationTools: ToolRegistrationFunction = (server) => {
  const roomId = configuredRoom();
  const threadRelation = configuredThreadRelation();
  const run = async (fn: (client: Awaited<ReturnType<typeof clientForCoordination>>) => Promise<unknown>) => {
    try {
      const client = await clientForCoordination();
      return { content: [{ type: "text" as const, text: JSON.stringify(await fn(client)) }] };
    } catch (error) {
      const responses = new Map([
        ["SEND_OUTCOME_UNCERTAIN", "SEND_OUTCOME_UNCERTAIN: Reconcile this operation in the room before any further send. Do not retry with a new ID."],
        ["OPERATION_ID_CONFLICT", "OPERATION_ID_CONFLICT: This operation ID is already bound to a different operation."],
        ["ROOM_ENCRYPTION_UNAVAILABLE", "ROOM_ENCRYPTION_UNAVAILABLE: The configured room and its encryption must be ready before sending."],
      ]);
      const message = error instanceof Error ? responses.get(error.message) : undefined;
      return { isError: true, content: [{ type: "text" as const, text: message ??
        "Coordination request failed. Check the configured identity, room membership, device and thread root." }] };
    }
  };
  if (process.env.MATRIX_COORDINATION_MESSAGE_CRUD === "true") {
    const binding = { roomId, threadRelation, userId: process.env.MATRIX_USER_ID ?? "",
      dataDir: process.env.MATRIX_DATA_DIR ?? "" };
    const scoped = (fn: (operations: ReturnType<typeof createScopedMessageOperations>) => Promise<unknown>) =>
      run(client => fn(createScopedMessageOperations(client, binding)));
    const eventId = z.string().startsWith("$").max(512);
    const operationId = z.string().min(1).max(128);
    const message = z.string().min(1).max(10000);
    const writeAnnotations = { readOnlyHint: false, idempotentHint: false, openWorldHint: true };
    server.registerTool("coordination-create-message", {
      description: "Post as this route's configured actor in its fixed room. Supply a stable operation ID and optionally a verified thread root.",
      inputSchema: z.object({ message, operationId, threadRootEventId: eventId.optional() }).strict(),
      annotations: { ...writeAnnotations, destructiveHint: false },
    }, (args: { message: string; operationId: string; threadRootEventId?: string }) =>
      scoped(ops => ops.create(args.message, args.operationId, args.threadRootEventId)));
    server.registerTool("coordination-read-message", {
      description: "Read one exact original or replacement event from this actor in this route's fixed room.",
      inputSchema: z.object({ eventId }).strict(),
      annotations: { readOnlyHint: true, idempotentHint: true, openWorldHint: false },
    }, (args: { eventId: string }) => scoped(ops => ops.read(args.eventId)));
    server.registerTool("coordination-edit-message", {
      description: "Replace an original plain-text message owned by this actor. Returns the distinct replacement event ID.",
      inputSchema: z.object({ eventId, message, operationId }).strict(),
      annotations: { ...writeAnnotations, destructiveHint: false },
    }, (args: { eventId: string; message: string; operationId: string }) =>
      scoped(ops => ops.edit(args.eventId, args.message, args.operationId)));
    server.registerTool("coordination-redact-message", {
      description: "Redact an original message owned by this actor in this route's fixed room.",
      inputSchema: z.object({ eventId, operationId }).strict(),
      annotations: { ...writeAnnotations, destructiveHint: true },
    }, (args: { eventId: string; operationId: string }) => scoped(ops => ops.redact(args.eventId, args.operationId)));
    return;
  }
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
