import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, readdirSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { registerCoordinationTools, sendCoordinationMessage, acknowledgeCoordinationMessage } from "../src/tools/coordination.js";

const roomId = "!coordination:example.org";
const user = "@assistant:example.org";
const dataDir = () => mkdtempSync(path.join(tmpdir(), "coordination-test-"));
function fakeClient(rootRoom = roomId, relation?: object) {
  const sends: any[] = [];
  return { sends, client: {
    getRoom: () => ({ getMyMembership: () => "join" }),
    fetchRoomEvent: async (_room: string, event: string) => ({ room_id: rootRoom, event_id: event }),
    getEventMapper: () => (raw: any) => ({ getId: () => raw.event_id, getSender: () => "@alice:example.org",
      getTs: () => 0, getType: () => "m.room.message", isRedacted: () => false,
      isDecryptionFailure: () => false, getOriginalContent: () => ({ msgtype: "m.text", body: "root", "m.relates_to": relation }) }),
    decryptEventIfNeeded: async () => {},
    sendEvent: async (...args: any[]) => { sends.push(args); return { event_id: "$sent" }; },
  }};
}
test("coordination exposes only fixed-room read and thread send", () => {
  const names: string[] = [];
  let sendFields: string[] | undefined;
  const previous = process.env.MATRIX_COORDINATION_ROOM_ID;
  process.env.MATRIX_COORDINATION_ROOM_ID = roomId;
  try {
    registerCoordinationTools({
      registerTool: (name: string, contract: { inputSchema: object }) => {
        names.push(name);
        if (name === "coordination-send-thread") sendFields = Object.keys(contract.inputSchema).sort();
      },
    } as any);
  }
  finally {
    if (previous === undefined) delete process.env.MATRIX_COORDINATION_ROOM_ID;
    else process.env.MATRIX_COORDINATION_ROOM_ID = previous;
  }
  assert.deepEqual(names, ["coordination-read", "coordination-send-thread"]);
  assert.deepEqual(sendFields, ["message", "operationId", "threadRootEventId"]);
});
test("only opted-in coordination deployments register the fixed reaction", () => {
  const names: string[] = [];
  const previousRoom = process.env.MATRIX_COORDINATION_ROOM_ID;
  const previousFlag = process.env.MATRIX_COORDINATION_ACKNOWLEDGE;
  process.env.MATRIX_COORDINATION_ROOM_ID = roomId;
  process.env.MATRIX_COORDINATION_ACKNOWLEDGE = "true";
  try { registerCoordinationTools({ registerTool: (name: string) => names.push(name) } as any); }
  finally {
    if (previousRoom === undefined) delete process.env.MATRIX_COORDINATION_ROOM_ID;
    else process.env.MATRIX_COORDINATION_ROOM_ID = previousRoom;
    if (previousFlag === undefined) delete process.env.MATRIX_COORDINATION_ACKNOWLEDGE;
    else process.env.MATRIX_COORDINATION_ACKNOWLEDGE = previousFlag;
  }
  assert.deepEqual(names, ["coordination-read", "coordination-send-thread", "coordination-acknowledge"]);
});
test("coordination requires a room fixed in server configuration", () => {
  const previous = process.env.MATRIX_COORDINATION_ROOM_ID;
  delete process.env.MATRIX_COORDINATION_ROOM_ID;
  try { assert.throws(() => registerCoordinationTools({ registerTool: () => {} } as any), /COORDINATION_ROOM_REQUIRED/); }
  finally { if (previous !== undefined) process.env.MATRIX_COORDINATION_ROOM_ID = previous; }
});
test("sends only inside the fixed room with an explicit thread root", async () => {
  const { client, sends } = fakeClient();
  await sendCoordinationMessage(client, roomId, "$root", "hello", "operation", user, dataDir());
  assert.equal(sends.length, 1);
  assert.equal(sends[0][0], roomId);
  assert.deepEqual(sends[0][2]["m.relates_to"], {
    rel_type: "m.thread", event_id: "$root",
    "m.in_reply_to": { event_id: "$root" }, is_falling_back: true,
  });
});
test("supports expressly configured Dendrite legacy thread format", async () => {
  const { client, sends } = fakeClient();
  await sendCoordinationMessage(client, roomId, "$root", "hello", "legacy", user, dataDir(), "io.element.thread");
  assert.equal(sends[0][2]["m.relates_to"].rel_type, "io.element.thread");
});

test("rejects a root from another room or an existing reply before sending", async () => {
  for (const fixture of [fakeClient("!other:example.org"), fakeClient(roomId, { rel_type: "m.thread", event_id: "$another" })]) {
    await assert.rejects(sendCoordinationMessage(fixture.client, roomId, "$root", "hello", "operation", user, dataDir()));
    assert.equal(fixture.sends.length, 0);
  }
});

test("confirmed duplicate returns the recorded event without calling the SDK again; payload conflicts fail", async () => {
  const { client, sends } = fakeClient();
  const dir = dataDir();
  const send = (message: string) => sendCoordinationMessage(client, roomId, "$root", message, "stable-op", user, dir);
  assert.equal((await send("hello")).event_id, "$sent");
  assert.deepEqual(await send("hello"), { event_id: "$sent", duplicate: true });
  await assert.rejects(send("changed"), /OPERATION_ID_CONFLICT/);
  assert.equal(sends.length, 1);
  assert.match(sends[0][3], /^coord_[0-9a-f]{64}$/);
  const journal = path.join(dir, "coordination-operations");
  const entries = readdirSync(journal);
  assert.equal(entries.length, 1);
  assert.ok(!readFileSync(path.join(journal, entries[0]), "utf8").includes("hello"));
});

test("uncertain delivery is held and never retried through the SDK", async () => {
  const { client, sends } = fakeClient();
  client.sendEvent = async (...args: any[]) => { sends.push(args); throw new Error("connection lost"); };
  const dir = dataDir();
  const send = () => sendCoordinationMessage(client, roomId, "$root", "hello", "uncertain-op", user, dir);
  await assert.rejects(send(), /SEND_OUTCOME_UNCERTAIN/);
  await assert.rejects(send(), /SEND_OUTCOME_UNCERTAIN/);
  assert.equal(sends.length, 1);
});

test("thumbs-up targets the exact native message and deduplicates per identity", async () => {
  const { client, sends } = fakeClient();
  const fetchOriginal = client.fetchRoomEvent;
  client.fetchRoomEvent = async (room, event) => event === "$sent" ? {
    room_id: room, event_id: event, type: "m.reaction", sender: user,
    content: { "m.relates_to": { rel_type: "m.annotation", event_id: "$message", key: "👍" } },
  } : fetchOriginal(room, event);
  const dir = dataDir();
  const ack = () => acknowledgeCoordinationMessage(client, roomId, "$message", user, dir);
  assert.deepEqual(await ack(), { event_id: "$sent", verified: true });
  assert.deepEqual(await ack(), { event_id: "$sent", duplicate: true, verified: true });
  assert.equal(sends.length, 1);
  assert.deepEqual(sends[0].slice(0, 3), [roomId, "m.reaction", {
    "m.relates_to": { rel_type: "m.annotation", event_id: "$message", key: "👍" },
  }]);
});

test("thumbs-up rejects out-of-room targets and cannot confirm a mismatched readback", async () => {
  const outside = fakeClient("!outside:example.org");
  await assert.rejects(acknowledgeCoordinationMessage(outside.client, roomId, "$message", user, dataDir()), /INVALID_EVENT_RESPONSE/);
  assert.equal(outside.sends.length, 0);
  const { client, sends } = fakeClient();
  const dir = dataDir();
  await assert.rejects(acknowledgeCoordinationMessage(client, roomId, "$message", user, dir), /SEND_OUTCOME_UNCERTAIN/);
  await assert.rejects(acknowledgeCoordinationMessage(client, roomId, "$message", user, dir), /SEND_OUTCOME_UNCERTAIN/);
  assert.equal(sends.length, 1);
});

test("coordination mode refuses default and retained session stores at startup", async () => {
  const { spawnSync } = await import("node:child_process");
  for (const env of [
    { MATRIX_COORDINATION_MODE: "true", MATRIX_DATA_DIR: "", MATRIX_RETAINED_READ: "" },
    { MATRIX_COORDINATION_MODE: "true", MATRIX_DATA_DIR: "/tmp/separate-store", MATRIX_RETAINED_READ: "true" },
  ]) {
    const result = spawnSync(process.execPath, ["--import", "tsx", "--input-type=module", "-e", "await import('./src/matrix/client.ts')"],
      { env: { ...process.env, ...env }, encoding: "utf8" });
    assert.notEqual(result.status, 0);
    assert.match(result.stderr, /explicit independent data directory and session/);
  }
});
