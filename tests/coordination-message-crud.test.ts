import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { test, type TestContext } from "node:test";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { InMemoryTransport } from "@modelcontextprotocol/sdk/inMemory.js";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { MatrixEvent, type IEvent } from "matrix-js-sdk";
import { createServer } from "../src/server.js";
import { createScopedMessageOperations, registerCoordinationTools } from "../src/tools/coordination.js";

const roomId = "!approved:example.org";
const otherRoomId = "!other:example.org";
const actorIds = ["@owner:example.org", "@sera:example.org", "@nyx:example.org"];

function fixture(t: TestContext, userId = actorIds[0]) {
  const dataDir = mkdtempSync(path.join(tmpdir(), "coordination-crud-"));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  const binding = { dataDir, userId, roomId, threadRelation: "m.thread" as const };
  const events = new Map<string, Partial<IEvent>>();
  const requests: { room: string; operation: string; eventId: string; txnId: string }[] = [];
  const save = (id: string, overrides: Partial<IEvent> = {}) => events.set(id, {
    event_id: id, room_id: roomId, sender: userId, type: "m.room.message",
    origin_server_ts: 0, content: { body: "original", msgtype: "m.text" }, ...overrides,
  });
  const client = {
    getUserId: () => userId,
    getCrypto: () => ({ isEncryptionEnabledInRoom: async (room: string) => room === roomId }),
    getRoom: (room: string) => room === roomId
      ? { getMyMembership: () => "join", hasEncryptionStateEvent: () => true }
      : null,
    getJoinedRooms: async () => ({ joined_rooms: [roomId] }),
    fetchRoomEvent: async (room: string, id: string) => {
      assert.equal(room, roomId);
      const event = events.get(id);
      if (!event) throw new Error("UNKNOWN_EVENT");
      return event;
    },
    getEventMapper: () => (raw: Partial<IEvent>) => new MatrixEvent(raw),
    decryptEventIfNeeded: async () => {},
    sendEvent: async (room: string, type: string, content: IEvent["content"], txnId: string) => {
      const event_id = `$written-${requests.length}`;
      requests.push({ room, operation: type, eventId: event_id, txnId });
      save(event_id, { content, type, room_id: room });
      return { event_id };
    },
    redactEvent: async (room: string, target: string, txnId: string) => {
      const event_id = `$redaction-${requests.length}`;
      requests.push({ room, operation: "redaction", eventId: target, txnId });
      const prior = events.get(target);
      assert.ok(prior);
      events.set(target, { ...prior, content: {}, unsigned: { redacted_because: { event_id } } });
      return { event_id };
    },
  };
  const ops = createScopedMessageOperations(client as never, binding);
  return { binding, client, events, ops, requests, save };
}

test("each dedicated actor has its own create, exact read, edit receipt and redaction", async t => {
  for (const actor of actorIds) {
    const { ops, requests, events, save } = fixture(t, actor);
    save("$parent", { sender: "@colleague:example.org" });
    const created = await ops.create("hello", "create", "$parent");
    const read = await ops.read(created.event_id);
    assert.equal(read.sender, actor);
    assert.equal(read.status, "available");
    assert.equal(read.threadRootEventId, "$parent");
    assert.equal(read.body, "hello");
    assert.deepEqual(await ops.create("hello", "create", "$parent"), { ...created, duplicate: true });

    const edited = await ops.edit(created.event_id, "updated", "edit");
    const replacement = await ops.read(edited.event_id);
    assert.equal(replacement.status, "available");
    assert.equal(replacement.replacesEventId, created.event_id);
    assert.deepEqual(events.get(edited.event_id)?.content?.["m.new_content"], { body: "updated", msgtype: "m.text" });
    assert.equal((await ops.read(created.event_id)).status, "available");

    const redaction = await ops.redact(created.event_id, "redact");
    assert.equal((await ops.read(created.event_id)).status, "redacted");
    assert.deepEqual(await ops.redact(created.event_id, "redact"), { ...redaction, duplicate: true });
    await assert.rejects(ops.redact(created.event_id, "again"), /MESSAGE_UNAVAILABLE/);
    await assert.rejects(ops.create("different", "create"), /OPERATION_ID_CONFLICT/);
    assert.deepEqual(requests.map(row => row.room), [roomId, roomId, roomId]);
    assert.equal(new Set(requests.map(row => row.txnId)).size, 3);
  }
});

test("actor, room, state, thread and event type boundaries prevent writes", async t => {
  const { binding, client, ops, requests, save } = fixture(t);
  assert.throws(() => createScopedMessageOperations(client as never, { ...binding, userId: actorIds[1] }),
    /COORDINATION_CONFIG_INVALID/);
  save("$other-actor", { sender: actorIds[1] });
  save("$other-room", { room_id: otherRoomId });
  save("$state", { state_key: "" });
  save("$reaction", { type: "m.reaction" });
  save("$encrypted-redaction", { type: "m.room.encrypted", content: {},
    unsigned: { redacted_because: { event_id: "$redaction" } } });
  save("$replacement", { content: { msgtype: "m.text", body: "x",
    "m.relates_to": { rel_type: "m.replace", event_id: "$any" } } });
  save("$thread", { content: { msgtype: "m.text", body: "x",
    "m.relates_to": { rel_type: "m.thread", event_id: "$any" } } });
  for (const id of ["$other-actor", "$other-room", "$state", "$reaction"]) {
    await assert.rejects(ops.read(id));
    await assert.rejects(ops.edit(id, "no", "edit"));
    await assert.rejects(ops.redact(id, "redact"));
  }
  await assert.rejects(ops.edit("$replacement", "no", "edit"));
  await assert.rejects(ops.redact("$replacement", "redact"));
  assert.equal((await ops.read("$encrypted-redaction")).status, "redacted");
  await assert.rejects(ops.redact("$encrypted-redaction", "redact"));
  for (const id of ["$other-room", "$replacement", "$thread", "$reaction"]) {
    await assert.rejects(ops.create("no", "create", id));
  }
  assert.deepEqual(requests, []);
  const posted = await ops.create("plain", "create");
  assert.equal((await ops.read(posted.event_id)).status, "available");
});

test("thread and inline-reply relationships survive an SDK-applied replacement", async t => {
  const { events, ops, save } = fixture(t);
  const inlineReply = { "m.in_reply_to": { event_id: "$parent" } };
  const relationships = [
    { ...inlineReply, rel_type: "m.thread", event_id: "$root", is_falling_back: true },
    { ...inlineReply, rel_type: "io.element.thread", event_id: "$root", is_falling_back: true },
    inlineReply,
  ];
  for (const [index, relation] of relationships.entries()) {
    const eventId = `$own-${index}`;
    save(eventId, { content: { msgtype: "m.text", body: "original", "m.relates_to": relation } });
    const edit = await ops.edit(eventId, "updated", `edit-${index}`);
    const original = new MatrixEvent(events.get(eventId));
    original.makeReplaced(new MatrixEvent(events.get(edit.event_id)));
    assert.equal(original.getContent().body, "updated");
    assert.deepEqual(original.getWireContent()["m.relates_to"], relation);
    assert.equal(original.replyEventId, "$parent");
    if (index === 0) assert.equal(original.threadRootId, "$root");
  }
});

test("create and edit never enter the SDK send path without a joined live room and crypto", async t => {
  const { binding, client, requests, save } = fixture(t);
  save("$own");
  for (const candidate of [
    { ...client, getRoom: () => null },
    { ...client, getRoom: () => ({ getMyMembership: () => "join", hasEncryptionStateEvent: () => false }) },
    { ...client, getCrypto: () => undefined },
    { ...client, getCrypto: () => ({ isEncryptionEnabledInRoom: async () => false }) },
  ]) {
    const ops = createScopedMessageOperations(candidate as never, binding);
    await assert.rejects(ops.create("blocked", "create"), /ROOM_ENCRYPTION_UNAVAILABLE/);
    await assert.rejects(ops.edit("$own", "blocked", "edit"), /ROOM_ENCRYPTION_UNAVAILABLE/);
  }
  assert.deepEqual(requests, []);
});

test("threaded create rechecks encryption readiness after retrieving the root", async t => {
  const { binding, client, requests, save } = fixture(t);
  save("$parent");
  const fetchRoomEvent = client.fetchRoomEvent;
  let roomLoaded = true;
  const ops = createScopedMessageOperations({
    ...client,
    getRoom: (room: string) => roomLoaded ? client.getRoom(room) : null,
    fetchRoomEvent: async (room: string, id: string) => {
      const event = await fetchRoomEvent(room, id);
      roomLoaded = false;
      return event;
    },
  } as never, binding);
  await assert.rejects(ops.create("blocked", "create", "$parent"), /ROOM_ENCRYPTION_UNAVAILABLE/);
  assert.deepEqual(requests, []);
});

test("room eviction just before send holds the reserved operation without sending", async t => {
  const { binding, client, requests } = fixture(t);
  let roomChecks = 0;
  const ops = createScopedMessageOperations({
    ...client,
    getRoom: (room: string) => ++roomChecks === 1 ? client.getRoom(room) : null,
  } as never, binding);
  await assert.rejects(ops.create("blocked", "create"), /SEND_OUTCOME_UNCERTAIN/);
  assert.equal(roomChecks, 2);
  await assert.rejects(ops.create("blocked", "create"), /SEND_OUTCOME_UNCERTAIN/);
  assert.equal(roomChecks, 2);
  assert.deepEqual(requests, []);
});

test("CRUD MCP registration is exclusive and rejects actor, room and admin inputs", async t => {
  const flag = "MATRIX_COORDINATION_MESSAGE_CRUD";
  const previousFlag = process.env[flag];
  const previousMode = process.env.MATRIX_COORDINATION_MODE;
  const previousRoom = process.env.MATRIX_COORDINATION_ROOM_ID;
  t.after(() => {
    if (previousFlag === undefined) delete process.env[flag]; else process.env[flag] = previousFlag;
    if (previousMode === undefined) delete process.env.MATRIX_COORDINATION_MODE;
    else process.env.MATRIX_COORDINATION_MODE = previousMode;
    if (previousRoom === undefined) delete process.env.MATRIX_COORDINATION_ROOM_ID;
    else process.env.MATRIX_COORDINATION_ROOM_ID = previousRoom;
  });
  process.env[flag] = "true";
  process.env.MATRIX_COORDINATION_MODE = "false";
  assert.throws(() => createServer(), /Message CRUD requires coordination mode/);
  process.env.MATRIX_COORDINATION_MODE = "true";
  process.env.MATRIX_COORDINATION_ROOM_ID = roomId;
  const server = new McpServer({ name: "fixture", version: "1.0.0" });
  registerCoordinationTools(server);
  const client = new Client({ name: "fixture", version: "1.0.0" });
  const [fromClient, fromServer] = InMemoryTransport.createLinkedPair();
  await server.connect(fromServer);
  await client.connect(fromClient);
  t.after(() => client.close());
  t.after(() => server.close());
  const listed = await client.listTools();
  assert.deepEqual(listed.tools.map(tool => tool.name).sort(), [
    "coordination-create-message", "coordination-edit-message", "coordination-read-message", "coordination-redact-message",
  ]);
  assert.ok(listed.tools.every(tool => tool.inputSchema.additionalProperties === false));
  assert.equal(listed.tools.find(tool => tool.name === "coordination-redact-message")?.annotations?.destructiveHint, true);
  const rejected = await client.callTool({
    name: "coordination-create-message", arguments: {
      message: "not sent", operationId: "test", roomId: otherRoomId, userId: actorIds[1], isAdmin: true,
    },
  });
  assert.equal(rejected.isError, true);
  assert.match(JSON.stringify(rejected.content), /unrecognized|Unrecognized/i);
});
