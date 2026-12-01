import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, writeFileSync, readFileSync, readdirSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { spawnSync } from "node:child_process";
import { coordinationSyncFilter } from "../src/matrix/coordination-sync.js";

test("coordination sync filter restricts room sections to its configured room", () => {
  const filter = coordinationSyncFilter("@alice:example.org", "!room:example.org");
  assert.deepEqual(filter.getDefinition(), { room: { rooms: ["!room:example.org"] } });
  assert.throws(() => coordinationSyncFilter("@alice:example.org", undefined), /COORDINATION_ROOM_REQUIRED/);
});

test("coordination rejects mismatched credentials and bootstrap inputs before touching a store", t => {
  const dir = mkdtempSync(path.join(tmpdir(), "matrix-coordination-session-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  writeFileSync(path.join(dir, "data-version"), "2");
  writeFileSync(path.join(dir, "login-state.json"), JSON.stringify({ userId: "@alice:example.org", deviceId: "DEVICE", accessToken: "synthetic-token" }), { mode: 0o600 });
  writeFileSync(path.join(dir, "alice_example_org__matrix-sdk-crypto.sqlite"), "synthetic store");
  writeFileSync(path.join(dir, "ssss-recovery-key"), "untouched");
  const snapshot = () => Object.fromEntries(readdirSync(dir).map(name => [name, readFileSync(path.join(dir, name), "utf8")]));
  const before = snapshot();
  const env = { ...process.env, MATRIX_COORDINATION_MODE: "true", MATRIX_RETAINED_READ: "false", MATRIX_DATA_DIR: dir,
    MATRIX_USER_ID: "@alice:example.org", MATRIX_DEVICE_ID: "DEVICE", MATRIX_ACCESS_TOKEN: "synthetic-token",
    MATRIX_HOMESERVER_URL: "https://example.org", ENABLE_OAUTH: "false", ENABLE_TOKEN_EXCHANGE: "false",
    MATRIX_PASSWORD: "", MATRIX_RECOVERY_KEY: "", MATRIX_SECURITY_KEY: "", MATRIX_RECOVERY_KEY_FILE: "" };
  for (const variation of [{ MATRIX_ACCESS_TOKEN: "wrong" }, { MATRIX_DEVICE_ID: "wrong" },
    { MATRIX_PASSWORD: "forbidden" }, { MATRIX_RECOVERY_KEY: "forbidden" }, { ENABLE_OAUTH: "true" }]) {
    const result = spawnSync(process.execPath, ["--import", "tsx", "--input-type=module", "-e", "await import('./src/matrix/client.ts')"],
      { env: { ...env, ...variation }, encoding: "utf8" });
    assert.notEqual(result.status, 0);
    assert.deepEqual(snapshot(), before);
  }
});
