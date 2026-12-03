import { test } from "node:test";
import assert from "node:assert/strict";
import { coordinationCallerGuard } from "../src/auth/coordination-caller.js";

const caller = "A".repeat(43);
const matrixAccess = "B".repeat(43);

test("coordination HTTP requires a separate, properly formed caller credential", () => {
  for (const token of [undefined, "", "short", matrixAccess]) {
    assert.throws(() => coordinationCallerGuard(token, matrixAccess), /independent MATRIX_COORDINATION_CALLER_TOKEN/);
  }
});

test("coordination HTTP guard admits only its own bearer credential", () => {
  const guard = coordinationCallerGuard(caller, matrixAccess);
  for (const [value, allowed] of [
    [undefined, false],
    [`Bearer ${matrixAccess}`, false],
    [`Basic ${caller}`, false],
    [`Bearer ${caller}`, true],
  ] as const) {
    let status: number | undefined;
    let next = false;
    guard({ get: () => value } as any, { set: () => {}, sendStatus: (code: number) => { status = code; } } as any,
      () => { next = true; });
    assert.equal(next, allowed);
    assert.equal(status, allowed ? undefined : 401);
  }
});

test("dedicated coordination routes reject each other's bearer credentials", () => {
  const routes = [
    { caller: "A".repeat(43), matrixAccess: "B".repeat(43) },
    { caller: "C".repeat(43), matrixAccess: "D".repeat(43) },
  ];

  for (const route of routes) {
    const guard = coordinationCallerGuard(route.caller, route.matrixAccess);
    for (const presented of routes) {
      const callerOnly = presented === route;
      let forwarded = false;
      let response: number | undefined;
      guard(
        { get: () => `Bearer ${presented.caller}` } as any,
        { set: () => {}, sendStatus: (code: number) => { response = code; } } as any,
        () => { forwarded = true; },
      );
      assert.equal(forwarded, callerOnly);
      assert.equal(response, callerOnly ? undefined : 401);
    }
  }
});
