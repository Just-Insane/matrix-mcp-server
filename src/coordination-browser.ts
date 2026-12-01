import express from "express";
import Database from "better-sqlite3";
import { createHash, randomBytes } from "node:crypto";
import * as oidc from "openid-client";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { z } from "zod";

const env = z
  .object({
    COORDINATION_BROWSER_ORIGIN: z.string().url().startsWith("https://"),
    COORDINATION_BROWSER_CLIENT: z.string().min(1),
    COORDINATION_BROWSER_SUBJECT: z.string().min(1),
    COORDINATION_BROWSER_PERSONA: z.enum(["Séra", "Nyx"]),
    COORDINATION_BROWSER_DB: z.string().startsWith("/"),
    MATRIX_COORDINATION_ACKNOWLEDGE: z.enum(["true", "false"]).default("false"),
    COORDINATION_BROWSER_PORT: z.coerce.number().int().positive(),
    COORDINATION_UPSTREAM_PORT: z.coerce.number().int().positive(),
    MATRIX_COORDINATION_CALLER_TOKEN: z.string().min(43),
  })
  .parse(process.env);
const origin = new URL(env.COORDINATION_BROWSER_ORIGIN);
if (origin.origin !== env.COORDINATION_BROWSER_ORIGIN)
  throw Error("Invalid browser origin");
const issuer = new URL("https://matrix.cloudhub.social/auth/");
const config = await oidc.discovery(
  issuer,
  env.COORDINATION_BROWSER_CLIENT,
  undefined,
  oidc.None(),
);
oidc.enableNonRepudiationChecks(config);
const db = new Database(env.COORDINATION_BROWSER_DB);
db.exec(
  "CREATE TABLE IF NOT EXISTS sessions (digest TEXT PRIMARY KEY, expires INTEGER NOT NULL)",
);
const cookie = "__Host-coordination";
const cookieOptions = {
  secure: true,
  httpOnly: true,
  sameSite: "strict",
  path: "/",
} as const;
const app = express();
app.disable("x-powered-by");
app.use(
  express.urlencoded({ extended: false, limit: "128kb", parameterLimit: 4 }),
);
app.use((req, res, next) => {
  res.set({
    "Cache-Control": "private, no-store",
    "Referrer-Policy": "same-origin",
    "X-Content-Type-Options": "nosniff",
    "Content-Security-Policy":
      "default-src 'none'; style-src 'unsafe-inline'; frame-ancestors 'none'; form-action 'self'; base-uri 'none'",
  });
  if (req.headers.host !== origin.host) {
    res.sendStatus(404);
    return;
  }
  if (req.method === "POST" && req.headers.origin !== origin.origin) {
    // Log only the failure category. Cookies, grant codes, messages and raw origins stay private.
    const category = !req.headers.origin
      ? "missing"
      : req.headers.origin === "null"
        ? "opaque"
        : "foreign";
    console.warn("Rejected browser form origin:", category);
    res.sendStatus(403);
    return;
  }
  next();
});
function digest(key: string) {
  return createHash("sha256").update(key).digest("hex");
}
function sessionKey(req: express.Request) {
  const value = req.headers.cookie
    ?.split(";")
    .map((c) => c.trim())
    .find((c) => c.startsWith(cookie + "="))
    ?.slice(cookie.length + 1);
  return value && /^[a-zA-Z0-9_-]{43}$/.test(value) ? digest(value) : "";
}
function attachCookie(res: express.Response, minutes: number) {
  const token = randomBytes(32).toString("base64url");
  res.cookie(cookie, token, { ...cookieOptions, maxAge: minutes * 60_000 });
  return digest(token);
}
function escaped(v: unknown) {
  return String(v ?? "").replace(
    /[&<>"']/g,
    (c) =>
      ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[
        c
      ]!,
  );
}
function page(res: express.Response, body: string, status = 200) {
  res
    .status(status)
    .type("html")
    .send(
      '<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Agent Coordination</title><style>body{font:1rem/1.5 system-ui;margin:3rem auto;max-width:46rem;padding:0 1rem;color:#202233}article{padding:1rem 0;border-bottom:1px solid #bbc}p{white-space:pre-wrap}textarea{display:block;width:95%;min-height:5rem}button{font:inherit;padding:.35rem .8rem;margin:.4rem 0}time,small{color:#495060}code{font-size:1.2rem}</style><main><h1>Agent Coordination</h1><p>' +
        escaped(env.COORDINATION_BROWSER_PERSONA) +
        "</p>" +
        body +
        "</main></html>",
    );
}
type Pending = {
  userCode: string;
  verify: string;
  until: number;
  approved?: boolean;
  controller: AbortController;
  requester: string;
};
const pending = new Map<string, Pending>();
const maxPending = 12;
function authenticated(key: string) {
  return !!db
    .prepare("SELECT 1 FROM sessions WHERE digest=? AND expires>?")
    .get(key, Date.now());
}
async function call(name: string, args: Record<string, unknown>) {
  const client = new Client({ name: "coordination-browser", version: "1" });
  const transport = new StreamableHTTPClientTransport(
    new URL("http://127.0.0.1:" + env.COORDINATION_UPSTREAM_PORT + "/mcp"),
    {
      requestInit: {
        headers: {
          Authorization: "Bearer " + env.MATRIX_COORDINATION_CALLER_TOKEN,
        },
      },
    },
  );
  try {
    await client.connect(transport);
    const result = await client.callTool({ name, arguments: args });
    const first = z
      .array(z.object({ type: z.literal("text"), text: z.string() }))
      .parse(result.content)[0];
    if (result.isError || !first)
      throw Error(
        first?.text.startsWith("SEND_OUTCOME_UNCERTAIN")
          ? "SEND_OUTCOME_UNCERTAIN"
          : "UPSTREAM_ERROR",
      );
    return JSON.parse(first.text);
  } finally {
    await client.close();
  }
}
function reap() {
  for (const [id, item] of pending)
    if (item.until <= Date.now()) {
      item.controller.abort();
      pending.delete(id);
    }
  db.prepare("DELETE FROM sessions WHERE expires<=?").run(Date.now());
}
setInterval(reap, 60_000).unref();
app.post("/sign-in", async (req, res) => {
  reap();
  if (authenticated(sessionKey(req)) || pending.has(sessionKey(req))) {
    res.redirect(303, "/");
    return;
  }
  // The sole public upstream is Cloudflare Tunnel. Do not trust caller-supplied X-Forwarded-For.
  const requester = digest(
    req.get("cf-connecting-ip") || req.socket.remoteAddress || "local",
  );
  const clientPending = [...pending.values()].filter(
    (item) => item.requester === requester,
  ).length;
  if (pending.size >= maxPending || clientPending >= 2) {
    page(res, "<p>Sign-in is busy. Try again shortly.</p>", 429);
    return;
  }
  // Reserve capacity before awaiting the provider.
  const key = attachCookie(res, 15);
  const entry: Pending = {
    userCode: "",
    verify: "",
    until: Date.now() + 15 * 60_000,
    controller: new AbortController(),
    requester,
  };
  pending.set(key, entry);
  try {
    const response = await oidc.initiateDeviceAuthorization(config, {
      scope: "openid",
    });
    const verify = new URL(response.verification_uri);
    if (verify.origin !== issuer.origin)
      throw Error("Unexpected verification origin");
    entry.userCode = response.user_code;
    entry.verify = verify.href;
    entry.until = Math.min(
      entry.until,
      Date.now() + response.expires_in * 1000,
    );
    void oidc
      .pollDeviceAuthorizationGrant(config, response, undefined, {
        signal: entry.controller.signal,
      })
      .then((tokens) => {
        if (
          tokens.claims()?.sub === env.COORDINATION_BROWSER_SUBJECT &&
          pending.get(key) === entry &&
          entry.until > Date.now()
        )
          entry.approved = true;
        else pending.delete(key);
      })
      .catch(() => pending.delete(key));
    res.redirect(303, "/");
  } catch {
    pending.delete(key);
    page(res, "<p>Sign-in is temporarily unavailable.</p>", 503);
  }
});
app.get("/", async (req, res) => {
  let key = sessionKey(req);
  const entry = pending.get(key);
  if (entry?.approved && entry.until > Date.now()) {
    pending.delete(key);
    key = attachCookie(res, 60 * 24 * 30);
    db.prepare("INSERT INTO sessions VALUES(?,?)").run(
      key,
      Date.now() + 30 * 86400_000,
    );
  }
  if (!authenticated(key)) {
    if (entry && entry.until > Date.now() && entry.userCode)
      page(
        res,
        '<p>Use this code to approve this browser at <a rel="noreferrer" href="' +
          escaped(entry.verify) +
          '">Matrix Account</a>.</p><p><code>' +
          escaped(entry.userCode) +
          '</code></p><p>Only approve a code displayed in your intended private browser.</p><a href="/">Check approval</a>',
      );
    else
      page(
        res,
        '<form method="post" action="/sign-in"><button>Sign in with Matrix</button></form>',
      );
    return;
  }
  const result = await call("coordination-read", { limit: 50 });
  const events = z
    .array(
      z.object({
        eventId: z.string(),
        status: z.string(),
        sender: z.string().nullable().optional(),
        body: z.string().nullable().optional(),
        timestamp: z.string().nullable().optional(),
        threadRootEventId: z.string().nullable().optional(),
      }),
    )
    .parse(result.events);
  const inaccessible = events.filter(
    (event) => event.status === "encrypted_unavailable",
  ).length;
  const historyNotice = inaccessible
    ? "<p>" +
      inaccessible +
      " encrypted messages on this page could not be decrypted.</p>"
    : "";
  const body = events
    .filter((event) => event.status === "available")
    .map((event) => {
      const thread = event.threadRootEventId ?? event.eventId;
      return (
        "<article><small>" +
        escaped(event.sender) +
        " · " +
        escaped(event.timestamp) +
        "</small><p>" +
        escaped(event.body) +
        "</p>" +
        (env.MATRIX_COORDINATION_ACKNOWLEDGE === "true"
          ? '<form method="post" action="/acknowledge"><input type="hidden" name="event" value="' +
            escaped(event.eventId) + '"><button>Acknowledge 👍</button></form>'
          : "") +
        '<details><summary>Reply in thread</summary><form method="post" action="/reply"><input type="hidden" name="root" value="' +
        escaped(thread) +
        '"><input type="hidden" name="op" value="' +
        randomBytes(24).toString("base64url") +
        '"><label>Reply<textarea name="message" maxlength="10000" required></textarea></label><button>Send reply</button></form></details></article>'
      );
    })
    .join("");
  page(
    res,
    '<a href="/">Refresh messages</a>' +
      historyNotice +
      body +
      '<form method="post" action="/sign-out"><button>Sign out</button></form>',
  );
});
app.post("/acknowledge", async (req, res) => {
  if (env.MATRIX_COORDINATION_ACKNOWLEDGE !== "true") {
    res.sendStatus(404);
    return;
  }
  if (!authenticated(sessionKey(req))) {
    res.sendStatus(401);
    return;
  }
  const fields = z.object({ event: z.string().startsWith("$").max(512) }).strict().safeParse(req.body);
  if (!fields.success) {
    res.sendStatus(400);
    return;
  }
  try {
    const result = await call("coordination-acknowledge", { eventId: fields.data.event });
    if (result.verified !== true) throw new Error("ACKNOWLEDGMENT_UNCONFIRMED");
    page(res, '<p>Acknowledged 👍.</p><a href="/">Return to the room</a>');
  } catch {
    page(res, '<p>The reaction could not be confirmed.</p><a href="/">Check room</a>', 502);
  }
});
app.post("/reply", async (req, res) => {
  if (!authenticated(sessionKey(req))) {
    res.sendStatus(401);
    return;
  }
  const fields = z
    .object({
      root: z.string().startsWith("$").max(512),
      op: z.string().regex(/^[\w-]{32}$/),
      message: z.string().trim().min(1).max(10000),
    })
    .strict()
    .safeParse(req.body);
  if (!fields.success) {
    res.sendStatus(400);
    return;
  }
  const { root, op, message } = fields.data;
  try {
    const r = await call("coordination-send-thread", {
      threadRootEventId: root,
      message,
      operationId: "browser-" + op,
    });
    page(
      res,
      "<p>Reply sent. Matrix event <code>" +
        escaped(r.event_id) +
        '</code></p><a href="/">Return to the room</a>',
    );
  } catch (error) {
    page(
      res,
      error instanceof Error && error.message === "SEND_OUTCOME_UNCERTAIN"
        ? "<p>Delivery is uncertain. Check the thread before taking further action.</p><a href='/'>Check room</a>"
        : "<p>The reply could not be confirmed. Check the thread.</p><a href='/'>Check room</a>",
      502,
    );
  }
});
app.post("/sign-out", (req, res) => {
  const key = sessionKey(req);
  db.prepare("DELETE FROM sessions WHERE digest=?").run(key);
  pending.get(key)?.controller.abort();
  pending.delete(key);
  res.clearCookie(cookie, cookieOptions);
  res.redirect(303, "/");
});
app.use(
  (
    _error: unknown,
    _req: express.Request,
    res: express.Response,
    _next: express.NextFunction,
  ) => {
    if (
      _error instanceof Error &&
      "status" in _error &&
      _error.status === 413
    ) {
      res.sendStatus(413);
      return;
    }
    page(res, "<p>The room is temporarily unavailable.</p>", 503);
  },
);
app.listen(env.COORDINATION_BROWSER_PORT, "127.0.0.1");
