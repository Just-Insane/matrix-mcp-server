import { createHash, timingSafeEqual } from "node:crypto";
import type { RequestHandler } from "express";

const digest = (token: string) => createHash("sha256").update(token).digest();

/** Fail closed before exposing either coordination tool over HTTP. */
export function coordinationCallerGuard(token: string | undefined, matrixToken: string | undefined): RequestHandler {
  if (!token || !/^[A-Za-z0-9_-]{43,256}$/.test(token) || token === matrixToken) {
    throw new Error("Coordination HTTP requires an independent MATRIX_COORDINATION_CALLER_TOKEN");
  }
  const expected = digest(token);
  return (req, res, next) => {
    const match = /^Bearer ([A-Za-z0-9_-]{43,256})$/i.exec(req.get("authorization") ?? "");
    if (!match || !timingSafeEqual(expected, digest(match[1]))) {
      res.set("WWW-Authenticate", "Bearer");
      res.sendStatus(401);
      return;
    }
    next();
  };
}
