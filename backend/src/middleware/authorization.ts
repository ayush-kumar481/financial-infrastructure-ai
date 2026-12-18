import { createHash, timingSafeEqual } from "node:crypto";
import type { RequestHandler } from "express";

export type ApiRole = "operator" | "reviewer";

function configuredTokens() {
  const operator = process.env.API_OPERATOR_TOKEN;
  const reviewer = process.env.API_REVIEWER_TOKEN;
  if (!operator || operator.length < 32 || !reviewer || reviewer.length < 32 || operator === reviewer) return null;
  return { operator, reviewer };
}

function sameToken(a: string, b: string) {
  return timingSafeEqual(createHash("sha256").update(a).digest(), createHash("sha256").update(b).digest());
}

export function requireRole(role: ApiRole): RequestHandler {
  return (req, res, next) => {
    const tokens = configuredTokens();
    if (!tokens) {
      res.status(503).json({ code: "AUTHENTICATION_NOT_CONFIGURED", message: "API authentication is not configured" });
      return;
    }
    const authorization = req.header("authorization") ?? "";
    const match = /^Bearer ([^\s]+)$/.exec(authorization);
    const supplied = match?.[1];
    if (!supplied) {
      res.status(401).json({ code: "UNAUTHORIZED", message: "Bearer authentication is required" });
      return;
    }
    const actualRole = sameToken(supplied, tokens.operator) ? "operator" : sameToken(supplied, tokens.reviewer) ? "reviewer" : null;
    if (!actualRole) {
      res.status(401).json({ code: "UNAUTHORIZED", message: "Invalid bearer token" });
      return;
    }
    if (actualRole !== role) {
      res.status(403).json({ code: "FORBIDDEN", message: "This operation requires a different API role" });
      return;
    }
    res.locals.apiRole = actualRole;
    res.locals.apiPrincipal = actualRole === "reviewer" ? (process.env.API_REVIEWER_NAME?.trim() || "configured-reviewer") : "api-operator";
    next();
  };
}

export function assertAuthConfiguration() {
  if (!configuredTokens()) throw new Error("API_OPERATOR_TOKEN and API_REVIEWER_TOKEN must be distinct values of at least 32 characters");
}
