import test from "node:test";
import assert from "node:assert/strict";
import { calculateRiskScore } from "./risk.service.js";

test("low amount and low velocity are allowed", () => {
  assert.deepEqual(calculateRiskScore(50000n, 2), { score: 0, decision: "ALLOW", reasons: [] });
});

test("large transfer creates an explainable review decision", () => {
  const result = calculateRiskScore(1000000n, 0);
  assert.equal(result.score, 50);
  assert.equal(result.decision, "REVIEW");
  assert.match(result.reasons[0]!, /INR 10,000/);
});

test("high debit velocity adds an independent reason", () => {
  const result = calculateRiskScore(100n, 5);
  assert.equal(result.score, 40);
  assert.equal(result.decision, "REVIEW");
  assert.equal(result.reasons.length, 1);
});
