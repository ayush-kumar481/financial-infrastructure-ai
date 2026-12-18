import { AsyncLocalStorage } from "node:async_hooks";

export type ObservabilityContext = { requestId?: string; correlationId?: string };
const context = new AsyncLocalStorage<ObservabilityContext>();

export function runWithContext<T>(value: ObservabilityContext, work: () => T): T {
  return context.run(value, work);
}

export function currentContext(): ObservabilityContext {
  return context.getStore() ?? {};
}

export function currentRequestId() {
  return context.getStore()?.requestId;
}

export function currentCorrelationId() {
  return context.getStore()?.correlationId;
}
