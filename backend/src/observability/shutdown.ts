import { log, logFailure } from "./logger.js";

export function registerShutdownHandlers(service: string, shutdown: () => Promise<void>, beginDrain: () => void = () => undefined) {
  let started = false;
  const handleSignal = (signal: NodeJS.Signals) => {
    if (started) return;
    started = true;
    beginDrain();
    log("info", "service_shutdown_started", { serviceName: service, signal });
    const timeout = setTimeout(() => {
      log("error", "service_shutdown_timeout", { serviceName: service, timeoutMs: 15000 });
      process.exit(1);
    }, 15000);
    void shutdown().then(() => {
      clearTimeout(timeout);
      log("info", "service_shutdown_completed", { serviceName: service });
    }).catch(error => {
      clearTimeout(timeout);
      logFailure("service_shutdown_failed", error, { serviceName: service });
      process.exitCode = 1;
    });
  };
  process.once("SIGINT", handleSignal);
  process.once("SIGTERM", handleSignal);
}
