import { app, closeHealthDependencies, setShuttingDown } from "./server.js";
import { assertAuthConfiguration } from "./middleware/authorization.js";
import { assertWebhookEncryptionConfiguration } from "./utils/webhookSecrets.js";
import { pool } from "./config/database.js";
import { log } from "./observability/logger.js";
import { registerShutdownHandlers } from "./observability/shutdown.js";

const PORT = Number(process.env.PORT ?? 3000);
assertAuthConfiguration();
assertWebhookEncryptionConfiguration();
const server = app.listen(PORT, () => {
  log("info", "http_server_listening", { port: PORT });
});

registerShutdownHandlers("api", async () => {
  await new Promise<void>((resolve, reject) => server.close(error => error ? reject(error) : resolve()));
  await closeHealthDependencies();
  await pool.end();
}, () => setShuttingDown(true));
