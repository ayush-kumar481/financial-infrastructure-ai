import { createCipheriv, randomBytes } from "node:crypto";

function keyFromEnvironment() {
  const value = process.env.WEBHOOK_SECRET_ENCRYPTION_KEY;
  const key = value ? Buffer.from(value, "base64") : Buffer.alloc(0);
  if (key.length !== 32 || key.toString("base64") !== value) {
    throw new Error("WEBHOOK_SECRET_ENCRYPTION_KEY must be a base64 encoded 32-byte key to migrate webhook secrets");
  }
  return key;
}

function encrypt(secret, key) {
  const iv = randomBytes(12);
  const cipher = createCipheriv("aes-256-gcm", key, iv);
  const value = Buffer.concat([cipher.update(secret, "utf8"), cipher.final()]);
  return `v1:${iv.toString("hex")}:${cipher.getAuthTag().toString("hex")}:${value.toString("hex")}`;
}

export const shorthands = undefined;
export const up = async (pgm) => {
  const key = keyFromEnvironment();
  await pgm.db.query("ALTER TABLE webhook_endpoints ADD COLUMN secret_ciphertext text");
  const existing = await pgm.db.query("SELECT id,secret FROM webhook_endpoints");
  for (const row of existing.rows) {
    await pgm.db.query("UPDATE webhook_endpoints SET secret_ciphertext=$2 WHERE id=$1", [row.id, encrypt(row.secret, key)]);
  }
  await pgm.db.query("ALTER TABLE webhook_endpoints ALTER COLUMN secret_ciphertext SET NOT NULL");
  await pgm.db.query("ALTER TABLE webhook_endpoints DROP COLUMN secret");
};
export const down = async () => {
  throw new Error("Migration 014 cannot be reversed because restoring plaintext webhook secrets would weaken security");
};
