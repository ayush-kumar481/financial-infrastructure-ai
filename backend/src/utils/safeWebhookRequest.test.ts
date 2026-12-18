import test from "node:test";
import assert from "node:assert/strict";
import { createServer } from "node:http";
import { sendWebhookRequest, validateWebhookDestination } from "./safeWebhookRequest.js";

async function listen(server: ReturnType<typeof createServer>) {
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  return `http://127.0.0.1:${address.port}/`;
}

test("webhook destination validation rejects private IP targets and cleartext HTTP", async () => {
  await assert.rejects(validateWebhookDestination("https://127.0.0.1/"), /private or reserved/);
  await assert.rejects(validateWebhookDestination("http://example.com/"), /must use HTTPS/);
});

test("webhook sender does not follow redirects", async () => {
  let redirectTargetRequests = 0;
  const target = createServer((_request, response) => { redirectTargetRequests++; response.end("should not be reached"); });
  const targetUrl = await listen(target);
  const redirect = createServer((_request, response) => { response.writeHead(302, { location: targetUrl }); response.end(); });
  const redirectUrl = await listen(redirect);
  try {
    const status = await sendWebhookRequest(redirectUrl, "{}", { "content-type": "application/json" }, { allowPrivateNetworks: true, allowInsecureHttp: true });
    assert.equal(status, 302);
    assert.equal(redirectTargetRequests, 0);
  } finally {
    await Promise.all([target, redirect].map(server => new Promise<void>((resolve, reject) => server.close(error => error ? reject(error) : resolve()))));
  }
});
