import { lookup } from "node:dns/promises";
import { BlockList, isIP } from "node:net";
import { request as httpRequest } from "node:http";
import { request as httpsRequest } from "node:https";

const blocked = new BlockList();
for (const [range, prefix] of [
  ["0.0.0.0", 8], ["10.0.0.0", 8], ["100.64.0.0", 10], ["127.0.0.0", 8], ["169.254.0.0", 16],
  ["172.16.0.0", 12], ["192.0.0.0", 24], ["192.0.2.0", 24], ["192.168.0.0", 16],
  ["198.18.0.0", 15], ["198.51.100.0", 24], ["203.0.113.0", 24], ["224.0.0.0", 4], ["240.0.0.0", 4],
] as const) blocked.addSubnet(range, prefix, "ipv4");
for (const [range, prefix] of [["::", 128], ["::1", 128], ["fc00::", 7], ["fe80::", 10], ["fec0::", 10], ["ff00::", 8], ["2001::", 23], ["2001:2::", 48], ["2001:db8::", 32]] as const) blocked.addSubnet(range, prefix, "ipv6");

function isUnsafeAddress(address: string, family: number) {
  if (address.toLowerCase().startsWith("::ffff:")) return true;
  return blocked.check(address, family === 6 ? "ipv6" : "ipv4");
}

export type WebhookRequestOptions = { allowPrivateNetworks?: boolean; allowInsecureHttp?: boolean; timeoutMs?: number };

export async function validateWebhookDestination(rawUrl: string, options: WebhookRequestOptions = {}) {
  const url = new URL(rawUrl);
  if (url.username || url.password || url.hash) throw new Error("Webhook URL contains disallowed credentials or fragment");
  const allowPrivate = options.allowPrivateNetworks === true;
  const allowHttp = options.allowInsecureHttp === true && allowPrivate;
  if (url.protocol !== "https:" && !(allowHttp && url.protocol === "http:")) throw new Error("Webhook destinations must use HTTPS");
  const hostname = url.hostname.replace(/^\[|\]$/g, "").toLowerCase();
  if (!allowPrivate && (hostname === "localhost" || hostname.endsWith(".localhost") || hostname.endsWith(".local") || hostname.endsWith(".internal") || hostname.endsWith(".test"))) {
    throw new Error("Webhook destination hostname is not publicly routable");
  }
  const literalFamily = isIP(hostname);
  const addresses = literalFamily
    ? [{ address: hostname, family: literalFamily }]
    : await lookup(hostname, { all: true, verbatim: true });
  if (!addresses.length || (!allowPrivate && addresses.some(item => isUnsafeAddress(item.address, item.family)))) {
    throw new Error("Webhook destination resolves to a private or reserved network address");
  }
  return { url, address: addresses[0]!, servername: literalFamily ? undefined : hostname };
}

export async function sendWebhookRequest(rawUrl: string, body: string, headers: Record<string, string>, options: WebhookRequestOptions = {}) {
  const { url, address, servername } = await validateWebhookDestination(rawUrl, options);
  const request = url.protocol === "https:" ? httpsRequest : httpRequest;
  return new Promise<number>((resolve, reject) => {
    const outgoing = request(url, {
      method: "POST",
      headers: { ...headers, "content-length": Buffer.byteLength(body) },
      lookup: (_hostname, _options, callback) => callback(null, address.address, address.family),
      ...(servername ? { servername } : {}),
    }, response => {
      const status = response.statusCode ?? 0;
      let responseBytes = 0;
      response.on("data", chunk => {
        responseBytes += Buffer.byteLength(chunk);
        if (responseBytes > 65536) response.destroy(new Error("Webhook response exceeded the 64 KB limit"));
      });
      response.on("end", () => resolve(status));
      response.on("error", reject);
    });
    outgoing.setTimeout(options.timeoutMs ?? 10000, () => outgoing.destroy(new Error("Webhook request timed out")));
    outgoing.on("error", reject);
    outgoing.end(body);
  });
}
