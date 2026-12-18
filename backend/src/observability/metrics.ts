type HttpMetric = { count: number; durationMs: number };
const http = new Map<string, HttpMetric>();

export function recordHttpRequest(method: string, route: string, status: number, durationMs: number) {
  const key = `${method}|${route}|${status}`;
  const metric = http.get(key) ?? { count: 0, durationMs: 0 };
  metric.count++;
  metric.durationMs += durationMs;
  http.set(key, metric);
}

export function httpMetricSnapshot() {
  return [...http.entries()].map(([key, value]) => {
    const [method, route, status] = key.split("|");
    return { method, route, status: Number(status), count: value.count, totalDurationMs: value.durationMs, averageDurationMs: value.count ? Math.round(value.durationMs / value.count) : 0 };
  });
}
