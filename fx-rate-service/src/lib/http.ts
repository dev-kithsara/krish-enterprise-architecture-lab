import type { APIGatewayProxyResultV2 } from "aws-lambda";

const SERVICE_VERSION = process.env.SERVICE_VERSION ?? "local";

/** JSON response with headers every caller can rely on. */
export function json(
  statusCode: number,
  body: unknown,
  cacheSeconds = 0,
): APIGatewayProxyResultV2 {
  return {
    statusCode,
    headers: {
      "content-type": "application/json",
      "x-service-version": SERVICE_VERSION,
      // Tells well-behaved clients how long they may cache this answer.
      "cache-control":
        cacheSeconds > 0 ? `public, max-age=${cacheSeconds}` : "no-store",
    },
    body: JSON.stringify(body),
  };
}

/**
 * Pretend to be a slow third-party provider. Real FX providers are often
 * 100-300 ms away; this makes the effect of caching visible in the lab.
 */
export async function simulateProviderLatency(): Promise<void> {
  const ms = Number(process.env.SIMULATED_LATENCY_MS ?? 0);
  if (ms > 0) await new Promise((resolve) => setTimeout(resolve, ms));
}
