/**
 * Local HTTP server for the FX rate service.
 * Runs the SAME Lambda handlers on your laptop, so you can test without AWS.
 * It is also the fallback if the cloud API is unreachable during the lab:
 * point the order-service FX_API_URL at http://localhost:4000 instead.
 *
 *   npm run dev
 */
import { createServer } from "node:http";
import type {
  APIGatewayProxyEventV2,
  APIGatewayProxyStructuredResultV2,
  Context,
} from "aws-lambda";
import { handler as health } from "../handlers/health";
import { handler as getRate } from "../handlers/get-rate";
import { handler as listRates } from "../handlers/list-rates";

const PORT = Number(process.env.PORT ?? 4000);
process.env.SIMULATED_LATENCY_MS ??= "120";

type Route = {
  method: string;
  pattern: RegExp;
  handler: (e: APIGatewayProxyEventV2, c: Context) => unknown;
  params?: string[];
};

const routes: Route[] = [
  { method: "GET", pattern: /^\/health$/, handler: health as Route["handler"] },
  {
    method: "GET",
    pattern: /^\/rates$/,
    handler: listRates as Route["handler"],
  },
  {
    method: "GET",
    pattern: /^\/rates\/([^/]+)$/,
    handler: getRate as Route["handler"],
    params: ["pair"],
  },
];

/** Builds the same event shape API Gateway (HTTP API, payload v2) sends to Lambda. */
function toEvent(
  url: URL,
  method: string,
  pathParameters: Record<string, string>,
): APIGatewayProxyEventV2 {
  return {
    version: "2.0",
    routeKey: `${method} ${url.pathname}`,
    rawPath: url.pathname,
    rawQueryString: url.searchParams.toString(),
    headers: {},
    queryStringParameters: Object.fromEntries(url.searchParams),
    pathParameters,
    isBase64Encoded: false,
    requestContext: {
      accountId: "local",
      apiId: "local",
      domainName: "localhost",
      domainPrefix: "localhost",
      requestId: crypto.randomUUID(),
      routeKey: `${method} ${url.pathname}`,
      stage: "$default",
      time: new Date().toISOString(),
      timeEpoch: Date.now(),
      http: {
        method,
        path: url.pathname,
        protocol: "HTTP/1.1",
        sourceIp: "127.0.0.1",
        userAgent: "local",
      },
    },
  };
}

const server = createServer(async (req, res) => {
  const url = new URL(req.url ?? "/", `http://localhost:${PORT}`);
  const method = req.method ?? "GET";
  const started = Date.now();

  const route = routes.find(
    (r) => r.method === method && r.pattern.test(url.pathname),
  );
  if (!route) {
    res.writeHead(404, { "content-type": "application/json" });
    res.end(JSON.stringify({ error: "Not found" }));
    return;
  }

  const match = route.pattern.exec(url.pathname)!;
  const pathParameters = Object.fromEntries(
    (route.params ?? []).map((name, i) => [
      name,
      decodeURIComponent(match[i + 1]),
    ]),
  );

  try {
    const result = (await route.handler(
      toEvent(url, method, pathParameters),
      {} as Context,
    )) as APIGatewayProxyStructuredResultV2;
    res.writeHead(
      result.statusCode ?? 200,
      result.headers as Record<string, string>,
    );
    res.end(result.body);
  } catch (err) {
    console.error(err);
    res.writeHead(500, { "content-type": "application/json" });
    res.end(JSON.stringify({ error: "Internal error" }));
  }
  console.log(
    `${method} ${url.pathname}${url.search} -> ${res.statusCode} (${Date.now() - started} ms)`,
  );
});

server.listen(PORT, () => {
  console.log(`fx-rate-service running locally on http://localhost:${PORT}`);
  console.log(`  try: curl http://localhost:${PORT}/rates/USD-LKR`);
});
