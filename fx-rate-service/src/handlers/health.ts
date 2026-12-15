import type { APIGatewayProxyHandlerV2 } from "aws-lambda";
import { json } from "../lib/http";

// GET /health
export const handler: APIGatewayProxyHandlerV2 = async () => {
  return json(200, {
    status: "ok",
    service: "fx-rate-service",
    version: process.env.SERVICE_VERSION ?? "local",
    region: process.env.AWS_REGION ?? "local",
    time: new Date().toISOString(),
  });
};
