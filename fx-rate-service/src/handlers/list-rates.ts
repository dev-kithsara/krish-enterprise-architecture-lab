import type { APIGatewayProxyHandlerV2 } from "aws-lambda";
import { json, simulateProviderLatency } from "../lib/http";
import {
  getAllRates,
  SUPPORTED_CURRENCIES,
  UnsupportedCurrencyError,
} from "../lib/rate-engine";

// GET /rates?base=USD
export const handler: APIGatewayProxyHandlerV2 = async (event) => {
  const base = (event.queryStringParameters?.base ?? "USD").toUpperCase();

  await simulateProviderLatency();

  try {
    const rates = getAllRates(base);
    return json(200, { base, rates }, rates[0]?.validForSeconds ?? 0);
  } catch (err) {
    if (err instanceof UnsupportedCurrencyError) {
      return json(404, { error: err.message, supported: SUPPORTED_CURRENCIES });
    }
    throw err;
  }
};
