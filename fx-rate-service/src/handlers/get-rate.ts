import type { APIGatewayProxyHandlerV2 } from "aws-lambda";
import { json, simulateProviderLatency } from "../lib/http";
import {
  getRate,
  SUPPORTED_CURRENCIES,
  UnsupportedCurrencyError,
} from "../lib/rate-engine";

// GET /rates/{pair}   e.g. /rates/USD-LKR
export const handler: APIGatewayProxyHandlerV2 = async (event) => {
  const pair = (event.pathParameters?.pair ?? "").toUpperCase();
  const match = /^([A-Z]{3})-([A-Z]{3})$/.exec(pair);

  if (!match) {
    return json(400, {
      error: "Pair must look like USD-LKR",
      supported: SUPPORTED_CURRENCIES,
    });
  }

  await simulateProviderLatency();

  try {
    const rate = getRate(match[1], match[2]);
    return json(200, rate, rate.validForSeconds);
  } catch (err) {
    if (err instanceof UnsupportedCurrencyError) {
      return json(404, { error: err.message, supported: SUPPORTED_CURRENCIES });
    }
    throw err;
  }
};
