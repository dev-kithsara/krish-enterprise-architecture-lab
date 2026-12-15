/**
 * Simulated FX rate engine.
 *
 * Rates are NOT real market data. They are generated from a fixed base table
 * (USD per unit) plus a small, deterministic drift that changes every minute.
 * Deterministic means every Lambda instance returns the same rate for the same
 * minute, so a cached value and a fresh value can be compared honestly.
 */

// 1 USD = <value> units of the currency (approximate, for teaching only)
const USD_BASE: Record<string, number> = {
  USD: 1,
  LKR: 299.5,
  EUR: 0.92,
  GBP: 0.79,
  INR: 85.2,
  JPY: 151.4,
  AUD: 1.52,
  SGD: 1.34,
};

export const SUPPORTED_CURRENCIES = Object.keys(USD_BASE);

export interface FxRate {
  pair: string; // e.g. USD-LKR
  base: string;
  quote: string;
  rate: number; // 1 base = rate quote
  asOf: string; // start of the minute this rate belongs to
  validForSeconds: number; // how long this rate stays the same
  source: "simulated";
}

export class UnsupportedCurrencyError extends Error {
  constructor(public readonly currency: string) {
    super(`Unsupported currency: ${currency}`);
  }
}

/** Small stable number per currency so each one drifts differently. */
function phaseOf(currency: string): number {
  let h = 0;
  for (const ch of currency) h = (h * 31 + ch.charCodeAt(0)) % 997;
  return h / 997;
}

/** USD value of the currency for a given minute, with up to +/-0.5% drift. */
function usdRateAt(currency: string, minute: number): number {
  const base = USD_BASE[currency];
  if (base === undefined) throw new UnsupportedCurrencyError(currency);
  if (currency === "USD") return 1;
  const drift = 0.005 * Math.sin(minute / 7 + phaseOf(currency) * 2 * Math.PI);
  return base * (1 + drift);
}

export function getRate(
  baseCcy: string,
  quoteCcy: string,
  now: Date = new Date(),
): FxRate {
  const base = baseCcy.toUpperCase();
  const quote = quoteCcy.toUpperCase();
  const minute = Math.floor(now.getTime() / 60_000);

  // Cross rate through USD: base -> USD -> quote
  const rate = usdRateAt(quote, minute) / usdRateAt(base, minute);
  const asOf = new Date(minute * 60_000);
  const secondsLeftInMinute = 60 - Math.floor((now.getTime() % 60_000) / 1000);

  return {
    pair: `${base}-${quote}`,
    base,
    quote,
    rate: Number(rate.toFixed(6)),
    asOf: asOf.toISOString(),
    validForSeconds: secondsLeftInMinute,
    source: "simulated",
  };
}

export function getAllRates(baseCcy: string, now: Date = new Date()): FxRate[] {
  return SUPPORTED_CURRENCIES.filter((c) => c !== baseCcy.toUpperCase()).map(
    (quote) => getRate(baseCcy, quote, now),
  );
}
