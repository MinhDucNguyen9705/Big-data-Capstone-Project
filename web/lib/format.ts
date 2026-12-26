/** Prices of $50,000 and of $0.13 both need about five significant digits. */
export function price(value: number | null | undefined): string {
  if (value == null) return "–";
  const digits = value >= 1000 ? 2 : value >= 10 ? 2 : value >= 1 ? 3 : value >= 0.01 ? 4 : 6;
  return value.toLocaleString("en-US", { minimumFractionDigits: digits, maximumFractionDigits: digits });
}
export const pricePrecision = (value: number) => (value >= 10 ? 2 : value >= 1 ? 3 : value >= 0.01 ? 4 : 6);

export const compact = (value: number | null | undefined, prefix = "$") =>
  value == null ? "–" : prefix + value.toLocaleString("en-US", { notation: "compact", maximumFractionDigits: 2 });

export const signedUsd = (value: number) => `${value > 0 ? "+" : value < 0 ? "−" : ""}${compact(Math.abs(value))}`;
export const count = (value: number | null | undefined) => (value == null ? "–" : Math.round(value).toLocaleString("en-US"));

export const signed = (value: number, digits = 2) =>
  `${value > 0 ? "+" : value < 0 ? "−" : ""}${Math.abs(value).toFixed(digits)}`;

export const utc = (value: string | number, withDate = true) =>
  new Date(typeof value === "number" ? value * 1000 : value).toLocaleString("en-GB", {
    timeZone: "UTC", ...(withDate ? { day: "2-digit", month: "short" } : {}), hour: "2-digit", minute: "2-digit",
  });

export function ago(ms: number, now = Date.now()): string {
  const s = Math.max(0, Math.round((now - ms) / 1000));
  if (s < 60) return `${s}s ago`;
  if (s < 3600) return `${Math.floor(s / 60)}m ago`;
  return s < 86400 ? `${Math.floor(s / 3600)}h ago` : `${Math.floor(s / 86400)}d ago`;
}
