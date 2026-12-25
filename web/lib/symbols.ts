// Tracked symbols, same order as conf/symbols.yaml (checked by lib/symbols.test.ts). Known at build time because every
// coin page is a static file.
export const SYMBOLS = [
  "BTC-USDT", "ETH-USDT", "BNB-USDT", "SOL-USDT", "XRP-USDT",
  "ADA-USDT", "DOGE-USDT", "AVAX-USDT", "LINK-USDT", "LTC-USDT",
];
// Not listed on Coinbase, so it has no Coinbase price or spread.
export const BINANCE_ONLY = new Set(["BNB-USDT"]);
export const base = (symbol: string) => symbol.split("-")[0] ?? symbol;
