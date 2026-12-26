"use client";
import Link from "next/link";
import { usePathname } from "next/navigation";
import { useLiveConnection } from "@/lib/live";
import { useTheme } from "@/lib/theme";

const PAGES = [
  ["/", "Market"],
  ["/whales", "Whales"],
  ["/analytics", "Analytics"],
  ["/network", "Network"],
  ["/signals", "Signals"],
] as const;
const STATUS = {
  connecting: ["", "Connecting", "Opening the live connection"],
  live: ["live", "Live", "Prices stream from the exchanges"],
  delayed: ["delayed", "Delayed", "The live stream is down: prices refresh every few seconds"],
  offline: ["offline", "Offline", "No connection: prices on this page are not updating"],
} as const;

export function Shell({ children }: { children: React.ReactNode }) {
  const path = usePathname().replace(/\/$/, "") || "/";
  const status = useLiveConnection();
  const { theme, toggle } = useTheme();
  const [dot, label, title] = STATUS[status];
  return (
    <>
      <div className="top">
        <div className="top-in">
          <Link href="/" className="brand" aria-label="Crypto market lab">◭ <span>Crypto market lab</span></Link>
          <nav aria-label="Main">
            {PAGES.map(([href, name]) => (
              <Link key={href} href={href} aria-current={path === href || (href === "/" && path.startsWith("/coin")) ? "page" : undefined}>
                {name}
              </Link>
            ))}
          </nav>
          <span className="status" role="status" title={title}><i className={`dot ${dot}`} /><span className="status-text">{label}</span></span>
          <button className="icon" onClick={toggle} aria-label={`Switch to ${theme === "dark" ? "light" : "dark"} theme`}>
            {theme === "dark" ? "☀" : "☾"}
          </button>
        </div>
      </div>
      <main>
        {status === "offline" && <p className="note warn" role="alert">Connection lost. Prices are not updating; trying to reconnect.</p>}
        {children}
      </main>
      <footer>
        All times are UTC. Prices: Binance (USDT) and Coinbase (USD). Market caps: CoinGecko. Not investment advice.
        Charts by <a href="https://www.tradingview.com/" target="_blank" rel="noreferrer">TradingView Lightweight Charts™</a>.
      </footer>
    </>
  );
}
