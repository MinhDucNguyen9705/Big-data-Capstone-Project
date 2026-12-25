import type { Metadata, Viewport } from "next";
import { Shell } from "@/components/Shell";
import "./globals.css";

export const metadata: Metadata = {
  title: { default: "Crypto market lab", template: "%s · Crypto market lab" },
  description: "Live prices, history and analytics from the crypto-stream-lake pipeline",
};
export const viewport: Viewport = { width: "device-width", initialScale: 1 };

// Before the first paint, so a dark-mode reader never sees a white flash.
const theme = `try{var t=localStorage.getItem("crypto.theme")}catch(e){}
document.documentElement.dataset.theme=t||(matchMedia("(prefers-color-scheme: dark)").matches?"dark":"light")`;

export default function Layout({ children }: { children: React.ReactNode }) {
  return (
    <html lang="en" suppressHydrationWarning>
      <head>
        <script dangerouslySetInnerHTML={{ __html: theme }} />
      </head>
      <body>
        <Shell>{children}</Shell>
      </body>
    </html>
  );
}
