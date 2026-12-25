import type { NextConfig } from "next";

// Static export: nginx serves the files and proxies /api (deploy/web). `next dev` proxies it itself.
const dev = process.env.NODE_ENV === "development";
const api = process.env.API_ORIGIN ?? "http://localhost:8000";

const config: NextConfig = {
  ...(dev
    ? { rewrites: async () => [{ source: "/api/:path*", destination: `${api}/api/:path*` }] }
    : { output: "export" as const, trailingSlash: true }),
};
export default config;
