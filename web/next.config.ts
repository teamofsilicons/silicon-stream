import { dirname } from "node:path";
import { fileURLToPath } from "node:url";
import type { NextConfig } from "next";

const nextConfig: NextConfig = {
  output: "standalone",
  turbopack: { root: dirname(fileURLToPath(import.meta.url)) },
  devIndicators: false,
  agentRules: false,
  poweredByHeader: false,
  reactStrictMode: true,
  // Each page loads little but its own styles: the landing page does not wait for the app's.
  experimental: { cssChunking: { type: "graph", requestCost: 20000 } },
};

export default nextConfig;
