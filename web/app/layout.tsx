/**
 * The root layout: Silicon UI's styles, then the Silicon look as Silicon Accounts has it (tokens, squircles, base) with
 * Allo as the face. Light only, as Accounts is.
 *
 * Every page renders per request: the CSP (proxy.ts) allows only scripts carrying that request's nonce, and Next adds
 * the nonce only while rendering. A page prerendered at build time would ship scripts without it, the browser would
 * block them all, and the page would never start.
 */
import "@teamofsilicons/silicon-ui/styles.css";
import "@/styles/tokens.css";
import "@/styles/squircle.css";
import "@/styles/base.css";
import type { Metadata, Viewport } from "next";
import type { ReactNode } from "react";
import { connection } from "next/server";
import { appConfig } from "@/lib/app.config";
import { fontVariables } from "./fonts";

export const metadata: Metadata = {
  title: { default: appConfig.name, template: `%s · ${appConfig.name}` },
  description: appConfig.description,
  applicationName: appConfig.name,
  referrer: "strict-origin-when-cross-origin",
  icons: { icon: [{ url: "/icon.svg", type: "image/svg+xml" }] },
};

export const viewport: Viewport = {
  width: "device-width",
  initialScale: 1,
  viewportFit: "cover",
  themeColor: "#FCFCFC",
  colorScheme: "light",
};

export default async function RootLayout({ children }: { children: ReactNode }) {
  await connection();
  return (
    <html lang="en" data-theme="light" className={fontVariables}>
      <body>{children}</body>
    </html>
  );
}
