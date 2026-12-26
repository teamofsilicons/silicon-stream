/**
 * Next 16 proxy (formerly middleware), run before every page:
 *
 * - Keeps the session fresh (under 2 minutes left on the access token it refreshes, single-flight, and writes the new
 *   cookie), sends `/` to the streams when signed in, and a /streams address to the hosted sign-in when not.
 * - A fresh CSP nonce per request and the security headers. Pages talk to this site and to Silicon Stream's API
 *   (https and wss: the rooms' WebSockets); images may come from Silicon Accounts and Iris (profile photos) and blob:
 *   (image frames).
 *
 * Adapted from Silicon Write's web (proxy.ts).
 */
import { NextResponse, type NextRequest } from "next/server";
import { appConfig } from "./lib/app.config";
import { EnvError, serverEnv, type ServerEnv } from "./lib/server/env";
import { freshSession } from "./lib/server/fresh";
import { clearSession, clientHeaders, readSession, sealSession, sessionCookieName, writeSession } from "./lib/server/session";

const isDev = process.env.NODE_ENV === "development";

function streamOrigins(env: ServerEnv): string {
  const api = new URL(env.streamBackendUrl);
  return `${api.origin} ${api.protocol === "https:" ? "wss:" : "ws:"}//${api.host}`;
}

function contentSecurityPolicy(nonce: string, env: ServerEnv): string {
  return [
    "default-src 'self'",
    `script-src 'self' 'nonce-${nonce}' 'strict-dynamic'${isDev ? " 'unsafe-eval'" : ""}`,
    "style-src 'self' 'unsafe-inline'",
    `img-src 'self' data: blob: https:${isDev ? " http:" : ""}`,
    "font-src 'self'",
    `connect-src 'self' ${streamOrigins(env)}`,
    "media-src 'self' blob:",
    "object-src 'none'",
    "frame-ancestors 'none'",
    "form-action 'self'",
    "base-uri 'none'",
  ].join("; ");
}

const inApp = (pathname: string) => pathname === appConfig.home || pathname.startsWith(`${appConfig.home}/`);

export async function proxy(request: NextRequest) {
  let env: ServerEnv;
  try {
    env = serverEnv();
  } catch (error) {
    if (!(error instanceof EnvError)) throw error;
    console.error(error.message);
    return new NextResponse(`${error.message}\n`, { status: 500, headers: { "Content-Type": "text/plain; charset=utf-8", "Cache-Control": "no-store" } });
  }
  const { pathname } = request.nextUrl;
  const query = new URLSearchParams(request.nextUrl.search);
  query.delete("_rsc");
  const here = `${pathname}${query.size ? `?${query.toString()}` : ""}`;
  const state = await freshSession(readSession(request), "page", clientHeaders(request));
  const signedIn = state.kind === "fresh" || state.kind === "unavailable";

  let response: NextResponse;
  if (pathname === "/" && signedIn) {
    response = NextResponse.redirect(new URL(appConfig.home, env.publicUrl), 307);
  } else if (!signedIn && inApp(pathname)) {
    response = NextResponse.redirect(new URL(`/auth/sign-in?return_to=${encodeURIComponent(here)}`, env.publicUrl), 307);
  } else {
    const nonce = btoa(crypto.randomUUID());
    const csp = contentSecurityPolicy(nonce, env);
    if (state.kind === "fresh" && state.rotated) request.cookies.set(sessionCookieName(), sealSession(state.session));
    if (state.kind === "signed_out" && state.clear) request.cookies.delete(sessionCookieName());
    const requestHeaders = new Headers(request.headers);
    requestHeaders.set("x-nonce", nonce);
    requestHeaders.set("Content-Security-Policy", csp);
    response = NextResponse.next({ request: { headers: requestHeaders } });
    response.headers.set("Content-Security-Policy", csp);
    response.headers.set("X-Frame-Options", "DENY");
    response.headers.set("X-Content-Type-Options", "nosniff");
    response.headers.set("Referrer-Policy", "strict-origin-when-cross-origin");
    response.headers.set("Permissions-Policy", "camera=(), microphone=(), geolocation=(), payment=()");
    const https = request.nextUrl.protocol === "https:" || request.headers.get("x-forwarded-proto") === "https";
    if (env.production && https) response.headers.set("Strict-Transport-Security", "max-age=63072000; includeSubDomains");
  }
  response.headers.set("Cache-Control", "no-store");
  if (state.kind === "fresh" && state.rotated) writeSession(response, state.session);
  if (state.kind === "signed_out" && state.clear) clearSession(response);
  return response;
}

export const config = {
  matcher: [{ source: "/((?!auth/|_next/static|_next/image|fonts/|favicon\\.ico|icon|robots\\.txt).*)" }],
};
