/**
 * The server's settings, read from the environment at request time (never baked into the build) and checked together:
 * a route that needs a setting answers exactly what is missing instead of guessing.
 *
 *   APP_ID            this app's Silicon Accounts app_id                       [default: silicon-stream]
 *   APP_SECRET        the app secret (sa_app_…). Server only: code exchange, refresh and revoke send it (HTTP Basic)
 *   SESSION_SECRET    at least 32 bytes of randomness; seals the session cookies (openssl rand -base64 48)
 *   EXTRA_ORIGINS     optional, comma separated: more origins allowed to send state-changing requests (CSRF guard)
 *
 * Addresses (the defaults are in lib/endpoints.ts):
 *
 *   SILICON_STREAM_URL            this site's own origin, no default; the redirect URI registered at Accounts is
 *                                 exactly {SILICON_STREAM_URL}/auth/callback
 *   SILICON_STREAM_BACKEND_URL    Silicon Stream's service, as browsers reach it. Pages call it and open WebSockets to
 *                                 it directly, with the access token /auth/token hands them
 *   SILICON_ACCOUNTS_BACKEND_URL  Silicon Accounts' service, which this server calls
 *   SILICON_ACCOUNTS_URL          Silicon Accounts' pages; without it, another Accounts service is asked for them
 *   SILICON_APPS_URL              Silicon Apps' pages
 *
 * Adapted from Silicon Write's web (lib/server/env.ts). Framework-free, so tests use it directly.
 */
import { appConfig } from "../app.config";
import { ACCOUNTS_BACKEND_URL, ACCOUNTS_URL, APPS_URL, STREAM_BACKEND_URL, STREAM_URL } from "../endpoints";

export interface ServerEnv {
  appId: string;
  appSecret: string;
  /** Null: ask the service (lib/server/accounts.ts). */
  accountsUrl: string | null;
  accountsBackendUrl: string;
  streamBackendUrl: string;
  appsUrl: string;
  sessionSecret: string;
  /** This site's own origin. */
  publicUrl: string;
  extraOrigins: string[];
  production: boolean;
}

export class EnvError extends Error {
  readonly problems: string[];
  constructor(problems: string[]) {
    super(
      `${appConfig.name} cannot start: ${problems.length === 1 ? "one setting is" : `${problems.length} settings are`} missing or wrong.\n` +
        problems.map(problem => `  - ${problem}`).join("\n") +
        "\nSee web/README.md (Environment) for what each one is.",
    );
    this.name = "EnvError";
    this.problems = problems;
  }
}

export const APP_ID_PATTERN = /^[a-z0-9][a-z0-9_-]{1,39}$/;
export const LOOPBACK = new Set(["localhost", "127.0.0.1", "[::1]"]);

type Source = Record<string, string | undefined>;

function value(source: Source, name: string): string | undefined {
  const trimmed = source[name]?.trim();
  return trimmed ? trimmed : undefined;
}

function url(name: string, raw: string, httpsOnly: boolean, problems: string[], example: string): string | null {
  let parsed: URL;
  try {
    parsed = new URL(raw);
  } catch {
    problems.push(`${name} is "${raw}", which is not a URL. Set it to something like ${example}.`);
    return null;
  }
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
    problems.push(`${name} is "${raw}"; it must start with https:// (or http:// for a local stack), like ${example}.`);
    return null;
  }
  if (parsed.username || parsed.password || parsed.search || parsed.hash) {
    problems.push(`${name} is "${raw}"; it must not carry credentials, a query or a #fragment.`);
    return null;
  }
  if (parsed.pathname !== "/") {
    problems.push(`${name} is "${raw}"; it must be an origin alone (scheme://host[:port]), like ${example}.`);
    return null;
  }
  if (httpsOnly && parsed.protocol === "http:" && !LOOPBACK.has(parsed.hostname)) {
    problems.push(`${name} is "${raw}"; it must use https:// (plain http is only for localhost).`);
    return null;
  }
  return parsed.origin;
}

function origins(name: string, raw: string | undefined, problems: string[]): string[] {
  if (!raw) return [];
  const out: string[] = [];
  for (const entry of raw.split(",").map(part => part.trim()).filter(Boolean)) {
    try {
      const parsed = new URL(entry);
      if ((parsed.protocol === "http:" || parsed.protocol === "https:") && parsed.pathname === "/" && !parsed.search && !parsed.hash) out.push(parsed.origin);
      else problems.push(`${name} has "${entry}"; each entry must be an origin (scheme://host[:port]).`);
    } catch {
      problems.push(`${name} has "${entry}", which is not an origin.`);
    }
  }
  return out;
}

/** Reads and checks every setting at once. Throws EnvError listing every problem (never a secret's value). */
export function readEnv(source: Source = process.env): ServerEnv {
  const problems: string[] = [];
  const production = source.NODE_ENV === "production";

  const appId = value(source, "APP_ID") ?? appConfig.appId;
  if (!APP_ID_PATTERN.test(appId)) problems.push(`APP_ID is "${appId}"; an app_id is 2 to 40 characters of a-z, 0-9, "-" and "_".`);

  const appSecret = value(source, "APP_SECRET");
  if (!appSecret) problems.push(`APP_SECRET is not set. It is the app secret of "${appId}" (sa_app_…); set it on the server only.`);
  else if (!appSecret.startsWith("sa_app_")) problems.push(`APP_SECRET does not look like a Silicon Accounts app secret: those start with "sa_app_".`);

  /** An address with a default. Tokens and the app secret travel to services: https, or http on this machine. */
  const address = (name: string, fallback: string) => url(name, value(source, name) ?? fallback, true, problems, fallback);
  const accountsBackendUrl = address("SILICON_ACCOUNTS_BACKEND_URL", ACCOUNTS_BACKEND_URL);
  const streamBackendUrl = address("SILICON_STREAM_BACKEND_URL", STREAM_BACKEND_URL);
  const appsUrl = address("SILICON_APPS_URL", APPS_URL);
  // The default pages belong to the default service only.
  const accountsUrl = value(source, "SILICON_ACCOUNTS_URL") || accountsBackendUrl === ACCOUNTS_BACKEND_URL ? address("SILICON_ACCOUNTS_URL", ACCOUNTS_URL) : null;

  const sessionSecret = value(source, "SESSION_SECRET");
  if (!sessionSecret) problems.push("SESSION_SECRET is not set. It seals the session cookies: at least 32 random bytes (openssl rand -base64 48).");
  else if (Buffer.byteLength(sessionSecret, "utf8") < 32) problems.push("SESSION_SECRET is shorter than 32 bytes. Generate one with: openssl rand -base64 48");

  const publicRaw = value(source, "SILICON_STREAM_URL");
  const publicUrl = publicRaw
    ? url("SILICON_STREAM_URL", publicRaw, production, problems, STREAM_URL)
    : (problems.push("SILICON_STREAM_URL is not set. Set it to this site's own origin; Silicon Accounts sends sign-ins back to {SILICON_STREAM_URL}/auth/callback."), null);

  const extraOrigins = origins("EXTRA_ORIGINS", value(source, "EXTRA_ORIGINS"), problems);

  if (problems.length || !appSecret || !accountsBackendUrl || !streamBackendUrl || !appsUrl || !sessionSecret || !publicUrl) {
    throw new EnvError(problems.length ? problems : ["The environment could not be read."]);
  }
  return { appId, appSecret, accountsUrl, accountsBackendUrl, streamBackendUrl, appsUrl, sessionSecret, publicUrl, extraOrigins, production };
}

const KEYS = [
  "NODE_ENV", "APP_ID", "APP_SECRET", "SESSION_SECRET", "EXTRA_ORIGINS",
  "SILICON_STREAM_URL", "SILICON_STREAM_BACKEND_URL", "SILICON_ACCOUNTS_URL", "SILICON_ACCOUNTS_BACKEND_URL", "SILICON_APPS_URL",
];
let cached: { fingerprint: string; env: ServerEnv } | null = null;

/** The checked settings (cached until the environment changes). Throws EnvError like readEnv. */
export function serverEnv(): ServerEnv {
  const fingerprint = KEYS.map(key => process.env[key] ?? "").join("\u0000");
  if (cached?.fingerprint === fingerprint) return cached.env;
  const env = readEnv(process.env);
  cached = { fingerprint, env };
  return env;
}

export const callbackUrl = (env: ServerEnv = serverEnv()) => `${env.publicUrl}/auth/callback`;
export const secureCookies = (env: ServerEnv = serverEnv()) => env.publicUrl.startsWith("https://");

export function basicAuth(env: ServerEnv = serverEnv()): string {
  return `Basic ${Buffer.from(`${env.appId}:${env.appSecret}`, "utf8").toString("base64")}`;
}

/** Origins allowed to send state-changing requests: this site, EXTRA_ORIGINS, and its loopback twin in development. */
export function allowedOrigins(env: ServerEnv = serverEnv()): Set<string> {
  const out = new Set<string>([env.publicUrl, ...env.extraOrigins]);
  if (!env.production) {
    const own = new URL(env.publicUrl);
    if (LOOPBACK.has(own.hostname)) for (const host of ["localhost", "127.0.0.1"]) out.add(`${own.protocol}//${host}${own.port ? `:${own.port}` : ""}`);
  }
  return out;
}
