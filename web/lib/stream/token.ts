/**
 * The browser's access token for Silicon Stream, from this site's POST /auth/token (the sealed session holds it). One
 * request at a time; reused until 3 minutes before it expires. A sign-in that ended sends the page to /sign-in.
 */
import type { SessionAccount } from "../account";

export interface StreamToken {
  accessToken: string;
  expiresAt: number;
  account: SessionAccount;
  apiUrl: string;
}

const AHEAD_MS = 3 * 60_000;
let current: StreamToken | null = null;
let pending: Promise<StreamToken> | null = null;

export class SignedOutError extends Error {
  constructor() {
    super("Your sign-in ended.");
    this.name = "SignedOutError";
  }
}

async function fetchToken(): Promise<StreamToken> {
  const response = await fetch("/auth/token", { method: "POST", headers: { Accept: "application/json" }, cache: "no-store" });
  if (response.status === 401) {
    const back = `${location.pathname}${location.search}`;
    location.assign(`/sign-in?reason=session_ended&return_to=${encodeURIComponent(back)}`);
    throw new SignedOutError();
  }
  const body = (await response.json().catch(() => null)) as
    | { access_token: string; expires_at: string; account: SessionAccount; api_url: string; error?: { message: string } }
    | null;
  if (!response.ok || !body?.access_token) throw new Error(body?.error?.message ?? `Getting a token failed (HTTP ${response.status}).`);
  return { accessToken: body.access_token, expiresAt: Date.parse(body.expires_at), account: body.account, apiUrl: body.api_url };
}

/** A token good for at least a few more minutes (`force`: a new one, e.g. after the API refused the current one). */
export function streamToken(force = false): Promise<StreamToken> {
  if (!force && current && current.expiresAt - Date.now() > AHEAD_MS) return Promise.resolve(current);
  if (pending) return pending;
  pending = fetchToken()
    .then(token => {
      current = token;
      return token;
    })
    .finally(() => {
      pending = null;
    });
  return pending;
}
