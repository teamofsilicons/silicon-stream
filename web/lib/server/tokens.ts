/**
 * Calls to the Silicon Accounts token endpoints with this app's credentials (HTTP Basic app_id:app_secret, server side
 * only): the code exchange at the end of a sign-in, refreshing, and revoking on sign-out.
 *
 * Refresh tokens rotate on every use, and presenting a used one revokes the whole sign-in (Accounts treats it as theft),
 * unless it comes with the same `Idempotency-Key` as the first time: then Accounts answers with the same new tokens.
 * Server instances share nothing but SESSION_SECRET, so each one makes that key from the refresh token and the secret.
 * Within one process refreshing is also single-flight, and the answer is remembered for a minute: requests the browser
 * sent with the old cookie before the new one arrived don't ask Accounts again.
 */
import { createHmac } from "node:crypto";
import { basicAuth, callbackUrl, serverEnv } from "./env";
import { accountFrom, type StoredSession } from "./session";

/** An OAuth answer from the token endpoint: tokens, or the RFC 6749 error. */
export type TokenResult =
  | { ok: true; session: StoredSession }
  | { ok: false; status: number; error: string; description: string };

interface TokenBody {
  access_token?: string;
  refresh_token?: string;
  expires_in?: number;
  refresh_token_expires_at?: string;
  scope?: string;
  account?: unknown;
  error?: string;
  error_description?: string;
}

const NINE_HUNDRED_DAYS = 900 * 24 * 60 * 60 * 1000;

async function tokenCall(form: Record<string, string>, headers: Record<string, string>, previous?: StoredSession): Promise<TokenResult> {
  const env = serverEnv();
  let response: Response;
  try {
    response = await fetch(`${env.accountsBackendUrl}/v1/oauth/token`, {
      method: "POST",
      headers: { ...headers, Authorization: basicAuth(env), "Content-Type": "application/x-www-form-urlencoded", Accept: "application/json" },
      body: new URLSearchParams(form).toString(),
      cache: "no-store",
      signal: AbortSignal.timeout(20_000),
    });
  } catch (error) {
    return { ok: false, status: 502, error: "accounts_unreachable", description: `Silicon Accounts could not be reached at ${env.accountsBackendUrl}: ${error instanceof Error ? error.message : String(error)}.` };
  }
  const body = (await response.json().catch(() => ({}))) as TokenBody;
  if (!response.ok || !body.access_token || !body.refresh_token) {
    return {
      ok: false,
      status: response.status,
      error: body.error ?? "token_failed",
      description: body.error_description ?? `The token endpoint answered HTTP ${response.status}.`,
    };
  }
  const account = accountFrom(body.account) ?? previous?.acct ?? null;
  if (!account) {
    return { ok: false, status: 502, error: "token_failed", description: "The token endpoint answered without the account the tokens belong to." };
  }
  const now = Date.now();
  const refreshEnds = body.refresh_token_expires_at ? Date.parse(body.refresh_token_expires_at) : NaN;
  return {
    ok: true,
    session: {
      v: 1,
      ab: env.accountsBackendUrl,
      at: body.access_token,
      rt: body.refresh_token,
      ae: now + (body.expires_in ?? 1800) * 1000,
      re: Number.isFinite(refreshEnds) ? refreshEnds : previous?.re ?? now + NINE_HUNDRED_DAYS,
      scope: body.scope ?? previous?.scope ?? "profile",
      acct: account,
    },
  };
}

/** Exchanges the code from /auth/callback (PKCE: the verifier proves this server started the sign-in). */
export function exchangeCode(code: string, verifier: string, headers: Record<string, string>): Promise<TokenResult> {
  return tokenCall({ grant_type: "authorization_code", code, redirect_uri: callbackUrl(), code_verifier: verifier }, headers);
}

interface RefreshMemo {
  promise: Promise<TokenResult>;
  /** Until when a finished refresh is handed to requests that still carry the old refresh token. */
  until: number;
}

/** One refresh per refresh token per process (on globalThis: every route handler bundle and proxy.ts share it). */
const shared = globalThis as typeof globalThis & { __siliconStreamRefreshes?: Map<string, RefreshMemo> };
const memos: Map<string, RefreshMemo> = (shared.__siliconStreamRefreshes ??= new Map<string, RefreshMemo>());

/** How long a finished refresh is remembered for requests still carrying the old refresh token. */
export const REFRESH_MEMO_MS = 60_000;

/**
 * The `Idempotency-Key` of refreshing this token: the same in every server instance. Accounts gives the new tokens to
 * whoever sends the used token with its key, so a refresh token alone must not be enough to work the key out.
 */
const refreshKey = (refreshToken: string) => createHmac("sha256", serverEnv().sessionSecret).update(`refresh key v1:${refreshToken}`).digest("hex");

const REFRESH_ATTEMPTS = 3;

async function keyedRefresh(session: StoredSession, headers: Record<string, string>): Promise<TokenResult> {
  const keyed = { ...headers, "Idempotency-Key": refreshKey(session.rt) };
  for (let attempt = 1; ; attempt++) {
    const result = await tokenCall({ grant_type: "refresh_token", refresh_token: session.rt }, keyed, session);
    // Another instance is refreshing it right now: a second later Accounts has the tokens for both.
    if (result.ok || result.error !== "refresh_in_progress" || attempt === REFRESH_ATTEMPTS) return result;
    await new Promise(resolve => setTimeout(resolve, 1_000));
  }
}

async function rotate(session: StoredSession, headers: Record<string, string>): Promise<TokenResult> {
  const result = await keyedRefresh(session, headers);
  if (!result.ok || result.session.ae - Date.now() > 60_000) return result;
  // The answer to an earlier refresh that never reached the browser: its access token has run out, its refresh token not.
  const next = await keyedRefresh(result.session, headers);
  return next.ok || signInEnded(next) ? next : result;
}

/** Rotates the refresh token (single-flight; see the module comment). */
export function refreshSession(session: StoredSession, headers: Record<string, string>): Promise<TokenResult> {
  const now = Date.now();
  for (const [key, memo] of memos) if (memo.until < now) memos.delete(key);
  const existing = memos.get(session.rt);
  if (existing) return existing.promise;
  const promise = rotate(session, headers);
  const memo: RefreshMemo = { promise, until: now + 2 * REFRESH_MEMO_MS };
  memos.set(session.rt, memo);
  void promise.then(result => {
    // A failure is not remembered for long: a network blip must not end the session for a minute.
    memo.until = result.ok ? Date.now() + REFRESH_MEMO_MS : Date.now() + 2_000;
  });
  return promise;
}

const ENDED = new Set(["invalid_grant", "invalid_client", "unauthorized_client", "refresh_superseded", "refresh_result_unavailable"]);

/** Codes from the token endpoint that mean the sign-in is over (sign in again), as opposed to a passing failure. */
export function signInEnded(result: Extract<TokenResult, { ok: false }>): boolean {
  return ENDED.has(result.error);
}

/** Ends the sign-in at Silicon Accounts (best effort: the cookie is cleared either way). RFC 7009: 200 whatever happened. */
export async function revokeSession(session: Pick<StoredSession, "rt">, headers: Record<string, string>): Promise<boolean> {
  const env = serverEnv();
  try {
    const response = await fetch(`${env.accountsBackendUrl}/v1/oauth/revoke`, {
      method: "POST",
      headers: { ...headers, Authorization: basicAuth(env), "Content-Type": "application/x-www-form-urlencoded", Accept: "application/json" },
      body: new URLSearchParams({ token: session.rt }).toString(),
      cache: "no-store",
      signal: AbortSignal.timeout(10_000),
    });
    const body = (await response.json().catch(() => null)) as { revoked?: unknown } | null;
    return response.ok && body?.revoked === true;
  } catch {
    // The cookie goes anyway; the refresh token then simply expires unused.
    return false;
  }
}

/** Forgets every remembered refresh (tests). */
export function forgetRefreshes(): void {
  memos.clear();
}
