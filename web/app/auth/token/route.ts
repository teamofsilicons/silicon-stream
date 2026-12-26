/**
 * POST /auth/token: the access token this browser's pages use to call Silicon Stream and to join rooms over WebSocket.
 *
 * Silicon Stream's API takes bearer tokens only (never cookies) and a WebSocket session carries its token in `hello`,
 * so a page that streams must hold one. It gets it here, from the sealed session, refreshed when under 5 minutes are
 * left: { access_token, expires_at, account, api_url }. Same-origin only (the CSRF guard: a POST from another site
 * carries its own Origin and is refused), never cached. The token is for the `silicon-stream` app alone and lasts 30 minutes;
 * the page asks again before it runs out and re-authenticates its live sessions (`reauth`).
 */
import type { NextRequest } from "next/server";
import { EnvError, serverEnv } from "@/lib/server/env";
import { freshSession } from "@/lib/server/fresh";
import { json, misconfigured } from "@/lib/server/responses";
import { clearSession, clientHeaders, errorBody, readSession, sameOriginProblem, writeSession } from "@/lib/server/session";

export const dynamic = "force-dynamic";

export async function POST(request: NextRequest) {
  let env;
  try {
    env = serverEnv();
  } catch (error) {
    if (error instanceof EnvError) return misconfigured(error);
    throw error;
  }
  const problem = sameOriginProblem(request);
  if (problem) return json(403, errorBody("cross_site_request", problem, "Ask from this site's own pages."));
  const state = await freshSession(readSession(request), "keeper", clientHeaders(request));
  if (state.kind === "signed_out") return json(401, errorBody("signed_out", state.message, "Sign in again."), state.clear ? clearSession : undefined);
  if (state.kind === "unavailable") return json(state.status, errorBody(state.code, state.message, "Wait a moment and try again."));
  return json(
    200,
    { access_token: state.session.at, expires_at: new Date(state.session.ae).toISOString(), account: state.session.acct, api_url: env.streamBackendUrl },
    response => {
      if (state.rotated) writeSession(response, state.session);
    },
  );
}
