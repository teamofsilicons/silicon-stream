import test, { type TestContext } from "node:test";
import assert from "node:assert/strict";
import { freshSession } from "../lib/server/fresh";
import type { StoredSession } from "../lib/server/session";
import { forgetRefreshes, refreshSession } from "../lib/server/tokens";

Object.assign(process.env, {
  NODE_ENV: "production", APP_SECRET: "sa_app_test_only", SESSION_SECRET: "test-only-".repeat(4), SILICON_STREAM_URL: "https://stream.example",
});

const account = { uuid: "550e8400-e29b-41d4-a716-446655440000", kind: "silicon" as const, id: "si:test", display_name: "Test", pfp_url: null, custodian: null };
const signedIn = (rt: string, left = 60_000): StoredSession => ({
  v: 1, ab: "https://backend.accounts.teamofsilicons.com", at: `access of ${rt}`, rt, ae: Date.now() + left, re: Date.now() + 86_400_000, scope: "profile", acct: account,
});

/** Refresh tokens as Silicon Accounts treats them (its crates/core/src/repo/tokens.rs and refresh_recovery.rs). */
function accounts(context: TestContext) {
  const tokens = new Map<string, { key: string | null; next: string; readyAt: number } | null>([["sar_1", null]]);
  const seen = { keys: [] as (string | null)[], rotations: 0, revoked: false, expiresIn: 1800, slow: 0 };
  const refuse = (status: number, error: string) => Response.json({ error, error_description: error }, { status });
  const answer = (rt: string, expires_in: number) => Response.json({ access_token: `access of ${rt}`, refresh_token: rt, expires_in, scope: "profile", account });
  context.mock.method(globalThis, "fetch", async (url: string, init: RequestInit) => {
    assert.equal(url, "https://backend.accounts.teamofsilicons.com/v1/oauth/token");
    const presented = new URLSearchParams(String(init.body)).get("refresh_token") ?? "";
    const key = new Headers(init.headers).get("idempotency-key");
    seen.keys.push(key);
    const used = tokens.get(presented);
    if (seen.revoked || used === undefined) return refuse(400, "invalid_grant");
    if (used) {
      if (!key || key !== used.key) {
        seen.revoked = true;
        return refuse(400, "invalid_grant");
      }
      if (Date.now() < used.readyAt) return refuse(409, "refresh_in_progress");
      if (tokens.get(used.next)) return refuse(409, "refresh_superseded");
      return answer(used.next, seen.expiresIn);
    }
    const next = `sar_${++seen.rotations + 1}`;
    tokens.set(presented, { key, next, readyAt: Date.now() + seen.slow });
    tokens.set(next, null);
    if (seen.slow) await new Promise(resolve => setTimeout(resolve, seen.slow));
    return answer(next, 1800);
  });
  forgetRefreshes();
  return seen;
}

test("two website instances refreshing the same sign-in at once get the same new tokens", async context => {
  const seen = accounts(context);
  seen.slow = 200;
  const first = refreshSession(signedIn("sar_1"), {});
  forgetRefreshes(); // Another instance remembers nothing of the first one's refresh.
  const second = refreshSession(signedIn("sar_1"), {});
  const [a, b] = await Promise.all([first, second]);
  assert.ok(a.ok && b.ok);
  assert.deepEqual([a.session.rt, b.session.rt], ["sar_2", "sar_2"]);
  assert.deepEqual([seen.rotations, seen.revoked], [1, false]);
  assert.equal(new Set(seen.keys).size, 1);
  assert.match(seen.keys[0] ?? "", /^[0-9a-f]{64}$/);
  const later = await refreshSession(a.session, {});
  assert.ok(later.ok && later.session.rt === "sar_3");
  assert.equal(new Set(seen.keys).size, 2);
});

test("the key of a refresh needs the site's secret, not only the refresh token", async context => {
  const seen = accounts(context);
  await refreshSession(signedIn("sar_1"), {});
  const secret = process.env.SESSION_SECRET;
  process.env.SESSION_SECRET = "another-one".repeat(4);
  forgetRefreshes();
  await refreshSession(signedIn("sar_1"), {});
  process.env.SESSION_SECRET = secret;
  assert.notEqual(seen.keys[0], seen.keys[1]);
});

test("a refresh whose answer was lost is picked up, also after its access token ran out", async context => {
  const seen = accounts(context);
  await refreshSession(signedIn("sar_1"), {});
  forgetRefreshes();
  seen.expiresIn = 0;
  const found = await refreshSession(signedIn("sar_1", -1), {});
  assert.ok(found.ok && found.session.rt === "sar_3" && found.session.ae > Date.now() + 1_000_000);
  assert.equal(seen.revoked, false);
});

test("a cookie from before the last refreshes asks for a sign-in and leaves a newer cookie alone", async context => {
  const seen = accounts(context);
  const second = await refreshSession(signedIn("sar_1"), {});
  assert.ok(second.ok);
  await refreshSession(second.session, {});
  forgetRefreshes();
  const state = await freshSession(signedIn("sar_1"), "page", {});
  assert.ok(state.kind === "signed_out" && !state.clear);
  assert.equal(seen.revoked, false);
});
