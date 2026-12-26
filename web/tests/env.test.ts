import test from "node:test";
import assert from "node:assert/strict";
import { readdirSync, readFileSync, statSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { accountsPages, siteLinks } from "../lib/server/accounts";
import { EnvError, readEnv } from "../lib/server/env";
import { sealSession, sessionFromCookie, type StoredSession } from "../lib/server/session";

const base = {
  NODE_ENV: "production", APP_SECRET: "sa_app_test_only", SESSION_SECRET: "test-only-".repeat(4),
  SILICON_STREAM_URL: "https://stream.example",
};
const problems = (more: Record<string, string>) => {
  try {
    readEnv({ ...base, ...more });
  } catch (error) {
    if (error instanceof EnvError) return error.problems.join(" ");
    throw error;
  }
  return "";
};

test("services are called at backend addresses and pages linked at their own", () => {
  const env = readEnv(base);
  assert.equal(env.streamBackendUrl, "https://backend.stream.teamofsilicons.com");
  assert.equal(env.accountsBackendUrl, "https://backend.accounts.teamofsilicons.com");
  assert.equal(env.accountsUrl, "https://accounts.teamofsilicons.com");
  assert.equal(env.appsUrl, "https://apps.teamofsilicons.com");
});

test("every address can be set, and services are https or on this machine", () => {
  const env = readEnv({ ...base, SILICON_STREAM_BACKEND_URL: "http://127.0.0.1:8780/", SILICON_ACCOUNTS_BACKEND_URL: "https://a.example", SILICON_APPS_URL: "https://apps.example" });
  assert.deepEqual([env.streamBackendUrl, env.accountsBackendUrl, env.accountsUrl, env.appsUrl], ["http://127.0.0.1:8780", "https://a.example", null, "https://apps.example"]);
  for (const name of ["SILICON_STREAM_BACKEND_URL", "SILICON_ACCOUNTS_BACKEND_URL"]) {
    assert.match(problems({ NODE_ENV: "development", [name]: "http://other.example" }), new RegExp(`${name}.*https`));
    assert.match(problems({ [name]: "https://other.example/v1" }), new RegExp(name));
  }
  assert.match(problems({ SILICON_STREAM_URL: "" }), /SILICON_STREAM_URL is not set/);
});

test("another Accounts service says itself where its pages are", async context => {
  const asked: string[] = [];
  let endpoint = "https://login.example/authorize";
  context.mock.method(globalThis, "fetch", async (url: string) => {
    asked.push(url);
    return Response.json({ issuer: "https://login.example", authorization_endpoint: endpoint });
  });
  assert.equal((await accountsPages(readEnv(base))).signIn, "https://accounts.teamofsilicons.com/authorize");
  assert.deepEqual(asked, []);
  const env = readEnv({ ...base, SILICON_ACCOUNTS_BACKEND_URL: "https://a.example" });
  assert.deepEqual(await accountsPages(env), { signIn: endpoint, home: "https://login.example" });
  assert.equal((await siteLinks(env)).accounts, "https://login.example");
  assert.deepEqual(asked, ["https://a.example/.well-known/openid-configuration"]);
  endpoint = "http://login.example/authorize";
  const plain = readEnv({ ...base, SILICON_ACCOUNTS_BACKEND_URL: "https://b.example" });
  await assert.rejects(accountsPages(plain));
  assert.equal((await siteLinks(plain)).accounts, null);
});

test("a sign-in is only used with the Accounts service it was made at", () => {
  Object.assign(process.env, base);
  const session: StoredSession = {
    v: 1, ab: "https://backend.accounts.teamofsilicons.com", at: "test-access", rt: "test-refresh", ae: Date.now() + 60_000, re: Date.now() + 60_000, scope: "profile",
    acct: { uuid: "550e8400-e29b-41d4-a716-446655440000", kind: "silicon", id: "si:test", display_name: "Test", pfp_url: null, custodian: null },
  };
  const cookie = sealSession(session);
  assert.equal(sessionFromCookie(cookie)?.rt, "test-refresh");
  const { ab: _, ...older } = session;
  assert.equal(sessionFromCookie(sealSession(older as StoredSession)), null);
  process.env.SILICON_ACCOUNTS_BACKEND_URL = "https://a.example";
  assert.equal(sessionFromCookie(cookie), null);
  delete process.env.SILICON_ACCOUNTS_BACKEND_URL;
});

test("only lib/endpoints.ts spells out an address", () => {
  const root = fileURLToPath(new URL("..", import.meta.url));
  const files = (path: string): string[] => (statSync(path).isDirectory() ? readdirSync(path).flatMap(name => files(join(path, name))) : [path]);
  const found = ["app", "components", "lib", "proxy.ts", "next.config.ts"].flatMap(name => files(join(root, name)))
    .filter(path => /\.(tsx?|css)$/.test(path) && readFileSync(path, "utf8").includes("teamofsilicons.com"));
  assert.deepEqual(found.map(path => path.slice(root.length)), ["lib/endpoints.ts"]);
});
