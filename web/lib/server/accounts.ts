/**
 * Where Silicon Accounts' own pages are. SILICON_ACCOUNTS_URL says so (for Silicon's own Accounts it has a default);
 * for any other Accounts the service itself does, in its /.well-known/openid-configuration, so whoever runs one sets
 * SILICON_ACCOUNTS_BACKEND_URL and nothing else.
 */
import { LOOPBACK, serverEnv, type ServerEnv } from "./env";

export interface AccountsPages {
  /** The hosted sign-in (the authorization endpoint). */
  signIn: string;
  /** Where a person manages their account. */
  home: string;
}

/** Other sites this one links to; `accounts` is null while Silicon Accounts cannot say where its pages are. */
export interface SiteLinks {
  store: string;
  accounts: string | null;
}

const KEEP_MS = 60 * 60_000;
let known: { backend: string; until: number; pages: AccountsPages } | null = null;

/** Throws when Silicon Accounts has to be asked and does not answer properly. */
export async function accountsPages(env: ServerEnv = serverEnv()): Promise<AccountsPages> {
  if (env.accountsUrl) return { signIn: `${env.accountsUrl}/authorize`, home: env.accountsUrl };
  if (known && known.backend === env.accountsBackendUrl && known.until > Date.now()) return known.pages;
  const response = await fetch(`${env.accountsBackendUrl}/.well-known/openid-configuration`, {
    headers: { Accept: "application/json" },
    cache: "no-store",
    redirect: "error",
    signal: AbortSignal.timeout(3_000),
  });
  if (!response.ok) throw new Error(`Silicon Accounts answered HTTP ${response.status} for its openid-configuration.`);
  const signIn = new URL(String(((await response.json()) as { authorization_endpoint?: unknown }).authorization_endpoint));
  if (signIn.protocol !== "https:" && !(signIn.protocol === "http:" && LOOPBACK.has(signIn.hostname))) {
    throw new Error("Silicon Accounts names a sign-in page that is not https.");
  }
  const pages = { signIn: signIn.href, home: signIn.origin };
  known = { backend: env.accountsBackendUrl, until: Date.now() + KEEP_MS, pages };
  return pages;
}

export async function siteLinks(env: ServerEnv = serverEnv()): Promise<SiteLinks> {
  const accounts = await accountsPages(env).then(pages => pages.home, () => null);
  return { store: `${env.appsUrl}/apps/silicon-stream`, accounts };
}
