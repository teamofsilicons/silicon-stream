/**
 * The signed-in account as the site may show it, shared by the server (the sealed session) and the browser (the shell,
 * the account menu). It comes from the token response's `account` and is renewed with every refresh.
 */
export type AccountKind = "carbon" | "silicon";

export interface SessionAccount {
  /** Permanent, case-sensitive key (the JWT `sub`). Key everything on it. */
  uuid: string;
  kind: AccountKind;
  /** The current public id, `c:handle` or `si:handle`. It can change: show it, never key on it. */
  id: string;
  display_name: string;
  /** The profile photo (Iris or Silicon Accounts); null shows initials. */
  pfp_url: string | null;
  /** A Silicon's custodian (a Carbon). */
  custodian: { uuid: string; id: string } | null;
}
