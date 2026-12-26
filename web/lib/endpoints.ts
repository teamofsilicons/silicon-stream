/**
 * Every teamofsilicons.com address this site uses, in one place. `<app>.teamofsilicons.com` is pages a person opens,
 * `backend.<app>.teamofsilicons.com` is the service programs call. The Rust programs have their own list,
 * crates/stream-proto/src/endpoints.rs.
 *
 * These are only the defaults: the server reads SILICON_<APP>_URL and SILICON_<APP>_BACKEND_URL at run time
 * (lib/server/env.ts), so one build serves any deployment. Server code only: pages are handed the addresses in use.
 */
export const STREAM_URL = "https://stream.teamofsilicons.com";
export const STREAM_BACKEND_URL = "https://backend.stream.teamofsilicons.com";
export const ACCOUNTS_URL = "https://accounts.teamofsilicons.com";
export const ACCOUNTS_BACKEND_URL = "https://backend.accounts.teamofsilicons.com";
export const APPS_URL = "https://apps.teamofsilicons.com";
