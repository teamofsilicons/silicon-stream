//! Every teamofsilicons.com address the Silicon Stream programs use, in one place.
//!
//! The name says what an address is: `<app>.teamofsilicons.com` is pages a person opens, and
//! `backend.<app>.teamofsilicons.com` is the service programs call. The website has its own
//! list, `web/lib/endpoints.ts`.
//!
//! These are only the defaults. Each one can be changed without a new build: a command-line
//! flag wins, then the environment (`SILICON_<APP>_BACKEND_URL` for a service,
//! `SILICON_<APP>_URL` for pages), then the CLI's saved setting. Silicon Ting has no default:
//! a server without `SILICON_TING_BACKEND_URL` runs without invitations.

/// Silicon Stream's website, where invitation links lead.
pub const STREAM_URL: &str = "https://stream.teamofsilicons.com";
/// Silicon Stream's service: the HTTP API and WebSocket. `GET /v1/meta` there names the QUIC
/// host.
pub const STREAM_BACKEND_URL: &str = "https://backend.stream.teamofsilicons.com";
/// Silicon Accounts' service. Its `/.well-known/openid-configuration` names the rest: the
/// issuer tokens carry, the signing keys and the sign-in page.
pub const ACCOUNTS_BACKEND_URL: &str = "https://backend.accounts.teamofsilicons.com";
/// Silicon Contacts' service.
pub const CONTACTS_BACKEND_URL: &str = "https://backend.contacts.teamofsilicons.com";
/// Silicon Organizations' service.
pub const ORGANIZATIONS_BACKEND_URL: &str = "https://backend.organizations.teamofsilicons.com";
