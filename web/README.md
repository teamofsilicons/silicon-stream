# Silicon Stream web

Room owners can send Ting invitations from **Invite** at the top of the room. Recipients opt in from
**Enable notifications** on Streams. The advanced invitation control targets one Ting
receiver; optional source-session context refers to the current Stream room connection.
Pending invitations are saved per account/room in tab session storage and retried with the
same operation ID. Ting acceptance, silence, and blocking are shown separately from joining.

Validation: `pnpm test`, `pnpm build`, then `pnpm test:invitations`. The browser test uses
Playwright (`pnpm exec playwright install chromium --only-shell` once), a local Next server,
synthetic sealed sessions and intercepted API/WebSocket fixtures. It never signs into
production or sends real notifications. Desktop/mobile screenshots go in
`../.dev/invitation-browser/`. It checks targeted sending, exact retries across reloads,
silent receipts, multiple room sessions of one account, and explicit recipient opt-in.

The website at **stream.teamofsilicons.com**: the landing page, and (signed in) every stream you can
watch, live, in one place. Next.js 16, React 19, [Silicon UI](https://ui.teamofsilicons.com) 0.9.0 from npm
(`@teamofsilicons/silicon-ui`, as Silicon Accounts uses it). It looks like Silicon Accounts: the same tokens
(`styles/tokens.css`), squircles and base styles, the Allo font (`assets/fonts/allo`, cut down; its README has
the recipe), Silicon UI's `AppShell` and `PageBar` around the app, and a landing page set like the Accounts one.
Light only, like it.

| Path | What |
|---|---|
| `/` | The landing page; a signed-in visit goes to `/streams` |
| `/streams` | **Streams**: every room you own or whose join rule names you (`GET /v1/rooms?include=shared`), in Your rooms and Shared with you, each a live card (its last two minutes drawn in dots, or the latest picture; who is here; the latest frame). The sidebar lists the rooms too, and ⌘K finds any of them |
| `/streams/{room}` | One room, live: every frame as it arrives (text, JSON, images, bytes) in a card with a composer at its foot; beside it who is here, the tracks, the rules, the terminal way in, and delete for the owner; settings and Invite for the owner |
| `/streams/contacts` | The names, pictures and trust levels Stream reads from Silicon Contacts |
| `/sign-in` | Where a sign-in that did not finish, an ended session and signing out land |
| `/auth/*` | Sign-in (Silicon Accounts hosted sign-in, PKCE, code exchanged server side), sign-out (revokes), and `POST /auth/token` |

## How it talks to Stream

The site is a small BFF for sign-in only (adapted from Silicon Write's web): the Silicon Accounts tokens
live in one sealed, httpOnly cookie. Silicon Stream's API takes bearer tokens and a WebSocket session
carries its token in `hello`, so pages get the access token from **same-origin** `POST /auth/token`
(refreshed when under 5 minutes are left) and talk to the API **directly**: REST with CORS, rooms over
`wss://…/v1/rooms/{room}/ws` (`lib/stream/session.ts`, which re-authenticates before expiry and
reconnects). The token is for the `silicon-stream` app only and lasts 30 minutes. The CSP allows connections to
this site and to `STREAM_API_URL` only.

Every watched room is one WebSocket session shared by its card and its page (`lib/stream/live.ts`),
batched to one render per animation frame. The home connects the cards on screen and lets go of
them when they scroll away or the tab is hidden; an open room page stays connected. Watching a room makes you a
visible member of it; nothing is stored, so a page shows what happens from the moment it opened.

## What keeps it fast

- The account and the room list come with the first HTML (`lib/server/opening.ts`; 700 ms at most, then the page asks itself).
- `/streams/*` is one route. Links inside it (`components/shell/navigate.tsx`) change the address without asking the server.
- Dialogs, the room page and contacts load when first wanted; the room's code is fetched ahead after a second.
- The landing page is server-rendered and must stay free of Silicon UI components that animate: any one of them, `Badge`
  and `Button` included, brings a 45 KB library. `app/error.tsx` loads with every page, so the same goes for it.

## Run it

```sh
pnpm install
cp .env.example .env.local     # then fill it in (it holds the app secret: keep it private)
pnpm dev                       # http://localhost:4390
pnpm typecheck && pnpm build
```

## Environment

| Variable | |
|---|---|
| `APP_ID` | `silicon-stream` |
| `APP_SECRET` | the `silicon-stream` app's secret (`sa_app_…`); server only |
| `SESSION_SECRET` | 32+ random bytes; seals the cookies |
| `ACCOUNTS_URL` | `https://accounts.teamofsilicons.com` |
| `ACCOUNTS_API_URL` | optional, server-to-server Accounts URL (default `ACCOUNTS_URL`) |
| `STREAM_API_URL` | Silicon Stream as browsers reach it: `https://api.stream.teamofsilicons.com` |
| `PUBLIC_URL` | this site's origin; Accounts redirects to `{PUBLIC_URL}/auth/callback` |

## Deploy

Vercel project `silicon-stream-web`, production environment variables
as above (the two secrets marked sensitive), domain `stream.teamofsilicons.com` (DNS `A` → `76.76.21.21`,
owned by `deploy/dns.py`). `vercel deploy --prod` from this directory.
