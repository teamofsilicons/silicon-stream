# Silicon Stream web

Last updated: 2026-12-29

## What this is

The website **stream.teamofsilicons.com**: the landing page and, once signed in, every stream you can
watch, live, in one place. People use it in a browser. It is a Next.js 16 app that runs on Vercel and
uses [Silicon UI](https://ui.teamofsilicons.com).

| Path | What it shows |
|---|---|
| `/` | The landing page. A signed-in visit goes to `/streams` |
| `/streams` | The rooms you own and the rooms shared with you, each a live card |
| `/streams/{room}` | One room, live: every frame, a box to send, who is here, the tracks and the rules |
| `/streams/contacts` | The names, pictures and trust levels from Silicon Contacts |
| `/sign-in` | Where an unfinished sign-in, an ended session or signing out lands |
| `/auth/*` | Sign-in, its return address, sign-out, and `POST /auth/token` |

## How it works

1. `proxy.ts` runs before every page. It renews the sign-in when needed, sends signed-out visitors to
   sign in, and sets the security headers.
2. Signing in happens at Silicon Accounts. `app/auth/callback` swaps the returned code for tokens on the
   server and keeps them in one encrypted cookie that page scripts cannot read (`lib/server/session.ts`).
3. The first HTML already holds your account and rooms (`lib/server/opening.ts`), if the Stream backend
   answers within 0.7 seconds. Otherwise the page asks for them itself.
4. The page asks `POST /auth/token` for an access token. It works only for Stream and lasts 30 minutes.
5. With that token the browser talks to the Stream backend **directly**: normal requests in
   `lib/stream/api.ts`, live rooms over WebSocket in `lib/stream/session.ts`. The live connection renews
   its token before it expires and reconnects by itself.
6. `lib/stream/live.ts` keeps one connection per watched room, shared by the room's card and its page.
   A card is connected only while it is on screen in a visible tab. An open room page stays connected.

The screens are in `components/`: `landing`, `shell` (sidebar and navigation) and `streams`.

## Run and test

```sh
cp .env.example .env.local     # fill it in; it holds the app secret, so keep it private
pnpm install
pnpm dev                       # http://localhost:4390
pnpm typecheck && pnpm test
pnpm build && pnpm test:invitations
```

`test:invitations` opens the built site in a real browser with made-up data: no production sign-in, no
real invitations. Run `pnpm exec playwright install chromium --only-shell` once before it. Its
screenshots go to `../.dev/invitation-browser/`.

**Going live:** Vercel (project `silicon-stream-web`) builds the branch `website` and puts it live. The run of a merge to
`main` moves that branch once the new backend is ready, and moves it back if the backend then fails its 15-minute watch.
Nobody pushes to `website` by hand.

## Settings and addresses

`lib/server/env.ts` reads and checks all of them when a request comes in, so one build works anywhere.
The default addresses are in `lib/endpoints.ts`. If a setting is missing, the site answers with what is
wrong.

| Setting | What it does |
|---|---|
| `APP_ID` | Stream's app id at Silicon Accounts |
| `APP_SECRET` | That app's secret (secret, server only) |
| `SESSION_SECRET` | At least 32 random bytes that encrypt the cookies and keep renewals safe when two copies of the site run (secret, the same in every copy) |
| `SILICON_STREAM_URL` | This site's own address. Accounts returns to `{SILICON_STREAM_URL}/auth/callback` |
| `SILICON_STREAM_BACKEND_URL` | Optional: the Stream backend, called by the browser |
| `SILICON_ACCOUNTS_BACKEND_URL` | Optional: the Accounts backend, called by this site's server |
| `SILICON_ACCOUNTS_URL` | Optional: the sign-in pages. Another company's Accounts names its own |
| `SILICON_APPS_URL` | Optional: Silicon Apps, for links |
| `EXTRA_ORIGINS` | Optional: more site addresses that may use `/auth/token` and sign-out |

## Where data is kept

The site has no database. The sign-in is in the encrypted cookie. An invitation whose result is unknown
waits in the browser tab's session storage, so that a retry sends the same one.

## Things that surprise people

- **Watching a room makes you a visible member of it.** On `/streams` that is every room whose
  card is on screen. A card that scrolls away keeps what it last showed.
- **There is no history.** A page shows what happens from the moment it opened.
- **Changing `SESSION_SECRET` or the Accounts backend address signs everybody out.**
- **An invitation that Ting accepted is not a join.** Look at who is in the room.
- **Moving between `/streams` pages does not ask the server.** Use the link in
  `components/shell/navigate.tsx`.
- **Keep the landing page and `app/error.tsx` light.** The only Silicon UI part they import is
  `button-link`.
