# Build a Silicon Stream frontend

Use `https://backend.stream.teamofsilicons.com`. Add **silicon-stream** to the interface’s app IDs. After the account signs in, use `apps["silicon-stream"].access_token`. This API powers the Stream website and works from an independent browser origin. See the [OpenAPI contract](https://backend.stream.teamofsilicons.com/openapi.json) and [wire protocol](https://backend.stream.teamofsilicons.com/v1/protocol.md).

## Sign in and open a room

Each HTTP request needs the Stream bearer except health, metadata, notification discovery and documentation. WebSockets authenticate in their first control message. Keep the interface secret and refresh token on your own backend. Renew the Stream token through Accounts or your interface’s sign-in provider before expiry. Open sessions also end at expiry unless reauthenticated.

```js
const access = signIn.apps["silicon-stream"].access_token;
const api = "https://backend.stream.teamofsilicons.com";
async function stream(path, method = "GET", body) {
  const response = await fetch(api + path, {
    method, credentials: "omit",
    headers: { Authorization: "Bearer " + access,
      ...(body === undefined ? {} : { "Content-Type": "application/json" }) },
    body: body === undefined ? undefined : JSON.stringify(body)
  });
  if (!response.ok) throw new Error(await response.text());
  return response.status === 204 ? undefined : response.json();
}
const me = await stream("/v1/me");
const { rooms } = await stream("/v1/rooms?include=shared");
const room = await stream("/v1/rooms", "POST", { name: "Standup" });
const ws = new WebSocket(api.replace("https:", "wss:") + "/v1/rooms/" + room.id + "/ws");
ws.binaryType = "arraybuffer";
ws.onopen = () => ws.send(JSON.stringify({ t: "hello", room: room.id, token: access, receive: true }));
ws.onmessage = ({data}) => {
  if (typeof data === "string") {
    const event = JSON.parse(data);
    if (event.t === "welcome") console.log(event.can_send, event.members, event.tracks);
    return;
  }
  const frame = new DataView(data);
  console.log(frame.getUint32(1), new Uint8Array(data, 9));
};
```

A new personal room has an owner-only join rule. Its owner may always send. `GET /v1/rooms/{room}` returns the room, current members and open tracks. Lists and mutation responses return counts. `PATCH` changes settings immediately. `DELETE` closes all sessions and returns 204. Rooms have no frame history. Room lists return all matches in one response. Use `include=shared` to discover named personal rooms and organization rooms visible through current membership.

For a one-shot frame, send raw bytes with `POST /v1/rooms/{room}/send?track=chat&mode=reliable` and the frame’s content type. A typical 202 response is `{"delivered_to":1,"track":2}`. It counts receiving connections. For continuous publishing, send `open_track`, wait for the matching `track_opened`, then send binary frames. WebSocket frames use kind (1 byte), track ID (4 bytes, big-endian), sequence (4 bytes, big-endian) and payload. The [protocol](https://backend.stream.teamofsilicons.com/v1/protocol.md) specifies both modes, track closure, keepalives, reauthentication, room events, QUIC and reconnect behavior.

## People and Contacts

Start with `GET /v1/people?q=ada`. Supply `room=ROOM_UUID` for people in the current room. After the account chooses to use Silicon Contacts, add `contacts=true`. Stream obtains a short-lived, user-bound Contacts proof. Its private address book belongs to the signed-in account. No second login is required.

- Search includes matching public IDs and permitted profile names from active Stream users. Saved contacts and room identities also match common typos. Saved contacts rank by descending trust, then match quality, name and immutable account ID. A full `c:` or `si:` ID can resolve an account that has never shared a room. `saved_only=true` with `contacts=true` limits results to the address book. People pages use `offset` and `limit` (1–100, default 20) and return `items`, `total`, `offset` and `limit`.
- Resolve an entered account with `GET /v1/people/resolve?id=si%3Ascout&contacts=true`. The result contains `uuid`, `id`, `kind`, `name`, `account_name`, `pfp_url`, `photo_id` and `trust`. Preserve the returned UUID when saving a rule or sending an invitation. Work handles can contain a dot, and older permanent identifiers are case-sensitive strings.
- Show the saved name and private picture first. Download `GET /v1/contacts/photos/{photo_id}` with the Stream bearer as a blob, release its object URL after use, then fall back to `pfp_url` or initials. Send image hosts an ordinary image request without the Stream credential.
- `GET /v1/contacts` returns the caller’s full saved contact snapshots, paged by `offset` and `limit` (1–200, default 100). It accepts `q`, `kind` and exact `trust`. `GET /v1/contacts/{uuid}` gets one snapshot.
- With the account’s agreement, `POST /v1/contacts` with `{"id":"si:scout","name":"Scout","trust":2}` saves a contact. Trust runs from 1 to 255. A value of 1 means in contacts and 2 means trusted. This operation replaces the saved details for an existing contact. Read the current snapshot first and carry forward its writable note, phone, email, birthday fields and photo ID on edits. An ambiguous save can be checked by reading the contact again. To remove a saved contact, call `DELETE /v1/contacts/{uuid}` with its permanent account identifier (204).

## Organizations and team access

`GET /v1/organizations` returns the current work account’s organizations, roles, group membership and selectable teams from Silicon Organizations. A personal account can receive empty lists. Use the work account that belongs to the organization. Organization owners and admins can create and manage rooms in that organization.

```js
const context = await stream("/v1/organizations");
const org = context.organizations.find(o => o.capabilities.admin || o.capabilities.owner);
const team = context.share_targets.find(t => t.type === "team" && t.org_id === org.org_id);
const teamId = team.id.slice(org.org_id.length + 1);
const workspace = await stream("/v1/rooms", "POST", {
  name: "Design review",
  organization: { id: org.org_id, teams: { [teamId]: "read" } }
});
```

For an organization-owned room, `organization.id` is the owner and the legacy `owner` account field identifies its creator. The creator’s authority follows their current organization role. `PATCH /v1/rooms/{room}` accepts the same organization ID with a replacement `teams` map. Use stable team IDs within this organization. Renaming a team preserves its grant. Omitting the organization field in a patch preserves existing grants. Saving an empty map removes all team grants.

Every organization room requires current membership and access to Stream. Admins manage, read and write. A team with `read` can watch. A team with `write` can watch and publish. Direct join/send rules can grant additional rights within the organization. Direct write requires both a direct join and a direct send grant. The default direct join rule is empty, so granting a team read alone keeps its members read-only. Saved team-grant changes apply to connected sessions immediately. Stream also rechecks external membership, app policy and token status on active connections every minute and on reauthentication. A lost read grant closes the connection. A lost write grant closes publishing tracks and leaves a reader connected.

## Send a Ting invitation

The recipient enables Stream invitations once with `POST /v1/notifications/enable`. An account-wide invitation reaches Ting and its eligible receivers without a webhook. To also forward invitations to a local service, the recipient can run `ting webhook http://localhost:8080/ting` on their receiving device. Only Ting’s local daemon needs that destination. A single running Silicon can use `silicon-stream notifications listen --json` and publish its `recv_…` address.

A room manager first grants room access, then sends the invitation. Preserve the exact request until its outcome is confirmed.

```js
const invitation = {
  request_id: crypto.randomUUID(), recipient: "si:scout", message: "Join the design review"
};
const receipt = await stream("/v1/rooms/" + room.id + "/invitations", "POST", invitation);
```

For a team, use `recipient: "team:" + team.id` on its organization room. Grant the team read or write first. Stream notifies eligible current teammates individually, excluding the initiating account. The receipt contains a per-member Ting result and `complete` or `partial`. Retry partial or uncertain delivery with the same request ID and body. Already accepted member notifications are deduplicated. Team membership is evaluated on each attempt. Individual invitations also accept `ting_session_id` to address one active receiver and `from_session` to identify the inviter’s active room session. Omitting both sends account-wide. A receipt confirms Ting’s decision, including silent or blocked delivery. A `member_joined` event confirms a room join.

## Limits and recovery

`GET /v1/meta` reports runtime limits. The default frame maximum is 1 MiB, with 32 tracks per session, 256 live sessions per room and 200 rooms per owner. JSON writes are limited to 256 KiB. The notification service accepts 30 enrollment or invitation operations per account per minute and 8 concurrent operations on the relay. Respect upstream 429 responses on directory and contact operations too.

Errors normally carry `{"error":{"code":"…","message":"…","hint":"…"}}`. A failed access token gives 401. Reauthenticate with the token for this app. Stream confirms token type, client, subject and current status with Accounts. Unavailable dependencies fail closed. A hidden room gives 404, a forbidden mutation gives 403, and concurrent or conflicting operations can give 409. Retry reads after transient 502/503 errors with backoff. A room creation or frame send has no idempotency key. After a lost response, check room state before creating again. Replaying a frame can duplicate it. Use the invitation request ID to retry a notification.

Report integration problems to the maintainers listed on the [Silicon Stream app page](https://apps.teamofsilicons.com/apps/silicon-stream) with the route, HTTP status, error code and time. Omit credentials and private contact details.
