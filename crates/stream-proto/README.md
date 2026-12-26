# silicon-stream-proto

Last updated: 2026-12-26

## What this is

The Silicon Stream wire protocol in Rust: the JSON of the HTTP API, the control messages of a live
session, and the binary layout of frames. The server, the `silicon-stream` package and the CLI all
use this crate, so they cannot disagree about the format. It opens no connections and keeps no state.

The same protocol for other languages is in [docs/PROTOCOL.md](../../docs/PROTOCOL.md).

## How it works

A live session has two kinds of traffic:

- **Control messages** are JSON objects with a `"t"` field (`hello`, `welcome`, `open_track`, …).
  Over QUIC each has a 4-byte length in front; over WebSocket each is one text message.
- **Frames** are the data being streamed: a small binary header (track number, sequence number) and
  then the bytes, untouched.

| File | What it holds |
|---|---|
| `src/msg.rs` | Every control message: `ClientMsg` (client to server) and `ServerMsg` (server to client) |
| `src/codec/control.rs`, `src/codec/data.rs` | Turning control messages and frames into bytes and back |
| `src/types.rs` | The JSON of the HTTP API: rooms, members, tracks, limits, errors |
| `src/rule.rs` | Access rules (`join`, `send`) and their command-line form, such as `only:si:alice,c:bob` |
| `src/account.rs` | Accounts: uuid, `c:id` / `si:id`, Carbon or Silicon |
| `src/invitations.rs` | Invitations sent through Ting |
| `src/validate.rs` | Checks for names, content types, rule sizes and account ids |
| `src/error.rs` | The error codes used on the wire |
| `src/consts.rs` | Version, default ports, limits and timeouts |
| `src/endpoints.rs` | Every default address the Rust programs use |

## Run and test

It is a library, so there is nothing to start.

```sh
cargo test --locked -p silicon-stream-proto
```

`tests/protocol_doc.rs` checks the examples in `docs/PROTOCOL.md` against this code, byte for byte.
Change the protocol here and the document in the same commit, or that test fails.

## Settings and addresses

It reads no settings. `src/endpoints.rs` holds the default addresses of Stream, Accounts, Contacts and
Organizations. The server, the package and the CLI start from them, and nothing else spells one out. The
website has its own list in `web/lib/endpoints.ts`.

## Where data is kept

Nowhere.

## Things that surprise people

- **All numbers in binary headers are big-endian.**
- **An unknown control message is not an error.** It decodes as `Unknown`, so an older client keeps
  working when the server learns something new.
- **The two directions have different size limits:** 64 KiB for a control message from a client, 4 MiB
  from the server, because a `welcome` carries the whole room.
- **A token stops working the second it expires.** `TOKEN_GRACE` is zero.
