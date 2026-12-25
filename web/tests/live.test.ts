import test, { after, before, mock } from "node:test";
import assert from "node:assert/strict";
import { liveStore } from "../lib/stream/live";

const ROOM = "0192f3a0-7c41-7d2e-9a8b-3c4d5e6f7a8b";
const account = { uuid: "u", id: "c:ada", kind: "carbon" };
const track = { id: 1, name: "chat", mode: "reliable", content_type: null, session: "other", sender: account, via: "ws" };

/** The server's side of each WebSocket the page opened. */
class FakeSocket {
  static OPEN = 1;
  static all: FakeSocket[] = [];
  readyState = 1;
  sent: { t: string }[] = [];
  onopen?: () => void;
  onmessage?: (event: { data: string | ArrayBuffer }) => void;
  onclose?: () => void;
  constructor() {
    FakeSocket.all.push(this);
  }
  send(data: string) {
    this.sent.push(JSON.parse(data));
  }
  close() {
    this.readyState = 3;
  }
  say(message: object) {
    this.onmessage?.({ data: JSON.stringify(message) });
  }
  welcome() {
    this.onopen?.();
    this.say({ t: "welcome", session: "mine", you: account, room: { id: ROOM }, can_send: true, members: [], tracks: [track], token_expires_at: new Date(Date.now() + 3_600_000).toISOString() });
  }
  frame(text: string) {
    this.onmessage?.({ data: new Uint8Array([2, 0, 0, 0, 1, 0, 0, 0, 0, ...new TextEncoder().encode(text)]).buffer });
  }
}

let tokens = 0;
const settle = async () => {
  for (let i = 0; i < 20; i++) await Promise.resolve();
  await new Promise(resolve => setImmediate(resolve));
};
const shown = () => liveStore.snapshot(ROOM)?.items.map(item => (item.shown.kind === "text" ? item.shown.text : item.shown.kind));

before(() => {
  mock.timers.enable({ apis: ["setTimeout", "setInterval"] });
  Object.assign(globalThis, { WebSocket: FakeSocket });
  mock.method(globalThis, "fetch", async () => {
    tokens += 1;
    return Response.json({ access_token: `token-${tokens}`, expires_at: new Date(Date.now() + 3_600_000).toISOString(), account, api_url: "http://stream.test" });
  });
});
after(() => mock.reset());

test("a room is connected only while someone needs it live, and keeps its frames meanwhile", async () => {
  liveStore.watch(ROOM, false);
  await settle();
  assert.equal(FakeSocket.all.length, 0);

  // On screen: a card and the room's page share one connection.
  liveStore.watch(ROOM, true);
  liveStore.watch(ROOM, true);
  await settle();
  assert.equal(FakeSocket.all.length, 1);
  FakeSocket.all[0]!.welcome();
  FakeSocket.all[0]!.frame("one");
  mock.timers.tick(250);
  assert.equal(liveStore.snapshot(ROOM)?.state, "live");
  assert.deepEqual(shown(), ["one"]);

  // One of two leaves, then the last one glances away and back: still the same connection.
  liveStore.release(ROOM, true);
  mock.timers.tick(10_000);
  liveStore.release(ROOM, true);
  liveStore.watch(ROOM, true);
  mock.timers.tick(10_000);
  assert.ok(liveStore.session(ROOM));

  // Away for good: it leaves the room, and what it showed stays.
  liveStore.release(ROOM, true);
  mock.timers.tick(10_000);
  assert.equal(FakeSocket.all[0]!.sent.at(-1)?.t, "leave");
  assert.equal(liveStore.session(ROOM), null);
  assert.equal(liveStore.snapshot(ROOM)?.state, "connecting");
  assert.deepEqual(shown(), ["one"]);

  // Back again: a new connection adds to it.
  liveStore.watch(ROOM, true);
  await settle();
  assert.equal(FakeSocket.all.length, 2);
  FakeSocket.all[1]!.welcome();
  FakeSocket.all[1]!.frame("two");
  mock.timers.tick(250);
  assert.deepEqual(shown(), ["one", "two"]);

  liveStore.release(ROOM, true);
  liveStore.release(ROOM, false);
  mock.timers.tick(10_000);
  assert.equal(liveStore.snapshot(ROOM), null);
});

test("a refused sign-in is tried once more with a new token, then it is final", async () => {
  FakeSocket.all = [];
  liveStore.watch(ROOM, true);
  await settle();
  const before = tokens;
  const refuse = async (socket: FakeSocket) => {
    socket.say({ t: "kicked", reason: "unauthorized" });
    socket.onclose?.();
    mock.timers.tick(20_000);
    await settle();
  };
  FakeSocket.all[0]!.welcome();
  await refuse(FakeSocket.all[0]!);
  assert.equal(FakeSocket.all.length, 2);
  assert.equal(tokens, before + 1);
  await refuse(FakeSocket.all[1]!);
  assert.equal(FakeSocket.all.length, 2);
  assert.equal(liveStore.snapshot(ROOM)?.state, "closed");
  assert.equal(liveStore.snapshot(ROOM)?.detail, "unauthorized");
  liveStore.release(ROOM, true);
  mock.timers.tick(10_000);
});
