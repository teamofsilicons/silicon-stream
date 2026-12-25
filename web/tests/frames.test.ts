import test from "node:test";
import assert from "node:assert/strict";
import { indentJson, MAX_SHOWN_CHARS, show } from "../lib/stream/frames";
import { keepLatest, type Item } from "../lib/stream/live";
import type { Frame } from "../lib/stream/session";

const frame = (text: string, content_type: string | null = null): Frame => ({
  track: { id: 1, name: "chat", mode: "reliable", content_type, session: "s", sender: { uuid: "u", id: "c:ada", kind: "carbon" }, via: "ws" },
  payload: new TextEncoder().encode(text),
  lossy: false,
  seq: 0,
});

test("JSON is kept as sent, text stays text, and bytes that are not UTF-8 stay bytes", () => {
  assert.deepEqual(show(frame('{"a":1}')), { kind: "json", text: '{"a":1}' });
  assert.equal(indentJson('{"a":1}'), '{\n  "a": 1\n}');
  assert.deepEqual(show(frame("{not json")), { kind: "text", text: "{not json" });
  assert.equal(show({ ...frame(""), payload: new Uint8Array([0xff, 0xfe]) }).kind, "bytes");
});

test("a huge frame is cut for showing and never parsed", () => {
  const shown = show(frame(`[${"1,".repeat(MAX_SHOWN_CHARS)}1]`, "application/json"));
  assert.equal(shown.kind, "text");
  assert.ok(shown.kind === "text" && shown.text.length < MAX_SHOWN_CHARS + 40 && shown.text.endsWith("more characters)"));
});

test("a room keeps its latest 400 frames, and only the latest 12 pictures among them", () => {
  const item = (n: number, image: boolean): Item => ({
    n, wall: 0, track: frame("").track, size: 0, mine: false, shown: image ? { kind: "image", url: `blob:${n}`, type: "image/png" } : { kind: "text", text: "" },
  });
  const text = keepLatest(Array.from({ length: 450 }, (_, n) => item(n, false)));
  assert.deepEqual([text.kept.length, text.kept[0]?.n, text.kept.at(-1)?.n, text.dropped.length], [400, 50, 449, 50]);
  const mixed = keepLatest(Array.from({ length: 40 }, (_, n) => item(n, n % 2 === 0)));
  assert.equal(mixed.kept.filter(kept => kept.shown.kind === "image").length, 12);
  assert.equal(mixed.kept.length + mixed.dropped.length, 40);
  assert.deepEqual(mixed.kept.map(kept => kept.n), mixed.kept.map(kept => kept.n).sort((a, b) => a - b));
});
