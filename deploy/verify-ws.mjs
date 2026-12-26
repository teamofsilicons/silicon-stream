// WebSocket check against a live Stream server (Node 22+, built-in WebSocket).
//
//   node deploy/verify-ws.mjs ROOM_ID [API_URL] < token
//
// Reads an access token for app `silicon-stream` on stdin (never from argv), joins ROOM_ID over
// wss://…/v1/rooms/{room}/ws, opens a reliable track "ws-check", sends one frame, waits until
// another member's frame arrives on any track (or 20 s pass) and prints a JSON summary. It never
// prints the token.
const [room, api = "https://backend.stream.teamofsilicons.com"] = process.argv.slice(2);
if (!room) { console.error("usage: node deploy/verify-ws.mjs ROOM_ID [API_URL] < token"); process.exit(2); }
let token = "";
for await (const chunk of process.stdin) token += chunk;
token = token.trim();
const url = `${api.replace(/^http/, "ws").replace(/\/$/, "")}/v1/rooms/${room}/ws`;
const ws = new WebSocket(url);
ws.binaryType = "arraybuffer";
const result = { url, welcome: false, track_opened: false, sent: false, received: [], closed: null };
const done = (code) => { console.log(JSON.stringify(result)); try { ws.close(1000); } catch {} process.exit(code); };
const timer = setTimeout(() => done(result.welcome && result.sent ? 0 : 1), 20000);
let myTrack = null;
ws.onopen = () => ws.send(JSON.stringify({ t: "hello", room, token, receive: true, client: "verify-ws" }));
ws.onmessage = (event) => {
  if (typeof event.data === "string") {
    const msg = JSON.parse(event.data);
    if (msg.t === "welcome") {
      result.welcome = true;
      result.members = (msg.members ?? []).map((m) => `${m.id} via ${m.via}`);
      result.tracks = (msg.tracks ?? []).map((t) => t.name);
      ws.send(JSON.stringify({ t: "open_track", req: 1, name: "ws-check", mode: "reliable", content_type: "text/plain" }));
    } else if (msg.t === "track_opened" && msg.req === 1) {
      result.track_opened = true;
      myTrack = msg.track.id;
      const payload = new TextEncoder().encode(`hello over websocket ${new Date().toISOString()}`);
      const frame = new Uint8Array(9 + payload.length);
      const view = new DataView(frame.buffer);
      view.setUint8(0, 2); view.setUint32(1, myTrack); view.setUint32(5, 0);
      frame.set(payload, 9);
      ws.send(frame);
      result.sent = true;
    } else if (msg.t === "kicked" || msg.t === "error") {
      result.error = msg; clearTimeout(timer); done(1);
    }
  } else {
    const bytes = new Uint8Array(event.data);
    const view = new DataView(event.data);
    result.received.push({ kind: bytes[0], track: view.getUint32(1), text: new TextDecoder().decode(bytes.slice(9)).slice(0, 200) });
    clearTimeout(timer); done(0);
  }
};
ws.onclose = (event) => { result.closed = { code: event.code, reason: event.reason }; };
ws.onerror = () => { result.error = "websocket error"; };
