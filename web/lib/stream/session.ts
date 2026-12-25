/**
 * One live session in one room over Silicon Stream's WebSocket transport (docs/PROTOCOL.md §8): `hello` with the access
 * token, the room's control messages as events, frames in and out as binary messages
 * ([kind u8: 1 lossy | 2 reliable][track u32 BE][seq u32 BE][payload]).
 *
 * It re-authenticates before the token expires (`reauth`), and reconnects after a dropped connection, a server restart
 * or `too_slow` (backing off up to 15 s). It stops for good when the room is gone or no longer lets this account in.
 */
import { SignedOutError, streamToken } from "./token";
import type { Member, TrackInfo, Welcome } from "./types";

export type SessionState = "connecting" | "live" | "reconnecting" | "closed";

export interface Frame {
  track: TrackInfo;
  payload: Uint8Array;
  lossy: boolean;
  seq: number;
}

export interface RoomEvents {
  state?(state: SessionState, detail?: string): void;
  welcome?(welcome: Welcome): void;
  trackOpened?(track: TrackInfo, mine: boolean): void;
  trackClosed?(id: number, reason: string): void;
  memberJoined?(member: Member): void;
  memberLeft?(session: string, reason: string): void;
  accessChanged?(canSend: boolean): void;
  frame?(frame: Frame): void;
}

/** Kicks after which reconnecting cannot help. */
const FINAL = new Set(["not_found", "access_removed", "room_deleted", "too_many_sessions", "protocol_error", "room_full"]);
const CLIENT = "silicon-stream-web/0.2.0";
const REAUTH_AHEAD_MS = 150_000;

export class RoomSession {
  private ws: WebSocket | null = null;
  private tracks = new Map<number, TrackInfo>();
  private opens = new Map<number, { resolve: (track: TrackInfo) => void; reject: (error: Error) => void }>();
  private nextReq = 1;
  private stopped = false;
  private finalReason: string | null = null;
  private failures = 0;
  private unauthorizedOnce = false;
  private reauthTimer: ReturnType<typeof setTimeout> | null = null;
  private retryTimer: ReturnType<typeof setTimeout> | null = null;
  private encoder = new TextEncoder();
  /** This session's id once welcomed. */
  session: string | null = null;
  canSend = false;

  constructor(
    readonly room: string,
    private events: RoomEvents,
    private options: { receive?: boolean } = {},
  ) {}

  start(): this {
    void this.connect();
    return this;
  }

  /** Open tracks of others (and our own), by id. */
  get openTracks(): TrackInfo[] {
    return [...this.tracks.values()];
  }

  private async connect() {
    if (this.stopped) return;
    this.events.state?.(this.failures ? "reconnecting" : "connecting");
    let token;
    try {
      token = await streamToken(this.unauthorizedOnce);
    } catch (error) {
      if (error instanceof SignedOutError) return;
      this.retry();
      return;
    }
    if (this.stopped) return;
    const url = `${token.apiUrl.replace(/^http/, "ws")}/v1/rooms/${encodeURIComponent(this.room)}/ws`;
    let ws: WebSocket;
    try {
      ws = new WebSocket(url);
    } catch {
      this.retry();
      return;
    }
    ws.binaryType = "arraybuffer";
    this.ws = ws;
    ws.onopen = () => ws.send(JSON.stringify({ t: "hello", token: token.accessToken, room: this.room, receive: this.options.receive ?? true, client: CLIENT }));
    ws.onmessage = event => {
      if (this.ws !== ws) return;
      if (typeof event.data === "string") {
        let message: Record<string, unknown>;
        try {
          message = JSON.parse(event.data) as Record<string, unknown>;
        } catch {
          return;
        }
        this.control(message);
      } else {
        this.binary(new Uint8Array(event.data as ArrayBuffer));
      }
    };
    ws.onclose = event => {
      if (this.ws !== ws) return;
      this.ws = null;
      this.session = null;
      this.clearReauth();
      for (const open of this.opens.values()) open.reject(new Error("The connection closed."));
      this.opens.clear();
      this.tracks.clear();
      if (this.stopped) return this.events.state?.("closed");
      if (this.finalReason) return this.events.state?.("closed", this.finalReason);
      if (event.code === 4000 && event.reason === "unauthorized" && this.unauthorizedOnce) {
        this.finalReason = "unauthorized";
        return this.events.state?.("closed", "unauthorized");
      }
      this.retry();
    };
  }

  private retry() {
    if (this.stopped) return;
    this.failures += 1;
    this.events.state?.("reconnecting");
    const delay = Math.min(15_000, 1000 * 2 ** Math.min(this.failures - 1, 4)) * (0.8 + Math.random() * 0.4);
    this.retryTimer = setTimeout(() => void this.connect(), delay);
  }

  private control(m: Record<string, unknown>) {
    switch (m.t) {
      case "welcome": {
        const welcome = m as unknown as Welcome;
        this.failures = 0;
        this.unauthorizedOnce = false;
        this.session = welcome.session;
        this.canSend = welcome.can_send;
        this.tracks = new Map(welcome.tracks.map(track => [track.id, track]));
        this.scheduleReauth(welcome.token_expires_at);
        this.events.welcome?.(welcome);
        this.events.state?.("live");
        break;
      }
      case "track_opened": {
        const track = m.track as TrackInfo;
        this.tracks.set(track.id, track);
        const req = typeof m.req === "number" ? m.req : null;
        if (req !== null) {
          this.opens.get(req)?.resolve(track);
          this.opens.delete(req);
        }
        this.events.trackOpened?.(track, req !== null);
        break;
      }
      case "track_closed":
        this.tracks.delete(m.track as number);
        this.events.trackClosed?.(m.track as number, String(m.reason ?? "closed"));
        break;
      case "member_joined":
        this.events.memberJoined?.(m.member as Member);
        break;
      case "member_left":
        this.events.memberLeft?.(String(m.session), String(m.reason ?? "left"));
        break;
      case "access_changed":
        this.canSend = Boolean(m.can_send);
        this.events.accessChanged?.(this.canSend);
        break;
      case "reauthed":
        this.scheduleReauth(String(m.token_expires_at));
        break;
      case "error": {
        const code = String(m.code ?? "error");
        const message = String(m.message ?? "");
        if (typeof m.req === "number") {
          this.opens.get(m.req)?.reject(new Error(message || code));
          this.opens.delete(m.req);
        }
        break;
      }
      case "kicked": {
        const reason = String(m.reason ?? "kicked");
        if (FINAL.has(reason)) this.finalReason = reason;
        if (reason === "unauthorized") this.unauthorizedOnce = true;
        break;
      }
    }
  }

  private binary(data: Uint8Array) {
    if (data.length < 9) return;
    const view = new DataView(data.buffer, data.byteOffset, data.byteLength);
    const kind = view.getUint8(0);
    const id = view.getUint32(1);
    const track = this.tracks.get(id);
    if (!track) return;
    this.events.frame?.({ track, payload: data.subarray(9), lossy: kind === 1, seq: view.getUint32(5) });
  }

  private scheduleReauth(expiresAt: string) {
    this.clearReauth();
    const wait = Math.max(10_000, Date.parse(expiresAt) - Date.now() - REAUTH_AHEAD_MS);
    this.reauthTimer = setTimeout(async () => {
      try {
        const token = await streamToken();
        this.ws?.send(JSON.stringify({ t: "reauth", token: token.accessToken }));
      } catch {
        // The next try comes with a reconnect; the server allows 30 s of grace after expiry.
      }
    }, wait);
  }

  private clearReauth() {
    if (this.reauthTimer) clearTimeout(this.reauthTimer);
    this.reauthTimer = null;
  }

  /** Opens a track of this session's own (needs send permission). */
  openTrack(name: string, mode: "lossy" | "reliable", contentType?: string): Promise<TrackInfo> {
    const ws = this.ws;
    if (!ws || !this.session) return Promise.reject(new Error("Not connected."));
    const req = this.nextReq++;
    return new Promise((resolve, reject) => {
      this.opens.set(req, { resolve, reject });
      ws.send(JSON.stringify({ t: "open_track", req, name, mode, ...(contentType ? { content_type: contentType } : {}) }));
    });
  }

  /** Sends one frame on one of this session's tracks. */
  send(track: TrackInfo, payload: Uint8Array | string): boolean {
    const ws = this.ws;
    if (!ws || ws.readyState !== WebSocket.OPEN) return false;
    const body = typeof payload === "string" ? this.encoder.encode(payload) : payload;
    const frame = new Uint8Array(9 + body.length);
    const view = new DataView(frame.buffer);
    view.setUint8(0, track.mode === "lossy" ? 1 : 2);
    view.setUint32(1, track.id);
    view.setUint32(5, 0);
    frame.set(body, 9);
    ws.send(frame);
    return true;
  }

  /** Leaves the room for good. */
  stop() {
    this.stopped = true;
    if (this.retryTimer) clearTimeout(this.retryTimer);
    this.clearReauth();
    const ws = this.ws;
    this.ws = null;
    if (ws) {
      try {
        if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify({ t: "leave" }));
        ws.close(1000);
      } catch {
        // Already closing.
      }
    }
    this.events.state?.("closed");
  }
}
