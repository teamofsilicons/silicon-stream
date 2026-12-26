/**
 * Every room the streams pages are watching: one RoomSession per room, shared by the home's tile and the room's own
 * page, so moving between them never leaves and rejoins. Each room keeps what arrived since the page opened (nothing
 * is stored anywhere else): the latest frames, who is here, the open tracks and a frame-rate history. A room nobody can
 * see right now (a tile scrolled away, a hidden tab) keeps all that but is not connected.
 *
 * Changes are batched to one notification per animation frame, so a busy lossy track (video, audio) cannot make React
 * render per frame, and the frames that arrive in between join the list together. Snapshots are new objects, for
 * useSyncExternalStore.
 */
import { show, type Shown } from "./frames";
import { RoomSession, type SessionState } from "./session";
import { memberCount, trackCount, type AccountRef, type Member, type Room, type TrackInfo } from "./types";

export interface Item {
  /** Local, increasing. */
  n: number;
  /** When it arrived or was sent (wall clock, ms). */
  wall: number;
  track: TrackInfo;
  shown: Shown;
  size: number;
  /** Sent from this page. */
  mine: boolean;
}

export interface LiveRoom {
  id: string;
  state: SessionState;
  detail: string | null;
  room: Room | null;
  you: AccountRef | null;
  session: string | null;
  canSend: boolean;
  members: Member[];
  tracks: TrackInfo[];
  items: Item[];
  /** Frames per bucket (BUCKET_MS), oldest first, BUCKETS long. */
  activity: number[];
  frames: number;
  /** Frame counts per track id. */
  perTrack: Record<number, number>;
}

const MAX_ITEMS = 400;
const MAX_IMAGES = 12;
const MAX_WAITING = 64;
const BUCKET_MS = 5_000;
/** How long a room outlives its last viewer: scrolling past, or going from a tile to its page, does not rejoin. */
const GRACE_MS = 5_000;
export const BUCKETS = 24;

interface Entry {
  data: LiveRoom;
  members: Map<string, Member>;
  tracks: Map<number, TrackInfo>;
  /** null while nobody needs the room live. */
  session: RoomSession | null;
  listeners: Set<() => void>;
  bucketStart: number;
  /** Arrived since the last notification, not in `data` yet. */
  arrived: Item[];
  /** Components showing the room, and how many of them need it live. */
  users: number;
  viewers: number;
}

let counter = 0;

/** An image frame holds its bytes until its URL is let go. */
const forget = (item: Item) => {
  if (item.shown.kind === "image") URL.revokeObjectURL(item.shown.url);
};

/** The latest MAX_ITEMS items, of which at most the latest MAX_IMAGES are images, and the ones that leaves out. */
export function keepLatest(items: Item[]): { kept: Item[]; dropped: Item[] } {
  const kept: Item[] = [];
  const dropped: Item[] = [];
  let images = 0;
  for (let index = items.length - 1; index >= 0; index--) {
    const item = items[index]!;
    const fits = items.length - index <= MAX_ITEMS && (item.shown.kind !== "image" || ++images <= MAX_IMAGES);
    (fits ? kept : dropped).push(item);
  }
  return { kept: kept.reverse(), dropped };
}

function empty(id: string): LiveRoom {
  return {
    id,
    state: "connecting",
    detail: null,
    room: null,
    you: null,
    session: null,
    canSend: false,
    members: [],
    tracks: [],
    items: [],
    activity: Array.from({ length: BUCKETS }, () => 0),
    frames: 0,
    perTrack: {},
  };
}

class LiveStore {
  private entries = new Map<string, Entry>();
  private dirty = new Set<string>();
  private scheduled = false;
  private ticker: ReturnType<typeof setInterval> | null = null;

  /** Starts watching a room, connected while anyone asks for it live (counted: release() as often as watch()). */
  watch(id: string, live: boolean): void {
    let entry = this.entries.get(id);
    if (!entry) {
      entry = { data: empty(id), members: new Map(), tracks: new Map(), listeners: new Set(), bucketStart: performance.now(), arrived: [], users: 0, viewers: 0, session: null };
      this.entries.set(id, entry);
      this.ensureTicker();
    }
    entry.users += 1;
    if (!live) return;
    entry.viewers += 1;
    entry.session ??= this.connect(id, entry);
  }

  private connect(id: string, entry: Entry): RoomSession {
    return new RoomSession(id, {
      state: (state, detail) => this.update(id, data => ({ ...data, state, detail: detail ?? (state === "live" ? null : data.detail) })),
      welcome: welcome => {
        entry.members = new Map(welcome.members.map(member => [member.session, member]));
        entry.tracks = new Map(welcome.tracks.map(track => [track.id, track]));
        this.update(id, data => ({
          ...data,
          room: welcome.room,
          you: welcome.you,
          session: welcome.session,
          canSend: welcome.can_send,
          members: [...entry.members.values()],
          tracks: [...entry.tracks.values()],
        }));
      },
      trackOpened: track => {
        entry.tracks.set(track.id, track);
        this.update(id, data => ({ ...data, tracks: [...entry.tracks.values()] }));
      },
      trackClosed: track => {
        entry.tracks.delete(track);
        this.update(id, data => ({ ...data, tracks: [...entry.tracks.values()] }));
      },
      memberJoined: member => {
        entry.members.set(member.session, member);
        this.update(id, data => ({ ...data, members: [...entry.members.values()] }));
      },
      memberLeft: session => {
        entry.members.delete(session);
        this.update(id, data => ({ ...data, members: [...entry.members.values()] }));
      },
      accessChanged: canSend => this.update(id, data => ({ ...data, canSend })),
      frame: frame => this.push(id, entry, { n: ++counter, wall: Date.now(), track: frame.track, shown: show(frame), size: frame.payload.length, mine: false }),
    }).start();
  }

  /** Stops watching: the session leaves once nobody needs it live, and the room is forgotten once nobody shows it. */
  release(id: string, live: boolean): void {
    const entry = this.entries.get(id);
    if (!entry) return;
    entry.users -= 1;
    if (live) entry.viewers -= 1;
    setTimeout(() => {
      if (this.entries.get(id) !== entry) return;
      if (!entry.viewers && entry.session) {
        entry.session.stop();
        entry.session = null;
        // Not over, only unwatched: it joins again when someone looks.
        this.update(id, data => ({ ...data, state: "connecting", session: null }));
      }
      if (entry.users) return;
      for (const item of [...entry.data.items, ...entry.arrived]) forget(item);
      this.entries.delete(id);
      if (!this.entries.size && this.ticker) {
        clearInterval(this.ticker);
        this.ticker = null;
      }
    }, GRACE_MS);
  }

  subscribe(id: string, listener: () => void): () => void {
    const entry = this.entries.get(id);
    entry?.listeners.add(listener);
    return () => entry?.listeners.delete(listener);
  }

  snapshot(id: string): LiveRoom | null {
    return this.entries.get(id)?.data ?? null;
  }

  session(id: string): RoomSession | null {
    return this.entries.get(id)?.session ?? null;
  }

  /**
   * The room list counts everyone in a room, this page's own session too: rooms with that taken out, so "live" means
   * somebody else is there.
   */
  withoutThisPage(rooms: Room[]): Room[] {
    return rooms.map(room => (this.session(room.id)?.session ? { ...room, live: { members: Math.max(0, memberCount(room.live) - 1), tracks: trackCount(room.live) } } : room));
  }

  /** Records a frame this page sent, so the room's timeline shows it too. */
  sent(id: string, track: TrackInfo, text: string): void {
    const entry = this.entries.get(id);
    if (!entry) return;
    this.push(id, entry, { n: ++counter, wall: Date.now(), track, shown: { kind: "text", text }, size: new TextEncoder().encode(text).length, mine: true });
  }

  private push(id: string, entry: Entry, item: Item) {
    entry.arrived.push(item);
    // A hidden tab may not be notified for a minute: take the frames in before they pile up.
    if (entry.arrived.length >= MAX_WAITING) this.takeIn(entry);
    this.markDirty(id);
  }

  /** Moves what arrived into the snapshot. */
  private takeIn(entry: Entry) {
    if (!entry.arrived.length) return;
    this.rollBuckets(entry);
    const { data, arrived } = entry;
    entry.arrived = [];
    const { kept, dropped } = keepLatest([...data.items, ...arrived]);
    dropped.forEach(forget);
    const activity = data.activity.slice();
    activity[activity.length - 1] += arrived.length;
    const perTrack = { ...data.perTrack };
    for (const { track } of arrived) perTrack[track.id] = (perTrack[track.id] ?? 0) + 1;
    entry.data = { ...data, items: kept, activity, frames: data.frames + arrived.length, perTrack };
  }

  private rollBuckets(entry: Entry) {
    const now = performance.now();
    const passed = Math.floor((now - entry.bucketStart) / BUCKET_MS);
    if (passed <= 0) return;
    entry.bucketStart += passed * BUCKET_MS;
    if (!entry.data.activity.some(Boolean)) return; // Nothing to move: a quiet room renders nothing.
    const shift = Math.min(passed, BUCKETS);
    entry.data = { ...entry.data, activity: [...entry.data.activity.slice(shift), ...Array.from({ length: shift }, () => 0)] };
  }

  private ensureTicker() {
    if (this.ticker) return;
    this.ticker = setInterval(() => {
      for (const [id, entry] of this.entries) {
        const before = entry.data.activity;
        this.rollBuckets(entry);
        if (entry.data.activity !== before) this.markDirty(id);
      }
    }, 1_000);
  }

  private update(id: string, change: (data: LiveRoom) => LiveRoom) {
    const entry = this.entries.get(id);
    if (!entry) return;
    entry.data = change(entry.data);
    this.markDirty(id);
  }

  private markDirty(id: string) {
    this.dirty.add(id);
    if (this.scheduled) return;
    this.scheduled = true;
    const flush = () => {
      this.scheduled = false;
      const entries = [...this.dirty].flatMap(dirty => this.entries.get(dirty) ?? []);
      this.dirty.clear();
      for (const entry of entries) this.takeIn(entry);
      for (const entry of entries) for (const listener of entry.listeners) listener();
    };
    if (typeof requestAnimationFrame === "function" && document.visibilityState === "visible") requestAnimationFrame(flush);
    else setTimeout(flush, 250);
  }
}

export const liveStore = new LiveStore();
