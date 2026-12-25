/** Silicon Stream's wire types (docs/PROTOCOL.md), as the browser reads them. */
export type AccountKind = "carbon" | "silicon";

export interface AccountRef {
  uuid: string;
  id: string;
  kind: AccountKind;
}

export type Rule =
  | { mode: "everyone" }
  | { mode: "only"; accounts?: AccountRef[] }
  | { mode: "except"; accounts?: AccountRef[] };

/** The input form of a rule: accounts as strings (uuid, c:id, si:id). */
export type RuleSpec = { mode: "everyone" } | { mode: "only" | "except"; accounts: string[] };

export interface Member extends AccountRef {
  session: string;
  can_send: boolean;
  receive: boolean;
  via: string;
}

export interface TrackInfo {
  id: number;
  name: string;
  mode: "lossy" | "reliable";
  content_type: string | null;
  session: string;
  sender: AccountRef;
  via: string;
}

export type RoomLive = { members: number; tracks: number } | { members: Member[]; tracks: TrackInfo[] };

export interface OrganizationRoom { id: string; teams: Record<string, "read" | "write"> }

export interface Room {
  organization?: OrganizationRoom;
  id: string;
  name: string;
  owner: AccountRef;
  join: Rule;
  send: Rule;
  created_at: string;
  updated_at: string;
  live: RoomLive;
}

export interface Welcome {
  t: "welcome";
  session: string;
  you: AccountRef;
  room: Room;
  can_send: boolean;
  receive: boolean;
  tracks: TrackInfo[];
  members: Member[];
  limits: { max_frame_bytes: number; max_tracks_per_session: number };
  token_expires_at: string;
}

export interface ApiErrorBody {
  error: { code: string; message: string; hint?: string };
}

/** A uuid in its canonical form: room ids, session ids, request ids. */
export const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

export const memberCount = (live: RoomLive) => (typeof live.members === "number" ? live.members : live.members.length);
export const trackCount = (live: RoomLive) => (typeof live.tracks === "number" ? live.tracks : live.tracks.length);
