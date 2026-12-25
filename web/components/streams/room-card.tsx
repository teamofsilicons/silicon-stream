"use client";

/**
 * One room on the Streams page, live, drawn as Silicon Accounts draws a Silicon's card (its parts/silicon-card.tsx): a
 * picture on a soft wash of the room's own colours (its signal, or the latest image sent) over a short strip with its
 * name, who is in it, and the latest frame.
 */
import { Badge } from "@teamofsilicons/silicon-ui/badge";
import { AppLink } from "@/components/shell/navigate";
import { useStreams } from "@/components/shell/app-shell";
import { appConfig } from "@/lib/app.config";
import { oneLine } from "@/lib/stream/frames";
import type { LiveRoom } from "@/lib/stream/live";
import { memberCount, trackCount, type Room } from "@/lib/stream/types";
import { useLiveRoom } from "@/lib/stream/use-live";
import { IdentityLabel } from "./people";
import { roomColours, Signal } from "./signal";
import styles from "./home.module.css";

/** Buckets of the activity history in a minute. */
const MINUTE = 12;

/** Why a closed room will not come back, or null when it may. */
export const gone = (live: LiveRoom | null) => (live?.state === "closed" && (live.detail === "not_found" || live.detail === "room_deleted" || live.detail === "access_removed") ? live.detail : null);

export function roomState(live: LiveRoom | null): { key: "live" | "quiet" | "away" | "connecting"; label: string } {
  if (!live || live.state === "connecting") return { key: "connecting", label: "Joining" };
  if (live.state === "reconnecting") return { key: "away", label: "Reconnecting" };
  if (live.state === "closed") return { key: "away", label: gone(live) === "room_deleted" ? "Deleted" : gone(live) ? "No longer yours to watch" : "Not watching" };
  return live.members.length ? { key: "live", label: "Live" } : { key: "quiet", label: "Only you here" };
}

const plural = (count: number, noun: string) => `${count} ${noun}${count === 1 ? "" : "s"}`;

export function RoomCard({ room, watch }: { room: Room; watch: boolean }) {
  return watch ? <WatchedCard room={room} /> : <Card room={room} live={null} />;
}

function WatchedCard({ room }: { room: Room }) {
  return <Card room={room} live={useLiveRoom(room.id)} />;
}

function Card({ room, live }: { room: Room; live: LiveRoom | null }) {
  const { account, orgs } = useStreams();
  const state = roomState(live);
  const others = live?.state === "live" ? live.members.length : memberCount(room.live);
  const tracks = live?.state === "live" ? live.tracks.length : trackCount(room.live);
  const perMinute = live ? live.activity.slice(-MINUTE).reduce((sum, value) => sum + value, 0) : 0;
  const latest = live?.items.at(-1);
  const yours = !room.organization && room.owner.uuid === account.uuid;
  return (
    <AppLink href={`${appConfig.home}/${room.id}`} data-sq="clip" className={styles.card} style={roomColours(room.id)}>
      <span className={styles.art}>
        {latest?.shown.kind === "image" ? (
          // eslint-disable-next-line @next/next/no-img-element -- a frame's bytes as an object URL
          <img className={styles.image} src={latest.shown.url} alt={`The latest frame on ${latest.track.name}`} />
        ) : (
          <Signal id={room.id} kind={room.owner.kind} activity={live?.activity} />
        )}
      </span>
      <span className={styles.words}>
        <span className={styles.nameRow}>
          <span className={styles.name}>{room.name || "Unnamed room"}</span>
          {state.key === "away" ? <Badge size="sm" tone="warning">{state.label}</Badge> : others ? <Badge size="sm" tone="success">{others} here</Badge> : null}
        </span>
        <span className={styles.facts}>
          {yours ? null : <>{room.organization ? orgs?.organizations.find(org => org.org_id === room.organization?.id)?.name ?? room.organization.id : <IdentityLabel id={room.owner.uuid} fallback={room.owner.id} compact />} · </>}
          {tracks ? `${plural(tracks, "track")} · ${perMinute} a minute` : "No tracks open"}
        </span>
        <span className={styles.latest}>
          {latest ? <><span className={styles.track}>{latest.mine ? "you" : latest.track.name}</span> {oneLine(latest.shown)}</> : tracks ? "Nothing new yet" : "Quiet right now"}
        </span>
      </span>
    </AppLink>
  );
}
