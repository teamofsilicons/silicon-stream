"use client";

/**
 * "/streams": every room you own or that names you, laid out as Silicon Accounts lays out its Silicons page: the page
 * bar with New room, then a section per group, cards three to a row. The busiest MAX_LIVE rooms are watched live.
 */
import { Plus } from "lucide-react";
import { Alert } from "@teamofsilicons/silicon-ui/alert";
import { Badge } from "@teamofsilicons/silicon-ui/badge";
import { Button } from "@teamofsilicons/silicon-ui/button";
import { PageBar } from "@teamofsilicons/silicon-ui/page-bar";
import { Page } from "@/components/layout/layout";
import { usePageTitle } from "@/components/layout/use-page-title";
import { useStreams } from "@/components/shell/app-shell";
import { Terminal } from "@/components/terminal/terminal";
import { memberCount, trackCount, type Room } from "@/lib/stream/types";
import { NotificationOptIn } from "./invite";
import { RoomCard } from "./room-card";
import styles from "./home.module.css";

const MAX_LIVE = 24;

const busy = (room: Room) => memberCount(room.live) + trackCount(room.live);

export function StreamsHome() {
  const { rooms, roomsError, openNewRoom, account } = useStreams();
  usePageTitle("Streams");
  const sorted = [...(rooms ?? [])].sort((a, b) => busy(b) - busy(a) || b.created_at.localeCompare(a.created_at));
  const watched = new Set(sorted.slice(0, MAX_LIVE));
  const isYours = (room: Room) => !room.organization && room.owner.uuid === account.uuid;
  const groups = [
    { title: "Your rooms", rooms: sorted.filter(isYours) },
    { title: "Shared with you", rooms: sorted.filter(room => !isYours(room)) },
  ].filter(group => group.rooms.length);
  const newRoom = (
    <Button size="sm" onClick={openNewRoom}>
      <Plus size={16} strokeWidth={2} aria-hidden="true" />
      New room
    </Button>
  );

  return (
    <>
      <PageBar title="Streams" actions={rooms?.length === 0 ? null : newRoom} />
      <Page>
        {roomsError && !rooms ? <Alert tone="danger" title="Your rooms could not be loaded">{roomsError} It tries again every 15 seconds.</Alert> : null}

        {rooms === null && !roomsError ? (
          <ul className={styles.cards} aria-busy="true" aria-label="Loading your rooms">
            {[0, 1, 2].map(index => <li key={index}><div className={styles.loading} data-sq="surface" /></li>)}
          </ul>
        ) : null}

        {rooms?.length === 0 ? (
          <section className={styles.first} data-sq="surface" aria-labelledby="first-room">
            <h2 id="first-room" className={styles.firstTitle}>Make your first room</h2>
            <p className={styles.firstLine}>A room carries live tracks of anything: logs, metrics, pictures, chat. Nothing is stored. Rooms whose owners name you show up here too.</p>
            <div>{newRoom}</div>
            <Terminal
              title="Or from a terminal"
              code={`silicon-apps install silicon-stream\nsilicon-stream login\nsilicon-stream rooms new --name demo --join only:${account.id}\ntail -f app.log | silicon-stream send demo --stdin --lines --track logs`}
            />
          </section>
        ) : null}

        {groups.map(group => (
          <section key={group.title} className={styles.group} aria-label={group.title}>
            <h2 className={styles.groupTitle}>{group.title}<Badge size="sm">{group.rooms.length}</Badge></h2>
            <ul className={styles.cards}>
              {group.rooms.map(room => <li key={room.id}><RoomCard room={room} watch={watched.has(room)} /></li>)}
            </ul>
          </section>
        ))}
        {sorted.length > MAX_LIVE ? <p className={styles.more}>The {MAX_LIVE} busiest rooms are live here. Open any other to watch it.</p> : null}
        <NotificationOptIn />
      </Page>
    </>
  );
}
