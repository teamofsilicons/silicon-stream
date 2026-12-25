"use client";

/**
 * "/streams/{room}": one room, live. The feed with the composer at its foot fills the page; beside it are the cards that
 * support it: who is here, the tracks, who can take part, the terminal way in and, for the owner, deleting the room.
 */
import dynamic from "next/dynamic";
import { Fragment, useLayoutEffect, useMemo, useRef, useState, type ReactNode } from "react";
import { ArrowDown, RadioTower, Settings2, UserRoundPlus } from "lucide-react";
import { Badge } from "@teamofsilicons/silicon-ui/badge";
import { Button } from "@teamofsilicons/silicon-ui/button";
import { ButtonLink } from "@teamofsilicons/silicon-ui/button-link";
import { ConfirmMorph } from "@teamofsilicons/silicon-ui/confirm-morph";
import { CopyButton } from "@teamofsilicons/silicon-ui/copy-button";
import { PageBar } from "@teamofsilicons/silicon-ui/page-bar";
import SegmentedControl from "@teamofsilicons/silicon-ui/segmented-control";
import { Notice } from "@/components/layout/layout";
import { usePageTitle } from "@/components/layout/use-page-title";
import { AppLink, go } from "@/components/shell/navigate";
import { useStreams } from "@/components/shell/app-shell";
import { Terminal } from "@/components/terminal/terminal";
import { appConfig } from "@/lib/app.config";
import { deleteRoom } from "@/lib/stream/api";
import type { Room } from "@/lib/stream/types";
import { useLiveRoom } from "@/lib/stream/use-live";
import { Composer } from "./composer";
import { IdentityLabel } from "./people";
import { gone, roomState } from "./room-card";
import { Timeline } from "./timeline";
import styles from "./room.module.css";

const InviteDialog = dynamic(() => import("./invite").then(module => module.InviteDialog), { ssr: false });
const EditRoomDialog = dynamic(() => import("./room-form").then(module => module.EditRoomDialog), { ssr: false });

const PARENT = { href: appConfig.home, label: "Streams" };

const GONE = {
  room_deleted: { title: "This room was deleted", text: "Nothing in it was stored, so there is nothing left to see." },
  access_removed: { title: "This room is not yours to watch", text: "Its owner changed who can join, and you are no longer one of them." },
  not_found: { title: "This room is not yours to watch", text: "It does not exist, or its join rule does not include you." },
};

function RoomRule({ room, who, action }: { room: Room; who: string; action: "join" | "send" }) {
  const rule = room[action];
  const organization = !!room.organization;
  const all = organization
    ? (action === "join" ? "All organization members" : "Members with direct join access")
    : (action === "join" ? "Everyone signed in" : "Everyone who can join");
  if (rule.mode === "everyone") return <>{all}</>;
  const owner = organization ? "Organization admins" : room.owner.uuid === who ? "You" : <IdentityLabel id={room.owner.uuid} fallback={room.owner.id} compact />;
  const accounts = rule.accounts ?? [];
  if (!accounts.length) return <>{rule.mode === "only" ? owner : all}</>;
  return (
    <>
      {rule.mode === "except" ? `${all} except ` : <>{owner}{accounts.length > 1 ? ", " : " and "}</>}
      {accounts.map((account, index) => (
        <Fragment key={account.uuid}>
          {index > 0 && (index === accounts.length - 1 ? " and " : ", ")}
          {account.uuid === who ? "you" : <IdentityLabel id={account.uuid} fallback={account.id} compact />}
        </Fragment>
      ))}
    </>
  );
}

function Card({ title, note, action, children }: { title: string; note?: ReactNode; action?: ReactNode; children: ReactNode }) {
  return (
    <section className={styles.block} data-sq="surface" aria-label={title}>
      <div className={styles.blockHead}>
        <h2 className={styles.blockTitle}>{title}</h2>
        {action ?? (note !== undefined ? <span className={styles.note}>{note}</span> : null)}
      </div>
      {children}
    </section>
  );
}

export function RoomView({ id }: { id: string }) {
  const { rooms, account, reloadRooms, orgs } = useStreams();
  const live = useLiveRoom(id);
  const [saved, setSaved] = useState<Room | null>(null);
  // null until first opened, so their code is not loaded before it is wanted.
  const [editing, setEditing] = useState<boolean | null>(null);
  const [inviting, setInviting] = useState<boolean | null>(null);
  const [filter, setFilter] = useState("all");
  const [behind, setBehind] = useState(false);
  const scroller = useRef<HTMLDivElement>(null);
  const pinned = useRef(true);

  // The same room comes from three places: the newest wins.
  const room = [saved, rooms?.find(listed => listed.id === id), live?.room]
    .reduce<Room | null>((best, next) => (next && (!best || next.updated_at > best.updated_at) ? next : best), null);
  const you = account.uuid;
  const org = orgs?.organizations.find(entry => entry.org_id === room?.organization?.id);
  const owner = Boolean(room && (room.organization ? org?.capabilities.admin || org?.capabilities.owner : room.owner.uuid === you));
  const state = roomState(live);
  const here = live?.state === "live";
  const trackNames = useMemo(() => [...new Set(live?.items.map(item => item.track.name))], [live?.items]);
  const items = useMemo(() => (live?.items ?? []).filter(item => filter === "all" || item.track.name === filter), [live?.items, filter]);
  const title = room ? room.name || "Unnamed room" : "Joining the room…";
  usePageTitle(room ? title : "Room");

  const toLatest = () => {
    pinned.current = true;
    scroller.current?.scrollTo({ top: scroller.current.scrollHeight });
  };
  // Follow new frames while the reader is at the end; leave them be when they scrolled up to read.
  useLayoutEffect(() => {
    if (pinned.current) toLatest();
  }, [items]);

  const why = gone(live);
  if (why) {
    return (
      <>
        <PageBar title="Room" parent={PARENT} />
        <Notice icon={<RadioTower size={24} strokeWidth={1.5} />} title={GONE[why].title} actions={<ButtonLink href={appConfig.home} as={AppLink} variant="secondary">All streams</ButtonLink>}>
          {GONE[why].text}
        </Notice>
      </>
    );
  }

  return (
    <div className={styles.room}>
      <PageBar
        parent={PARENT}
        title={title}
        actions={owner ? (
          <>
            <Button size="sm" variant="secondary" aria-label="Room settings" onClick={() => setEditing(true)}>
              <Settings2 size={16} strokeWidth={2} aria-hidden="true" />
              <span className={styles.wide}>Settings</span>
            </Button>
            <Button size="sm" onClick={() => setInviting(true)}>
              <UserRoundPlus size={16} strokeWidth={2} aria-hidden="true" />
              Invite
            </Button>
          </>
        ) : null}
      />
      <div className={styles.columns}>
        <section className={styles.feed} data-sq="surface" aria-label="Live frames">
          <div className={styles.feedHead}>
            <span className={styles.status} data-state={state.key}>
              <span className={styles.dot} aria-hidden="true" />
              {state.label}
            </span>
            {room && !owner ? <span className={styles.note}>{room.organization ? org?.name ?? room.organization.id : <IdentityLabel id={room.owner.uuid} fallback={room.owner.id} compact />}</span> : null}
            {here && !live.canSend ? <Badge size="sm">Watching only</Badge> : null}
            <span className={styles.feedEnd}>
              {trackNames.length > 1 ? (
                <SegmentedControl size="xs" label="Show tracks" value={filter} onValueChange={setFilter} options={[{ value: "all", label: "All" }, ...trackNames.map(name => ({ value: name, label: name }))]} />
              ) : (
                <span className={styles.note}>{live?.frames ?? 0} frame{live?.frames === 1 ? "" : "s"} since you opened this</span>
              )}
            </span>
          </div>
          <div className={styles.scroll}>
            <div
              ref={scroller}
              className={styles.scroller}
              tabIndex={0}
              role="region"
              aria-label="Frames"
              onScroll={event => {
                const element = event.currentTarget;
                pinned.current = element.scrollHeight - element.scrollTop - element.clientHeight < 80;
                setBehind(!pinned.current);
              }}
            >
              {items.length ? (
                <Timeline items={items} />
              ) : (
                <div className={styles.nothing}>
                  <strong>{here ? "Listening" : "Joining…"}</strong>
                  <span>Frames show up here the moment they are sent. Nothing from before you opened this page is kept anywhere.</span>
                </div>
              )}
            </div>
            {behind ? (
              <Button size="sm" variant="secondary" className={styles.jump} onClick={toLatest}>
                <ArrowDown size={16} strokeWidth={2} aria-hidden="true" />
                Jump to latest
              </Button>
            ) : null}
          </div>
          <Composer room={id} canSend={live?.canSend ?? false} live={here} />
        </section>

        <aside className={styles.aside} aria-label="About this room">
          <Card title="Here now" note={`${(live?.members.length ?? 0) + (here ? 1 : 0)} here`}>
            <ul className={styles.list}>
              {here ? (
                <li className={styles.row}>
                  <span className={`${styles.rowText} ${styles.mono}`}>{live.you?.id ?? account.id}</span>
                  <span className={styles.note}>you · {live.canSend ? "can send" : "watching"}</span>
                  {live.session ? <CopyButton value={live.session} iconOnly variant="plain" label="Copy your Stream session ID" /> : null}
                </li>
              ) : null}
              {live?.members.map(member => (
                <li key={member.session} className={styles.row}>
                  <span className={styles.rowText}><IdentityLabel id={member.uuid} fallback={member.id} /></span>
                  <span className={styles.note}>{member.via} · {member.can_send ? "can send" : "listens"}</span>
                  <CopyButton value={member.session} iconOnly variant="plain" label={`Copy Stream session ID for ${member.id}`} />
                </li>
              ))}
            </ul>
          </Card>

          <Card title="Tracks" note={`${live?.tracks.length ?? 0} open`}>
            {live?.tracks.length ? (
              <ul className={styles.list}>
                {live.tracks.map(track => (
                  <li key={track.id} className={styles.row}>
                    <span className={`${styles.rowText} ${styles.mono}`}>{track.name}</span>
                    <Badge size="sm" tone={track.mode === "lossy" ? "warning" : "neutral"}>{track.mode}</Badge>
                    <span className={styles.note}>
                      {track.sender.uuid === you ? "you" : <IdentityLabel id={track.sender.uuid} fallback={track.sender.id} compact />} · {live.perTrack[track.id] ?? 0}
                    </span>
                  </li>
                ))}
              </ul>
            ) : (
              <p className={styles.muted}>No tracks open. A sender opens one to stream on it.</p>
            )}
          </Card>

          {room ? (
            <Card title="Who can take part" action={owner ? <Button size="xs" variant="ghost" onClick={() => setEditing(true)}>Change</Button> : undefined}>
              <dl className={styles.rules}>
                <div>
                  <dt>{room.organization ? "Direct join access" : "Join"}</dt>
                  <dd><RoomRule room={room} who={you} action="join" /></dd>
                </div>
                <div>
                  <dt>{room.organization ? "Direct send access" : "Send"}</dt>
                  <dd><RoomRule room={room} who={you} action="send" /></dd>
                </div>
                {Object.entries(room.organization?.teams ?? {}).map(([team, access]) => (
                  <div key={team}>
                    <dt>{orgs?.share_targets.find(target => target.id === `${room.organization?.id}/${team}`)?.name ?? team}</dt>
                    <dd>{access === "write" ? "Read and write" : "Read"}</dd>
                  </div>
                ))}
              </dl>
            </Card>
          ) : null}

          <Card title="From a terminal" action={<CopyButton value={id} iconOnly variant="plain" label="Copy the room id" />}>
            <Terminal title="Watch or send" code={`silicon-stream listen ${id}\nsilicon-stream send ${id} hello`} />
          </Card>

          {owner ? (
            <Card title="Delete this room">
              <p className={styles.muted}>Everyone in it is let go at once. Nothing was stored, so nothing else goes with it.</p>
              <div>
                <ConfirmMorph
                  label="Delete room"
                  prompt="Delete this room?"
                  confirmLabel="Delete"
                  pendingLabel="Deleting"
                  doneLabel="Deleted"
                  tone="danger"
                  onConfirm={async () => {
                    await deleteRoom(id);
                    await reloadRooms();
                    go(appConfig.home);
                  }}
                />
              </div>
            </Card>
          ) : null}
        </aside>
      </div>

      {owner && inviting !== null ? <InviteDialog room={id} organization={room?.organization} account={you} session={live?.session ?? null} open={inviting} onOpenChange={setInviting} /> : null}
      {owner && room && editing !== null ? (
        <EditRoomDialog
          room={room}
          open={editing}
          onOpenChange={setEditing}
          onSaved={next => {
            setSaved(next);
            setEditing(false);
            void reloadRooms();
          }}
        />
      ) : null}
    </div>
  );
}
