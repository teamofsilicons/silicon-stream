"use client";

/** The sidebar's rows: Streams (with a count of rooms somebody is in) and Contacts, then the rooms themselves. */
import { ContactRound, Hash, RadioTower } from "lucide-react";
import { Badge } from "@teamofsilicons/silicon-ui/badge";
import { NavItem, NavList, NavSection } from "@teamofsilicons/silicon-ui/nav-list";
import { appConfig } from "@/lib/app.config";
import { memberCount, type Room } from "@/lib/stream/types";
import styles from "./shell.module.css";

/** Rooms listed per group; the Streams page shows more, and ⌘K finds any. */
const MAX_LISTED = 12;

const byName = (a: Room, b: Room) => (a.name || "￿").localeCompare(b.name || "￿") || a.created_at.localeCompare(b.created_at);

export function SidebarNav({ pathname, rooms, you }: { pathname: string; rooms: Room[] | null; you: string }) {
  const list = [...(rooms ?? [])].sort(byName);
  const live = list.filter(room => memberCount(room.live) > 0).length;
  const groups = [
    { label: "Organization rooms", rooms: list.filter(room => room.organization) },
    { label: "Your rooms", rooms: list.filter(room => !room.organization && room.owner.uuid === you) },
    { label: "Shared with you", rooms: list.filter(room => !room.organization && room.owner.uuid !== you) },
  ];
  return (
    <NavList label="Silicon Stream" className={styles.nav}>
      <NavItem
        href={appConfig.home}
        icon={<RadioTower strokeWidth={2} aria-hidden="true" />}
        active={pathname === appConfig.home}
        trailing={live > 0 ? <Badge tone="success" size="sm" aria-label={`${live} live now`}>{live}</Badge> : undefined}
      >
        Streams
      </NavItem>
      <NavItem href={`${appConfig.home}/contacts`} icon={<ContactRound strokeWidth={2} aria-hidden="true" />} active={pathname === `${appConfig.home}/contacts`}>Contacts</NavItem>
      {groups.filter(group => group.rooms.length).map(group => (
        <NavSection key={group.label} label={group.label}>
          {group.rooms.slice(0, MAX_LISTED).map(room => {
            const href = `${appConfig.home}/${room.id}`;
            return (
              <NavItem
                key={room.id}
                href={href}
                icon={<Hash strokeWidth={2} aria-hidden="true" />}
                active={pathname === href}
                trailing={memberCount(room.live) > 0 ? <span className={styles.live} role="img" aria-label="Live now" /> : undefined}
              >
                {room.name || "Unnamed room"}
              </NavItem>
            );
          })}
        </NavSection>
      ))}
    </NavList>
  );
}
