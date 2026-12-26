"use client";

/**
 * The signed-in frame: Silicon UI's AppShell set up as Silicon Accounts sets it up (its account-shell.tsx), with this
 * site's wordmark, sidebar, account menu and ⌘K commands.
 *
 * It also holds what every streams page shares: who is signed in, the list of rooms (refreshed every 15 seconds while
 * the tab is visible, and after every change), the organizations, the contacts choice and the New room dialog.
 */
import dynamic from "next/dynamic";
import { usePathname } from "next/navigation";
import { createContext, useCallback, useContext, useEffect, useMemo, useRef, useState, type ReactNode } from "react";
import { ArrowUpRight, ContactRound, Hash, LogOut, Plus, RadioTower, UserRound } from "lucide-react";
import { AccountMenu, AccountMenuItem, AccountMenuSeparator } from "@teamofsilicons/silicon-ui/account-menu";
import { AppShell as Frame, useAppShell, type AppShellPlace } from "@teamofsilicons/silicon-ui/app-shell";
import { ButtonLink } from "@teamofsilicons/silicon-ui/button-link";
import type { CommandItem } from "@teamofsilicons/silicon-ui/command-palette";
import { SiliconProvider } from "@teamofsilicons/silicon-ui/lib/silicon-provider";
import { StreamMark } from "@/components/brand";
import type { SessionAccount } from "@/lib/account";
import { appConfig } from "@/lib/app.config";
import type { SiteLinks } from "@/lib/server/accounts";
import { listRooms } from "@/lib/stream/api";
import { liveStore } from "@/lib/stream/live";
import { organizations, type OrganizationContext } from "@/lib/stream/people";
import type { Room } from "@/lib/stream/types";
import { AppLink, follow, go } from "./navigate";
import { SidebarNav } from "./sidebar";
import styles from "./shell.module.css";

const NewRoomDialog = dynamic(() => import("@/components/streams/room-form").then(module => module.NewRoomDialog), { ssr: false });

interface StreamsContext {
  account: SessionAccount;
  rooms: Room[] | null;
  roomsError: string | null;
  reloadRooms: () => Promise<void>;
  openNewRoom: () => void;
  orgs: OrganizationContext | null;
  orgError: string;
  contactsEnabled: boolean;
  setContactsEnabled: (value: boolean) => void;
  /** Grows with every change to people or contacts, so names shown from them are looked up again. */
  peopleVersion: number;
  contactsChanged: () => void;
}

const Context = createContext<StreamsContext | null>(null);

export function useStreams(): StreamsContext {
  const value = useContext(Context);
  if (!value) throw new Error("useStreams outside the app shell");
  return value;
}

const ROOMS_MS = 15_000;
const ORGANIZATIONS_MS = 30_000;

/** The value already held when the new one says the same, so a poll that found nothing new renders nothing. */
const settled = <T,>(next: T) => (current: T): T => (JSON.stringify(current) === JSON.stringify(next) ? current : next);
const words = (error: unknown) => (error instanceof Error ? error.message : String(error));

/** Runs `refresh` every `ms` while the tab is visible, and at once when it becomes visible again. */
function useRefresh(refresh: () => Promise<void>, ms: number, now: boolean) {
  const first = useRef(now);
  useEffect(() => {
    const visible = () => {
      if (document.visibilityState === "visible") void refresh();
    };
    if (first.current) void refresh();
    first.current = true;
    const timer = setInterval(visible, ms);
    document.addEventListener("visibilitychange", visible);
    return () => {
      clearInterval(timer);
      document.removeEventListener("visibilitychange", visible);
    };
  }, [refresh, ms]);
}

async function signOut() {
  await fetch("/auth/sign-out", { method: "POST" }).catch(() => undefined);
  window.location.assign("/");
}

function AccountRow({ account, accountsUrl, place }: { account: SessionAccount; accountsUrl: string | null; place: AppShellPlace }) {
  const { closeMenu } = useAppShell();
  return (
    <AccountMenu name={account.display_name || account.id} avatarSrc={account.pfp_url ?? undefined} detail={account.id} presentation={place === "menu" ? "list" : "menu"}>
      {accountsUrl ? (
        <>
          <AccountMenuItem href={accountsUrl} target="_blank" rel="noopener noreferrer" icon={<UserRound size={16} strokeWidth={2} aria-hidden="true" />} trailing={<ArrowUpRight size={14} strokeWidth={2} aria-hidden="true" />}>
            Your Silicon Accounts
          </AccountMenuItem>
          <AccountMenuSeparator />
        </>
      ) : null}
      <AccountMenuItem
        icon={<LogOut size={16} strokeWidth={2} aria-hidden="true" />}
        onClick={() => {
          closeMenu();
          void signOut();
        }}
      >
        Sign out
      </AccountMenuItem>
    </AccountMenu>
  );
}

export function AppShell({ account, initialRooms, links, children }: { account: SessionAccount; initialRooms: Room[] | null; links: SiteLinks; children: ReactNode }) {
  const { store, accounts: accountsUrl } = links;
  const pathname = usePathname();
  const [rooms, setRooms] = useState(initialRooms);
  const [roomsError, setRoomsError] = useState<string | null>(null);
  const [orgs, setOrgs] = useState<OrganizationContext | null>(null);
  const [orgError, setOrgError] = useState("");
  const [contactsEnabled, setContacts] = useState(false);
  const [peopleVersion, setPeopleVersion] = useState(0);
  /** null until first opened, so its code is not loaded before it is wanted. */
  const [newRoom, setNewRoom] = useState<boolean | null>(null);

  const reloadRooms = useCallback(async () => {
    try {
      setRooms(settled<Room[] | null>(liveStore.withoutThisPage(await listRooms())));
      setRoomsError(null);
    } catch (error) {
      setRoomsError(words(error));
    }
  }, []);
  useRefresh(reloadRooms, ROOMS_MS, initialRooms === null);

  const reloadOrganizations = useCallback(async () => {
    try {
      const next = await organizations();
      if (next.account_uuid !== account.uuid) return;
      setOrgs(settled<OrganizationContext | null>(next));
      setOrgError("");
    } catch (error) {
      setOrgs(null);
      setOrgError(words(error));
    }
  }, [account.uuid]);
  useRefresh(reloadOrganizations, ORGANIZATIONS_MS, true);

  const contactsKey = `stream-contacts:${account.uuid}`;
  useEffect(() => {
    const read = () => {
      try {
        setContacts(localStorage.getItem(contactsKey) === "enabled");
      } catch {
        // Storage is off: the choice lasts until the page is reloaded.
      }
    };
    read();
    window.addEventListener("storage", read);
    return () => window.removeEventListener("storage", read);
  }, [contactsKey]);
  const contactsChanged = useCallback(() => setPeopleVersion(version => version + 1), []);
  const setContactsEnabled = useCallback((enabled: boolean) => {
    try {
      localStorage.setItem(contactsKey, enabled ? "enabled" : "off");
    } catch {
      // As above.
    }
    setContacts(enabled);
    contactsChanged();
  }, [contactsKey, contactsChanged]);

  // A new page starts at its top (from 900px the page box scrolls, not the window), and the keyboard with it when the
  // link that was followed is gone.
  const shown = useRef(pathname);
  useEffect(() => {
    if (shown.current === pathname) return;
    shown.current = pathname;
    const main = document.getElementById("main");
    main?.scrollTo({ top: 0 });
    window.scrollTo({ top: 0 });
    if (document.activeElement === document.body) main?.focus({ preventScroll: true });
  }, [pathname]);

  const openNewRoom = useCallback(() => setNewRoom(true), []);
  const value = useMemo<StreamsContext>(
    () => ({ account, rooms, roomsError, reloadRooms, openNewRoom, orgs, orgError, contactsEnabled, setContactsEnabled, peopleVersion, contactsChanged }),
    [account, rooms, roomsError, reloadRooms, openNewRoom, orgs, orgError, contactsEnabled, setContactsEnabled, peopleVersion, contactsChanged],
  );

  const commands = useMemo<(CommandItem & { run: () => void })[]>(() => [
    { id: "go.streams", label: "Streams", description: "Every room you can watch", group: "Go to", icon: <RadioTower size={16} strokeWidth={2} />, keywords: ["home", "all", "rooms"], run: () => go(appConfig.home) },
    { id: "go.contacts", label: "Contacts", description: "Names and trust from Silicon Contacts", group: "Go to", icon: <ContactRound size={16} strokeWidth={2} />, keywords: ["people", "address book"], run: () => go(`${appConfig.home}/contacts`) },
    ...(rooms ?? []).map(room => ({
      id: `room.${room.id}`,
      label: room.name || "Unnamed room",
      description: room.organization ? room.organization.id : room.owner.uuid === account.uuid ? "Your room" : `${room.owner.id}'s room`,
      group: "Rooms",
      icon: <Hash size={16} strokeWidth={2} />,
      keywords: [room.id, room.owner.id],
      run: () => go(`${appConfig.home}/${room.id}`),
    })),
    { id: "room.new", label: "New room", description: "Make a room and say who can join and send", group: "Actions", icon: <Plus size={16} strokeWidth={2} />, keywords: ["create", "add", "make"], run: openNewRoom },
    ...(accountsUrl ? [{ id: "account.accounts", label: "Your Silicon Accounts", description: "Your id, Silicons and sign-in methods", group: "Account", icon: <UserRound size={16} strokeWidth={2} />, keywords: ["profile", "account"], run: () => window.open(accountsUrl, "_blank", "noreferrer") }] : []),
    { id: "account.signout", label: "Sign out", description: "Sign this browser out of Silicon Stream", group: "Account", icon: <LogOut size={16} strokeWidth={2} />, keywords: ["logout", "log out"], run: () => void signOut() },
  ], [rooms, account.uuid, accountsUrl, openNewRoom]);

  return (
    <Context.Provider value={value}>
      <Frame
        className={styles.shell}
        brand={
          <AppLink href={appConfig.home} aria-label="Silicon Stream home" data-sq="surface" className={styles.brand}>
            <StreamMark className={styles.brandMark} />
            <span className={styles.brandText}>Silicon <b className={styles.brandProduct}>Stream</b></span>
          </AppLink>
        }
        nav={<SidebarNav pathname={pathname} rooms={rooms} you={account.uuid} />}
        account={place => <AccountRow account={account} accountsUrl={accountsUrl} place={place} />}
        links={
          <>
            <ButtonLink href={store} variant="soft" size="xs">Get the CLI</ButtonLink>
            {accountsUrl ? <ButtonLink href={accountsUrl} variant="soft" size="xs">Accounts</ButtonLink> : null}
          </>
        }
        sidebarLabel="Rooms and sections"
        onNavigate={({ href, event }) => follow(event, href)}
        storageKey="stream.sidebar-step"
        commands={commands}
        onCommand={item => commands.find(command => command.id === item.id)?.run()}
        commandsLabel="Find a room or an action"
        commandsPlaceholder="Find a room or an action"
      >
        <SiliconProvider link={AppLink}>{children}</SiliconProvider>
      </Frame>
      {newRoom === null ? null : (
        <NewRoomDialog
          open={newRoom}
          onOpenChange={setNewRoom}
          onCreated={room => {
            setNewRoom(false);
            void reloadRooms();
            go(`${appConfig.home}/${room.id}`);
          }}
        />
      )}
    </Context.Provider>
  );
}
