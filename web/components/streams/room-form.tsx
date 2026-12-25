"use client";

/** The room form: a new room (name and rules), or a room's rules and name changed by its owner. */
import { useState, type FormEvent } from "react";
import { Alert } from "@teamofsilicons/silicon-ui/alert";
import { Button } from "@teamofsilicons/silicon-ui/button";
import { Dialog, DialogContent } from "@teamofsilicons/silicon-ui/dialog";
import { Input } from "@teamofsilicons/silicon-ui/input";
import { Select } from "@teamofsilicons/silicon-ui/select";
import { ContactsChoice, PeopleListField } from "./people";
import { useStreams } from "@/components/shell/app-shell";
import { createRoom, updateRoom } from "@/lib/stream/api";
import { fromRule, JOIN_OPTIONS, needsPeople, SEND_OPTIONS, toSpec, type JoinChoice, type SendChoice } from "@/lib/stream/rules";
import type { OrganizationRoom, Room, RuleSpec } from "@/lib/stream/types";
import styles from "./room-form.module.css";

interface FormState {
  name: string;
  organization?: OrganizationRoom;
  join: JoinChoice;
  joinPeople: string[];
  send: SendChoice;
  sendPeople: string[];
}

const TEAM_ACCESS = [{ value: "none", label: "No team grant" }, { value: "read", label: "Read" }, { value: "write", label: "Read and write" }];

const fresh: FormState = { name: "", join: "owner", joinPeople: [], send: "everyone", sendPeople: [] };

function fromRoom(room: Room): FormState {
  const join = fromRule(room.join);
  const send = fromRule(room.send);
  return { name: room.name, organization: room.organization, join: join.choice, joinPeople: join.people, send: send.choice as SendChoice, sendPeople: send.people };
}

function problem(state: FormState): string | null {
  if (state.name.length > 100) return "A room's name is at most 100 characters.";
  if (needsPeople(state.join) && !state.joinPeople.length) return "Name at least one person who can join (c:id, si:id or uuid), or choose another rule.";
  if (needsPeople(state.send) && !state.sendPeople.length) return "Name at least one person who can send, or choose another rule.";
  return null;
}

function Fields({ state, set, editing }: { state: FormState; editing: boolean; set: (change: Partial<FormState>) => void }) {
  const { orgs, orgError } = useStreams();
  const organizations = (orgs?.organizations ?? []).filter(o => o.capabilities.owner || o.capabilities.admin);
  const policy = state.organization;
  const teams = (orgs?.share_targets ?? []).filter(t => t.type === "team" && t.org_id === policy?.id);
  return (
    <>
      {!editing && organizations.length > 0 && <Select label="Room owner" value={policy?.id ?? "personal"} options={[
        {value:"personal",label:"My account"}, ...organizations.map(o=>({value:o.org_id,label:o.name}))]}
        onValueChange={id=>set({organization:id==="personal"?undefined:{id,teams:{}}})} />}
      {orgError && !editing && <p className={styles.note}>Organization rooms are unavailable. {orgError}</p>}
      <Input label="Name" value={state.name} maxLength={100} placeholder="standup, build logs, metrics…" onChange={event => set({ name: event.target.value })} />
      <div className={styles.pair}>
        <Select label="Who can join" options={policy ? JOIN_OPTIONS.map(o=>({...o,label:({owner:"Organization admins and granted teams",only:"Admins and named members",everyone:"All organization members",except:"Members except people I name"})[o.value]})) : JOIN_OPTIONS} value={state.join} onValueChange={value => set({ join: value as JoinChoice })} />
        {needsPeople(state.join) ? (
          <PeopleListField label={state.join === "only" ? "People who can join" : "People who cannot join"} value={state.joinPeople} onChange={joinPeople => set({ joinPeople })} />
        ) : null}
      </div>
      <div className={styles.pair}>
        <Select label="Who can send" options={policy ? SEND_OPTIONS.map(o=>({...o,label:({owner:"Admins and teams with write access",only:"Admins and named members",everyone:"Members with direct join access",except:"Members with direct access, except people I name"})[o.value]})) : SEND_OPTIONS} value={state.send} onValueChange={value => set({ send: value as SendChoice })} />
        {needsPeople(state.send) ? (
          <PeopleListField label={state.send === "only" ? "People who can send" : "People who cannot send"} value={state.sendPeople} onChange={sendPeople => set({ sendPeople })} />
        ) : null}
      </div>
      {(needsPeople(state.join) || needsPeople(state.send)) && <ContactsChoice />}
      {policy && <fieldset className={styles.teams}><legend>Team access</legend>
        {teams.length === 0 && <p className={styles.note}>No teams are available for this organization.</p>}
        {teams.map(t => {
          const id = t.id.slice(t.org_id.length + 1);
          return <Select key={id} label={`${t.name} access`} value={policy.teams[id] ?? "none"} options={TEAM_ACCESS} onValueChange={access => {
            const next = { ...policy.teams };
            if (access === "none") delete next[id];
            else next[id] = access as "read" | "write";
            set({ organization: { ...policy, teams: next } });
          }} />;
        })}</fieldset>}
      <p className={styles.note}>{policy ? "Organization owners and admins manage this room. Team members see shared rooms in Streams." : "You can always join and send. People named in the join rule see the room in Streams."}</p>
    </>
  );
}

/** The dialog both forms are: the fields, what went wrong, Cancel and the button that saves. */
function RoomDialog({
  open,
  onOpenChange,
  initial,
  title,
  editing = false,
  description,
  failed,
  action,
  save,
  onDone,
}: {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  /** What the form starts from, read each time the dialog opens. */
  initial: () => FormState;
  title: string;
  editing?: boolean;
  description: string;
  /** The alert's title when saving fails. */
  failed: string;
  /** The saving button's label. */
  action: string;
  save: (room: { name: string; join: RuleSpec; send: RuleSpec; organization?: OrganizationRoom }) => Promise<Room>;
  onDone: (room: Room) => void;
}) {
  const [state, setState] = useState(initial);
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  // Start over when the dialog opens, and only then: the room list is fetched again every 15 seconds, and a room
  // that arrives meanwhile must not wipe what is being typed.
  const [wasOpen, setWasOpen] = useState(open);
  if (open !== wasOpen) {
    setWasOpen(open);
    if (open) {
      setState(initial());
      setError(null);
    }
  }

  async function submit(event: FormEvent) {
    event.preventDefault();
    const bad = problem(state);
    if (bad) return setError(bad);
    setBusy(true);
    setError(null);
    try {
      onDone(await save({ name: state.name.trim(), organization: state.organization, join: toSpec(state.join, state.joinPeople), send: toSpec(state.send, state.sendPeople) }));
    } catch (failure) {
      setError(failure instanceof Error ? failure.message : String(failure));
    } finally {
      setBusy(false);
    }
  }

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent title={title} description={description}>
        <form className={styles.form} onSubmit={submit}>
          <Fields editing={editing} state={state} set={change => setState(current => ({ ...current, ...change }))} />
          {error ? <Alert tone="danger" title={failed}>{error}</Alert> : null}
          <div className={styles.actions}>
            <Button type="button" variant="ghost" onClick={() => onOpenChange(false)}>Cancel</Button>
            <Button type="submit" loading={busy}>{action}</Button>
          </div>
        </form>
      </DialogContent>
    </Dialog>
  );
}

export function NewRoomDialog({ open, onOpenChange, onCreated }: { open: boolean; onOpenChange: (open: boolean) => void; onCreated: (room: Room) => void }) {
  return (
    <RoomDialog
      open={open}
      onOpenChange={onOpenChange}
      initial={() => fresh}
      title="New room"
      description="Choose who owns this room, who can join, and who can publish tracks."
      failed="The room was not made"
      action="Create room"
      save={createRoom}
      onDone={onCreated}
    />
  );
}

export function EditRoomDialog({ room, open, onOpenChange, onSaved }: { room: Room; open: boolean; onOpenChange: (open: boolean) => void; onSaved: (room: Room) => void }) {
  return (
    <RoomDialog
      open={open}
      onOpenChange={onOpenChange}
      initial={() => fromRoom(room)}
      editing
      title="Room settings"
      description="Changes apply to everyone currently connected to the room."
      failed="Not saved"
      action="Save"
      save={change => updateRoom(room.id, change)}
      onDone={onSaved}
    />
  );
}
