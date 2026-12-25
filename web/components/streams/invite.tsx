"use client";

/** Inviting someone to a room through Ting (the owner's dialog), and a recipient's opt-in to such invitations. */
import { useEffect, useState, type FormEvent } from "react";
import { Alert } from "@teamofsilicons/silicon-ui/alert";
import { Button } from "@teamofsilicons/silicon-ui/button";
import { Checkbox } from "@teamofsilicons/silicon-ui/checkbox";
import { CopyButton } from "@teamofsilicons/silicon-ui/copy-button";
import { Dialog, DialogContent } from "@teamofsilicons/silicon-ui/dialog";
import { Input } from "@teamofsilicons/silicon-ui/input";
import { Select } from "@teamofsilicons/silicon-ui/select";
import { ApiError, enableNotifications, inviteToRoom, notificationInfo, type InviteRequest } from "@/lib/stream/api";
import { pendingInvitation } from "@/lib/stream/invitations";
import { PeoplePicker, ContactsChoice, IdentityLabel } from "./people";
import { useStreams } from "@/components/shell/app-shell";
import { resolvePerson, type Person } from "@/lib/stream/people";
import type { OrganizationRoom } from "@/lib/stream/types";
import styles from "./room-form.module.css";

/** The choice of one person rather than a team. */
const PERSON = "person";

export function InviteDialog({ room, account, organization, session, open, onOpenChange }: { room: string; organization?: OrganizationRoom; account: string; session: string | null; open: boolean; onOpenChange: (open: boolean) => void }) {
  const { contactsEnabled, orgs } = useStreams();
  const [person, setPerson] = useState<Person | null>(null);
  const [team, setTeam] = useState("");
  const teams = (orgs?.share_targets ?? []).filter(t=>t.type==="team" && t.org_id===organization?.id && organization?.teams[t.id.slice(t.org_id.length+1)]);
  const storageKey = `stream-invitation:${account}:${room}`;
  const [recipient, setRecipient] = useState("");
  const [target, setTarget] = useState("");
  const [message, setMessage] = useState("");
  const [whileHere, setWhileHere] = useState(false);
  const [attempt, setAttempt] = useState<InviteRequest | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [result, setResult] = useState<string | null>(null);

  useEffect(() => {
    if (!open) return;
    setPerson(null); setTeam("");
    setResult(null);
    setError(null);
    try {
      const saved = sessionStorage.getItem(storageKey);
      if (saved) {
        const pending = pendingInvitation(saved);
        if (!pending) {
          sessionStorage.removeItem(storageKey);
          setAttempt(null);
          setError("The saved invitation was damaged and has been cleared. Check Ting history before sending a new invitation.");
          return;
        }
        setAttempt(pending);
        setRecipient(pending.recipient);
        if (pending.recipient.startsWith("team:")) setTeam(pending.recipient);
        setTarget(pending.ting_session_id ?? "");
        setMessage(pending.message);
        setWhileHere(!!pending.from_session);
        setError("An earlier invitation has an unconfirmed result. Retry it with the same details.");
      } else {
        setAttempt(null);
        setRecipient("");
        setTarget("");
        setMessage("");
        setWhileHere(false);
      }
    } catch {
      setError("This browser cannot store a pending invitation. Allow session storage to send and safely retry invitations.");
    }
  }, [open, storageKey]);

  async function submit(event: FormEvent) {
    event.preventDefault();
    if (busy) return;
    if (!attempt && !team && !recipient.trim()) { setError("Choose a recipient."); return; }
    setBusy(true);
    let destination = attempt?.recipient ?? team;
    if (!destination) {
      try { destination = (person ?? await resolvePerson(recipient.trim(), contactsEnabled)).uuid; }
      catch (e) { setError(e instanceof Error ? e.message : String(e)); setBusy(false); return; }
    }
    const request = attempt ?? {
      request_id: crypto.randomUUID(),
      recipient: destination,
      message,
      ...(!team && target.trim() ? { ting_session_id: target.trim() } : {}),
      ...(whileHere && session ? { from_session: session } : {}),
    };
    if (new TextEncoder().encode(request.message).length > 1000) {
      setBusy(false); setError("Keep the message within 1000 bytes.");
      return;
    }
    setBusy(true);
    setError(null);
    setResult(null);
    try {
      // Save before mutation; closing/reloading this tab retains the exact request for retry.
      sessionStorage.setItem(storageKey, JSON.stringify(request));
      setAttempt(request);
      const receipt = await inviteToRoom(room, request);
      if (receipt.notification.status === "partial") {
        const failures = receipt.notification.recipients?.filter(r=>r.error).length ?? 0;
        setError(`${failures} team invitation(s) could not be confirmed. Retry to recover their delivery.`);
        return;
      }
      sessionStorage.removeItem(storageKey);
      setAttempt(null);
      setResult(receipt.notification.status === "complete" ?
        `Ting processed invitations for ${receipt.notification.recipients?.length ?? 0} team members.` :
        receipt.notification.status === "blocked"
          ? "The recipient has blocked this notification."
          : receipt.notification.silent || receipt.notification.status === "silent"
            ? "Queued for the recipient’s silent digest."
            : "Invitation accepted by Ting. Watch Here now to see when they join.",
      );
    } catch (failure) {
      setError(failure instanceof ApiError ? `${failure.message} ${failure.hint ?? ""}` : String(failure));
    } finally {
      setBusy(false);
    }
  }

  function discard() {
    sessionStorage.removeItem(storageKey);
    setAttempt(null);
    setError(null);
  }

  const locked = busy || !!attempt;
  return (
    <Dialog
      open={open}
      onOpenChange={value => {
        if (!busy) onOpenChange(value);
      }}
    >
      <DialogContent title="Invite to this room" description="Send an invitation through Ting. The recipient must already be allowed to join.">
        <form className={styles.form} onSubmit={submit}>
          {teams.length > 0 && <Select label="Send to" value={team || PERSON} disabled={locked} options={[{ value: PERSON, label: "A person" }, ...teams.map(t => ({ value: `team:${t.id}`, label: t.name }))]}
            onValueChange={value => { setTeam(value === PERSON ? "" : value); setTarget(""); }} />}
          {!team && <><PeoplePicker label="Recipient" text={recipient} selected={person} room={room} disabled={locked} onText={s=>{setRecipient(s);setPerson(null);}} onPick={p=>{setPerson(p);setRecipient(p.id);}} />
            {attempt && !person && <IdentityLabel id={attempt.recipient} fallback={attempt.recipient} />}
            {!locked && <ContactsChoice />}</>}
          <Input label="Message" value={message} maxLength={1000} disabled={locked} onChange={e => setMessage(e.target.value)} />
          {!team && <details className={styles.more}>
            <summary>Send to one running agent</summary>
            <Input label="Ting receiver session" value={target} disabled={locked} placeholder="recv_…" onChange={e => setTarget(e.target.value)} />
            <p className={styles.note}>Paste the ID from the agent’s notification listener. An empty field reaches the account’s active sessions. A disconnected receiver is never replaced by another.</p>
            <Checkbox label="Include my current room session so the agent can check whether I’m still here" checked={whileHere} disabled={locked || !session} onCheckedChange={checked => setWhileHere(checked === true)} />
          </details>}
          {error ? <Alert tone="danger" title="Invitation not confirmed">{error}</Alert> : null}
          {result ? <p role="status">{result}</p> : null}
          <div className={styles.actions}>
            {attempt ? <Button type="button" variant="ghost" disabled={busy} onClick={discard}>Discard saved attempt</Button> : null}
            <Button type="submit" loading={busy} disabled={!!result}>{attempt ? "Retry invitation" : "Send invitation"}</Button>
          </div>
          {attempt ? <p className={styles.note}>Retrying keeps the same invitation. Discarding it and sending again can create a second notification if Ting already accepted the first.</p> : null}
        </form>
      </DialogContent>
    </Dialog>
  );
}

function OptionalWebhook() {
  const [destination, setDestination] = useState("");
  let command = "";
  try {
    const url = new URL(destination);
    if (url.protocol === "https:" || url.protocol === "http:") {
      command = "ting webhook '" + url.href.replaceAll("'", "%27") + "'";
    }
  } catch {}
  return <details className={styles.more}><summary>Also receive invitations on a webhook</summary>
    <p className={styles.note}>Ting forwards invitations from the receiving device. Enter its destination URL and run the command on that device.</p>
    <Input label="Webhook destination" type="url" value={destination} placeholder="http://localhost:8080/ting" onChange={e=>setDestination(e.target.value)} />
    {command && <div className={styles.command}><code>{command}</code> <CopyButton value={command} label="Copy Ting webhook command" /></div>}
    {destination && !command && <p role="status" className={styles.note}>Enter a complete HTTP or HTTPS URL.</p>}
  </details>;
}

export function NotificationOptIn() {
  const [available, setAvailable] = useState(false);
  const [busy, setBusy] = useState(false);
  const [enabled, setEnabled] = useState(false);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    let active = true;
    void notificationInfo()
      .then(info => {
        if (active) setAvailable(info.enabled);
      })
      .catch(() => {});
    return () => {
      active = false;
    };
  }, []);

  async function enable() {
    setBusy(true);
    setError(null);
    try {
      await enableNotifications();
      setEnabled(true);
    } catch (failure) {
      setError(failure instanceof Error ? failure.message : String(failure));
    } finally {
      setBusy(false);
    }
  }

  if (!available) return null;
  return (
    <section className={styles.optIn} data-sq="surface" aria-labelledby="room-invitations">
      <div className={styles.optInHead}>
        <div>
          <h2 id="room-invitations" className={styles.optInTitle}>Room invitations</h2>
          <p className={styles.note}>Receive them in your Ting inbox, or with a running Ting listener.</p>
        </div>
        <Button variant="secondary" size="sm" loading={busy} disabled={enabled} onClick={enable}>{enabled ? "Notifications enabled" : "Enable notifications"}</Button>
      </div>
      <OptionalWebhook />
      {enabled ? <p role="status" className={styles.note}>You can manage or revoke Stream’s notification subscription in Ting.</p> : null}
      {error ? <Alert tone="danger" title="Notifications could not be enabled">{error}</Alert> : null}
    </section>
  );
}
