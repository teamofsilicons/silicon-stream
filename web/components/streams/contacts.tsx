"use client";

/** "/streams/contacts": the names, pictures and trust levels Stream reads from Silicon Contacts. */
import { useEffect, useState, type FormEvent } from "react";
import { Plus } from "lucide-react";
import { Alert } from "@teamofsilicons/silicon-ui/alert";
import { Badge } from "@teamofsilicons/silicon-ui/badge";
import { ConfirmMorph } from "@teamofsilicons/silicon-ui/confirm-morph";
import { Button } from "@teamofsilicons/silicon-ui/button";
import { Dialog, DialogContent } from "@teamofsilicons/silicon-ui/dialog";
import { Input } from "@teamofsilicons/silicon-ui/input";
import { PageBar } from "@teamofsilicons/silicon-ui/page-bar";
import { SearchField } from "@teamofsilicons/silicon-ui/search-field";
import { Page } from "@/components/layout/layout";
import { usePageTitle } from "@/components/layout/use-page-title";
import { useStreams } from "@/components/shell/app-shell";
import { ApiError } from "@/lib/stream/api";
import { getContact, removeContact, saveContact, searchPeople, type Contact, type Person } from "@/lib/stream/people";
import { ContactsChoice, PeoplePicker, PersonLabel } from "./people";
import form from "./room-form.module.css";
import styles from "./people.module.css";

function ContactEditor({ initial, onClose }: { initial: Person | null; onClose:()=>void }) {
  const { contactsChanged } = useStreams();
  const [person,setPerson]=useState(initial);
  const [query,setQuery]=useState(initial?.id ?? "");
  const [name,setName]=useState(initial?.name ?? "");
  const [trust,setTrust]=useState(String(initial?.trust || 1));
  const [original,setOriginal]=useState<Contact>();
  const [ready,setReady]=useState(false);
  const [busy,setBusy]=useState(false);
  const [error,setError]=useState("");
  useEffect(()=>{
    let active=true;
    setReady(false); setError(""); setOriginal(undefined);
    if (!person) return;
    setName(person.name); setTrust(String(person.trust || 1));
    void getContact(person.uuid).then(c=>{ if (active) {setOriginal(c); setName(c.name); setTrust(String(c.trust)); setReady(true);} })
      .catch(e=>{ if (!active) return; if (e instanceof ApiError && e.code==="contact_not_found") setReady(true); else setError(e.message); });
    return ()=>{active=false;};
  },[person]);
  async function submit(e: FormEvent) {
    e.preventDefault();
    if (!person || !ready || busy) return;
    setBusy(true); setError("");
    try {
      // Read immediately before the complete-snapshot save so unrelated fields
      // edited in Silicon Contacts while this dialog was open are retained.
      let latest: Contact | undefined;
      try { latest=await getContact(person.uuid); }
      catch (e) { if (!(e instanceof ApiError && e.code==="contact_not_found")) throw e; }
      if (latest?.name !== original?.name || latest?.trust !== original?.trust) {
        setOriginal(latest); setName(latest?.name ?? person.name); setTrust(String(latest?.trust || 1));
        setError("This contact changed in Silicon Contacts. Review the current name and trust before saving."); return;
      }
      await saveContact(person.uuid,name.trim(),Number(trust),latest);
      contactsChanged(); onClose();
    } catch (e) {setError(e instanceof Error?e.message:String(e));} finally {setBusy(false);}
  }
  return <Dialog open onOpenChange={open=>{if (!open && !busy) onClose();}}><DialogContent title={original || initial?.trust ? "Edit contact" : "Add contact"} description="Save a name and trust level in your Silicon Contacts address book.">
    <form onSubmit={submit} className={form.form}>
      <PeoplePicker label="Account" text={query} selected={person} disabled={busy || !!initial} onText={s=>{setQuery(s);setPerson(null);}} onPick={p=>{setPerson(p);setQuery(p.id);}} />
      {person && <><Input label="Saved name" value={name} required disabled={!ready || busy} onChange={e=>setName(e.target.value)} />
        <Input label="Trust" type="number" min={1} max={255} step={1} required value={trust} disabled={!ready || busy} onChange={e=>setTrust(e.target.value)} />
        <p className={form.note}>1 · In contacts &nbsp; 2 · Trusted &nbsp; Higher levels appear first.</p></>}
      {error && <Alert title="Contact" tone="danger">{error}</Alert>}
      <div className={form.actions}><Button type="button" variant="ghost" onClick={onClose} disabled={busy}>Cancel</Button><Button type="submit" disabled={!person || !ready} loading={busy}>Save contact</Button></div>
    </form>
    {original && <ConfirmMorph disabled={busy} label="Remove contact" prompt="Remove this contact from Silicon Contacts?" confirmLabel="Remove" pendingLabel="Removing" doneLabel="Removed" tone="danger" onConfirm={async () => {
      if (busy) return;
      setBusy(true); setError("");
      try {
        await removeContact(original.uuid);
        contactsChanged(); onClose();
      } catch (e) {
        if (e instanceof ApiError && e.code === "contact_not_found") { contactsChanged(); onClose(); return; }
        setError(e instanceof Error ? e.message : String(e));
        throw e;
      } finally { setBusy(false); }
    }} />}
    </DialogContent></Dialog>;
}

const PAGE = 25;

export function ContactsPage() {
  const { contactsEnabled, peopleVersion } = useStreams();
  usePageTitle("Contacts");
  const [query, setQuery] = useState("");
  const [offset, setOffset] = useState(0);
  const [page, setPage] = useState<{ items: Person[]; total: number } | null>(null);
  /** The contact being edited, null for a new one, undefined while the editor is closed. */
  const [editing, setEditing] = useState<Person | null | undefined>();
  const [error, setError] = useState("");
  useEffect(() => {
    let active = true;
    setPage(null);
    setError("");
    if (!contactsEnabled) return;
    const timer = setTimeout(() => {
      void searchPeople(query, true, { savedOnly: true, offset, limit: PAGE })
        .then(result => { if (active) setPage(result); })
        .catch(failure => { if (active) setError(failure.message); });
    }, query ? 160 : 0);
    return () => { active = false; clearTimeout(timer); };
  }, [contactsEnabled, peopleVersion, query, offset]);
  const more = !!page && offset + PAGE < page.total;
  return (
    <>
      <PageBar title="Contacts" actions={contactsEnabled ? <Button size="sm" onClick={() => setEditing(null)}><Plus size={16} strokeWidth={2} aria-hidden="true" />Add contact</Button> : null} />
      <Page>
        <div className={form.pair}>
          <p>Use the names, pictures and trust levels you saved in Silicon Contacts when you choose people in Stream.</p>
          <ContactsChoice />
        </div>
        {contactsEnabled ? (
          <div className={form.form}>
            <SearchField label="Find a contact" hideLabel placeholder="Find a contact" value={query} onValueChange={value => { setOffset(0); setQuery(value); }} />
            {error ? <Alert title="Contacts unavailable" tone="danger">{error}</Alert>
              : !page ? <p role="status" className={styles.muted}>Loading contacts…</p>
              : page.items.length === 0 ? <p className={styles.muted}>{query ? "No matching contacts." : "Your address book is empty."}</p>
              : (
                <ul className={styles.contacts} data-sq="clip">
                  {page.items.map(person => (
                    <li key={person.uuid}>
                      <button type="button" className={styles.contact} onClick={() => setEditing(person)}><PersonLabel person={person} /><Badge size="sm">Trust {person.trust}</Badge></button>
                    </li>
                  ))}
                </ul>
              )}
            {offset > 0 || more ? (
              <div className={form.actions}>
                <Button variant="secondary" size="sm" disabled={offset === 0} onClick={() => setOffset(value => Math.max(0, value - PAGE))}>Previous</Button>
                <Button variant="secondary" size="sm" disabled={!more} onClick={() => setOffset(value => value + PAGE)}>Next</Button>
              </div>
            ) : null}
          </div>
        ) : null}
        {editing !== undefined ? <ContactEditor initial={editing} onClose={() => setEditing(undefined)} /> : null}
      </Page>
    </>
  );
}
