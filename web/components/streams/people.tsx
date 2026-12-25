"use client";

import { X } from "lucide-react";
import { useCallback, useEffect, useId, useRef, useState, type KeyboardEvent } from "react";
import { Checkbox } from "@teamofsilicons/silicon-ui/checkbox";
import { useStreams } from "@/components/shell/app-shell";
import { contactPhoto, exactId, resolvePerson, searchPeople, type Person } from "@/lib/stream/people";
import styles from "./people.module.css";

export function ContactsChoice() {
  const { contactsEnabled, setContactsEnabled } = useStreams();
  return <Checkbox label="Use my Silicon Contacts" checked={contactsEnabled} onCheckedChange={checked => setContactsEnabled(checked === true)} />;
}

function Portrait({ person }: { person: Person }) {
  const [photo, setPhoto] = useState<{ id: string; url: string } | null>(null);
  const [failed, setFailed] = useState<ReadonlySet<string>>(() => new Set());
  useEffect(() => {
    const id = person.photo_id;
    if (!id) return;
    const controller = new AbortController();
    let url = "";
    void contactPhoto(id, controller.signal).then(blob => {
      if (!controller.signal.aborted) {
        url = URL.createObjectURL(blob);
        setPhoto({ id, url });
      }
    }).catch(() => {});
    return () => { controller.abort(); if (url) URL.revokeObjectURL(url); };
  }, [person.photo_id]);
  const custom = photo?.id === person.photo_id ? photo?.url : "";
  const src = custom && !failed.has(custom) ? custom : person.pfp_url;
  return src && !failed.has(src)
    ? <img className={styles.avatar} src={src} referrerPolicy="no-referrer" alt="" onError={() => setFailed(previous => new Set([...previous, src]))} />
    : <span className={styles.avatar} aria-hidden="true">{(person.name || person.id).replace(/^(si|c):/i, "").slice(0, 2).toUpperCase()}</span>;
}

export function PersonLabel({ person }: { person: Person }) {
  return <span className={styles.person}><Portrait person={person} /><span className={styles.names}><strong>{person.name}</strong>{person.name !== person.id && <small>{person.id}</small>}</span></span>;
}

// Share in-flight resolutions when one participant owns several tracks or sessions.
const profiles = new Map<string, { person: Person; expires: number }>();
const flights = new Map<string, Promise<Person>>();
const keyOf = (id: string, contacts: boolean, owner: string, version: number) => JSON.stringify([owner, contacts, version, id]);
function resolveOnce(id: string, contacts: boolean, owner: string, version: number) {
  const key = keyOf(id, contacts, owner, version);
  const cached = profiles.get(key);
  if (cached && cached.expires > Date.now()) return Promise.resolve(cached.person);
  const running = flights.get(key);
  if (running) return running;
  const pending = resolvePerson(id, contacts).then(person => {
    if (profiles.size >= 256) {
      const oldest = profiles.keys().next().value;
      if (oldest !== undefined) profiles.delete(oldest);
    }
    profiles.set(key, { person, expires: Date.now() + 30_000 });
    return person;
  }).finally(() => flights.delete(key));
  flights.set(key, pending);
  return pending;
}
export function IdentityLabel({ id, fallback, compact }: { id: string; fallback: string; compact?: boolean }) {
  const { account, contactsEnabled, peopleVersion } = useStreams();
  const [found, setFound] = useState<{ key: string; person: Person } | null>(null);
  const owner = account.uuid;
  const key = keyOf(id, contactsEnabled, owner, peopleVersion);
  useEffect(() => {
    let active = true;
    void resolveOnce(id, contactsEnabled, owner, peopleVersion).then(person => { if (active) setFound({ key, person }); }).catch(() => {});
    return () => { active = false; };
  }, [key, id, contactsEnabled, owner, peopleVersion]);
  // Somebody already looked up is shown by name at once, not first by id.
  const person = found?.key === key ? found.person : profiles.get(key)?.person;
  if (!person) return <span>{fallback}</span>;
  return compact ? <span title={person.id}>{person.name}</span> : <PersonLabel person={person} />;
}

export function PeoplePicker({ label, text, onText, onPick, selected, room, disabled, multiple, onIdentifiers }: {
  label: string; text: string; onText: (s: string) => void; onPick: (person: Person) => void;
  selected?: Person | null; room?: string; disabled?: boolean; multiple?: boolean; onIdentifiers?: (ids: string[]) => void;
}) {
  const { account, contactsEnabled, peopleVersion } = useStreams();
  const id = useId();
  const [focus, setFocus] = useState(false);
  const [rows, setRows] = useState<Person[]>([]);
  const [index, setIndex] = useState(-1);
  const [error, setError] = useState("");
  const [loading, setLoading] = useState(false);
  const [resolved, setResolved] = useState<Person | null>(null);
  const pickRef = useRef(onPick);
  pickRef.current = onPick;
  const current = text.trim();
  const select = useCallback((person: Person) => { setFocus(false); setIndex(-1); pickRef.current(person); }, []);
  useEffect(() => {
    let active = true;
    setResolved(null);
    if (!exactId(current)) return;
    const timer = setTimeout(() => {
      void resolveOnce(current, contactsEnabled, account.uuid, peopleVersion).then(person => { if (active) setResolved(person); }).catch(() => {});
    }, 180);
    return () => { active = false; clearTimeout(timer); };
  }, [current, account, contactsEnabled, peopleVersion]);
  useEffect(() => {
    setRows([]); setIndex(-1); setError("");
    if (!focus || disabled) { setLoading(false); return; }
    let active = true;
    setLoading(true);
    const timer = setTimeout(() => {
      void searchPeople(current, contactsEnabled, { room }).then(page => { if (active) setRows(page.items); })
        .catch(e => { if (active) setError(e.message); }).finally(() => { if (active) setLoading(false); });
    }, current ? 180 : 0);
    return () => { clearTimeout(timer); active = false; };
  }, [current, focus, contactsEnabled, room, disabled, peopleVersion]);

  const preview = resolved && (!selected || selected.uuid === resolved.uuid) ? resolved : selected;
  function keydown(e: KeyboardEvent<HTMLInputElement>) {
    if (e.key === "Escape" && focus) { e.preventDefault(); e.stopPropagation(); setFocus(false); return; }
    if (e.key === "ArrowDown" || e.key === "ArrowUp") {
      e.preventDefault(); setFocus(true);
      setIndex(i => rows.length ? (e.key === "ArrowDown" ? (i + 1) % rows.length : (i <= 0 ? rows.length - 1 : i - 1)) : -1); return;
    }
    if (e.key === "Enter" || (multiple && e.key === ",")) {
      e.preventDefault();
      const chosen = index >= 0 ? rows[index] : resolved ?? (exactId(current) ? undefined : rows[0]);
      if (chosen) { select(chosen); return; }
      if (current) void resolvePerson(current, contactsEnabled).then(person => {
        if (input.current?.value.trim() === current) select(person);
      }).catch(e => setError(e.message));
    }
  }
  const input = useRef<HTMLInputElement>(null);
  return <div className={styles.field} onBlur={e => { if (!e.currentTarget.contains(e.relatedTarget)) {
      setFocus(false);
      if (multiple && exactId(current)) onIdentifiers?.([resolved?.uuid ?? current]);
    } }}>
    <label htmlFor={id}>{label}</label>
    <input id={id} ref={input} data-sq="surface" role="combobox" autoComplete="off" aria-autocomplete="list" aria-controls={id+"-options"}
      aria-expanded={focus && !disabled} aria-activedescendant={focus && index >= 0 ? id+"-"+index : undefined}
      placeholder="Search by name or enter c:id or si:id" value={text} disabled={disabled}
      onPaste={event => {
        if (!onIdentifiers) return;
        const identifiers = event.clipboardData.getData("text").trim().split(/[\s,]+/);
        if (identifiers.length > 1 && identifiers.every(exactId)) {
          event.preventDefault(); onIdentifiers(identifiers); setFocus(false);
        }
      }}
      onFocus={() => setFocus(true)} onChange={e => { setResolved(null); onText(e.target.value); setFocus(true); }} onKeyDown={keydown} />
    {focus && !disabled && <div className={styles.options} data-sq="clip" role="listbox" id={id+"-options"} aria-label={label+" suggestions"}>
      {rows.map((p,i) => <button type="button" key={p.uuid} id={id+"-"+i} role="option" aria-selected={index === i} tabIndex={-1}
        onMouseDown={e => e.preventDefault()} onClick={() => select(p)}><PersonLabel person={p} />{p.trust > 0 && <small>Trust {p.trust}</small>}</button>)}
      {!rows.length && <span className={styles.hint}>{error || (loading ? "Searching…" : "No matches. Try a full account ID.")}</span>}
    </div>}
    {preview && <div aria-label="Selected account" className={styles.preview}><PersonLabel person={preview} /></div>}
    {error && !focus && <span role="status" className={styles.hint}>{error}</span>}
  </div>;
}

export function PeopleListField({ label, value, onChange }: { label: string; value: string[]; onChange: (ids: string[]) => void }) {
  const [query,setQuery] = useState("");
  return <div className={styles.list}><PeoplePicker label={label} text={query} onText={setQuery} multiple onIdentifiers={ids=>{
    onChange([...new Set([...value, ...ids])]); setQuery("");
  }} onPick={p => {
    if (!value.includes(p.uuid)) onChange([...value,p.uuid]);
    setQuery("");
  }} />{value.length > 0 && <ul className={styles.chips}>{value.map(id => <li key={id} data-sq="surface"><IdentityLabel id={id} fallback={id} />
    <button type="button" aria-label={"Remove "+id} onClick={() => onChange(value.filter(x=>x!==id))}><X size={14} strokeWidth={2} aria-hidden="true" /></button></li>)}</ul>}</div>;
}
