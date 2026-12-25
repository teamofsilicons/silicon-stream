"use client";

/**
 * Sending from the page: a text frame on a track of this page's own (opened on first use, reliable, text/plain),
 * `chat` unless you name another. The field is drawn as Silicon UI's fields are (hairline, the blue focus halo); it is
 * the site's own because it holds two inputs, and Silicon UI's Textarea always shows a label above it.
 */
import { useRef, useState, type FormEvent, type KeyboardEvent } from "react";
import { SendHorizontal } from "lucide-react";
import { Button } from "@teamofsilicons/silicon-ui/button";
import { liveStore } from "@/lib/stream/live";
import type { TrackInfo } from "@/lib/stream/types";
import styles from "./room.module.css";

const TRACK_NAME = /^[A-Za-z0-9._-]{1,64}$/;

export function Composer({ room, canSend, live }: { room: string; canSend: boolean; live: boolean }) {
  const [text, setText] = useState("");
  const [trackName, setTrackName] = useState("chat");
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const own = useRef(new Map<string, TrackInfo>());
  const area = useRef<HTMLTextAreaElement>(null);
  const name = trackName.trim();
  const usable = canSend && live;

  async function send(event?: FormEvent) {
    event?.preventDefault();
    const message = text.trim();
    if (!message || !usable) return;
    if (!TRACK_NAME.test(name)) return setError("A track's name is 1 to 64 letters, digits, dots, dashes or underscores.");
    const session = liveStore.session(room);
    if (!session) return;
    setBusy(true);
    setError(null);
    try {
      let track = own.current.get(name);
      if (!track || !session.openTracks.some(open => open.id === track?.id)) {
        track = await session.openTrack(name, "reliable", "text/plain");
        own.current.set(name, track);
      }
      if (!session.send(track, message)) throw new Error("Not connected right now; try again in a moment.");
      liveStore.sent(room, track, message);
      setText("");
      if (area.current) area.current.style.height = "";
      requestAnimationFrame(() => area.current?.focus({ preventScroll: true }));
    } catch (failure) {
      own.current.delete(name);
      setError(failure instanceof Error ? failure.message : String(failure));
    } finally {
      setBusy(false);
    }
  }

  function onKey(event: KeyboardEvent<HTMLTextAreaElement>) {
    if (event.key === "Enter" && !event.shiftKey && !event.nativeEvent.isComposing) {
      event.preventDefault();
      void send();
    }
  }

  const placeholder = !live ? "Connecting…" : !canSend ? "This room's send rule does not include you." : "Send a message";
  return (
    <form className={styles.composer} onSubmit={send}>
      <div className={styles.field} data-sq="surface" data-off={usable ? undefined : ""}>
        <input className={styles.track} value={trackName} onChange={event => setTrackName(event.target.value)} disabled={!usable} aria-label="Track name" title="The track it goes out on" spellCheck={false} autoCapitalize="none" />
        <textarea
          ref={area}
          className={styles.message}
          rows={1}
          value={text}
          placeholder={placeholder}
          disabled={!usable}
          aria-label="Message"
          onChange={event => {
            setText(event.target.value);
            event.target.style.height = "auto";
            event.target.style.height = `${Math.min(event.target.scrollHeight, 180)}px`;
          }}
          onKeyDown={onKey}
        />
        <Button type="submit" size="sm" disabled={!usable || !text.trim()} loading={busy} aria-label="Send">
          <SendHorizontal size={16} strokeWidth={2} aria-hidden="true" />
        </Button>
      </div>
      <span className={styles.hint} role={error ? "alert" : undefined}>{error ?? "Enter sends, Shift+Enter starts a new line. The first box names the track."}</span>
    </form>
  );
}
