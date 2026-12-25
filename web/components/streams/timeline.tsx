"use client";

/** Every frame that arrived since the page opened, newest last, shown as what it is: text, JSON, an image or bytes. */
import { memo } from "react";
import { formatBytes, indentJson } from "@/lib/stream/frames";
import type { Item } from "@/lib/stream/live";
import { IdentityLabel } from "./people";
import styles from "./room.module.css";

const clock = (wall: number) => {
  const date = new Date(wall);
  return `${date.toLocaleTimeString("en-GB", { hour12: false })}.${String(date.getMilliseconds()).padStart(3, "0")}`;
};

function Body({ item }: { item: Item }) {
  const shown = item.shown;
  switch (shown.kind) {
    case "text":
      return <p className={styles.body}>{shown.text || "(empty)"}</p>;
    case "json":
      return <pre className={styles.pre}>{indentJson(shown.text)}</pre>;
    case "image":
      // eslint-disable-next-line @next/next/no-img-element -- a frame's bytes as an object URL
      return <img className={styles.image} src={shown.url} alt={`A frame on ${item.track.name}`} />;
    case "bytes":
      return <span className={styles.bytes}>{shown.hex}</span>;
  }
}

/** One frame. An item never changes once it is in the list, so a new frame renders one row, not all 400. */
const Row = memo(function Row({ item }: { item: Item }) {
  return (
    <li className={styles.frame} data-mine={item.mine ? "" : undefined}>
      <span className={styles.when}>{clock(item.wall)}</span>
      <div className={styles.what}>
        <span className={styles.label}>
          <span className={styles.trackName}>{item.track.name}</span>
          <span>{item.mine ? "you" : <IdentityLabel id={item.track.sender.uuid} fallback={item.track.sender.id} compact />}</span>
          <span>{item.track.mode}</span>
          {item.track.content_type ? <span>{item.track.content_type}</span> : null}
          <span>{formatBytes(item.size)}</span>
        </span>
        <Body item={item} />
      </div>
    </li>
  );
});

export function Timeline({ items }: { items: Item[] }) {
  return (
    <ol className={styles.timeline}>
      {items.map(item => (
        <Row key={item.n} item={item} />
      ))}
    </ol>
  );
}
