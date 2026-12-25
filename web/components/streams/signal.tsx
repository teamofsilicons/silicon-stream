/**
 * A room's picture: its last two minutes as columns of marks, over a faint wave that is the room's own. The marks are the
 * Silicon mark's two shapes, dots for a Carbon's room and squares for a Silicon's, in a pair of colours picked from the
 * room's id, so a room looks the same everywhere.
 */
import type { CSSProperties } from "react";
import type { AccountKind } from "@/lib/account";
import { BUCKETS } from "@/lib/stream/live";
import styles from "./signal.module.css";

const ROWS = 12;

const seedOf = (id: string) => parseInt(id.slice(-6), 16) || 0;

/** The room's two colours, as the custom properties the card's wash and the marks read. */
export function roomColours(id: string): CSSProperties {
  const pair = (seedOf(id) % 4) + 1;
  return { "--room-1": `var(--silicon-mark-${pair}-from)`, "--room-2": `var(--silicon-mark-${pair}-to)` } as CSSProperties;
}

/** Zero-length strokes: their caps are the marks, so a whole picture is one path. */
const marks = (heights: number[]) => heights.map((height, x) => Array.from({ length: height }, (_, y) => `M${x} ${ROWS - 1 - y}h0`).join("")).join("");

export function Signal({ id, kind, activity = [], label }: { id: string; kind: AccountKind; activity?: number[]; label?: string }) {
  const seed = seedOf(id) % 97;
  const rest = Array.from({ length: BUCKETS }, (_, x) => Math.round(3.4 + 1.7 * Math.sin(x * 0.42 + seed) + 1.2 * Math.sin(x * 0.9 + seed * 2)));
  const most = Math.max(...activity, 1);
  const now = activity.map(count => (count ? Math.max(1, Math.round((count / most) * ROWS)) : 0));
  return (
    <svg className={styles.signal} viewBox={`-.5 -.5 ${BUCKETS} ${ROWS}`} strokeLinecap={kind === "carbon" ? "round" : "square"} role={label ? "img" : undefined} aria-label={label} aria-hidden={label ? undefined : "true"}>
      <defs>
        <linearGradient id={`signal-${id}`} gradientUnits="userSpaceOnUse" x1="0" x2={BUCKETS}>
          <stop stopColor="var(--room-1)" />
          <stop offset="1" stopColor="var(--room-2)" />
        </linearGradient>
      </defs>
      <g stroke={`url(#signal-${id})`} strokeWidth={kind === "carbon" ? 0.72 : 0.62}>
        <path d={marks(rest)} opacity=".3" />
        <path d={marks(now)} />
      </g>
    </svg>
  );
}
