/**
 * What a frame is, for showing it: text, JSON, an image, or bytes.
 * Silicon Stream carries opaque bytes; the track's content type (when the sender gave one) and the bytes themselves
 * decide.
 */
import type { Frame } from "./session";

export type Shown =
  | { kind: "text"; text: string }
  /** As it was sent; indentJson() makes it readable. */
  | { kind: "json"; text: string }
  | { kind: "image"; url: string; type: string }
  | { kind: "bytes"; size: number; hex: string };

/** The most text kept of one frame: a frame can be megabytes, and a page keeps the last 400. */
export const MAX_SHOWN_CHARS = 20_000;

const strict = new TextDecoder("utf-8", { fatal: true });

export function decodeText(payload: Uint8Array): string | null {
  try {
    return strict.decode(payload);
  } catch {
    return null;
  }
}

const hex = (payload: Uint8Array) =>
  Array.from(payload.subarray(0, 24), byte => byte.toString(16).padStart(2, "0")).join(" ") + (payload.length > 24 ? " …" : "");

/** How to show a frame. Image frames get an object URL the caller must revoke. */
export function show(frame: Frame): Shown {
  const type = (frame.track.content_type ?? "").toLowerCase();
  if (type.startsWith("image/")) {
    const copy = new Uint8Array(frame.payload);
    return { kind: "image", type, url: URL.createObjectURL(new Blob([copy], { type })) };
  }
  const binaryType = type.startsWith("audio/") || type.startsWith("video/") || type === "application/octet-stream";
  const text = binaryType ? null : decodeText(frame.payload);
  if (text === null) return { kind: "bytes", size: frame.payload.length, hex: hex(frame.payload) };
  if (text.length > MAX_SHOWN_CHARS) return { kind: "text", text: `${text.slice(0, MAX_SHOWN_CHARS)}… (${text.length - MAX_SHOWN_CHARS} more characters)` };
  const looksJson = type.includes("json") || /^\s*[[{]/.test(text);
  if (looksJson) {
    try {
      JSON.parse(text);
      return { kind: "json", text };
    } catch {
      // Not JSON after all: show the text.
    }
  }
  return { kind: "text", text };
}

export const indentJson = (text: string) => JSON.stringify(JSON.parse(text), null, 2);

/** One line for a card. */
export function oneLine(shown: Shown): string {
  switch (shown.kind) {
    case "text":
      return shown.text.replace(/\s+/g, " ").trim() || "(empty)";
    case "json":
      return shown.text.replace(/\s+/g, " ").trim();
    case "image":
      return `image (${shown.type})`;
    case "bytes":
      return `${formatBytes(shown.size)} · ${shown.hex}`;
  }
}

export function formatBytes(size: number): string {
  if (size < 1024) return `${size} B`;
  if (size < 1024 * 1024) return `${(size / 1024).toFixed(1)} KB`;
  return `${(size / 1024 / 1024).toFixed(1)} MB`;
}
