"use client";

import { Check, CircleAlert, Copy } from "lucide-react";
import { useCopyFeedback } from "@teamofsilicons/silicon-ui/lib/use-copy-feedback";
import styles from "./terminal.module.css";

const STATES = { idle: [Copy, "Copy"], copied: [Check, "Copied"], error: [CircleAlert, "Not copied"] } as const;

export function CopyCommands({ code }: { code: string }) {
  const { state, copy } = useCopyFeedback();
  const [Icon, label] = STATES[state as keyof typeof STATES];
  return (
    <button type="button" className={styles.copy} data-sq="surface" onClick={() => void copy(code)}>
      <Icon size={14} strokeWidth={2} aria-hidden="true" />
      <span aria-live="polite">{label}</span>
    </button>
  );
}
