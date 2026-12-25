"use client";

/** The phone's menu: the browser's own popover, so it opens before script runs. Script only closes it after a choice. */
import { useId, useRef, type ReactNode } from "react";
import { Menu } from "lucide-react";
import styles from "./nav.module.css";

export function NavMenu({ children }: { children: ReactNode }) {
  const id = useId();
  const menu = useRef<HTMLDivElement>(null);
  return (
    <>
      <button type="button" className={styles.toggle} data-sq="surface" popoverTarget={id} aria-label="Menu">
        <Menu size={20} aria-hidden="true" />
      </button>
      <div ref={menu} id={id} popover="auto" className={styles.menu} data-sq="surface" onClick={event => (event.target as Element).closest("a") && menu.current?.hidePopover()}>
        {children}
      </div>
    </>
  );
}
