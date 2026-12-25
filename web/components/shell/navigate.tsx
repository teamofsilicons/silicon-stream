"use client";

/**
 * Moving inside /streams. Its pages are all in the browser already, so a link there changes the address (Next's router
 * follows history.pushState) instead of asking the server for a page that would hold nothing new.
 */
import type { AnchorHTMLAttributes, MouseEvent, Ref } from "react";
import { appConfig } from "@/lib/app.config";

const inside = (href: string) => href === appConfig.home || href.startsWith(`${appConfig.home}/`);

export function go(href: string): void {
  if (href !== window.location.pathname) window.history.pushState(null, "", href);
}

/** Follows a plain click on a link inside /streams here; every other click is the browser's. */
export function follow(event: MouseEvent<HTMLElement>, href: string): void {
  if (event.defaultPrevented || event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey || !inside(href)) return;
  event.preventDefault();
  go(href);
}

export function AppLink({ href, onClick, ...props }: AnchorHTMLAttributes<HTMLAnchorElement> & { href: string; ref?: Ref<HTMLAnchorElement> }) {
  return (
    <a
      {...props}
      href={href}
      onClick={event => {
        onClick?.(event);
        follow(event, href);
      }}
    />
  );
}
