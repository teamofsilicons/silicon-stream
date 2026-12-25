"use client";

import { useCallback, useEffect, useState, useSyncExternalStore, type RefObject } from "react";
import { liveStore, type LiveRoom } from "./live";

/**
 * Watches a room while the component is subscribed and returns its live state (null before the first subscription).
 * With `live` false it stays disconnected and keeps what it has.
 */
export function useLiveRoom(id: string, live = true): LiveRoom | null {
  const subscribe = useCallback(
    (listener: () => void) => {
      liveStore.watch(id, live);
      const off = liveStore.subscribe(id, listener);
      return () => {
        off();
        liveStore.release(id, live);
      };
    },
    [id, live],
  );
  return useSyncExternalStore(subscribe, () => liveStore.snapshot(id), () => null);
}

/** Whether the element is on screen, in a tab that is showing. */
export function useOnScreen(ref: RefObject<Element | null>): boolean {
  const [seen, setSeen] = useState(false);
  useEffect(() => {
    if (!ref.current) return;
    let inView = false;
    const update = () => setSeen(inView && document.visibilityState === "visible");
    const observer = new IntersectionObserver(entries => {
      inView = entries.at(-1)?.isIntersecting ?? false;
      update();
    });
    observer.observe(ref.current);
    document.addEventListener("visibilitychange", update);
    return () => {
      observer.disconnect();
      document.removeEventListener("visibilitychange", update);
    };
  }, [ref]);
  return seen;
}
