"use client";

import { useCallback, useSyncExternalStore } from "react";
import { liveStore, type LiveRoom } from "./live";

/** Watches a room while the component is subscribed and returns its live state (null before the first subscription). */
export function useLiveRoom(id: string): LiveRoom | null {
  const subscribe = useCallback(
    (listener: () => void) => {
      liveStore.watch(id);
      const off = liveStore.subscribe(id, listener);
      return () => {
        off();
        liveStore.release(id);
      };
    },
    [id],
  );
  return useSyncExternalStore(subscribe, () => liveStore.snapshot(id), () => null);
}
