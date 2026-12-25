"use client";

import { useEffect } from "react";
import { appConfig } from "@/lib/app.config";

/** The tab's title for a page the browser moved to by itself (components/shell/navigate.tsx). */
export function usePageTitle(title: string): void {
  useEffect(() => {
    document.title = `${title} · ${appConfig.name}`;
  }, [title]);
}
