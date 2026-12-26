import { redirect } from "next/navigation";
import { preconnect } from "react-dom";
import type { ReactNode } from "react";
import { AppShell } from "@/components/shell/app-shell";
import { siteLinks } from "@/lib/server/accounts";
import { serverEnv } from "@/lib/server/env";
import { opening } from "@/lib/server/opening";

export default async function StreamsLayout({ children }: { children: ReactNode }) {
  // The page's first call to the API waits for its script and a token; the connection need not.
  preconnect(serverEnv().streamBackendUrl, { crossOrigin: "anonymous" });
  const [start, links] = await Promise.all([opening(), siteLinks()]);
  if (!start) redirect("/auth/sign-in");
  return <AppShell account={start.account} initialRooms={start.rooms} links={links}>{children}</AppShell>;
}
