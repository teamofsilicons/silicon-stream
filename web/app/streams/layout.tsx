import { redirect } from "next/navigation";
import { preconnect } from "react-dom";
import type { ReactNode } from "react";
import { AppShell } from "@/components/shell/app-shell";
import { serverEnv } from "@/lib/server/env";
import { opening } from "@/lib/server/opening";

export default async function StreamsLayout({ children }: { children: ReactNode }) {
  // The page's first call to the API waits for its script and a token; the connection need not.
  preconnect(serverEnv().streamApiUrl, { crossOrigin: "anonymous" });
  const start = await opening();
  if (!start) redirect("/auth/sign-in");
  return <AppShell account={start.account} initialRooms={start.rooms}>{children}</AppShell>;
}
