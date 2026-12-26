import { Landing } from "@/components/landing/landing";
import { siteLinks } from "@/lib/server/accounts";
import { serverEnv } from "@/lib/server/env";

export const dynamic = "force-dynamic";

export default async function Home() {
  const env = serverEnv();
  return <Landing apiUrl={env.streamBackendUrl} links={await siteLinks(env)} />;
}
