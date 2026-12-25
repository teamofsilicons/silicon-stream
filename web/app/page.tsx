import { Landing } from "@/components/landing/landing";
import { serverEnv } from "@/lib/server/env";

export const dynamic = "force-dynamic";

function apiUrl(): string {
  try {
    return serverEnv().streamApiUrl;
  } catch {
    return "https://api.stream.teamofsilicons.com";
  }
}

export default function Home() {
  return <Landing apiUrl={apiUrl()} />;
}
