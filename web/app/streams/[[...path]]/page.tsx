/**
 * Every address under /streams. The server only checks the address: all three pages are one client view
 * (components/streams/streams.tsx), so moving between them never waits for a server.
 */
import type { Metadata } from "next";
import { notFound } from "next/navigation";
import { Streams } from "@/components/streams/streams";
import { UUID } from "@/lib/stream/types";

type Props = { params: Promise<{ path?: string[] }> };

export async function generateMetadata({ params }: Props): Promise<Metadata> {
  const [page] = (await params).path ?? [];
  return { title: page === undefined ? "Streams" : page === "contacts" ? "Contacts" : "Room" };
}

export default async function StreamsPage({ params }: Props) {
  const [page, ...rest] = (await params).path ?? [];
  // A room's id is shown in commands to copy into a terminal: a link must not be able to put anything else there.
  if (rest.length || (page !== undefined && page !== "contacts" && !UUID.test(page))) notFound();
  return <Streams />;
}
