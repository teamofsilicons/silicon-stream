/**
 * What the streams pages open with, read on the server so the first HTML already shows it: the signed-in account, and
 * their rooms when the API answers in time. The browser then keeps the rooms fresh itself (components/shell).
 */
import { cookies } from "next/headers";
import type { SessionAccount } from "../account";
import type { Room } from "../stream/types";
import { serverEnv } from "./env";
import { sessionCookieName, sessionFromCookie } from "./session";

/** Longer than the API takes from here; past it the page goes out without rooms and the browser asks. */
const PATIENCE_MS = 700;

export async function opening(): Promise<{ account: SessionAccount; rooms: Room[] | null } | null> {
  const session = sessionFromCookie((await cookies()).get(sessionCookieName())?.value);
  if (!session) return null;
  let rooms: Room[] | null = null;
  try {
    const response = await fetch(`${serverEnv().streamBackendUrl}/v1/rooms?include=shared`, {
      headers: { Authorization: `Bearer ${session.at}`, Accept: "application/json" },
      cache: "no-store",
      signal: AbortSignal.timeout(PATIENCE_MS),
    });
    if (response.ok) rooms = ((await response.json()) as { rooms: Room[] }).rooms;
  } catch {
    // Slow or away: the browser asks for itself and says what went wrong.
  }
  return { account: session.acct, rooms };
}
