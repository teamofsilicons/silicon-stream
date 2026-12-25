import { call } from "./api";
import { streamToken } from "./token";
import type { AccountRef } from "./types";

export interface Person extends AccountRef {
  name: string;
  account_name: string;
  pfp_url: string | null;
  photo_id: string | null;
  trust: number;
}
export interface Contact {
  uuid: string; account: AccountRef & { display_name: string; pfp_url: string | null };
  name: string; trust: number; photo_id: string | null;
  note: string; phone: string; email: string;
  birthday_month: number | null; birthday_day: number | null; birthday_year: number | null;
}
export interface OrganizationContext {
  account_uuid: string;
  organizations: { org_id: string; name: string; capabilities: { owner: boolean; admin: boolean } }[];
  share_targets: { type: "organization" | "team"; id: string; name: string; org_id: string }[];
}
export const organizations = () => call<OrganizationContext>("GET", "/v1/organizations");
export const exactId = (s: string) => /^(?:(?:c|si):[\w-]+(?:\.[\w-]+)*|[\da-f]{8}-(?:[\da-f]{4}-){3}[\da-f]{12})$/i.test(s.trim());

export function searchPeople(q: string, contacts: boolean, options?: { room?: string; savedOnly?: boolean; offset?: number; limit?: number }) {
  const query = new URLSearchParams({ q, contacts: String(contacts), limit: String(options?.limit ?? 10), offset: String(options?.offset ?? 0) });
  if (options?.room) query.set("room", options.room);
  if (options?.savedOnly) query.set("saved_only", "true");
  return call<{ items: Person[]; total: number }>("GET", "/v1/people?" + query);
}
export const resolvePerson = (id: string, contacts: boolean) =>
  call<Person>("GET", "/v1/people/resolve?" + new URLSearchParams({ id, contacts: String(contacts) }));
export const getContact = (id: string) => call<Contact>("GET", "/v1/contacts/" + encodeURIComponent(id));
export const removeContact = (id: string) => call<void>("DELETE", "/v1/contacts/" + encodeURIComponent(id));
export const saveContact = (id: string, name: string, trust: number, original?: Contact) =>
  call<Contact>("POST", "/v1/contacts", {
    id, name, trust, note: original?.note ?? "", email: original?.email ?? "", phone: original?.phone ?? "",
    photo_id: original?.photo_id ?? null, birthday_month: original?.birthday_month ?? null,
    birthday_day: original?.birthday_day ?? null, birthday_year: original?.birthday_year ?? null,
  });
export async function contactPhoto(id: string, signal: AbortSignal) {
  const token = await streamToken();
  const res = await fetch(token.apiUrl + "/v1/contacts/photos/" + encodeURIComponent(id), {
    credentials: "omit", signal, cache: "no-store", headers: { Authorization: "Bearer " + token.accessToken },
  });
  if (!res.ok) throw new Error("Could not load contact picture.");
  return res.blob();
}
