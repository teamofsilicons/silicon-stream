import type { InviteRequest } from "./api";
import { UUID } from "./types";

const TARGET = /^recv_[A-Za-z0-9_-]{1,250}$/;

/** Only restore well-formed pending requests; browser storage is not an authority. */
export function pendingInvitation(raw: string): InviteRequest | null {
  try {
    const value: unknown = JSON.parse(raw);
    if (!value || typeof value !== "object" || Array.isArray(value)) return null;
    const body = value as Record<string, unknown>;
    if (Object.keys(body).some(key => !["request_id", "recipient", "message", "ting_session_id", "from_session"].includes(key))) return null;
    if (typeof body.request_id !== "string" || !UUID.test(body.request_id) || body.request_id === "00000000-0000-0000-0000-000000000000") return null;
    if (typeof body.recipient !== "string" || !body.recipient.trim()) return null;
    if (typeof body.message !== "string" || new TextEncoder().encode(body.message).length > 1000 || /[\x00-\x09\x0b-\x1f\x7f]/.test(body.message)) return null;
    if (body.ting_session_id !== undefined && (typeof body.ting_session_id !== "string" || !TARGET.test(body.ting_session_id))) return null;
    if (body.from_session !== undefined && (typeof body.from_session !== "string" || !UUID.test(body.from_session))) return null;
    return body as unknown as InviteRequest;
  } catch { return null; }
}
