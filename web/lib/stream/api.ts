/** Silicon Stream's HTTP API from the browser: bearer token, JSON, errors in the API's own shape. */
import { streamToken } from "./token";
import type { ApiErrorBody, Room, RuleSpec, OrganizationRoom } from "./types";

export class ApiError extends Error {
  constructor(
    readonly status: number,
    readonly code: string,
    message: string,
    readonly hint?: string,
  ) {
    super(message);
    this.name = "ApiError";
  }
}

export async function call<T>(method: string, path: string, body?: unknown, retried = false): Promise<T> {
  const token = await streamToken(retried);
  let response: Response;
  try {
    response = await fetch(`${token.apiUrl}${path}`, {
      method, credentials: "omit",
      headers: { Authorization: `Bearer ${token.accessToken}`, Accept: "application/json", ...(body === undefined ? {} : { "Content-Type": "application/json" }) },
      body: body === undefined ? undefined : JSON.stringify(body),
      cache: "no-store",
    });
  } catch {
    throw new ApiError(0, "unreachable", "Silicon Stream did not answer.", "Check your connection; it will try again.");
  }
  if (response.status === 401 && !retried) return call<T>(method, path, body, true);
  if (response.status === 204) return undefined as T;
  const json = (await response.json().catch(() => null)) as (T & Partial<ApiErrorBody>) | null;
  if (!response.ok) {
    const error = json?.error;
    throw new ApiError(response.status, error?.code ?? "http_error", error?.message ?? `Silicon Stream answered HTTP ${response.status}.`, error?.hint);
  }
  return json as T;
}

export const listRooms = () => call<{ rooms: Room[] }>("GET", "/v1/rooms?include=shared").then(list => list.rooms);
export const createRoom = (room: { name?: string; join?: RuleSpec; send?: RuleSpec; organization?: OrganizationRoom }) => call<Room>("POST", "/v1/rooms", room);
export const updateRoom = (id: string, change: { name?: string; join?: RuleSpec; send?: RuleSpec; organization?: OrganizationRoom }) =>
  call<Room>("PATCH", `/v1/rooms/${encodeURIComponent(id)}`, change);
export const deleteRoom = (id: string) => call<void>("DELETE", `/v1/rooms/${encodeURIComponent(id)}`);

export interface InviteRequest {
  request_id: string;
  recipient: string;
  ting_session_id?: string;
  from_session?: string;
  message: string;
}
export interface InviteReceipt {
  request_id: string;
  notification: { id?: string; status?: string; silent?: boolean; recipients?: { recipient: string; error?: {code: string}; notification?: {status?: string} }[] };
}
export const notificationInfo = () => call<{ enabled: boolean; app_id: string; ting_api_url: string | null }>("GET", "/v1/notifications");
export const enableNotifications = () => call<unknown>("POST", "/v1/notifications/enable", {});
export const inviteToRoom = (room: string, request: InviteRequest) => call<InviteReceipt>("POST", `/v1/rooms/${encodeURIComponent(room)}/invitations`, request);
