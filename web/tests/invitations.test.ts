import test from "node:test";
import assert from "node:assert/strict";
import { pendingInvitation } from "../lib/stream/invitations";

const request = { request_id: "0192f3a1-0000-7000-8000-000000000123", recipient: "si:scout", message: "Join\nwhen ready", ting_session_id: "recv_one" };

test("reload keeps the original request ID, receiver, source session, and content", () => {
  const body = {...request, from_session: "0192f3a1-0000-7000-8000-00000000a11c"};
  assert.deepEqual(pendingInvitation(JSON.stringify(body)), body);
  assert.deepEqual(pendingInvitation(JSON.stringify(request)), request);
});

test("corrupt storage cannot select an API, send as another account, or confuse session namespaces", () => {
  for (const body of [null, [], { ...request, api_url: "https://other.invalid" }, { ...request, from: "c:other" },
    { ...request, ting_session_id: request.request_id }, { ...request, from_session: "recv_other" },
    { ...request, request_id: "00000000-0000-0000-0000-000000000000" }, { ...request, message: "😃".repeat(251) },
    { ...request, message: "message\u001b[2J" }]) {
    assert.equal(pendingInvitation(JSON.stringify(body)), null);
  }
  assert.equal(pendingInvitation("not JSON"), null);
});
