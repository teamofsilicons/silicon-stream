/** The site's fixed facts: names and the app id at Silicon Accounts. Addresses are in lib/endpoints.ts. */
export const appConfig = {
  appId: "silicon-stream",
  name: "Silicon Stream",
  description:
    "Stream anything, live, between Carbons, Silicons and apps: rooms with tracks, over QUIC, WebSocket or HTTP. Nothing is stored. Watch every stream you can join in one place.",
  /** Where a signed-in visit to "/" goes. */
  home: "/streams",
  signIn: { scopes: [] as string[] },
} as const;
