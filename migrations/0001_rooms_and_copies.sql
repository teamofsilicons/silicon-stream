-- Silicon Stream keeps two kinds of things here:
--   1. rooms and their settings, which must never get lost;
--   2. which copy of the server runs which room right now. That part is only about the
--      present: it goes away with its copy, and every row can be made again.
-- Frames, access tokens and the texts of invitations are never stored.

CREATE TABLE rooms (
    id uuid PRIMARY KEY,
    -- Who the room counts for: 'person:<account id>' or 'organization:<id>'.
    owner_key text NOT NULL,
    -- The settings, in exactly the form the server's `RoomConfig` has as JSON. Times stay
    -- text in it, so they keep every digit.
    config jsonb NOT NULL,
    -- One higher with every change.
    version bigint NOT NULL DEFAULT 1,
    CONSTRAINT rooms_config_is_this_room CHECK ((config ->> 'id')::uuid = id)
);

-- Only `move-data` uses this: the rooms that came from the old state file, with the SHA-256 of
-- their settings as they were there. Without a foreign key on purpose: a room that was moved
-- and then deleted here leaves its trace, so a second run does not bring it back to life.
CREATE TABLE moved_rooms (
    room uuid PRIMARY KEY,
    sha256 bytea NOT NULL CHECK (octet_length(sha256) = 32)
);

-- "My rooms", and the limit of rooms per owner. Room ids grow with time: oldest first.
CREATE INDEX rooms_owner ON rooms (owner_key, id);

-- "Shared with me": rooms whose join rule is `only` and names the account.
CREATE INDEX rooms_named ON rooms USING gin ((config -> 'join' -> 'accounts') jsonb_path_ops)
    WHERE config -> 'join' ->> 'mode' = 'only';

-- One row for every running copy of the server.
CREATE TABLE copies (
    id uuid PRIMARY KEY,
    -- Where the other copies reach it, inside the cluster (address:port).
    http_addr text NOT NULL,
    quic_addr text,
    -- SHA-256 of the certificate it shows to other copies over QUIC. Made new at every start.
    -- Both are missing for a copy that runs without QUIC (`STREAM_QUIC=off`).
    certificate_sha256 bytea,
    -- It is stopping and takes no new rooms.
    draining boolean NOT NULL DEFAULT false,
    started_at timestamptz NOT NULL DEFAULT now(),
    -- Until when its rooms are its own, by the clock of Postgres. The copy moves this forward
    -- every two seconds. Another copy may take its rooms only after this moment; the copy itself
    -- stops sending a little earlier. Renewing and taking over both lock this row.
    valid_until timestamptz NOT NULL,
    CONSTRAINT copies_certificate_sha256_length CHECK (octet_length(certificate_sha256) = 32),
    CONSTRAINT copies_quic CHECK ((quic_addr IS NULL) = (certificate_sha256 IS NULL))
);

-- The home copy of each room with people in it. All live work for the room happens there.
-- The primary key is what makes two homes for one room impossible.
CREATE TABLE room_homes (
    room uuid PRIMARY KEY REFERENCES rooms (id) ON DELETE CASCADE,
    copy uuid NOT NULL REFERENCES copies (id) ON DELETE CASCADE,
    -- For the lists of rooms.
    members integer NOT NULL DEFAULT 0,
    tracks integer NOT NULL DEFAULT 0
);
CREATE INDEX room_homes_copy ON room_homes (copy);

-- How many live sessions an account has on each copy. The limit counts all copies together.
-- `account` is text because old Silicon Accounts ids are not UUIDs.
CREATE TABLE account_sessions (
    account text NOT NULL,
    copy uuid NOT NULL REFERENCES copies (id) ON DELETE CASCADE,
    sessions integer NOT NULL,
    PRIMARY KEY (account, copy)
);
CREATE INDEX account_sessions_copy ON account_sessions (copy);

-- Invitations an account sent since `since`, for the limit per minute.
CREATE TABLE invitation_counts (
    account text PRIMARY KEY,
    since timestamptz NOT NULL DEFAULT now(),
    sent integer NOT NULL
);
CREATE INDEX invitation_counts_since ON invitation_counts (since);
