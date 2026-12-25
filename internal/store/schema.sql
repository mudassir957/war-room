CREATE TABLE IF NOT EXISTS cards (
    id      BIGSERIAL PRIMARY KEY,
    room_id TEXT NOT NULL,
    title   TEXT NOT NULL,
    col     TEXT NOT NULL,
    pos     TEXT COLLATE "C" NOT NULL,
    version INT  NOT NULL DEFAULT 1
);
CREATE INDEX IF NOT EXISTS cards_room ON cards (room_id, col, pos);

-- One counter per room. Updating it locks the row, so events get
-- gap-free numbers in commit order.
CREATE TABLE IF NOT EXISTS room_seq (
    room_id TEXT PRIMARY KEY,
    seq     BIGINT NOT NULL
);

-- Append-only history, used for replay.
CREATE TABLE IF NOT EXISTS room_events (
    room_id    TEXT   NOT NULL,
    seq        BIGINT NOT NULL,
    type       TEXT   NOT NULL,
    card       JSONB  NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (room_id, seq)
);