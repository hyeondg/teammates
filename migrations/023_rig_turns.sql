-- Private native endpoint only. The caller owns the upgrade transaction.
-- Keep session rowids (pagination), and freeze the old message rowid order.
ALTER TABLE rig_sessions ADD COLUMN sequence INTEGER NOT NULL DEFAULT 0;
ALTER TABLE rig_sessions ADD COLUMN active_message TEXT;
ALTER TABLE rig_sessions ADD COLUMN revision TEXT;
UPDATE rig_sessions SET sequence=(SELECT count(*) FROM rig_messages WHERE session=rig_sessions.id),
    revision=CASE WHEN length(scope)>65 AND substr(scope,-65,1)='/'
                  AND substr(scope,-64) NOT GLOB '*[^a-f0-9]*' THEN substr(scope,-64) END;

ALTER TABLE rig_messages RENAME TO rig_old_messages;
CREATE TABLE rig_messages (
    id TEXT PRIMARY KEY NOT NULL,
    session TEXT NOT NULL REFERENCES rig_sessions(id),
    submission TEXT,
    body TEXT NOT NULL,
    position INTEGER NOT NULL CHECK(position>0),
    role TEXT NOT NULL CHECK(role IN ('user_message','agent_message')),
    UNIQUE(session, submission),
    UNIQUE(session, position),
    CHECK(json_extract(body,'$.messageId') IS id AND json_extract(body,'$.sessionUpdate') IS role)
);
INSERT INTO rig_messages
SELECT id,session,submission,body,row_number() OVER (PARTITION BY session ORDER BY rowid),
       json_extract(body,'$.sessionUpdate') FROM rig_old_messages;
DROP TABLE rig_old_messages;

CREATE TABLE rig_turns (
    message TEXT PRIMARY KEY NOT NULL REFERENCES rig_messages(id),
    status TEXT NOT NULL CHECK(status IN ('unknown','running','completed','failed','cancelled','interrupted')),
    disposition TEXT,
    answer TEXT UNIQUE REFERENCES rig_messages(id),
    usage TEXT CHECK(usage IS NULL OR json_valid(usage)),
    CHECK((status='completed')=(answer IS NOT NULL))
);
-- Adjacency does not prove that a historical submission completed.
INSERT INTO rig_turns(message,status)
SELECT id,'unknown' FROM rig_messages WHERE role='user_message';

CREATE TABLE rig_checkpoints (
    session TEXT PRIMARY KEY NOT NULL REFERENCES rig_sessions(id),
    message TEXT NOT NULL REFERENCES rig_turns(message),
    source_end INTEGER NOT NULL CHECK(source_end>0),
    model_id TEXT NOT NULL,
    revision TEXT NOT NULL,
    summary TEXT NOT NULL
);
CREATE TABLE rig_effects (
    id TEXT PRIMARY KEY NOT NULL,
    message TEXT NOT NULL REFERENCES rig_turns(message),
    kind TEXT NOT NULL CHECK(kind IN ('read','stage')),
    receipt TEXT
);
PRAGMA user_version=23;
