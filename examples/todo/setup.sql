-- The example database for docs/getting-started.md.
-- Run as a superuser against an empty database:  psql -d todo -f setup.sql

\set ON_ERROR_STOP on

CREATE TABLE tasks (
  id         uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  team_id    text NOT NULL,
  title      text NOT NULL,
  done       boolean NOT NULL DEFAULT false,
  notes      text NOT NULL DEFAULT '',
  updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX tasks_team_id_idx ON tasks (team_id);

INSERT INTO tasks (team_id, title) VALUES
  ('red',  'Buy milk'),
  ('red',  'Fix the gate'),
  ('blue', 'Not yours');

-- The role Since connects as.
DO $$ BEGIN
  CREATE ROLE since LOGIN PASSWORD 'since' REPLICATION;
EXCEPTION WHEN duplicate_object THEN NULL;
END $$;
GRANT USAGE ON SCHEMA public TO since;
GRANT SELECT, INSERT, UPDATE ON tasks TO since;

-- The change feed needs the full old row for deletes and scope changes.
-- The publication and Since's own table come from `since setup`.
ALTER TABLE tasks REPLICA IDENTITY FULL;
