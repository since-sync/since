
-- Readable fixed UUIDs for tests: u(1) is 00000000-0000-0000-0000-000000000001.
-- The Go helper uid(n) in the tests spells the same values.
CREATE FUNCTION public.u(n bigint) RETURNS uuid LANGUAGE sql IMMUTABLE
    AS $$ SELECT lpad(to_hex(n), 32, '0')::uuid $$;

CREATE TABLE public.audit_log (
    at timestamp with time zone,
    who text,
    what text
);

CREATE TABLE public.employees (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    tenant_id integer NOT NULL,
    site_id integer NOT NULL,
    first_name text,
    last_name text,
    title text,
    notes text,
    password_hash text,
    pay_rate numeric(10,2),
    hired_on date,
    active boolean DEFAULT true
);

CREATE TABLE public.shift_types (
    id uuid NOT NULL,
    tenant_id integer NOT NULL,
    name text
);

CREATE TABLE public.sites (
    id integer NOT NULL,
    tenant_id integer NOT NULL,
    name text
);

CREATE TABLE public.tenants (
    id integer NOT NULL,
    name text
);

CREATE TABLE public.training_records (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    employee_id uuid NOT NULL,
    course text,
    score integer,
    comment text,
    taken_at timestamp with time zone,
    CONSTRAINT score_range CHECK (score BETWEEN 0 AND 100)
);


ALTER TABLE ONLY public.employees
    ADD CONSTRAINT employees_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.shift_types
    ADD CONSTRAINT shift_types_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.sites
    ADD CONSTRAINT sites_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.tenants
    ADD CONSTRAINT tenants_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.training_records
    ADD CONSTRAINT training_records_pkey PRIMARY KEY (id);

CREATE INDEX employees_tenant_site ON public.employees USING btree (tenant_id, site_id);

ALTER TABLE ONLY public.employees
    ADD CONSTRAINT employees_site_id_fkey FOREIGN KEY (site_id) REFERENCES public.sites(id);

ALTER TABLE ONLY public.employees
    ADD CONSTRAINT employees_tenant_id_fkey FOREIGN KEY (tenant_id) REFERENCES public.tenants(id);

ALTER TABLE ONLY public.shift_types
    ADD CONSTRAINT shift_types_tenant_id_fkey FOREIGN KEY (tenant_id) REFERENCES public.tenants(id);

ALTER TABLE ONLY public.sites
    ADD CONSTRAINT sites_tenant_id_fkey FOREIGN KEY (tenant_id) REFERENCES public.tenants(id);

ALTER TABLE ONLY public.training_records
    ADD CONSTRAINT training_records_employee_id_fkey FOREIGN KEY (employee_id) REFERENCES public.employees(id);

-- A second schema: badges live outside public and are configured with
-- "schema": "hr". The client-facing name stays "badges".
CREATE SCHEMA hr;
CREATE TABLE hr.badges (
    id uuid NOT NULL,
    tenant_id integer NOT NULL,
    site_id integer NOT NULL,
    employee_id uuid,
    label text,
    PRIMARY KEY (id)
);
ALTER TABLE hr.badges REPLICA IDENTITY FULL;

-- Field work edited only from phones; resolution by the latest edit time,
-- either a column or a key inside a json document.
CREATE TABLE public.work_orders (
    id uuid NOT NULL,
    tenant_id integer NOT NULL,
    site_id integer NOT NULL,
    status text,
    notes text,
    edited_at timestamptz,
    meta jsonb,
    PRIMARY KEY (id)
);
CREATE INDEX work_orders_scope_idx ON public.work_orders (tenant_id, site_id);
ALTER TABLE public.work_orders REPLICA IDENTITY FULL;

CREATE TABLE public.assets (
    id uuid NOT NULL,
    team jsonb,
    name text,
    weight double precision,
    tags jsonb,
    created timestamp with time zone,
    blob bytea,
    flag boolean DEFAULT false
);

ALTER TABLE ONLY public.assets
    ADD CONSTRAINT assets_pkey PRIMARY KEY (id);

CREATE INDEX assets_team_id ON public.assets USING btree ((team ->> '_id'));

-- A stored generated column, never sent in the WAL before Postgres 18 and
-- never listed in pg_publication_tables.attnames: the catalog must leave
-- it out of Columns rather than expect the feed or publication to carry it.
CREATE TABLE public.gadgets (
    id uuid NOT NULL,
    tenant_id integer NOT NULL,
    qty integer,
    twice integer GENERATED ALWAYS AS (qty * 2) STORED
);

ALTER TABLE ONLY public.gadgets
    ADD CONSTRAINT gadgets_pkey PRIMARY KEY (id);

ALTER TABLE public.gadgets REPLICA IDENTITY FULL;

-- The feed stamps deletes and detects scope moves from the old tuple.
ALTER TABLE public.audit_log REPLICA IDENTITY FULL;
ALTER TABLE public.employees REPLICA IDENTITY FULL;
ALTER TABLE public.shift_types REPLICA IDENTITY FULL;
ALTER TABLE public.sites REPLICA IDENTITY FULL;
ALTER TABLE public.tenants REPLICA IDENTITY FULL;
ALTER TABLE public.training_records REPLICA IDENTITY FULL;
ALTER TABLE public.assets REPLICA IDENTITY FULL;

-- Roles and grants used by the tests. Run as a superuser.
CREATE ROLE since_ro LOGIN PASSWORD 'x';
CREATE ROLE since_rw LOGIN PASSWORD 'x' REPLICATION;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO since_ro, since_rw;
GRANT USAGE ON SCHEMA hr TO since_ro, since_rw;
GRANT SELECT ON ALL TABLES IN SCHEMA hr TO since_ro, since_rw;
-- Since itself needs only INSERT and UPDATE; DELETE is here because the
-- tests clean up the rows they create through this role.
GRANT INSERT, UPDATE, DELETE ON employees, training_records, assets, hr.badges, work_orders TO since_rw;

ALTER TABLE shift_types OWNER TO since_rw;

-- Since's own schema and table, the explicit publication and the grants,
-- exactly as `since setup -role since_rw` prints them for the tables above
-- (TestFixtureHasSetupSQL keeps the two in step). Run last: it grants to
-- the roles created above.
-- Generated by `since setup`. Review it, then apply it as a database
-- administrator. It adds; it never removes: running it again changes
-- nothing that is already in place. Apply it with `psql -v ON_ERROR_STOP=1`.
-- It runs as two transactions: the schema first, then the publication.

BEGIN;

-- The schema and table Since owns. Nothing is added to your tables.
CREATE SCHEMA IF NOT EXISTS since;

CREATE TABLE IF NOT EXISTS since.since_changes (
  source_table text      NOT NULL,   -- '~since' for Since's own bookkeeping rows
  doc_id     text        NOT NULL,   -- canonical key text; its sort order is never relied on
  scope      text        NOT NULL,   -- canonical scope key; '*' for scopes:false tables; '' when in no scope
  version    text,                   -- h:<32 hex>; NULL when unknown
  edits      integer,                -- how many times it changed; server-internal
  position   bigint,                 -- the cursor
  txn        bigint,                 -- position of the first change of the same source transaction
  changed_at timestamptz,            -- source commit time
  parent     text,                   -- scopeFk parent key, for children
  deleted    boolean     NOT NULL DEFAULT false,
  data       jsonb,                  -- bookkeeping values on '~since' rows
  PRIMARY KEY (source_table, doc_id, scope)
);

CREATE UNIQUE INDEX IF NOT EXISTS since_changes_live_idx ON since.since_changes (source_table, doc_id) WHERE NOT deleted;
CREATE INDEX IF NOT EXISTS since_changes_scope_position_idx ON since.since_changes (scope, position);
CREATE INDEX IF NOT EXISTS since_changes_position_idx ON since.since_changes (position);
CREATE INDEX IF NOT EXISTS since_changes_parent_idx ON since.since_changes (source_table, parent) WHERE parent IS NOT NULL;

-- Every change updates an indexed column, so rows are rewritten often:
-- vacuum early and without throttling.
ALTER TABLE since.since_changes SET (autovacuum_vacuum_scale_factor = 0.01, autovacuum_analyze_scale_factor = 0.02, autovacuum_vacuum_cost_delay = 0);

-- What the role Since connects as may do with it.
GRANT USAGE ON SCHEMA since TO "since_rw";
GRANT SELECT, INSERT, UPDATE, DELETE ON since.since_changes TO "since_rw";

-- Bookkeeping rows. Existing rows are never touched.
INSERT INTO since.since_changes (source_table, doc_id, scope, data) VALUES
  ('~since', 'lease', '', '{}'::jsonb),
  ('~since', 'position', '', '{"n": 0}'::jsonb),
  ('~since', 'applied_through', '', '{"n": 0}'::jsonb),
  ('~since', 'purge_horizon', '', '{"n": 0}'::jsonb)
ON CONFLICT DO NOTHING;

COMMIT;

-- The change feed reads this publication. It lists the synced tables
-- explicitly and never since.since_changes. A publication that exists is only
-- added to: missing tables are added, nothing is removed or changed. One
-- created FOR ALL TABLES is refused below, because it would publish
-- since.since_changes; follow the steps in the message. ADD TABLE takes a brief
-- ShareUpdateExclusive lock on each table (it blocks DDL and VACUUM on
-- that table for a moment, never the application's writes).
BEGIN;

DO $since$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'since_pub') THEN
    CREATE PUBLICATION "since_pub" FOR TABLE "public"."assets", "public"."audit_log", "public"."employees", "public"."gadgets", "public"."shift_types", "public"."sites", "public"."tenants", "public"."training_records", "public"."work_orders" WITH (publish = 'insert, update, delete, truncate');
  ELSIF (SELECT puballtables FROM pg_publication WHERE pubname = 'since_pub') THEN
    RAISE EXCEPTION 'publication "since_pub" is FOR ALL TABLES, which this script never drops or narrows. Do this: (1) stop Since; (2) run DROP PUBLICATION "since_pub"; (3) run this script again.';
  ELSE
    BEGIN
      ALTER PUBLICATION "since_pub" ADD TABLE "public"."assets";
    EXCEPTION WHEN duplicate_object THEN NULL;
    END;
    BEGIN
      ALTER PUBLICATION "since_pub" ADD TABLE "public"."audit_log";
    EXCEPTION WHEN duplicate_object THEN NULL;
    END;
    BEGIN
      ALTER PUBLICATION "since_pub" ADD TABLE "public"."employees";
    EXCEPTION WHEN duplicate_object THEN NULL;
    END;
    BEGIN
      ALTER PUBLICATION "since_pub" ADD TABLE "public"."gadgets";
    EXCEPTION WHEN duplicate_object THEN NULL;
    END;
    BEGIN
      ALTER PUBLICATION "since_pub" ADD TABLE "public"."shift_types";
    EXCEPTION WHEN duplicate_object THEN NULL;
    END;
    BEGIN
      ALTER PUBLICATION "since_pub" ADD TABLE "public"."sites";
    EXCEPTION WHEN duplicate_object THEN NULL;
    END;
    BEGIN
      ALTER PUBLICATION "since_pub" ADD TABLE "public"."tenants";
    EXCEPTION WHEN duplicate_object THEN NULL;
    END;
    BEGIN
      ALTER PUBLICATION "since_pub" ADD TABLE "public"."training_records";
    EXCEPTION WHEN duplicate_object THEN NULL;
    END;
    BEGIN
      ALTER PUBLICATION "since_pub" ADD TABLE "public"."work_orders";
    EXCEPTION WHEN duplicate_object THEN NULL;
    END;
  END IF;
END
$since$;

COMMIT;

-- hr.badges lives in another schema, which setup's one-schema list cannot
-- name; the badges tests configure "schema": "hr" and feed.publication
-- since_hr_pub, so since_pub stays exactly the public tables.
CREATE PUBLICATION since_hr_pub FOR TABLE hr.badges WITH (publish = 'insert, update, delete, truncate');
