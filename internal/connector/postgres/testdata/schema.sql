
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

CREATE PUBLICATION since_pub FOR ALL TABLES WITH (publish = 'insert, update, delete, truncate');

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
