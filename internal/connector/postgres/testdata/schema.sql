
CREATE TABLE public.audit_log (
    at timestamp with time zone,
    who text,
    what text
);

CREATE TABLE public.employees (
    id bigint NOT NULL,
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

CREATE SEQUENCE public.employees_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

ALTER SEQUENCE public.employees_id_seq OWNED BY public.employees.id;

CREATE TABLE public.shift_types (
    id integer NOT NULL,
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
    employee_id bigint NOT NULL,
    course text,
    score integer,
    comment text,
    taken_at timestamp with time zone,
    CONSTRAINT score_range CHECK (score BETWEEN 0 AND 100)
);

ALTER TABLE ONLY public.employees ALTER COLUMN id SET DEFAULT nextval('public.employees_id_seq'::regclass);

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

CREATE PUBLICATION since_pub FOR ALL TABLES WITH (publish = 'insert, update, delete, truncate');


-- Roles and grants used by the tests. Run as a superuser.
CREATE ROLE since_ro LOGIN PASSWORD 'x';
CREATE ROLE since_rw LOGIN PASSWORD 'x' REPLICATION;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO since_ro, since_rw;
GRANT INSERT, UPDATE, DELETE ON employees, training_records TO since_rw;
