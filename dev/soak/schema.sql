-- Fixture schema for the soak kit. Three tables shaped like the ones in the
-- Since examples, plus u(n), a helper that spells a number as a readable uuid.
CREATE FUNCTION public.u(n bigint) RETURNS uuid LANGUAGE sql IMMUTABLE
    AS $$ SELECT lpad(to_hex(n), 32, '0')::uuid $$;

CREATE TABLE public.employees (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id integer NOT NULL,
    site_id integer NOT NULL,
    first_name text,
    notes text,
    password_hash text
);

CREATE TABLE public.training_records (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    employee_id uuid NOT NULL REFERENCES public.employees (id) ON DELETE CASCADE,
    course text,
    score integer,
    comment text
);

CREATE TABLE public.gadgets (
    id uuid PRIMARY KEY,
    tenant_id integer NOT NULL,
    qty integer
);

-- Scope and foreign key lookups are indexed, as the Since startup warnings ask.
CREATE INDEX gadgets_tenant_id_idx ON public.gadgets (tenant_id);
CREATE INDEX training_records_employee_id_idx ON public.training_records (employee_id);
CREATE INDEX employees_scope_idx ON public.employees (tenant_id, site_id);
