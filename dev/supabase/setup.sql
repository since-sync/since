-- dev/supabase/setup.sql
-- Run once against the local Supabase Postgres (lms-supabase):
--   docker exec -i supabase_db_lms-supabase psql -U postgres -d postgres < dev/supabase/setup.sql
-- Logical WAL is already on; the postgres role already has REPLICATION.
ALTER TABLE public.employees REPLICA IDENTITY FULL;
ALTER TABLE public.employee_certificates REPLICA IDENTITY FULL;
ALTER TABLE public.trainings REPLICA IDENTITY FULL;
CREATE PUBLICATION since_pub FOR TABLE public.employees, public.employee_certificates, public.trainings;
