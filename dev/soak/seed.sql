-- Starting data: 20000 employees with one training record each, 50000 gadgets.
-- The seeded gadgets use ids from 9000000001 up; the delete script only ever
-- removes ids below 2000000000, so the seed is never deleted.
INSERT INTO employees (id, tenant_id, site_id, first_name, notes)
  SELECT u(1000000 + g), 42, 7 + (g % 2), 'e', 'n' FROM generate_series(1, 20000) g;
INSERT INTO training_records (id, employee_id, course, score, comment)
  SELECT u(2000000 + g), u(1000000 + g), 'c', g % 100, 't' FROM generate_series(1, 20000) g;
INSERT INTO gadgets (id, tenant_id, qty)
  SELECT u(9000000000 + g), 42, g FROM generate_series(1, 50000) g;
ANALYZE;
CHECKPOINT;
