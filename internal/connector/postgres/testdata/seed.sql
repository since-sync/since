-- Test rows across two tenants and three sites. Idempotent.
INSERT INTO tenants VALUES (42,'Acme'),(43,'Other') ON CONFLICT DO NOTHING;
INSERT INTO sites VALUES (7,42,'North'),(8,42,'South'),(9,43,'Far') ON CONFLICT DO NOTHING;
INSERT INTO employees (id, tenant_id, site_id, first_name, last_name, title, notes, pay_rate, hired_on, active) VALUES
 (u(1),42,7,'Ana','Lopez','Tech','', 31.50,'2024-01-15',true),
 (u(2),42,7,'Ben','Kim','Lead','x',40.00,'2023-06-01',true),
 (u(3),42,8,'Cy','Dao','Tech',NULL,30.00,'2025-02-02',false),
 (u(4),43,9,'Di','Ng','Tech','',29.00,'2022-03-03',true)
ON CONFLICT DO NOTHING;
INSERT INTO training_records (id, employee_id, course, score, comment, taken_at) VALUES
 (u(1),u(1),'MSHA Part 46',91,'ok','2026-01-10T08:00:00Z'),
 (u(2),u(2),'MSHA Part 46',85,NULL,'2026-01-11T08:00:00Z'),
 (u(3),u(3),'Confined Space',77,'retake','2026-02-01T08:00:00Z'),
 (u(4),u(4),'MSHA Part 46',99,NULL,'2026-02-02T08:00:00Z')
ON CONFLICT DO NOTHING;
INSERT INTO shift_types VALUES (u(1),42,'Day'),(u(2),42,'Night'),(u(3),43,'Swing') ON CONFLICT DO NOTHING;
INSERT INTO gadgets (id, tenant_id, qty) VALUES (u(1),42,5),(u(2),43,10) ON CONFLICT DO NOTHING;
INSERT INTO assets (id, team, name, weight, tags, created, blob, flag) VALUES
 (u(1),'{"_id":"t1","name":"Team One"}','Drill',12.5,'["a","b"]','2026-03-01T10:00:00Z','\xDEADBEEF',true),
 (u(2),'{"_id":"t1"}','Saw',NULL,NULL,NULL,NULL,false),
 (u(3),'{"_id":"t2","name":"Team Two"}','Lift',100,'{"k":1}','2026-03-02T11:30:00.123456Z','\x00',true),
 (u(4),NULL,'Orphan',1,NULL,NULL,NULL,false),
 (u(5),'{"name":"no id"}','Nameless',2,NULL,NULL,NULL,false)
ON CONFLICT DO NOTHING;

INSERT INTO hr.badges (id, tenant_id, site_id, employee_id, label) VALUES
 (u(1),42,7,u(1),'forklift'),
 (u(2),42,8,u(3),'crane');
