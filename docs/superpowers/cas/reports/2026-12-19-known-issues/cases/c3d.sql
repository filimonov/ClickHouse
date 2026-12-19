SELECT mutation_id, is_done, latest_fail_reason FROM system.mutations WHERE database='k3c' AND table='b_cas' FORMAT Vertical;
SELECT sum(a) FROM k3c.a_cas;
ALTER TABLE k3c.a_cas RESET SETTING always_use_copy_instead_of_hardlinks;
ALTER TABLE k3c.b_cas RESET SETTING always_use_copy_instead_of_hardlinks;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;
SELECT table, mutation_id, is_done, parts_to_do FROM system.mutations WHERE database='k3c' ORDER BY table;
SELECT sum(a) FROM k3c.a_cas;
