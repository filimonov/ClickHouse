DROP DATABASE IF EXISTS k3 SYNC;
CREATE DATABASE k3;
-- ALTER MODIFY SETTING on CAS
CREATE TABLE k3.t_cas (id UInt64, a UInt64, b String) ENGINE = MergeTree ORDER BY id PARTITION BY id % 2 SETTINGS disk='cas', min_bytes_for_wide_part=0;
INSERT INTO k3.t_cas SELECT number, number, toString(number) FROM numbers(10000);
ALTER TABLE k3.t_cas MODIFY SETTING always_use_copy_instead_of_hardlinks = 1;
SELECT name, value FROM system.merge_tree_settings WHERE name='always_use_copy_instead_of_hardlinks';
SELECT name, part_type, active FROM system.parts WHERE database='k3' AND table='t_cas' ORDER BY name;
-- mutation touching one column: other column files of a wide part are cloned unchanged
ALTER TABLE k3.t_cas UPDATE a = a + 1 WHERE 1 SETTINGS mutations_sync = 0;
SELECT sleep(3) FORMAT Null;
SELECT mutation_id, is_done, parts_to_do, latest_fail_reason FROM system.mutations WHERE database='k3' AND table='t_cas';
-- mutation that leaves a wide part unchanged (WHERE matches nothing in partition 1 -> part hardlinked)
ALTER TABLE k3.t_cas DELETE WHERE id = 4 SETTINGS mutations_sync = 0;
SELECT sleep(3) FORMAT Null;
SELECT mutation_id, command, is_done, parts_to_do, latest_fail_reason FROM system.mutations WHERE database='k3' AND table='t_cas' ORDER BY create_time;
SELECT count(), sum(a) FROM k3.t_cas;
-- ATTACH PARTITION FROM / REPLACE PARTITION
CREATE TABLE k3.t_cas2 AS k3.t_cas ENGINE = MergeTree ORDER BY id PARTITION BY id % 2 SETTINGS disk='cas', min_bytes_for_wide_part=0;
ALTER TABLE k3.t_cas2 ATTACH PARTITION 1 FROM k3.t_cas;
SELECT count() FROM k3.t_cas2;
ALTER TABLE k3.t_cas2 REPLACE PARTITION 0 FROM k3.t_cas;
SELECT count() FROM k3.t_cas2;
-- setting at CREATE
CREATE TABLE k3.t_cas3 (id UInt64, a UInt64) ENGINE = MergeTree ORDER BY id SETTINGS disk='cas', always_use_copy_instead_of_hardlinks = 1, min_bytes_for_wide_part=0;
INSERT INTO k3.t_cas3 SELECT number, number FROM numbers(1000);
ALTER TABLE k3.t_cas3 UPDATE a = a + 1 WHERE 1 SETTINGS mutations_sync = 2;
SELECT sum(a) FROM k3.t_cas3;
