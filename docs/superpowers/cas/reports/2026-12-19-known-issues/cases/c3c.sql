DROP DATABASE IF EXISTS k3c SYNC;
CREATE DATABASE k3c;
-- A: ALTER MODIFY SETTING, then one UPDATE (CAS)
CREATE TABLE k3c.a_cas (id UInt64, a UInt64, b String) ENGINE = MergeTree ORDER BY id SETTINGS disk='cas', min_bytes_for_wide_part=0;
INSERT INTO k3c.a_cas SELECT number, number, toString(number) FROM numbers(10000);
ALTER TABLE k3c.a_cas MODIFY SETTING always_use_copy_instead_of_hardlinks = 1;
ALTER TABLE k3c.a_cas UPDATE a = a + 1 WHERE 1 SETTINGS mutations_sync = 0;
-- A control: default disk
CREATE TABLE k3c.a_def (id UInt64, a UInt64, b String) ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part=0;
INSERT INTO k3c.a_def SELECT number, number, toString(number) FROM numbers(10000);
ALTER TABLE k3c.a_def MODIFY SETTING always_use_copy_instead_of_hardlinks = 1;
ALTER TABLE k3c.a_def UPDATE a = a + 1 WHERE 1 SETTINGS mutations_sync = 2;
SELECT sum(a) FROM k3c.a_def;
-- B: mutation that leaves the part unchanged
CREATE TABLE k3c.b_cas (id UInt64, a UInt64, b String) ENGINE = MergeTree ORDER BY id PARTITION BY id % 2 SETTINGS disk='cas', min_bytes_for_wide_part=0, always_use_copy_instead_of_hardlinks = 1;
INSERT INTO k3c.b_cas SELECT number, number, toString(number) FROM numbers(10000);
ALTER TABLE k3c.b_cas DELETE WHERE id = 1000000 SETTINGS mutations_sync = 0;
ALTER TABLE k3c.b_cas UPDATE a = a + 1 WHERE 1 IN PARTITION ID '0' SETTINGS mutations_sync = 0;
-- C: ATTACH / REPLACE with the setting on both tables
CREATE TABLE k3c.src (id UInt64, a UInt64) ENGINE = MergeTree ORDER BY id PARTITION BY id % 2 SETTINGS disk='cas', min_bytes_for_wide_part=0, always_use_copy_instead_of_hardlinks = 1;
INSERT INTO k3c.src SELECT number, number FROM numbers(1000);
CREATE TABLE k3c.dst AS k3c.src ENGINE = MergeTree ORDER BY id PARTITION BY id % 2 SETTINGS disk='cas', min_bytes_for_wide_part=0, always_use_copy_instead_of_hardlinks = 1;
ALTER TABLE k3c.dst ATTACH PARTITION 1 FROM k3c.src;
SELECT count() FROM k3c.dst;
ALTER TABLE k3c.dst REPLACE PARTITION 0 FROM k3c.src;
SELECT count() FROM k3c.dst;
SELECT sleep(10) FORMAT Null;
SELECT table, mutation_id, command, is_done, parts_to_do, substring(latest_fail_reason,1,160) FROM system.mutations WHERE database='k3c' ORDER BY table, create_time;
SELECT table, sum(a) FROM merge('k3c', '^(a_cas|a_def|b_cas)$') GROUP BY table;
