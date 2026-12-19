DROP TABLE IF EXISTS t1 SYNC;
CREATE TABLE t1 (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a
SETTINGS disk = disk(type = object_storage, object_storage_type = local, metadata_type = cas, cas_unsafe_remount_no_delay = 1, name = 'dpl', cas_server_root_id = 'rootpl', path = '/home/mfilimonov/workspace/ClickHouse/master/tmp/proj-leftover/pool/'), min_bytes_for_wide_part = 0, index_granularity=8192;
INSERT INTO t1 SELECT number, number FROM numbers(1300000);
INSERT INTO t1 SELECT number + 1300000, number FROM numbers(1300000);
SYSTEM STOP MERGES t1;
ALTER TABLE t1 ADD PROJECTION p_by_b (SELECT b, sum(a) GROUP BY b);
ALTER TABLE t1 ADD PROJECTION p_sort (SELECT a, b ORDER BY b);
SYSTEM START MERGES t1;
ALTER TABLE t1 MATERIALIZE PROJECTION p_by_b SETTINGS mutations_sync = 2;
ALTER TABLE t1 MATERIALIZE PROJECTION p_sort SETTINGS mutations_sync = 2;
SELECT name, part_type, rows, active FROM system.parts WHERE table='t1' AND database=currentDatabase();
