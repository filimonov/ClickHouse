DROP TABLE IF EXISTS t2 SYNC;
CREATE TABLE t2 (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a
SETTINGS disk = disk(type = object_storage, object_storage_type = local, metadata_type = cas, cas_unsafe_remount_no_delay = 1, name = 'dpl2', cas_server_root_id = 'rootpl2', path = '/home/mfilimonov/workspace/ClickHouse/master/tmp/proj-leftover/pool2/'), min_bytes_for_wide_part = 1000000000000, index_granularity=8192, old_parts_lifetime = 1;
INSERT INTO t2 SELECT number, number FROM numbers(2500000) SETTINGS max_insert_block_size=3000000, min_insert_block_size_rows=3000000, max_block_size=3000000;
ALTER TABLE t2 ADD PROJECTION p_by_b (SELECT b, sum(a) GROUP BY b);
ALTER TABLE t2 ADD PROJECTION p_sort (SELECT a, b ORDER BY b);
ALTER TABLE t2 MATERIALIZE PROJECTION p_by_b SETTINGS mutations_sync = 2;
ALTER TABLE t2 MATERIALIZE PROJECTION p_sort SETTINGS mutations_sync = 2;
SELECT name, part_type, rows, active FROM system.parts WHERE table='t2' AND database=currentDatabase();
CHECK TABLE t2;
