SET allow_deprecated_database_ordinary = 1;
CREATE TABLE k6w.w (id UInt64, s String) ENGINE = MergeTree ORDER BY id SETTINGS disk='cas', min_bytes_for_wide_part=0;
INSERT INTO k6w.w SELECT number+1000, 'second' FROM numbers(50);
SELECT name FROM system.parts WHERE database='k6w' AND table='w' AND active;
ALTER TABLE k6w.w FREEZE WITH NAME 'y';
