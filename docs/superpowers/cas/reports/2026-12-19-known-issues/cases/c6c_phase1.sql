SET allow_deprecated_database_ordinary = 1;
CREATE DATABASE IF NOT EXISTS k6w ENGINE = Ordinary;
DROP TABLE IF EXISTS k6w.w SYNC;
CREATE TABLE k6w.w (id UInt64, s String, junk String) ENGINE = MergeTree ORDER BY id SETTINGS disk='cas', min_bytes_for_wide_part=0;
INSERT INTO k6w.w SELECT number, 'first', 'JUNK' FROM numbers(100);
ALTER TABLE k6w.w FREEZE WITH NAME 'y';
DROP TABLE k6w.w SYNC;
