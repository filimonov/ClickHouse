SET allow_deprecated_database_ordinary = 1;
DROP DATABASE IF EXISTS k6 SYNC;
CREATE DATABASE k6 ENGINE = Ordinary;
-- control: default disk, same table frozen twice under one name
CREATE TABLE k6.t_def (id UInt64, s String) ENGINE = MergeTree ORDER BY id;
INSERT INTO k6.t_def SELECT number, 'first' FROM numbers(100);
ALTER TABLE k6.t_def FREEZE WITH NAME 'x';
ALTER TABLE k6.t_def FREEZE WITH NAME 'x';
-- CAS: same table frozen twice under one name
CREATE TABLE k6.t_cas (id UInt64, s String) ENGINE = MergeTree ORDER BY id SETTINGS disk='cas';
INSERT INTO k6.t_cas SELECT number, 'first' FROM numbers(100);
ALTER TABLE k6.t_cas FREEZE WITH NAME 'x';
ALTER TABLE k6.t_cas FREEZE WITH NAME 'x';
-- CAS: new data, same part name all_1_1_0 (drop and recreate in an Ordinary database), freeze again as 'x'
DROP TABLE k6.t_cas SYNC;
CREATE TABLE k6.t_cas (id UInt64, s String, extra UInt8) ENGINE = MergeTree ORDER BY id SETTINGS disk='cas';
INSERT INTO k6.t_cas SELECT number+1000, 'second', 1 FROM numbers(50);
ALTER TABLE k6.t_cas FREEZE WITH NAME 'x';
-- control: same on default disk
DROP TABLE k6.t_def SYNC;
CREATE TABLE k6.t_def (id UInt64, s String, extra UInt8) ENGINE = MergeTree ORDER BY id;
INSERT INTO k6.t_def SELECT number+1000, 'second', 1 FROM numbers(50);
ALTER TABLE k6.t_def FREEZE WITH NAME 'x';
SELECT name, path FROM system.parts WHERE database='k6' AND table='t_cas' FORMAT Vertical;
