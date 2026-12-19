SET allow_deprecated_database_ordinary = 1;
DROP DATABASE IF EXISTS k5o SYNC;
DROP DATABASE IF EXISTS detached SYNC;
-- 5a: Ordinary database, ordinary table name, on CAS
CREATE DATABASE k5o ENGINE = Ordinary;
CREATE TABLE k5o.t (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id SETTINGS disk='cas';
INSERT INTO k5o.t SELECT number, number FROM numbers(1000);
INSERT INTO k5o.t SELECT number+1000, number FROM numbers(1000);
OPTIMIZE TABLE k5o.t FINAL;
SELECT count(), sum(v) FROM k5o.t;
-- 5b: Ordinary db, table named detached
CREATE TABLE k5o.detached (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id SETTINGS disk='cas';
INSERT INTO k5o.detached SELECT number, number FROM numbers(1000);
INSERT INTO k5o.detached SELECT number+1000, number FROM numbers(1000);
SELECT count() FROM k5o.detached;
OPTIMIZE TABLE k5o.detached FINAL;
SELECT count() FROM k5o.detached;
SELECT name, active FROM system.parts WHERE database='k5o' AND table='detached';
ALTER TABLE k5o.detached DETACH PARTITION tuple();
SELECT count() FROM k5o.detached;
ALTER TABLE k5o.detached ATTACH PARTITION tuple();
SELECT count() FROM k5o.detached;
-- 5c: Ordinary db, table named moving
CREATE TABLE k5o.moving (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id SETTINGS disk='cas';
INSERT INTO k5o.moving SELECT number, number FROM numbers(1000);
INSERT INTO k5o.moving SELECT number+1000, number FROM numbers(1000);
OPTIMIZE TABLE k5o.moving FINAL;
SELECT count() FROM k5o.moving;
-- 5d: Atomic database named detached
CREATE DATABASE detached;
CREATE TABLE detached.t1 (id UInt64) ENGINE = MergeTree ORDER BY id SETTINGS disk='cas';
CREATE TABLE detached.t2 (id UInt64) ENGINE = MergeTree ORDER BY id SETTINGS disk='cas';
INSERT INTO detached.t1 SELECT number FROM numbers(100);
INSERT INTO detached.t2 SELECT number FROM numbers(200);
INSERT INTO detached.t1 SELECT number FROM numbers(100);
OPTIMIZE TABLE detached.t1 FINAL;
SELECT count() FROM detached.t1;
SELECT count() FROM detached.t2;
ALTER TABLE detached.t1 DETACH PARTITION tuple();
SELECT count() FROM detached.t1;
ALTER TABLE detached.t1 ATTACH PARTITION tuple();
SELECT count() FROM detached.t1;
-- 5e: Atomic database, table named detached / moving
CREATE DATABASE IF NOT EXISTS k5a;
CREATE TABLE k5a.detached (id UInt64) ENGINE = MergeTree ORDER BY id SETTINGS disk='cas';
INSERT INTO k5a.detached SELECT number FROM numbers(100);
INSERT INTO k5a.detached SELECT number FROM numbers(100);
OPTIMIZE TABLE k5a.detached FINAL;
SELECT count() FROM k5a.detached;
ALTER TABLE k5a.detached DETACH PARTITION tuple();
ALTER TABLE k5a.detached ATTACH PARTITION tuple();
SELECT count() FROM k5a.detached;
CREATE TABLE k5a.moving (id UInt64) ENGINE = MergeTree ORDER BY id SETTINGS disk='cas';
INSERT INTO k5a.moving SELECT number FROM numbers(100);
OPTIMIZE TABLE k5a.moving FINAL;
SELECT count() FROM k5a.moving;
