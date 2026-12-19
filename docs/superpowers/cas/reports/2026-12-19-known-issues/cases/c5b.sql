SET allow_deprecated_database_ordinary = 1;
DROP DATABASE IF EXISTS detached SYNC;
DROP DATABASE IF EXISTS k5c SYNC;
-- control: default disk, Ordinary, table named detached / moving
CREATE DATABASE k5c ENGINE = Ordinary;
CREATE TABLE k5c.detached (id UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO k5c.detached SELECT number FROM numbers(100);
SELECT count() FROM k5c.detached;
CREATE TABLE k5c.moving (id UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO k5c.moving SELECT number FROM numbers(100);
SELECT count() FROM k5c.moving;
-- Ordinary database named detached, two tables on CAS
CREATE DATABASE detached ENGINE = Ordinary;
CREATE TABLE detached.t1 (id UInt64) ENGINE = MergeTree ORDER BY id SETTINGS disk='cas';
CREATE TABLE detached.t2 (id UInt64) ENGINE = MergeTree ORDER BY id SETTINGS disk='cas';
INSERT INTO detached.t1 SELECT number FROM numbers(100);
INSERT INTO detached.t2 SELECT number FROM numbers(200);
SELECT count() FROM detached.t1;
SELECT count() FROM detached.t2;
-- control: same on default disk
DROP DATABASE IF EXISTS detached SYNC;
CREATE DATABASE detached ENGINE = Ordinary;
CREATE TABLE detached.t1 (id UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO detached.t1 SELECT number FROM numbers(100);
SELECT count() FROM detached.t1;
DROP DATABASE detached SYNC;
