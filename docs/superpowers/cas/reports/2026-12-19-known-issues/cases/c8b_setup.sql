DROP DATABASE IF EXISTS k8b SYNC; CREATE DATABASE k8b;
CREATE TABLE k8b.t1 (id UInt64, s String) ENGINE = MergeTree ORDER BY id SETTINGS disk='cas'; INSERT INTO k8b.t1 SELECT number, randomPrintableASCII(20) FROM numbers(100000);
CREATE TABLE k8b.t2 (id UInt64, s String) ENGINE = MergeTree ORDER BY id SETTINGS disk='cas'; INSERT INTO k8b.t2 SELECT number, randomPrintableASCII(20) FROM numbers(100000);
CREATE TABLE k8b.t3 (id UInt64, s String) ENGINE = MergeTree ORDER BY id SETTINGS disk='cas'; INSERT INTO k8b.t3 SELECT number, randomPrintableASCII(20) FROM numbers(100000);
CREATE TABLE k8b.t4 (id UInt64, s String) ENGINE = MergeTree ORDER BY id SETTINGS disk='cas'; INSERT INTO k8b.t4 SELECT number, randomPrintableASCII(20) FROM numbers(100000);
CREATE TABLE k8b.t5 (id UInt64, s String) ENGINE = MergeTree ORDER BY id SETTINGS disk='cas'; INSERT INTO k8b.t5 SELECT number, randomPrintableASCII(20) FROM numbers(100000);
CREATE TABLE k8b.t6 (id UInt64, s String) ENGINE = MergeTree ORDER BY id SETTINGS disk='cas'; INSERT INTO k8b.t6 SELECT number, randomPrintableASCII(20) FROM numbers(100000);
