DROP DATABASE IF EXISTS k7 SYNC;
CREATE DATABASE k7;
CREATE TABLE k7.t_cas (id UInt64, s String, s2 String) ENGINE = MergeTree ORDER BY id SETTINGS disk='cas';
SYSTEM STOP MERGES k7.t_cas;
INSERT INTO k7.t_cas SELECT number, randomPrintableASCII(60), randomPrintableASCII(60) FROM numbers(8000000);
INSERT INTO k7.t_cas SELECT number+8000000, randomPrintableASCII(60), randomPrintableASCII(60) FROM numbers(8000000);
INSERT INTO k7.t_cas SELECT number+16000000, randomPrintableASCII(60), randomPrintableASCII(60) FROM numbers(8000000);
SELECT count(), formatReadableSize(sum(bytes_on_disk)), count() FROM system.parts WHERE database='k7' AND table='t_cas' AND active;
