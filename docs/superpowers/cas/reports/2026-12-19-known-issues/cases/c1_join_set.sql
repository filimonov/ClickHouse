DROP DATABASE IF EXISTS k1 SYNC;
CREATE DATABASE k1;
-- control: default disk
CREATE TABLE k1.j_def (k UInt64, v String) ENGINE = Join(ANY, LEFT, k) SETTINGS persistent = 1;
INSERT INTO k1.j_def VALUES (1,'a'),(2,'b');
SELECT joinGet('k1.j_def','v',toUInt64(1));
CREATE TABLE k1.s_def (x UInt64) ENGINE = Set SETTINGS persistent = 1;
INSERT INTO k1.s_def VALUES (1),(2);
SELECT count() FROM numbers(5) WHERE number IN k1.s_def;
-- CAS
CREATE TABLE k1.j_cas (k UInt64, v String) ENGINE = Join(ANY, LEFT, k) SETTINGS persistent = 1, disk = 'cas';
INSERT INTO k1.j_cas VALUES (1,'a'),(2,'b');
SELECT joinGet('k1.j_cas','v',toUInt64(1));
CREATE TABLE k1.s_cas (x UInt64) ENGINE = Set SETTINGS persistent = 1, disk = 'cas';
INSERT INTO k1.s_cas VALUES (1),(2);
SELECT count() FROM numbers(5) WHERE number IN k1.s_cas;
-- Log family
CREATE TABLE k1.l_cas (a UInt64) ENGINE = Log SETTINGS disk = 'cas';
INSERT INTO k1.l_cas SELECT number FROM numbers(1000);
SELECT count(), sum(a) FROM k1.l_cas;
CREATE TABLE k1.tl_cas (a UInt64) ENGINE = TinyLog SETTINGS disk = 'cas';
INSERT INTO k1.tl_cas SELECT number FROM numbers(1000);
SELECT count(), sum(a) FROM k1.tl_cas;
CREATE TABLE k1.sl_cas (a UInt64) ENGINE = StripeLog SETTINGS disk = 'cas';
INSERT INTO k1.sl_cas SELECT number FROM numbers(1000);
SELECT count(), sum(a) FROM k1.sl_cas;
CREATE TABLE k1.l_def (a UInt64) ENGINE = Log;
INSERT INTO k1.l_def SELECT number FROM numbers(1000);
SELECT count(), sum(a) FROM k1.l_def;
