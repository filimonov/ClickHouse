DROP DATABASE IF EXISTS k10 SYNC;
CREATE DATABASE k10 ENGINE = Replicated('/clickhouse/dbs/k10', '01', '{replica}');
