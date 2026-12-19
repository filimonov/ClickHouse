SET allow_deprecated_database_ordinary = 1;
CREATE TABLE k12o.t_cas2 (id UInt64) ENGINE = MergeTree ORDER BY id SETTINGS disk='cas';
INSERT INTO k12o.t_cas2 SELECT number FROM numbers(100);
BACKUP TABLE k12o.t_cas2 TO Disk('backups', 'b_ord_cas2');
