INSERT INTO k6.t_cas SELECT number+1000, 'second', 1 FROM numbers(50);
SELECT name FROM system.parts WHERE database='k6' AND table='t_cas' AND active;
SELECT DISTINCT local_path FROM system.remote_data_paths WHERE disk_name='cas' AND local_path LIKE '%shadow%' ORDER BY 1 LIMIT 40;
ALTER TABLE k6.t_cas FREEZE WITH NAME 'x';
SELECT DISTINCT local_path FROM system.remote_data_paths WHERE disk_name='cas' AND local_path LIKE '%shadow%' ORDER BY 1 LIMIT 60;
