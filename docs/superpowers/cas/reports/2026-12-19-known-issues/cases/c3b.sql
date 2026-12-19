SELECT mutation_id, command, is_done, parts_to_do, substring(latest_fail_reason,1,200) FROM system.mutations WHERE database='k3' ORDER BY table, create_time;
SELECT create_table_query FROM system.tables WHERE database='k3' AND name='t_cas' FORMAT TSVRaw;
SELECT sum(a) FROM k3.t_cas3;
