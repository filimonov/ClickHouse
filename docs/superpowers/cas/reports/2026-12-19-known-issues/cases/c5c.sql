SELECT name FROM system.parts WHERE database='k5o' AND table='t' AND active;
ALTER TABLE k5o.t DETACH PART 'all_1_2_1';
SELECT count() FROM k5o.t;
ALTER TABLE k5o.t ATTACH PART 'all_1_2_1';
SELECT count() FROM k5o.t;
