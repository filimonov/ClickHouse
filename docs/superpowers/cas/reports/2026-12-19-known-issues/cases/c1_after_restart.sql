SELECT joinGet('k1.j_def','v',toUInt64(1));
SELECT count() FROM numbers(5) WHERE number IN k1.s_def;
SELECT joinGet('k1.j_cas','v',toUInt64(1));
SELECT count() FROM numbers(5) WHERE number IN k1.s_cas;
SELECT count() FROM k1.l_cas;
SELECT count() FROM k1.tl_cas;
SELECT count() FROM k1.sl_cas;
INSERT INTO k1.l_cas SELECT number FROM numbers(10);
SELECT count() FROM k1.l_cas;
