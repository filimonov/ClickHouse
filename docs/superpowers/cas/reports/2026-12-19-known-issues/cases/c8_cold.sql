SELECT 'cas', count(), sum(length(s)) FROM k8.t_cas SETTINGS max_memory_usage = 1000000;
SELECT 'cas again', count(), sum(length(s)) FROM k8.t_cas SETTINGS max_memory_usage = 1000000;
