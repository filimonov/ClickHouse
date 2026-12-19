SELECT 'def', count(), sum(length(s)) FROM k8.t_def SETTINGS max_memory_usage = 1000000;
