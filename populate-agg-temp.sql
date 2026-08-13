INSERT INTO log_aggregates (bucket_start, service, level, count)
SELECT 
  date_trunc('minute', timestamp) AS bucket_start,
  service,
  level,
  COUNT(*) AS count
FROM logs
GROUP BY bucket_start, service, level
ON CONFLICT (bucket_start, service, level)
DO UPDATE SET count = EXCLUDED.count;

SELECT COUNT(*) FROM log_aggregates;
