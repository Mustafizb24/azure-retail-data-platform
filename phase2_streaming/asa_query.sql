-- Every 10 secs, per category: volume, average satisfaction score, max latency
SELECT
    System.Timestamp() AS WindowTime,
    category,
    COUNT(*) AS EventVolume,
    AVG(metric_value) AS AvgMetricValue,
    MAX(latency_ms) AS MaxLatencyMs

INTO
    [WindowOutput]
FROM
    [EventInput] TIMESTAMP BY event_timestamp
GROUP BY    
    category,
    TumblingWindow(second, 10)