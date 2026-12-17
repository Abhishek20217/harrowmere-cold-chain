-- Query 1. Silver telemetry table
CREATE EXTERNAL TABLE IF NOT EXISTS hcc_lake.silver_telemetry (
  event_id string, event_ts timestamp, vehicle_id string, shipment_id string,
  compartment_temp_c double, ambient_temp_c double, door_open int, compressor_on int,
  latitude double, longitude double, speed_kph double, battery_v double,
  firmware_version string, dq_status string, sent_ts timestamp, ingest_ts timestamp
)
PARTITIONED BY (event_date date)
STORED AS PARQUET
LOCATION 's3://hcc-coldchain-abhishek/silver/telemetry/'
TBLPROPERTIES (
  'projection.enabled' = 'true',
  'projection.event_date.type' = 'date',
  'projection.event_date.format' = 'yyyy-MM-dd',
  'projection.event_date.range' = '2026-12-01,2026-12-31',
  'storage.location.template' = 's3://hcc-coldchain-abhishek/silver/telemetry/event_date=${event_date}/'
);

-- Query 2. Silver 5-minute table
CREATE EXTERNAL TABLE IF NOT EXISTS hcc_lake.silver_vehicle_5min (
  vehicle_id string, shipment_id string, readings bigint, avg_temp_c double,
  min_temp_c double, max_temp_c double, door_open_readings bigint, max_speed_kph double,
  window_start timestamp, window_end timestamp
)
PARTITIONED BY (event_date date)
STORED AS PARQUET
LOCATION 's3://hcc-coldchain-abhishek/silver/vehicle_5min/'
TBLPROPERTIES (
  'projection.enabled' = 'true',
  'projection.event_date.type' = 'date',
  'projection.event_date.format' = 'yyyy-MM-dd',
  'projection.event_date.range' = '2026-12-01,2026-12-31',
  'storage.location.template' = 's3://hcc-coldchain-abhishek/silver/vehicle_5min/event_date=${event_date}/'
);

-- Query 3. Bronze vs Silver (12,221 / 12,100 / 12,100 / 121)
SELECT
  (SELECT COUNT(*) FROM hcc_lake.bronze_telemetry) AS bronze_raw_events,
  (SELECT COUNT(DISTINCT event_id) FROM hcc_lake.bronze_telemetry) AS bronze_unique_events,
  (SELECT COUNT(*) FROM hcc_lake.silver_telemetry) AS silver_events,
  (SELECT COUNT(*) FROM hcc_lake.bronze_telemetry) - (SELECT COUNT(DISTINCT event_id) FROM hcc_lake.bronze_telemetry) AS duplicates_removed;

-- Query 4. Data quality (12,020 / 45 / 35)
SELECT dq_status, COUNT(*) AS events
FROM hcc_lake.silver_telemetry
GROUP BY dq_status
ORDER BY events DESC;

-- Query 5. Headline KPIs (48, 7, 182,977.76, 98.09, 12, 7)
SELECT
  COUNT(*) AS shipments,
  SUM(CASE WHEN shipment_status = 'QUARANTINE' THEN 1 ELSE 0 END) AS quarantined_shipments,
  SUM(stock_value_at_risk_gbp) AS stock_value_at_risk_gbp,
  ROUND(AVG(compliance_pct), 2) AS avg_compliance_pct,
  SUM(excursions) AS excursions,
  SUM(critical_excursions) AS critical_excursions
FROM hcc_gold.fact_shipment_compliance;

-- Query 6. By depot (3 rows)
SELECT d.depot_name,
       COUNT(e.excursion_key) AS excursions,
       SUM(CASE WHEN e.severity = 'CRITICAL' THEN 1 ELSE 0 END) AS critical_excursions,
       SUM(e.stock_value_at_risk_gbp) AS stock_value_at_risk_gbp
FROM hcc_gold.fact_excursion e
JOIN hcc_gold.dim_depot d ON e.depot_id = d.depot_id
GROUP BY d.depot_name
ORDER BY stock_value_at_risk_gbp DESC;

-- Query 7. By product category (4 rows)
SELECT product_category,
       COUNT(*) AS excursions,
       ROUND(AVG(duration_min), 1) AS avg_duration_min,
       MAX(duration_min) AS longest_duration_min
FROM hcc_gold.fact_excursion
GROUP BY product_category
ORDER BY excursions DESC;

-- Query 8. Trucks with minutes out of band (11 rows)
SELECT c.vehicle_id, v.registration, v.reefer_model,
       SUM(c.minutes_out_of_band) AS minutes_out_of_band,
       SUM(c.critical_excursions) AS critical_excursions
FROM hcc_gold.fact_shipment_compliance c
JOIN hcc_gold.dim_vehicle v ON c.vehicle_id = v.vehicle_id
GROUP BY c.vehicle_id, v.registration, v.reefer_model
HAVING SUM(c.minutes_out_of_band) > 0
ORDER BY minutes_out_of_band DESC;

-- Query 9. Reconciliation (MATCHED 12)
SELECT recon_status, COUNT(*) AS excursions
FROM hcc_gold.fact_realtime_reconciliation
GROUP BY recon_status;

-- Query 10. Temperature trace of the highest-value quarantined shipment
SELECT t.window_start, t.avg_temp_c, t.min_temp_c, t.max_temp_c, t.window_out_of_band
FROM hcc_gold.fact_telemetry_5min t
WHERE t.shipment_id = (
  SELECT shipment_id FROM hcc_gold.fact_shipment_compliance
  WHERE shipment_status = 'QUARANTINE'
  ORDER BY stock_value_at_risk_gbp DESC
  LIMIT 1
)
ORDER BY t.window_start;