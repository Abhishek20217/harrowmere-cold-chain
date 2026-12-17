# Harrowmere Cold Chain: Real-Time Temperature Monitoring on AWS

A streaming data platform for refrigerated pharmaceutical deliveries. It detects temperature excursions on 24 trucks within seconds, quarantines affected shipments, and builds a Bronze, Silver and Gold lake for reporting. Built on AWS in eu-north-1 (Stockholm).

## 1. Business problem

Harrowmere Cold Chain delivers medicines from three depots (Thurrock, Daventry, Avonmouth) to 30 hospitals, pharmacies, clinics and laboratories, using 24 refrigerated trucks.

- Each product category has an allowed temperature band and a maximum number of minutes it may sit outside that band:
  - Chilled pharma: 2 to 8 °C, 10 minutes
  - Frozen biologics: -25 to -15 °C, 10 minutes
  - Controlled room temperature: 15 to 25 °C, 30 minutes
  - Clinical samples: 2 to 8 °C, 20 minutes
- When a truck exceeds its allowed minutes, the stock may no longer be usable. The control room needs to know within seconds so it can contact the driver and hold the shipment.
- The business also needs a clean history: which shipments had excursions, for how long, and how much stock value was affected.
- Sensor feeds are imperfect: duplicate sends, missing readings and faulty values.

## 2. Architecture

Three paths read the same stream of readings.

- **Hot path (seconds):** Kinesis Data Streams (2 shards) triggers a Lambda function (6 modules). It applies the business rules, writes to four DynamoDB tables, emails critical alerts through SNS and publishes custom CloudWatch metrics.
- **Warm path (minutes):** a Glue streaming notebook (Spark Structured Streaming) reads the stream in 30-second micro-batches, with a 10-minute watermark and de-duplication. It writes Silver Parquet, including 5-minute windows per truck.
- **Cold path (history):** Firehose delivers the raw stream to S3, partitioned by year, month, day and hour. Glue notebooks build Bronze, then 10 Gold tables. Athena queries the lake, and the Glue Data Catalog holds the tables.
- **Monitoring:** a CloudWatch dashboard with 7 widgets and two alarms (Lambda errors, iterator age).

## 3. Business rules

- **R1 to R3, temperature excursions:** a reading outside the shipment's band opens an excursion (WARNING). The peak reading is tracked while the truck stays outside the band. When the minutes outside reach the product's allowed minutes, the alert becomes CRITICAL, the shipment is set to QUARANTINE and an email is sent. When the truck returns to its band, the excursion is closed with its end time and duration.
- **R4, door open:** a door open for 5 minutes or more raises a DOOR_OPEN_LONG warning, once per door-open spell.
- **R5, sensor fault:** a missing temperature, or a value at or below -90 °C or at or above 60 °C, is recorded as a SENSOR_FAULT and is not used for excursions.
- **R6, duplicates:** an event ID already seen is skipped. A TTL of 2 days keeps the dedup table small.
- **R7, late readings:** a reading older than the truck's last processed reading is skipped.
- **R8, new shipment:** when a truck starts a new shipment, its state is reset.

## 4. Data and data quality

The replay is one day of telemetry (8 December 2026) for the 24 trucks and 48 shipments, plus reference data for depots, vehicles, customers, product bands and shipments. The input files are not included in this repository.

- 12,221 raw events, 12,100 unique, 121 duplicates removed
- Silver data quality: 12,020 VALID, 45 SENSOR_FAULT, 35 MISSING_TEMP

## 5. Build steps by stage

1. **Storage and permissions:** S3 bucket for reference, raw, Bronze, Silver and Gold data, and two IAM roles, one for Glue and one for Lambda (policies in `iam/`).
2. **Setup notebook `hcc_01_setup`:** creates the Kinesis stream and four DynamoDB tables (shipments, vehicle state, event dedup, alerts), turns on TTL, creates the SNS topic and subscription, and loads the 48 shipments.
3. **Lambda `hcc-realtime-alerts` (`lambda/`):** six modules (config, helpers, store, notify, rules, lambda_function) with a Kinesis trigger and partial-batch failure reporting.
4. **Firehose:** `hcc-raw-firehose` lands the raw stream in S3 as JSON.
5. **Replay `hcc_03_producer`:** sends the 12,221 events at 24 events a second (about 510 seconds).
6. **Silver `hcc_02_silver_streaming`:** streaming read, typing, data quality flags, de-duplication and 5-minute windows.
7. **Bronze `hcc_04_bronze`:** reads the raw JSON from S3 into `hcc_lake.bronze_telemetry`.
8. **Gold `hcc_05_gold`:** five dimensions, a date dimension and four fact tables, in database `hcc_gold`.
9. **Athena (`sql/athena_queries.sql`):** ten queries to check and analyse the results.
10. **Monitoring `hcc_06_monitoring`:** CloudWatch dashboard and alarms.
11. **Export:** the 10 Gold tables as CSV in `powerbi_data/` (`sql/gold_exports.sql`), for a Power BI report to follow.
12. **Cleanup `hcc_07_cleanup`:** deletes the Kinesis stream, Firehose stream, Lambda trigger, dashboard and alarms.

## 6. Results

- 12 temperature excursions: 7 CRITICAL, 5 WARNING
- 7 shipments quarantined, with £182,977.76 of stock value at risk
- 41 released shipments at 99.57% average compliance, against 89.4% for the quarantined ones. Overall average compliance is 98.09%.
- By depot: Avonmouth Hub has the most value at risk (£136,689.35, 3 critical excursions). Thurrock Hub has the most excursions (5), and Daventry Hub has 4.
- All 12 real-time alerts match the batch results (12 of 12 MATCHED).
- Dashboard maximum detection latency: about 1.9 seconds from send to detection.
- 94 alert records in DynamoDB and 7 CRITICAL emails sent.

## 7. Screenshots

**Storage and permissions**

![S3 bucket](screenshots/01_s3_bucket.png)
![Glue role](screenshots/02_iam_glue_role.png)
![Lambda role](screenshots/03_iam_lambda_role.png)

**Setup notebook**

![Kinesis stream](screenshots/04a-setup-kinesis.png)
![DynamoDB code](screenshots/04b-setup-dynamodb-code.png)
![DynamoDB tables active](screenshots/04c-setup-dynamodb-tables-active.png)
![TTL](screenshots/04d-setup-ttl.png)
![SNS topic](screenshots/04e-setup-sns.png)
![Product bands](screenshots/04f-setup-bands.png)
![Shipments loaded](screenshots/04g-setup-shipments-loaded.png)

**Kinesis, DynamoDB and Lambda**

![Kinesis stream](screenshots/05_kinesis_stream.png)
![Shipments table](screenshots/06_dynamodb_shipments.png)
![Lambda code](screenshots/07_lambda_code.png)
![Lambda test](screenshots/08_lambda_test.png)
![Lambda trigger](screenshots/09_lambda_trigger.png)
![Trigger enabled](screenshots/09b_lambda_trigger_enabled.png)

**Firehose and replay**

![Firehose stream](screenshots/10_firehose_stream.png)
![Replay finished](screenshots/11-producer-done.png)

**Real-time alerts**

![Critical alert email](screenshots/12-critical-alert-email.png)
![Lambda logs](screenshots/13-lambda-cloudwatch-logs.png)
![Alerts table](screenshots/14-dynamodb-hcc-alerts.png)
![Quarantined shipments](screenshots/15-dynamodb-shipments-quarantine.png)

**Silver**

![Silver check code](screenshots/16a-silver-check-code.png)
![Silver check output](screenshots/16b-silver-check-output.png)
![Silver 5-minute windows](screenshots/16c-silver-5min-windows.png)
![Silver final counts](screenshots/16d-silver-final-counts.png)
![Streams stopped](screenshots/16e-silver-streams-stopped.png)

**Bronze**

![Bronze code](screenshots/17a-bronze-code.png)
![Bronze output](screenshots/17b-bronze-output.png)
![Bronze duplicates](screenshots/18-bronze-duplicates.png)
![Bronze partitions](screenshots/19-bronze-partitions.png)

**Gold**

![Gold excursions](screenshots/20-gold-excursions.png)
![Gold reconciliation](screenshots/21-gold-reconciliation.png)
![Gold headline numbers](screenshots/22-gold-headline-numbers.png)
![Glue catalog](screenshots/23-glue-catalog-hcc-gold.png)

**Athena**

![Bronze vs Silver](screenshots/24-athena-bronze-vs-silver.png)
![Headline KPIs](screenshots/25-athena-headline-kpis.png)
![By depot](screenshots/26-athena-by-depot.png)
![Reconciliation](screenshots/27-athena-reconciliation.png)

**Monitoring**

![Dashboard top](screenshots/28a-cloudwatch-dashboard-top.png)
![Dashboard bottom](screenshots/28b-cloudwatch-dashboard-bottom.png)
![Alarms](screenshots/29-cloudwatch-alarms.png)

## 8. Cleanup

The notebook `hcc_07_cleanup` removes the resources that bill by the hour: the Lambda trigger, the Firehose stream, the Kinesis stream, the dashboard and the alarms. It then prints the remaining stream lists to confirm nothing billable is left, and stops the Glue session.

## Repository layout

- `iam/`: inline policies for the Glue and Lambda roles
- `notebooks/`: the seven Glue notebooks, `hcc_01_setup` to `hcc_07_cleanup`
- `lambda/`: the six Lambda modules
- `sql/`: Athena queries and Gold export queries
- `powerbi_data/`: the ten Gold tables as CSV
- `screenshots/`: build evidence

Account IDs and email addresses are replaced with placeholders in the notebooks.
