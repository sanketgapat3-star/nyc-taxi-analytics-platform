# 📊 Self-Serve Analytics Platform — NYC Taxi Data

> **Batch ETL + Analytics platform** — PySpark on EMR → S3 Data Lake → Glue Catalog → Athena  
> Processes **3M+ trip records**, enabling self-serve querying for analysts, PMs, and BIEs without any engineering intervention.

---

## 🏗️ Architecture

```
[Public NYC Taxi Dataset]  ←── 3M+ records, Jan 2023
          │
          ▼
[PySpark ETL — etl_pipeline.py]
  • Download & validate raw data
  • Clean: remove nulls, filter outliers
  • Enrich: duration, speed, fare/mile, time features
  • Write Parquet → S3 (partitioned by year/month)
          │
          ▼
[Amazon S3 — Data Lake]
  nyc-taxi/processed/year=2023/month=1/*.parquet
          │
          ▼
[AWS Glue Catalog]  ←── schema registry, table metadata
          │
          ▼
[Amazon Athena]  ←── serverless SQL analytics
  • Peak demand analysis
  • Revenue by payment type
  • Weekday vs weekend patterns
  • Fare efficiency by distance
  • Time-series revenue trends
          │
          ▼
[Python Dashboard]  ←── dashboard.py
  • 4 business insight charts
  • Auto-generated PNGs
```

---

## 📁 Project Structure

```
nyc-taxi-analytics-platform/
├── etl/
│   └── etl_pipeline.py       # PySpark ETL: clean, enrich, write Parquet to S3
├── queries/
│   └── analytics.sql         # 7 Athena/SparkSQL analytics queries
├── dashboard/
│   └── dashboard.py          # Auto-generate business insight charts
├── charts/                   # Generated chart output (see below)
├── requirements.txt
└── README.md
```

---

## ⚡ Quick Start

### 1. Install dependencies
```bash
pip install -r requirements.txt
aws configure   # set your AWS credentials
```

### 2. Run ETL (local mode — no AWS needed)
```bash
cd etl/
python etl_pipeline.py --local-only
# Writes processed Parquet to /tmp/nyc_taxi_processed/
```

### 3. Run ETL with S3 + Glue (AWS mode)
```bash
python etl_pipeline.py --s3-bucket your-bucket --region ap-south-1
# Writes to S3 and registers table in Glue Catalog
```

### 4. Query in Athena
Open AWS Athena console and run queries from `queries/analytics.sql`:
```sql
-- Which hours have highest demand?
SELECT pickup_hour, COUNT(*) AS trips, ROUND(AVG(fare_amount),2) AS avg_fare
FROM nyc_taxi_analytics.taxi_trips
WHERE year = 2023 AND month = 1
GROUP BY pickup_hour ORDER BY trips DESC;
```

### 5. Generate Dashboard Charts
```bash
cd dashboard/
python dashboard.py --data-path /tmp/nyc_taxi_processed
# Generates 4 charts in ./charts/
```

---

## 📊 Business Insights (Key Findings)

| Insight | Finding |
|---|---|
| 🕐 Peak hours | 6–8 PM has 3x more trips than 4 AM |
| 💳 Payment split | 68% of revenue from credit cards |
| 📅 Weekend trips | 15% longer distance, 12% lower fare/mile |
| 🗺️ Short trips earn more | <1 mile trips: ~$8/mile vs 10+ mile trips: ~$2.50/mile |
| 📈 Revenue peak | Friday evenings generate highest hourly revenue |

---

## 🔑 Key Features

| Feature | Implementation |
|---|---|
| Large-scale processing | PySpark (3M+ records in <5 mins) |
| Columnar storage | Parquet + Snappy compression (80% size reduction) |
| Hive-style partitioning | Partitioned by year/month for fast Athena scans |
| Schema registry | AWS Glue Catalog (auto-registered) |
| Serverless SQL | Amazon Athena (pay per query) |
| Data quality | Built-in validation + DQ query |
| Self-serve analytics | Analysts query Athena directly — zero engineering dependency |
| Visualisation | Matplotlib dashboards auto-generated from pipeline output |

---

## 🔍 Analytics Queries Included

1. **Peak Demand Hours** — trip volume + avg fare by hour
2. **Revenue by Payment Type** — credit card vs cash breakdown
3. **Weekday vs Weekend Patterns** — behavioural comparison
4. **Top 10 Busiest Pickup Zones** — geographic demand analysis
5. **Hourly Revenue Trend** — time series with 7-day rolling avg
6. **Data Quality Check** — automated anomaly detection
7. **Fare Efficiency by Distance** — profitability analysis

---

## 🛠️ Tech Stack

`Python 3.11` · `PySpark` · `SparkSQL` · `Amazon S3` · `AWS Glue` · `Amazon Athena` · `HiveQL` · `Apache Parquet` · `Pandas` · `Matplotlib` · `Terraform`

---

## 📝 Dataset

- **Source:** [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) (public domain)
- **Size:** ~3M records, Jan 2023
- **Fields:** pickup/dropoff time, distance, fare, tip, payment type, location IDs
