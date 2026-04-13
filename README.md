# ✈️ Flight Routes ETL Pipeline

**Stack:** Python · Apache Airflow · dbt · SQLite  
**Author:** Eugenia Mbuña — Data Engineer  
**Type:** Portfolio Project

---

## 📌 Overview

End-to-end ETL pipeline that ingests public flight routes data from the [OpenFlights dataset](https://openflights.org/data.html), applies data quality checks, transforms it using **dbt**, and produces analytics-ready tables with airline performance metrics.

The pipeline is fully orchestrated with **Apache Airflow**, runs on a daily schedule, and is containerized with Docker for easy local setup.

---

## 🏗️ Architecture

```
[OpenFlights API] 
       │
       ▼
[Extract] ──► raw_flights (SQLite)
       │
       ▼
[Validate] ── data quality checks (nulls, row count)
       │
       ▼
[Transform] ──► stg_flights (SQLite)
       │
       ▼
[dbt run] ──► mart_airline_performance (SQLite)
       │
       ▼
[dbt test] ── schema + uniqueness + not_null tests
       │
       ▼
[Summary Log]
```

---

## 📁 Project Structure

```
flight-etl-pipeline/
├── dags/
│   └── flights_etl_dag.py       # Airflow DAG definition
├── dbt_project/
│   ├── models/
│   │   ├── staging/
│   │   │   └── stg_flights.sql  # Cleaned source data
│   │   └── marts/
│   │       └── mart_airline_performance.sql  # Analytics mart
│   ├── schema.yml                # dbt tests & documentation
│   ├── dbt_project.yml
│   └── profiles.yml              # SQLite connection
├── docker-compose.yml
├── requirements.txt
└── README.md
```

---

## 🚀 Quick Start

### Option 1 — Docker (recommended)

```bash
git clone https://github.com/eugeniambuna/flight-etl-pipeline
cd flight-etl-pipeline
docker-compose up
```

Access Airflow UI at `http://localhost:8080` (user: `admin` / pass: `admin`)  
Trigger the `flights_etl_pipeline` DAG manually or wait for the daily schedule.

### Option 2 — Local

```bash
pip install -r requirements.txt
airflow db init
airflow scheduler &
airflow webserver
```

---

## 📊 Output Tables

| Table | Description |
|---|---|
| `raw_flights` | Raw ingested data with metadata |
| `stg_flights` | Cleaned, standardized routes |
| `mart_airline_performance` | Airline KPIs: routes, destinations, direct % |

**Sample mart output:**

| airline_code | total_routes | direct_routes | unique_destinations | direct_route_pct |
|---|---|---|---|---|
| FR | 1847 | 1847 | 210 | 100.0 |
| AA | 1456 | 1389 | 195 | 95.4 |
| LH | 1203 | 1101 | 178 | 91.5 |

---

## ✅ Data Quality Tests (dbt)

- `not_null` on all key fields
- `unique` on `airline_code` in mart
- Row count assertion at extraction step
- Null rate threshold checks per column

---

## 🛠️ Tech Stack

| Tool | Purpose |
|---|---|
| Apache Airflow 2.8 | Pipeline orchestration & scheduling |
| dbt (SQLite adapter) | Data transformation & testing |
| SQLite | Lightweight local data warehouse |
| Python / Pandas | Extraction & custom transformations |
| Docker | Containerized local environment |

---

## 📬 Contact

**Eugenia Mbuña** — Data Engineer  
[LinkedIn](https://linkedin.com/in/eugeniambuna) · [Upwork](https://upwork.com) · e.b.mbuna@gmail.com
