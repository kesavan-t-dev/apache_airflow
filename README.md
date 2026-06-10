
# Apache Airflow - Excel to PostgreSQL ETL Pipeline

A production-grade ETL pipeline using Apache Airflow that reads data from Excel, validates with 14+ rules, and loads into PostgreSQL with full error handling.

## Architecture

```
┌──────────────┐
│  read_excel  │  ← Read Excel + File validation
└──────┬───────┘
       │
       ▼
┌──────────────┐
│ load_staging │  ← Load raw data to stg_members
└──────┬───────┘
       │
       ▼
┌──────────────┐
│validate_data │  ← 14+ validations + Deduplication
└──────┬───────┘
       │
       ▼
┌───────────────┐
│load_error_data│  ← Log invalid records with full draft
└──────┬────────┘
       │
       ▼
┌───────────────┐
│load_valid_data│  ← UPSERT valid records (strict mode)
└───────────────┘
```

##  Quick Start

### Prerequisites
- Docker & Docker Compose
- PostgreSQL (local instance)

### Setup

1. **Clone the repository**
   ```bash
   git clone https://github.com/kesavan-t-dev/apache_airflow.git
   cd apache_airflow
   ```

2. **Start Airflow**
   ```bash
   docker-compose up -d
   ```

3. **Access Web UI**
   ```
   URL: http://localhost:8081
   Username: admin
   Password: admin
   ```

4. **Trigger the DAG**
   ```bash
   docker exec airflow airflow dags trigger excel_to_postgres
   ```

## Project Structure

```
apache_airflow/
├── docker-compose.yaml          # Docker services
├── config/
│   ├── airflow.cfg              # Airflow configuration
│   └── simple_auth_manager_passwords.json
├── dags/
│   └── excel_to_postgres_dag.py # Main ETL DAG
├── scripts/
│   ├── read_excel.py            # Data extraction + file validation
│   ├── load_staging.py          # Stage table loader
│   ├── validate_data.py         # Validation engine (14+ rules)
│   ├── load_error_data.py       # Error logger
│   └── load_valid_data.py       # Main table loader (UPSERT)
├── data/
│   └── BulkTestChelseaData-Copy.xlsx
└── logs/
```

## Validation Rules

| # | Field | Type | Rule |
|---|-------|------|------|
| 1 | Name | Mandatory | first_name OR surname required |
| 2 | ID Number | Mandatory | Must not be empty |
| 3 | Email | Mandatory | Must exist |
| 4 | Email | Format | Must match `xxx@xxx.xxx` |
| 5 | Cell Phone | Mandatory | Must exist |
| 6 | Gender | Mandatory | Must exist |
| 7 | Gender | Enum | Male/Female/M/F only |
| 8 | DOB | Mandatory | Must exist |
| 9 | Cover Month | Mandatory | Must exist |
| 10 | Annual Income | Mandatory | Must exist |
| 11 | Annual Income | Range | Must be >= 0 |
| 12 | Monthly Income | Mandatory | Must exist |
| 13 | Monthly Income | Range | Must be >= 0 |
| 14 | ID Number | Dedup | No duplicates in Excel |

## Database Tables

### `stg_members` (Staging)
Raw data landing zone - all Excel rows land here first.

### `members` (Main)
Final destination for valid, processed records with UNIQUE constraint on `id_no`.

### `member_error_log` (Errors)
Invalid records with full draft data for review and correction.

## Features

- **File-Level Validation** - Checks file exists, not empty, has required columns
- **Deduplication** - Within Excel + UPSERT against database
- **Strict Mode** - No data loads until ALL records are valid
- **Full Error Reporting** - Complete draft record stored for correction
- **Idempotent Design** - Safe to re-run multiple times

## Useful Commands

```bash
# View logs
docker logs airflow -f

# Enter container
docker exec -it airflow bash

# Check DAG errors
docker exec airflow airflow dags list-import-errors

# Check task states
docker exec airflow airflow tasks states-for-dag-run excel_to_postgres <run_id>
```

## Technologies

- **Apache Airflow 3.1.1** - Workflow orchestration
- **PostgreSQL** - Database
- **Docker** - Containerization
- **Pandas** - Data manipulation
- **Python** - Scripting

## Documentation

See [apache_airflow.ipynb](./apache_airflow.ipynb) for detailed documentation including:
- Why Airflow vs Normal Python
- DAG, Tasks, Operators explained
- Connections and Hooks
- XCom (Cross-communication)
- Web UI features
