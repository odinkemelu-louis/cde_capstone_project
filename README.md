# CDEBite Unified Data Platform

## Project Overview

CDEBite is a food-delivery platform operating in Lisbon, Porto, Braga, and Coimbra, Portugal. Its operational data is spread across a transactional PostgreSQL database, AWS S3 event and telemetry files, and manually maintained Google Sheets. This project is intended to bring those sources together into a reliable, governed analytics platform.

The platform is designed to help CDEBite answer questions such as:

- What is the contribution margin for each order after discounts, payment attempts, restaurant commissions, courier costs, and refunds?
- Which parts of the delivery process explain late or cancelled orders?
- Which promotions lead to repeat purchases, and where do users leave the app-to-checkout funnel?
- How do operations, marketing, and finance reconcile data when source records are duplicated, late, inconsistent, or updated?

> **Implementation status:** This repository contains an Airflow/Docker development setup and early extraction and transformation scripts. It does not yet implement the complete production platform described below. See [Current Implementation and Roadmap](#current-implementation-and-roadmap) for the exact status.

## Business Context

The source systems evolved independently and contain real-world data quality issues, including inconsistent casing and whitespace, varying date formats, nullable values, duplicate payment retries and GPS pings, late-arriving S3 partitions, and changing commercial terms. The platform should preserve source data, make processing repeatable, and expose documented, tested models for downstream analytics and machine learning.

## Data Sources

| Source              | Data                                            | Entities                                                                |
| ------------------- | ----------------------------------------------- | ----------------------------------------------------------------------- |
| Supabase PostgreSQL | Transactional database tables                   | `users`, `restaurants`, `orders`, `order_items`, `payments`, `couriers` |
| AWS S3              | Partitioned Parquet event and telemetry objects | `app_events`, `driver_gps_pings`                                        |
| Google Sheets       | Static operational and commercial trackers      | Marketing, restaurant terms, courier shifts and incentives, and support |

### Supabase Tables

- **Users:** customer identity, contact, city, account status, and signup/update timestamps.
- **Restaurants:** restaurant identity, cuisine, location, preparation-time estimate, active status, and timestamps.
- **Orders:** customer, restaurant, courier, promotion, order status, monetary amounts, and lifecycle timestamps.
- **Order items:** item, category, quantity, unit price, line total, and order association.
- **Payments:** payment method/status, amount/currency, provider transaction reference, attempt number, and timestamps.
- **Couriers:** courier identity, city, vehicle type, and creation timestamp.

### S3 Entities

- **App events:** event and session identifiers, user/order/restaurant references, event name and timestamps, promotion, device/app attributes, city, nested event properties, and date partitions.
- **Driver GPS pings:** ping and courier/order identifiers, event/received timestamps, coordinates, speed, heading, accuracy, courier status, battery level, and date partitions.

### Google Sheets

The four static trackers cover marketing campaigns, restaurant commercial terms, courier shifts/incentives, and customer support. The source files should be copied into a private Google Drive account for the project, and the service account used by the extractor must be granted access to those copies.

## Architecture

### Current Repository Flow

The current DAG runs three extraction tasks in sequence. The outputs are local files in the mounted project directory. The transformation script is separate from the DAG and expects files in `data/raw/`; the extractors currently write to different directories. There is no warehouse load step connected to this flow.

```mermaid
flowchart LR
	PG[(Supabase PostgreSQL)] --> A[Airflow DAG: louis]
	GD[(Google Sheets)] --> A
	S3[(AWS S3 Parquet)] --> A
	A -->|CSV exports| PGOUT[script/superbase]
	A -->|CSV exports| GDOUT[script/extracted_data]
	A -->|Downloaded objects| S3OUT[script/s3_downloads]
	PGOUT -. not wired to transform .-> T[script/transform.py]
	GDOUT -. not wired to transform .-> T
	S3OUT -. transform expects data/raw and S3 files .-> T
	T --> CLEAN[data/clean]
	CLEAN -. warehouse loader not implemented .-> WH[(BigQuery target)]
```

### Intended Target Architecture

The target design separates immutable raw ingestion from standardized staging data and analytics models. The exact warehouse and cloud resources should be provisioned and documented before production deployment.

```mermaid
flowchart LR
	PG[(Supabase PostgreSQL)] --> AF[Apache Airflow]
	S3SRC[(AWS S3 Parquet)] --> AF
	GS[(Private Google Sheets)] --> AF
	AF --> RAW[(Raw object storage: source files, load metadata, partitions)]
	RAW --> STG[Standardize, deduplicate, validate, and enrich]
	STG --> DW[(Analytics warehouse)]
	DW --> DBT[dbt staging and dimensional models]
	DBT --> MARTS[Documented facts and dimensions]
	MARTS --> BI[BI, operations, finance, and ML consumers]
	TF[Terraform: cloud infrastructure and remote state] -. provisions .-> RAW
	TF -. provisions .-> DW
	AF -. orchestrates .-> STG
```

## Proposed Analytics Model

The dimensional model should use declared grain and stable keys so metrics can be reconciled to source records. A reasonable initial model is:

- **Dimensions:** `dim_user`, `dim_restaurant`, `dim_courier`, `dim_promotion`, and `dim_date`.
- **Facts:** `fact_order` at one row per order, `fact_order_item` at one row per order item, `fact_payment_attempt` at one row per payment attempt, and `fact_app_event` at one row per event.
- **Delivery analytics:** derive delivery durations and courier/restaurant performance from order lifecycle timestamps, courier shifts, and GPS pings. Avoid treating every GPS ping as an order-level measure; retain the event grain or publish clearly defined aggregates.
- **Commercial history:** model restaurant commissions and courier rates with effective dates so historical orders use the terms that applied when the order occurred.

Potential measures include order gross value, discounts, refunds, successful payment amount, restaurant commission, courier cost, delivery duration, cancellation rate, promotion redemption, repeat-purchase rate, and funnel conversion. Exact definitions need agreement with CDEBite stakeholders before they are treated as trusted business metrics.

## Technology

| Technology          | Intended responsibility                                | Current status                                                                          |
| ------------------- | ------------------------------------------------------ | --------------------------------------------------------------------------------------- |
| Python, pandas      | Source extraction and local data processing            | Scripts exist; processing is incomplete and not consistently connected                  |
| Supabase PostgreSQL | Transactional source                                   | Extractor exists                                                                        |
| AWS S3              | Event/telemetry source and proposed raw data lake      | Download code exists; raw Parquet ingestion/curation is not implemented                 |
| Google Drive API    | Read operational spreadsheets                          | Extractor exists; requires private sheets and service-account access                    |
| Apache Airflow      | Schedule and orchestrate pipeline tasks                | Local Celery-based Compose setup and extraction DAG exist                               |
| Docker Compose      | Reproducible local Airflow services                    | Configuration exists for local development                                              |
| BigQuery            | Proposed analytics warehouse                           | No completed loader or warehouse models in this repository yet                          |
| dbt                 | Proposed staging and dimensional transformations/tests | No dbt project is present yet                                                           |
| Terraform           | Proposed cloud provisioning and remote state           | No Terraform configuration is present yet                                               |
| GitHub Actions      | Continuous integration                                 | Builds the image and checks Python syntax; no lint, unit tests, or image publishing yet |

## Repository Structure

```text
.
|-- dags/                    # Airflow DAGs; main.py is the primary extraction DAG
|-- script/                  # Extraction, transformation, and planned warehouse-load code
|   |-- extraction_main.py   # Supabase, Google Sheets, and S3 extraction functions
|   |-- transform.py         # Early local cleaning/transformation script
|   |-- transform2.py        # Additional transformation experiment
|   `-- warehouse_load.py    # Planned warehouse loader; currently empty
|-- python/                  # Earlier scripts and exploratory notebooks
|-- data/
|   |-- raw/                 # Expected raw input location for current transform script
|   `-- clean/               # Local transformed outputs
|-- config/                  # Local-only credentials/configuration; excluded from Git
|-- bigquery/                # Local BigQuery-related files; review credential ignore rules
|-- Dockerfile               # Custom Airflow image definition
|-- docker-compose.yaml      # Local Airflow, PostgreSQL metadata DB, and Redis services
|-- requirement.txt          # Python dependency list
`-- .github/workflows/ci.yml # Image build and Python syntax check
```

## Prerequisites

- Docker Desktop with Docker Compose enabled.
- Access to the CDEBite Supabase database, AWS S3 bucket, and the private Google Sheets copies.
- AWS credentials with the required S3 permissions. The assignment also grants SSM access, but the current extraction script reads database settings from a local configuration file rather than retrieving them from SSM.
- A Google service-account JSON file with read access to the private spreadsheet folder.
- The Supabase database host, database name, user, and password.

The Compose file starts several Airflow services and recommends at least 4 GB of memory, 2 CPUs, and 10 GB of free disk space for Docker.

## Configuration and Secrets

Do not commit passwords, API keys, service-account keys, `.env` files, or Terraform state. Do not paste credentials into issues, logs, notebooks, or README files. Use a secret manager or the cloud provider's standard identity mechanism for deployed workloads.

### Airflow Compose Environment

Create a root `.env` file for local Compose configuration. At minimum, set a unique Airflow Fernet key and API JWT secret, an Airflow user/password, and the appropriate `AIRFLOW_UID`. The Compose file currently defaults the UI credentials to `airflow` / `airflow`; these are for local development only and must not be used in a shared or production environment. Do not use the example fallback JWT secret outside local development.

### Source Configuration Expected by Current Scripts

- `config/database_config.json`: the current Supabase extractor expects `database_name`, `username`, `password`, and `hostname`. For a Supabase shared session pooler, copy the exact host and user from the Supabase dashboard; the standard user format is `postgres.<project-ref>`. The current extractor uses port `5432` and requires SSL.
- `config/credentials.json`: Google service-account credentials consumed by the Google Drive/Sheets extractor. Move the provided spreadsheets into a private Drive account and share them with this service account.
- `config/.env`: the S3 extractor optionally reads `AWS-ACCESS-KEY` and `AWS-SECRET-KEY`. Either provide both values through a secure local-only configuration or use the AWS credential provider chain. Never commit this file.

The existing script uses a default Google Drive folder ID and a fixed S3 bucket/region. Review these settings before running against a different environment. The S3 extractor currently downloads all objects under the bucket unless a prefix is specified through its command-line interface.

### Protecting Credential Files

The `bigquery/` directory currently contains an untracked JSON file, and the existing Git ignore patterns do not match its filename. Do not stage or commit it. Add a specific ignore rule for the local key file (or move credentials outside the repository) before using `git add .`. If a key has ever been committed or shared, revoke and rotate it.

## Run the Local Airflow Environment

From the repository root, after configuring the local-only environment and source credentials:

```bash
docker compose build
docker compose up airflow-init
docker compose up -d
```

Open the Airflow UI at [http://localhost:8081](http://localhost:8081). Use the username and password configured in the root `.env`; if not overridden, the current Compose defaults are `airflow` / `airflow`. Find the `louis` DAG, unpause it, and trigger it. The current DAG runs the Supabase, Google Sheets, and S3 extraction tasks serially, with three retries and a three-minute retry delay.

Useful commands:

```bash
docker compose ps
docker compose logs -f airflow-scheduler
docker compose down
```

`docker compose down -v` also deletes the local Airflow metadata database volume. Use it only when you intend to reset the local Airflow installation.

## Current Implementation and Roadmap

| Area                    | Current state                                                                                                                | Work needed for the project objective                                                                                             |
| ----------------------- | ---------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------- |
| Source extraction       | Code exists for PostgreSQL, Google Sheets, and S3                                                                            | Add consistent configuration/secrets handling, incremental extraction, source-to-output reconciliation, and robust logging        |
| Raw data layer          | Extractors currently write local CSV files or download source objects                                                        | Write immutable raw data to cloud object storage in Parquet, partition it appropriately, and record load time/source metadata     |
| Data quality            | Early parsing/cleaning code exists                                                                                           | Standardize names, casing, timestamps, currencies, and nulls; handle duplicate retries and late data; add explicit quality checks |
| Transform orchestration | `transform.py` is not called by the main DAG and expects `data/raw/` inputs that do not match current extractor output paths | Align paths/contracts and make transformation an Airflow task with retries and idempotent behavior                                |
| Warehouse               | `warehouse_load.py` is empty                                                                                                 | Implement a warehouse load strategy and reconciliation checks                                                                     |
| Analytics modeling      | No dbt project is present                                                                                                    | Add dbt sources, staging models, facts/dimensions, documentation, and tests                                                       |
| Airflow operations      | Extraction DAG has retries; current schedule is `@once`                                                                      | Add the full workflow, appropriate schedules/backfills, failure notifications, and operational monitoring                         |
| Container image         | Dockerfile copies DAGs and scripts                                                                                           | Install and pin dependencies in the image; verify all runtime imports in CI                                                       |
| CI/CD                   | GitHub Actions builds the image and runs `compileall`                                                                        | Add linting, tests, security checks, and a protected build/publish workflow for a container registry                              |
| Infrastructure as Code  | No Terraform configuration is present                                                                                        | Provision cloud resources and IAM with Terraform; store state remotely with encryption and locking                                |
| Documentation           | This README describes the intended platform and current gaps                                                                 | Update the status as each component is implemented and validated                                                                  |

The current `requirement.txt` and Docker build are not yet sufficient to guarantee that all scripts run in the Airflow image. In particular, install and pin every imported runtime dependency (including Google API/authentication, dotenv, and a Parquet engine where needed) in the image and validate imports in CI before treating the deployment as reproducible.

## Reliability and Data Governance Goals

The production pipeline should:

1. Make each load idempotent, using stable source keys and a documented strategy for replaying a date range or partition.
2. Track source, extraction time, ingestion time, and business event time separately.
3. Handle late-arriving S3 partitions and payment/GPS retries without silently double-counting them.
4. Validate row counts, uniqueness, accepted values, referential integrity, and monetary reconciliations before publishing models.
5. Preserve raw source data for auditability and make curated tables traceable to their source records.
6. Emit actionable logs and Airflow failure notifications without logging credentials or personal data unnecessarily.
7. Apply least-privilege access to AWS, Google, and warehouse identities, and keep secrets out of source control and container images.

## CI and Testing

The current GitHub Actions workflow runs on pushes and pull requests. It builds the Airflow image and compiles Python files under `/opt/airflow/dags` and `/opt/airflow/scripts`. This checks syntax only; it does not currently run `pytest`, linting, DAG import checks, integration tests, or a container image publish step.

## License and Data Use

This repository is a CDEBite data-engineering capstone project. Source data and credentials are private project materials. Do not publish customer data, operational exports, or credentials in the repository or presentation materials.
