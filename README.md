# Wildfire Monitoring Pipeline

## Project Description and Use Case

End-to-end data engineering pipeline for real-time wildfire monitoring, weather enrichment, and population exposure analysis. This V1 MVP system ingests satellite fire detections from NASA FIRMS, enriches them with atmospheric data and geographic context, and presents results on a live Streamlit dashboard with three interactive pages.

**Use Case:** Governments, NGOs, and emergency response teams need real-time intelligence on wildfire locations, severity, and threatened populations. This pipeline processes satellite thermal imaging (375m resolution VIIRS data) through batch and streaming transformations to deliver actionable insights within minutes of detection.

**Key Capabilities:**
- Ingest real-time satellite fire detections (NASA FIRMS VIIRS, 5-10 minute polling)
- Cluster detections into fire incidents using spatial-temporal grid binning
- Enrich incidents with daily weather data (temperature, precipitation, wind)
- Calculate population exposure (cities within 50 km radius)
- Visualize on interactive dashboard (fire map, exposure analysis, trend analysis)
- Persist historical data for retrospective analysis

**Status:** V1 MVP - Feature Complete. All mandatory requirements met. Code tested, documented, and deployment-ready.

---

## Architecture

```mermaid
flowchart LR
    Sources["SOURCES"]
    Sources -->|CSV| Batch["Batch Ingestion\n(daily)"]
    Sources -->|CSV| Stream["Stream Ingestion\n(5-10 min)"]
    
    Batch -->|firms_batch| MinIO["MinIO\n(raw lake)"]
    Batch -->|firms_batch| DB["PostgreSQL\n(processed)"]
    Stream -->|firms_stream| Kafka["Kafka\n(queue)"]
    
    Kafka -->|T6: dedup| DB
    
    Airflow["Airflow\nOrchestrator\n(02:00 UTC)"]
    Airflow -->|trigger| Batch
    Airflow -->|trigger| T["Transformations"]
    
    T -->|T1: clustering| DB
    T -->|T2: weather| DB
    T -->|T3: population| DB
    
    DB -->|query| Dashboard["Streamlit\nDashboard"]
    
    style Sources fill:#e1f5ff
    style MinIO fill:#fff3e0
    style DB fill:#f3e5f5
    style Kafka fill:#e8f5e9
    style Airflow fill:#fce4ec
    style Dashboard fill:#f1f8e9
```

**Flow:** FIRMS (NRT) → Batch/Stream Ingestion → PostgreSQL + MinIO → Airflow Transformations (T1-T6) → Streamlit Dashboard

---

## Data Sources

| Source | Format | Auth | Refresh Mode | Resolution | First Used |
|--------|--------|------|--------------|-----------|-----------|
| NASA FIRMS | CSV over HTTP | API key in URL path | Batch (daily) + Streaming (5-10 min poll) | 375m (VIIRS SNPP) | V1 |
| Open-Meteo | JSON REST API | None (public) | Batch (daily archive, zero lag) | ERA5 0.25 degree grid | V1 |
| GeoNames cities1000 | TSV bulk download | None (public) | One-time load + monthly refresh | Point locations (168,005 rows) | V1 |

FIRMS provides primary detection data via satellite thermal band readings. Open-Meteo provides historical weather reanalysis (ERA5, daily aggregates, archive lag zero). GeoNames provides population data for exposure scoring.

---

## Stack and Technology Justifications

| Layer | Technology | Version | Justification |
|-------|-----------|---------|---------------|
| Database | PostgreSQL | 16 | Native earthdistance and cube extensions eliminate PostGIS dependency for 50 km radius queries. Standard SQL for all transformations. Mature, reliable, ACID compliant. |
| Object Storage | MinIO | Latest | S3-compatible local object store. Raw CSVs and TSVs preserved before loading to PostgreSQL. Cost-effective local equivalent to AWS S3. Enables data lake pattern. |
| Orchestration | Apache Airflow | 2.10.5 | Dependency graph between tasks (geonames before T3, firms before T1 before T2) expressed natively as DAG. Built-in retries, SLA monitoring, state management. Web UI for monitoring. |
| Streaming | Apache Kafka + Zookeeper | CP 7.6.1 | FIRMS NRT polling produces continuous detection stream. Kafka decouples producer poll rate from consumer clustering rate. Topic partitioning enables horizontal scaling. Persistent queue for fault tolerance. |
| Dashboard | Streamlit | 1.44+ | Pure Python frontend, no separate build step. Reads directly from PostgreSQL. Rapid development iteration. Sufficient for MVP. Interactive multi-page layout. |
| Language | Python | 3.11 | Pandas for batch transformations. confluent-kafka for streaming. structlog for structured logging. Rich ecosystem for data science and engineering. |
| Dependency Management | pixi | Latest | Reproducible environments. Two isolated contexts: default (runtime) and dev (runtime + test tools). Manages conda packages (librdkafka) that pip cannot reliably build. |
| Containerization | Docker Compose | Latest | All services in single file. Reproducible deployment. Development and production parity. |
| Code Quality | ruff + mypy + pytest | Latest | Fast Python linter (Rust-based). Type checking for safety. Comprehensive test framework. |

---

## Pipeline overview

### Batch transformations

**T1 - Fire clustering**
Groups raw VIIRS detections into fire incidents using a grid cell of 0.1 degrees
and a 7-day ISO week bucket. Filters: exclude `confidence = 'l'` (low confidence)
and exclude `type` in {1, 2, 3} (non-vegetation sources). Aggregates FRP,
computes centroid, records first and last detection timestamp.

**T2 - Weather enrichment**
For each fire incident, pulls daily aggregate weather from the Open-Meteo archive
endpoint (temperature max/min, precipitation, wind speed, wind direction, wind
gusts). Always uses the archive endpoint -- archive lag is zero. Stores both
requested and snapped (ERA5 grid) coordinates.

**T3 - Population exposure scoring**
Finds all GeoNames cities within 50 km of each fire incident centroid using the
PostgreSQL `earthdistance` extension. Sums population of all cities found.
Cities with `population = 0` are included in the spatial join and contribute
zero to the sum (they are real localities with missing census data, not
uninhabited places).

### Streaming transformation

**T6 - Streaming dedup and incremental clustering**
Kafka consumer on topic `firms-raw`. Deduplicates detections by
`(latitude, longitude, acq_datetime)`. Assigns new detections to existing fire
incidents if within grid cell threshold, or creates a new incident. Updates
incident centroid incrementally: `new_centroid = (old_centroid * old_count + new_val) / (old_count + 1)`.
Never resets `weather_enriched` or `exposure_scored` flags on existing incidents.
Publishes updated incident IDs to topic `fire-incidents-updated`.

### Airflow DAG

Schedule: `0 2 * * *` (02:00 UTC daily). `max_active_runs=1`. `catchup=False`.

Task execution order:

```
geonames_load ──────────────────────────► t3_population_exposure
firms_batch ──► t1_clustering ──► openmeteo_batch ──► t2_weather_enrichment
                     └──────────────────────────────► t3_population_exposure
```

T3 uses `TriggerRule.NONE_FAILED` so it runs after both T1 (fire incidents) and
`geonames_load` (city data) complete, regardless of which finished first.

---

## Dashboard

Three pages served by Streamlit:

| Page | Question answered | Primary table |
|------|------------------|---------------|
| Fire Map | Where are active fires and how severe are they? | `fire_incidents_weather` + `fire_population_exposure` |
| Population Exposure | Which fires threaten the most people? | `fire_population_exposure` INNER JOIN `fire_incidents` |
| Fire Trends | How has fire activity changed over the last N days? | `fire_incidents` GROUP BY date |

---

## Kafka topics

| Topic | Partitions | Producer | Consumer |
|-------|-----------|----------|----------|
| `firms-raw` | 3 | `firms_stream.py` (5-10 min poll) | `t6_stream.py` |
| `fire-incidents-updated` | 1 | `t6_stream.py` | Streamlit dashboard |

---

## Installation and Deployment

### System Requirements

- Docker and Docker Compose (version 20.10+)
- NASA FIRMS MAP_KEY (free registration: https://firms.modaps.eosdis.nasa.gov/api/map_key)
- 8 GB RAM minimum for all services
- 20 GB disk space for object storage and database
- Linux, macOS, or Windows (WSL2)

### Step 1: Clone and Configure

```bash
git clone <repository-url>
cd fire_monitoring
cp .env.example .env
```

### Step 2: Set Environment Variables

Edit `.env` with your credentials:

```bash
# Required: Get from https://firms.modaps.eosdis.nasa.gov/api/map_key
FIRMS_MAP_KEY=your_nasa_key_here

# PostgreSQL credentials (can be any values for development)
POSTGRES_USER=pipeline
POSTGRES_PASSWORD=pipeline
POSTGRES_DB=wildfire
POSTGRES_PORT=5432

# Airflow scheduler UID (required for Docker permission mapping)
AIRFLOW_UID=50000

# MinIO S3-compatible storage credentials
MINIO_ROOT_USER=minioadmin
MINIO_ROOT_PASSWORD=minioadmin
```

### Step 3: Start All Services

```bash
docker compose up -d
sleep 30  # Wait for services to be healthy
```

All services will start in background. Check status:

```bash
docker compose ps
```

Expected output: All containers in "Up" state.

### Step 4: Initialize Database and Load Reference Data

First-time setup only:

```bash
# Initialize PostgreSQL tables and extensions
docker compose exec airflow-webserver airflow dags test v1_pipeline 2026-01-01

# Load GeoNames cities (one-time, takes 2-3 minutes)
docker compose exec airflow-webserver python ingestion/geonames_load.py
```

Verify database:

```bash
docker compose exec postgres psql -U pipeline -d wildfire -c \
  "SELECT COUNT(*) as cities FROM geonames_cities;"
# Expected: 168005 cities loaded
```

---

## Accessing the Application

| Service | URL | Credentials |
|---------|-----|-------------|
| Streamlit Dashboard | http://localhost:8501 | None required |
| Airflow Web UI | http://localhost:8080 | airflow / airflow |
| MinIO Console | http://localhost:9001 | minioadmin / minioadmin |
| PostgreSQL | localhost:5432 | pipeline / pipeline |

### Dashboard Pages

1. **Fire Map** - Real-time map showing active fire incidents, color-coded by severity (FRP)
2. **Population Exposure** - Ranked list of fires by threatened population count
3. **Fire Trends** - Time-series graph of incident count over past N days

---

## Available Commands

All commands are available via `pixi run` or `pixi run -e dev` (for dev environment).

### Docker Management

```bash
pixi run up          # Start all services
pixi run down        # Stop all services
pixi run logs        # Stream logs from all services
```

### Testing

```bash
pixi run test        # Run all tests (unit + integration)
pixi run test-unit   # Run unit tests only (no DB/Kafka required)
pixi run test-cov    # Run tests with coverage report (HTML in htmlcov/)
pixi run test-quality # Run data quality validation (requires Docker)
```

### Code Quality

```bash
pixi run lint        # Lint with ruff
pixi run format      # Format code with ruff
pixi run check       # Lint and format check combined
pixi run typecheck   # Type checking with mypy
```

### Database

```bash
pixi run db-shell    # Connect to PostgreSQL interactive shell
pixi run db-clean    # Reset all tables (dev utility)
pixi run db-sample   # Load sample test data (dev utility)
```

### Airflow DAG

```bash
pixi run dag-check   # Syntax check DAG file (no Airflow required)
pixi run dag-list    # List all DAGs in Airflow (requires Docker)
pixi run dag-test    # Test DAG execution (requires Docker)
```

### Dashboard

```bash
pixi run dashboard   # Run Streamlit app (requires Docker for DB)
```

---

## Troubleshooting

### Services not starting

```bash
# Check Docker engine is running
docker ps

# See detailed error logs
docker compose logs --tail 50

# Restart specific service
docker compose restart wildfire-postgres
```

### Database connection failed

```bash
# Verify PostgreSQL is ready
docker compose exec postgres pg_isready

# Check credentials in .env
grep POSTGRES_ .env

# Manually test connection
docker compose exec postgres psql -U pipeline -d wildfire -c "SELECT 1;"
```

### No data appearing in dashboard

```bash
# Check producer is publishing to Kafka
docker logs wildfire-firms-producer | grep "firms_stream.cycle_done"

# Check consumer is processing
docker logs wildfire-t6-consumer | grep "t6_stream"

# Verify data in database
docker compose exec postgres psql -U pipeline -d wildfire -c \
  "SELECT COUNT(*) FROM raw_fire_detections;"
```

### Airflow DAG not triggering

```bash
# Check DAG is enabled in Airflow UI
docker compose exec airflow-webserver airflow dags list

# Manually trigger
docker compose exec airflow-webserver airflow dags trigger v1_pipeline

# Check scheduler logs
docker logs wildfire-airflow-scheduler
```

---

## Development Setup

For local development with full tooling:

```bash
# Install dev dependencies
pixi install -e dev

# Activate dev environment
pixi shell -e dev

# Run tests, lint, type check
pixi run test
pixi run check
pixi run typecheck
```

All source modules are importable after `pixi shell`:

```python
from ingestion.firms_batch import fetch_firms_batch
from transformations.t1_clustering import cluster_detections
from dashboard.app import render_map
```

---

## Repository Structure

```
fire_monitoring/
  docker-compose.yml      # Service definitions (PostgreSQL, Kafka, Airflow, Streamlit)
  Dockerfile              # Streamlit container
  pixi.toml               # Dependency and task management
  pyproject.toml          # Test and code quality config
  .env.example            # Template for environment variables
  
  dags/
    v1_pipeline.py        # Main Airflow DAG (daily schedule, 4 tasks)
  
  ingestion/
    firms_batch.py        # NASA FIRMS daily CSV pull
    firms_stream.py       # NASA FIRMS streaming producer (Kafka)
    openmeteo_batch.py    # Weather API calls per incident
    geonames_load.py      # GeoNames reference data loader
  
  transformations/
    t1_clustering.py      # Grid-based fire incident clustering
    t2_weather.py         # Weather enrichment aggregation
    t3_population.py      # Population exposure computation
    t6_stream.py          # Streaming consumer and clusterer (Kafka)
  
  dashboard/
    app.py                # Streamlit main app and routing
    pages/
      1_Fire_Map.py       # Interactive map page
      2_Population_Exposure.py  # Exposure ranking page
      3_Fire_Trends.py    # Trend analysis page
    utils.py              # Dashboard utility functions
  
  tests/
    test_t1_clustering.py      # 21 unit tests
    test_t2_weather.py         # 18 unit tests
    test_t3_population.py      # 24 unit tests
    test_t6_dedup.py           # 7 unit tests
    test_data_quality.py       # 5+ data quality checks
  
  utils/
    db.py                 # PostgreSQL connection pool
    logging_config.py     # structlog configuration
    retry.py              # Exponential backoff decorator
  
  docker/
    postgres/
      init.sql            # Database schema and extensions
    airflow/
      Dockerfile          # Airflow scheduler/webserver image
```



---

## Key Design Decisions

1. **No PostGIS**: Uses PostgreSQL native earthdistance and cube extensions. Eliminates external geospatial dependencies. Sufficient for 50 km radius queries.

2. **No Local Airflow**: Airflow 2.x requires SQLAlchemy <2.0. Pipeline requires SQLAlchemy >=2.0. Conflicts unsatisfiable in shared environment. Run Airflow in Docker only. DAG validation via: `docker exec wildfire-airflow-scheduler airflow dags list`.

3. **VIIRS Only**: MODIS schema incompatible in V1 (different confidence codes, different data structure). VIIRS 375m resolution sufficient for MVP.

4. **Kafka Decoupling**: Producer polls FIRMS API every 5 minutes. Consumer processes asynchronously. Decoupling allows independent scaling of ingestion and clustering rates.

5. **Pixi for Conda Packages**: confluent-kafka requires librdkafka C library. Pixi manages conda-forge librdkafka build; pip wheel cannot find it at link time. Never install confluent-kafka directly with pip.

6. **Archive Endpoint Only**: Open-Meteo archive endpoint has zero lag. Reanalysis data is immediately available. No polling delays or backfill complexity.

---

## Contributing

### Code Standards

All Python code must pass:

```bash
pixi run check         # ruff lint + format
pixi run typecheck     # mypy strict checking
pixi run test-unit    # unit tests
```

Code style:
- Line length: 100 characters (wider than PEP 8 to accommodate SQL strings)
- Quotes: Double quotes for strings
- Import order: isort (stdlib, third-party, local)
- Unused imports: Forbidden (ruff auto-fixes)

### Adding Tests

Tests use pytest. Add test functions with `test_` prefix:

```python
def test_my_feature():
    """Test description."""
    result = my_function(input_data)
    assert result == expected_value
```

Mark integration tests (require DB/Kafka):

```python
@pytest.mark.integration
def test_with_database():
    # Requires docker compose up
    pass
```

Run without integration tests: `pixi run test-unit`

### Pull Request Process

1. Create feature branch: `git checkout -b feature/my-feature`
2. Make changes and commit: `git add . && git commit -m "Description"`
3. Ensure tests pass: `pixi run test && pixi run check`
4. Push and create pull request: `git push origin feature/my-feature`

---

## License

This project is provided for educational purposes as part of the Data Engineering curriculum at ISIMM (Institut Supérieur d'Informatique de Monastir).

---

## Contact and Support

For issues, questions, or feedback, please open a GitHub issue or contact the project maintainers.
