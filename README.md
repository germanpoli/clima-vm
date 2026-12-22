# CLIMA VM

> **Language:** English | [Leer en Español](README.es.md)

![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![Databricks Serverless](https://img.shields.io/badge/Databricks-Serverless-FF3621?logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-Medallion-00ADD8?logo=databricks&logoColor=white)
![Unity Catalog](https://img.shields.io/badge/Unity_Catalog-Governed-1B3139)
![Lakeflow DABs](https://img.shields.io/badge/Lakeflow-DABs-FF3621)
![MLflow](https://img.shields.io/badge/MLflow-Model_Registry-0194E2?logo=mlflow&logoColor=white)
![Tests](https://img.shields.io/badge/Pytest-225_passing-2EA44F?logo=pytest&logoColor=white)
![Budget](https://img.shields.io/badge/Infra_Cost-USD_0%2Fmo-2EA44F)

End-to-end **Data Engineering** platform for **Villa Mercedes (San Luis, Argentina)** built on **Databricks** (Unity Catalog, Delta Lake, Serverless Compute, Lakeflow Jobs, MLflow, and AI/BI Lakeview) on a **USD 0/month** infrastructure budget.

It ingests and normalizes real public meteorological data across heterogeneous formats, runs incremental pipelines with Delta concurrency control and quarantine tables, freezes immutable forecast emissions (`appendOnly`) for leakage-free live auditing, and serves Gold products to Lakeview and a local web UI.

| Production Sources | Architecture | Unit Tests | `dev` / `prod` Isolation | Operating Cost |
| :---: | :---: | :---: | :---: | :---: |
| **4** (JSON, ZIP/TXT, XML, CSV) | **Medallion** (`Bronze` → `Silver` → `Gold`) | **225** (~5 s, no cluster) | **AST-verified** | **USD 0 / mo** |

---

## Architecture

Raw storage, incremental normalization, and governed consumption are strictly separated inside a single **Unity Catalog (`clima_vm`)**, with isolated environments (`dev` tables prefixed with `dev_` and `PAUSED` schedules; `prod` automated on Lakeflow Serverless).

```mermaid
flowchart LR
    subgraph Sources["Public Weather Sources (USD 0)"]
        OM["Open-Meteo API<br/>Forecast & Historical"]
        SMN["SMN Argentina<br/>National ZIP/TXT & ACP Alerts"]
        IEM["IEM ASOS / METAR<br/>SAOR Station (METAR + SPECI)"]
        REM["REM San Luis<br/>Stations 42, 60 & 88"]
    end

    subgraph Bronze["clima_vm.bronze (Immutable Raw + SHA-256)"]
        B_OM["open_meteo_*_raw"]
        B_SMN["smn_observaciones_raw<br/>smn_acp_raw"]
        B_IEM["iem_metar_saor_raw"]
        B_REM["rem_san_luis_raw"]
    end

    subgraph Silver["clima_vm.silver (Incremental · Contracts · Quarantine)"]
        S_OM["pronostico_horario<br/>historico_horario"]
        S_SMN["smn_observaciones · smn_boletin_nacional<br/>smn_boletin_cuarentena · smn_acp"]
        S_IEM["metar_saor_eventos<br/>metar_saor_horario"]
        S_REM["rem_observaciones_horarias"]
        S_CTRL["control_procesamiento<br/>(LEFT ANTI JOIN + audit)"]
    end

    subgraph Gold["clima_vm.gold + Unity Catalog Registry"]
        G_DS["dataset_tormentas_horario<br/>(leakage-free features)"]
        ML["MLflow Model Registry<br/>roca_tormentas_3h @prod"]
        G_EM["predicciones_emitidas (appendOnly)<br/>→ pronostico_vigente_horario"]
        G_EV["evaluacion_tormentas_vivo"]
    end

    subgraph Consumption["Gold Consumption"]
        BI["Databricks AI/BI Lakeview<br/>Operational Dashboard"]
        WEB["Local Web App + Leaflet<br/>Simple / Technical View"]
    end

    OM --> B_OM --> S_OM
    SMN --> B_SMN --> S_SMN
    IEM --> B_IEM --> S_IEM
    REM --> B_REM --> S_REM

    S_OM -.-> S_CTRL
    S_SMN -.-> S_CTRL
    S_REM -.-> S_CTRL

    S_OM --> G_DS --> ML
    S_IEM --> G_DS
    S_OM --> G_EM
    ML --> G_EM
    G_EM --> G_EV
    S_SMN --> G_EV

    G_EM --> BI
    G_EV --> BI
    G_EM --> WEB
    G_EV --> WEB
    S_SMN --> WEB
```

---

## Production Data Sources & Ingestion Challenges

| Source | Format | Cadence | Engineering Challenge Solved |
| :--- | :--- | :--- | :--- |
| **Open-Meteo** (Forecast & Historical) | REST JSON | Every 3 h (`prod`) + backfill | Idempotent loads via `ingest_id`/SHA-256, strict unit/length contract checks, `HTTP 429` mitigation, and leakage-free historical joins. |
| **SMN Argentina** (`tiepre` + Short-Term Alerts) | ZIP/TXT (`Latin-1`) + GeoRSS XML | Hourly (`prod`) | ZIP CRC validation, SHA-256 deduplication, 121-station free-text parsing with negation handling, bad-row **quarantine** (`smn_boletin_cuarentena`), and point-in-polygon alert matching. |
| **IEM ASOS / METAR (`SAOR`)** | Historical CSV | Batch / backfill | Combines sub-hourly `SPECI` weather alerts with hourly `METAR` reports on a continuous UTC grid (`32.4 min` average lead time over hourly-only data). |
| **REM San Luis** (Stations `42`, `60`, `88`) | Provincial API / CSV | Hourly (`prod`) + 90-day chunks | Normalizes malformed headers (`ºC`), handles heterogeneous station sensors (radiation, pressure), and flags unreliable station metadata (`altitud_confiable=false`). |

*Experimental `dev` ingestion modules (NOAA GOES-19 lightning/IR, SMN WRF, and radar tiles) and full production metrics are documented in [docs/operations_and_metrics.md](docs/operations_and_metrics.md).*

---

## Core Data Engineering Pillars

1. **AST-Enforced `dev` / `prod` Isolation & Security:** All table, model, and experiment names resolve through [environment.py](src/clima_vm/environment.py). [test_environment.py](tests/test_environment.py) parses the Python **AST** across the codebase to enforce `Environment(env)` validation and block hardcoded catalog paths. Credentials and workspace hosts stay strictly outside the repository, and [observability.py](src/clima_vm/observability.py) automatically redacts secrets (`sanitize_error`) before persisting error logs.
2. **Incremental Processing, Quarantine & Delta Concurrency:** [observability.py](src/clima_vm/observability.py) tracks processed Bronze batches in `silver.control_procesamiento` via `LEFT ANTI JOIN` (re-runs with no new data reprocess `0` rows). Concurrent Delta writes are prevented through scoped `MERGE INTO` keys, exponential backoff with jitter, and task sequencing in [clima_vm_smn.job.yml](resources/clima_vm_smn.job.yml) (**0 concurrency errors in production**). Malformed national bulletin rows route to `silver.smn_boletin_cuarentena` without failing the pipeline.
3. **Temporal Integrity & Zero Data Leakage:** Before computing `LAG` or rolling windows, [historical_storm_dataset.py](src/clima_vm/silver/historical_storm_dataset.py) generates a continuous hourly UTC spine (`sequence(..., INTERVAL 1 HOUR)`) so sensor gaps never distort rolling features. In Gold, `gold.predicciones_emitidas` enforces `delta.appendOnly=true` with insert-only `MERGE` keyed by Lakeflow `{{job.run_id}}`, and [live_evaluation.py](src/clima_vm/gold/live_evaluation.py) only evaluates frozen emissions where `emitida_at_utc < hora_valida_utc`.
4. **Orchestration as Code (Lakeflow Jobs + DABs):** Workflows are defined declaratively in `resources/*.job.yml`, validated with `databricks bundle validate --strict` for both `dev` and `prod`, and dispatched through a single serverless entrypoint ([src/run_job.py](src/run_job.py)) with no idle clusters.
5. **Software Engineering Quality:** **225 unit tests** in `tests/` execute locally in **~5 seconds** without a remote Spark session (covering AST contracts, idempotency, secret redaction, text negations, midnight crossings, and temporal splits), paired with static linting via **Ruff**.

**Governed MLOps on Unity Catalog:** The Gold layer builds leakage-free temporal features to feed a probabilistic storm model versioned and governed in **Unity Catalog** via **MLflow Model Registry** (`clima_vm.gold.roca_tormentas_3h` with `@prod` / `@challenger` aliases). Every live inference is frozen in the `appendOnly` emissions table, allowing production performance to be audited continuously against official ground-truth observations.

---

## Production Evidence & Consumption

### 1. Lakeflow Serverless Orchestration (`prod`)
![Production Lakeflow DAG](docs/assets/lakeflow_dag.png)
*Live `[prod] Clima VM · SMN` run: parallel Bronze ingestion, controlled Silver sequencing to eliminate Delta write conflicts on `control_procesamiento`, and live Gold evaluation.*

### 2. Operational Dashboard (Databricks AI/BI Lakeview)
Versioned as code in [dashboards/clima_vm_tormentas.lvdash.json](dashboards/clima_vm_tormentas.lvdash.json) on `Serverless Starter Warehouse`, surfacing live KPIs, hourly forecasts, and real-time evaluation against official SMN observations.

![Databricks AI/BI Lakeview Dashboard](docs/assets/lakeview_dashboard.png)

### 3. Local Web App (`serve_weather.py` + Leaflet)
Queries `clima_vm.gold` via the Databricks SQL Statement Execution API (5-minute TTL cache and explicit degradation states) with a **Simple Mode** for everyday readability and a **Technical Mode** exposing raw Gold records and station observations.

![Local Web App consuming Gold layer](docs/assets/web_mapa.png)

---

## Quick Start (Windows PowerShell)

```powershell
# 1. Install dev dependencies, lint, and run all 225 local unit tests (~5 s)
uv sync --dev
.\.venv\Scripts\python.exe -m ruff check src tests scripts
.\.venv\Scripts\python.exe -m pytest -q

# 2. Validate Databricks Asset Bundles (dev & prod)
databricks bundle validate --strict --target dev --profile DEFAULT
databricks bundle validate --strict --target prod --profile DEFAULT

# 3. Launch the local web UI against Gold (http://127.0.0.1:8765)
.\.venv\Scripts\python.exe scripts/serve_weather.py --env prod --profile DEFAULT
```

For historical backfill commands, full production metrics, and `dev` experimental jobs, see [docs/operations_and_metrics.md](docs/operations_and_metrics.md).

---

## Technical Documentation

- [Documentation Index](docs/README.md) · [Operations, Metrics & Backfill](docs/operations_and_metrics.md) · [Initial Databricks Environment Review](docs/revision_databricks.md)
- [Bronze Layer](src/clima_vm/bronze/README.md) · [Silver Layer](src/clima_vm/silver/README.md) · [Gold Layer](src/clima_vm/gold/README.md) · [Local Test Suite](tests/README.md)
