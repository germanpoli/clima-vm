# Operations, Metrics & Backfill Reference — CLIMA VM

Detailed operational metrics, full Lakeflow job catalog, experimental `dev` sources, and historical backfill commands for **CLIMA VM**.

---

## Verified Production Metrics (`prod`)

| Component | Verified Scope | Evidence |
| :--- | :--- | :--- |
| **Historical `gold.dataset_tormentas_horario`** | `2025-08-31` → `2026-12-12` ART | `11,232` continuous hourly rows, `0` Open-Meteo gaps, `307` tracked METAR gaps, `10,466` eligible 3h windows |
| **SAOR METAR + SPECI Coverage** | `2025-09-01` → `2026-12-17` (`report_type=3,4`) | `11,280` reports (`11,015` METAR + `265` SPECI), `294` weather episodes (`12` SPECI-only), `32.4 min` average lead time (`55.0 min` max) |
| **National Bulletin `silver.smn_boletin_nacional`** | `prod` (hourly scheduled runs) | `6,650+` reports across `121` stations, **`0` quarantined rows**, **`0` texts pending review** |
| **Lakeflow Operational Stability (`prod`)** | 3 `UNPAUSED` scheduled jobs | `open_meteo` and `rem` `100%` `SUCCESS`; **`0` Delta concurrency errors** after sequencing + backoff |
| **Live Evaluation `gold.evaluacion_tormentas_vivo`** | `1,044` evaluated emissions (`prod`) | `1.81 °C` temperature MAE; immutable `appendOnly` emissions paired against official SMN observations and ACP alerts |

---

## Full Lakeflow Job Catalog (DABs)

### Production Scheduled Jobs (`UNPAUSED` in `prod`, `PAUSED` in `dev`)

| Bundle Definition | Schedule (`America/Argentina/San_Luis`) | Serverless DAG |
| :--- | :--- | :--- |
| [clima_vm_open_meteo.job.yml](../resources/clima_vm_open_meteo.job.yml) | Every 3 hours (`0 0 */3 * * ?`) | `bronze_open_meteo` → `silver_pronostico_horario` → `gold_pronostico_vigente` |
| [clima_vm_smn.job.yml](../resources/clima_vm_smn.job.yml) | Hourly (`0 5 * * * ?`) | `bronze_smn_observaciones` → `silver_smn_observaciones` → `silver_smn_boletin_nacional`; parallel `bronze_smn_acp` → `silver_smn_acp`; `gold_evaluacion_vivo` at the end |
| [clima_vm_rem.job.yml](../resources/clima_vm_rem.job.yml) | Hourly (`0 12 * * * ?`) | `bronze_rem_san_luis` → `silver_rem_observaciones` |

### Manual & `dev` Experimental Jobs

| Bundle Definition | Environment | Purpose |
| :--- | :--- | :--- |
| [clima_vm_validation.job.yml](../resources/clima_vm_validation.job.yml) | `dev` / `prod` | Permission and Unity Catalog layer check (`bronze` → `silver` → `gold`) |
| [clima_vm_train_roca_v3.job.yml](../resources/clima_vm_train_roca_v3.job.yml) | `dev` / `prod` | Reproducible MLflow training and Unity Catalog registration for `roca_tormentas_3h` |
| [clima_vm_train_roca_lluvia.job.yml](../resources/clima_vm_train_roca_lluvia.job.yml) | `dev` | Training and evaluation pipeline for `roca_lluvia_3h` |
| [clima_vm_train_roca_vertical.job.yml](../resources/clima_vm_train_roca_vertical.job.yml) | `dev` | Experimental training pipeline adding vertical atmospheric profile features |

---

## Experimental `dev` Data Sources

In addition to the 4 production pipelines, the `dev` environment includes on-demand ingestion modules for high-resolution meteorological data:

- **NOAA GOES-19 (Public AWS S3, anonymous):** lightning flashes (`GLM`) and infrared cloud-top temperatures (`ABI`) windowed around Villa Mercedes for live convective tracking.
- **SMN WRF Regional Model (Public AWS S3, anonymous):** 4 km regional forecast subsets clipped to Villa Mercedes and Villa Reynolds (`SAOR`).
- **SMN Radar Tiles (RMA16):** sequential radar frames parsed into tracked storm objects for arrival estimation.

---

## Historical Backfill & Diagnostics (Windows PowerShell)

### Bundle Validation & Remote Spark Check

```powershell
databricks bundle validate --strict --target dev --profile DEFAULT
databricks bundle validate --strict --target prod --profile DEFAULT
.\.venv\Scripts\python.exe scripts/check_remote_spark.py --env dev --profile DEFAULT --catalog clima_vm
```

### Historical Dataset Rebuild & Regional Diagnostics

```powershell
$env:PYTHONPATH = "src"
.\.venv\Scripts\python.exe -m clima_vm.bronze.historical.iem_metar_saor --env dev --start-date 2025-09-01 --end-date 2026-12-17 --report-types 3,4 --profile DEFAULT
.\.venv\Scripts\python.exe -m clima_vm.silver.historical_storm_dataset --env dev --profile DEFAULT
.\.venv\Scripts\python.exe -m clima_vm.silver.regional_diagnostics --env dev --profile DEFAULT
```
