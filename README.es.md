# CLIMA VM

> **Idioma:** Español | [Read in English](README.md)

![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![Databricks Serverless](https://img.shields.io/badge/Databricks-Serverless-FF3621?logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-Medallion-00ADD8?logo=databricks&logoColor=white)
![Unity Catalog](https://img.shields.io/badge/Unity_Catalog-Governed-1B3139)
![Lakeflow DABs](https://img.shields.io/badge/Lakeflow-DABs-FF3621)
![MLflow](https://img.shields.io/badge/MLflow-Model_Registry-0194E2?logo=mlflow&logoColor=white)
![Tests](https://img.shields.io/badge/Pytest-225_passing-2EA44F?logo=pytest&logoColor=white)
![Budget](https://img.shields.io/badge/Infra_Cost-USD_0%2Fmes-2EA44F)

Plataforma de **Data Engineering** end-to-end para **Villa Mercedes (San Luis, Argentina)** construida sobre **Databricks** (Unity Catalog, Delta Lake, Serverless Compute, Lakeflow Jobs, MLflow y AI/BI Lakeview) con presupuesto operativo **USD 0/mes**.

Ingesta y normaliza datos meteorológicos públicos reales en formatos heterogéneos, aplica procesamiento incremental con control de concurrencia Delta y cuarentena, congela emisiones inmutables (`appendOnly`) para auditoría en vivo sin fuga temporal y expone productos Gold en Lakeview y una web local.

| Fuentes productivas | Arquitectura | Tests unitarios | Aislamiento `dev` / `prod` | Costo operativo |
| :---: | :---: | :---: | :---: | :---: |
| **4** (JSON, ZIP/TXT, XML, CSV) | **Medallion** (`Bronze` → `Silver` → `Gold`) | **225** (~5 s, sin cluster) | **Verificado por AST** | **USD 0 / mes** |

---

## Arquitectura

El sistema separa estrictamente almacenamiento crudo, normalización incremental y consumo gobernado dentro de un único catálogo de **Unity Catalog (`clima_vm`)**, con entornos aislados (`dev` con prefijo `dev_` y schedules `PAUSED`; `prod` automatizado en Lakeflow Serverless).

```mermaid
flowchart LR
    subgraph Sources["Fuentes públicas reales (USD 0)"]
        OM["Open-Meteo API<br/>Forecast e Histórico"]
        SMN["SMN Argentina<br/>Boletín ZIP/TXT y Avisos ACP"]
        IEM["IEM ASOS / METAR<br/>Estación SAOR (METAR + SPECI)"]
        REM["REM San Luis<br/>Estaciones 42, 60 y 88"]
    end

    subgraph Bronze["clima_vm.bronze (Raw inmutable + SHA-256)"]
        B_OM["open_meteo_*_raw"]
        B_SMN["smn_observaciones_raw<br/>smn_acp_raw"]
        B_IEM["iem_metar_saor_raw"]
        B_REM["rem_san_luis_raw"]
    end

    subgraph Silver["clima_vm.silver (Incremental · Contratos · Cuarentena)"]
        S_OM["pronostico_horario<br/>historico_horario"]
        S_SMN["smn_observaciones · smn_boletin_nacional<br/>smn_boletin_cuarentena · smn_acp"]
        S_IEM["metar_saor_eventos<br/>metar_saor_horario"]
        S_REM["rem_observaciones_horarias"]
        S_CTRL["control_procesamiento<br/>(LEFT ANTI JOIN + auditoría)"]
    end

    subgraph Gold["clima_vm.gold + Unity Catalog Registry"]
        G_DS["dataset_tormentas_horario<br/>(features sin fuga temporal)"]
        ML["MLflow Model Registry<br/>roca_tormentas_3h @prod"]
        G_EM["predicciones_emitidas (appendOnly)<br/>→ pronostico_vigente_horario"]
        G_EV["evaluacion_tormentas_vivo"]
    end

    subgraph Consumption["Consumo de Gold"]
        BI["Databricks AI/BI Lakeview<br/>Dashboard operativo"]
        WEB["Web local + Leaflet<br/>Modo Simple / Técnico"]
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

## Fuentes productivas y desafíos de ingesta

| Fuente | Formato | Frecuencia | Desafío real resuelto en ingeniería |
| :--- | :--- | :--- | :--- |
| **Open-Meteo** (Forecast e Histórico) | REST JSON | Cada 3 h (`prod`) + backfill | Idempotencia por `ingest_id`/SHA-256, validación estricta de contratos de unidades y longitudes, mitigación de `HTTP 429` y cruces históricos sin fuga temporal. |
| **SMN Argentina** (`tiepre` + Avisos a Corto Plazo) | ZIP/TXT (`Latin-1`) + GeoRSS XML | Horaria (`prod`) | Verificación CRC del ZIP, deduplicación SHA-256, parsing de 121 estaciones con manejo de negaciones en texto libre, **cuarentena** de líneas inválidas (`smn_boletin_cuarentena`) y detección espacial *point-in-polygon*. |
| **IEM ASOS / METAR (`SAOR`)** | CSV histórico | Lote / backfill | Integra reportes especiales sub-horarios `SPECI` junto a `METAR` horarios sobre una grilla UTC continua (`32.4 min` de anticipación promedio frente a reportes horarios). |
| **REM San Luis** (Estaciones `42`, `60`, `88`) | API / CSV provincial | Horaria (`prod`) + chunks de 90 días | Normalización de encabezados con caracteres ordinales (`ºC`), manejo heterogéneo de sensores por estación y banderas de calidad (`altitud_confiable=false`). |

*Las fuentes experimentales de `dev` (NOAA GOES-19, SMN WRF y radar) y las métricas detalladas de producción están documentadas en [docs/operations_and_metrics.md](docs/operations_and_metrics.md).*

---

## Pilares clave de Data Engineering

1. **Aislamiento `dev` / `prod` garantizado por AST y seguridad:** toda resolución de tablas, modelos y experimentos pasa por [environment.py](src/clima_vm/environment.py). [test_environment.py](tests/test_environment.py) inspecciona el **AST** del código fuente para exigir `Environment(env)` y prohibir rutas hardcodeadas. Las credenciales y hosts del workspace se gestionan fuera del repositorio, y [observability.py](src/clima_vm/observability.py) redacta secretos automáticamente (`sanitize_error`) antes de registrar errores.
2. **Procesamiento incremental, cuarentena y concurrencia Delta:** [observability.py](src/clima_vm/observability.py) centraliza `silver.control_procesamiento` usando `LEFT ANTI JOIN` contra lotes procesados (segunda corrida sin novedades = `0` filas reprocesadas). Las escrituras concurrentes se resuelven con `MERGE INTO` acotado por transformador, reintentos con *exponential backoff + jitter* y secuenciación en [clima_vm_smn.job.yml](resources/clima_vm_smn.job.yml) (**0 errores de concurrencia en `prod`**). Los registros malformados se aíslan en `silver.smn_boletin_cuarentena` sin detener el pipeline.
3. **Integridad temporal y cero fuga de datos:** antes de calcular `LAG` o ventanas móviles, [historical_storm_dataset.py](src/clima_vm/silver/historical_storm_dataset.py) genera una grilla horaria UTC continua (`sequence(..., INTERVAL 1 HOUR)`) para que los huecos de sensores no deformen ventanas temporales. En Gold, `gold.predicciones_emitidas` opera con `delta.appendOnly=true` y `MERGE` de solo inserción por `{{job.run_id}}`, y [live_evaluation.py](src/clima_vm/gold/live_evaluation.py) solo evalúa emisiones congeladas con `emitida_at_utc < hora_valida_utc`.
4. **Orquestación como código (Lakeflow Jobs + DABs):** los workflows están declarados en `resources/*.job.yml`, validados con `databricks bundle validate --strict` en `dev` y `prod`, y despachados mediante un único entrypoint serverless ([src/run_job.py](src/run_job.py)) sin clusters interactivos ociosos.
5. **Calidad de software en pipelines de datos:** **225 tests unitarios** en `tests/` corren localmente en **~5 segundos** sin sesión Spark remota (contratos AST, idempotencia, redacción de secretos, negaciones del boletín, cruces de medianoche y splits temporales), junto con linting estático vía **Ruff**.

**MLOps gobernado sobre Unity Catalog:** la capa Gold genera features temporales sin fuga para alimentar un modelo probabilístico registrado y gobernado en **Unity Catalog** mediante **MLflow Model Registry** (`clima_vm.gold.roca_tormentas_3h` con aliases `@prod` y `@challenger`). Cada inferencia en vivo queda congelada en la tabla `appendOnly`, permitiendo auditar su rendimiento real en producción contra observaciones oficiales.

---

## Evidencia en producción y consumo

### 1. Orquestación Lakeflow Serverless (`prod`)
![Ejecución real del DAG Lakeflow en producción](docs/assets/lakeflow_dag.png)
*Corrida real en producción (`[prod] Clima VM · SMN`): ingesta paralela en Bronze, secuenciación controlada en Silver para evitar conflictos de escritura en `control_procesamiento` y evaluación en vivo en Gold.*

### 2. Dashboard operativo (Databricks AI/BI Lakeview)
Versionado como código en [dashboards/clima_vm_tormentas.lvdash.json](dashboards/clima_vm_tormentas.lvdash.json) sobre `Serverless Starter Warehouse`, exponiendo KPIs en vivo, evolución horaria y evaluación en tiempo real frente a observaciones oficiales del SMN.

![Dashboard operativo en Databricks AI/BI Lakeview](docs/assets/lakeview_dashboard.png)

### 3. Aplicación web local (`serve_weather.py` + Leaflet)
Consulta `clima_vm.gold` vía Databricks SQL Statement Execution API (caché TTL de 5 minutos y degradación explícita) con **Modo Simple** para lectura cotidiana y **Modo Técnico** con registros Gold completos y estación oficial.

![Aplicación web local consumiendo la capa Gold](docs/assets/web_mapa.png)

---

## Inicio rápido (Windows PowerShell)

```powershell
# 1. Instalar dependencias, pasar linter y correr los 225 tests unitarios (~5 s)
uv sync --dev
.\.venv\Scripts\python.exe -m ruff check src tests scripts
.\.venv\Scripts\python.exe -m pytest -q

# 2. Validar Databricks Asset Bundles (dev y prod)
databricks bundle validate --strict --target dev --profile DEFAULT
databricks bundle validate --strict --target prod --profile DEFAULT

# 3. Levantar la web local sobre Gold (http://127.0.0.1:8765)
.\.venv\Scripts\python.exe scripts/serve_weather.py --env prod --profile DEFAULT
```

Para comandos de backfill histórico, métricas detalladas de producción y jobs experimentales de `dev`, ver [docs/operations_and_metrics.md](docs/operations_and_metrics.md).

---

## Documentación técnica

- [Índice de documentación](docs/README.md) · [Operaciones, métricas y backfill](docs/operations_and_metrics.md) · [Revisión inicial de Databricks](docs/revision_databricks.md)
- [Capa Bronze](src/clima_vm/bronze/README.md) · [Capa Silver](src/clima_vm/silver/README.md) · [Capa Gold](src/clima_vm/gold/README.md) · [Pruebas locales](tests/README.md)
