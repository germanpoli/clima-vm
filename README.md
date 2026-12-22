# CLIMA VM

![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![Databricks Serverless](https://img.shields.io/badge/Databricks-Serverless-FF3621?logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-Medallion-00ADD8?logo=databricks&logoColor=white)
![Unity Catalog](https://img.shields.io/badge/Unity_Catalog-Governed-1B3139)
![Lakeflow DABs](https://img.shields.io/badge/Lakeflow-DABs-FF3621)
![MLflow](https://img.shields.io/badge/MLflow-Model_Registry-0194E2?logo=mlflow&logoColor=white)
![Tests](https://img.shields.io/badge/Pytest-220_passing-2EA44F?logo=pytest&logoColor=white)
![Budget](https://img.shields.io/badge/Infra_Cost-USD_0%2Fmes-2EA44F)

Plataforma de **Data Engineering** end-to-end para **Villa Mercedes (San Luis, Argentina)** construida íntegramente sobre **Databricks** (Unity Catalog, Delta Lake, Serverless Compute, Lakeflow Jobs, MLflow y AI/BI Lakeview) con presupuesto operativo **USD 0/mes**.

Ingesta y normaliza datos reales de **6 fuentes meteorológicas públicas heterogéneas**, aplica procesamiento incremental con control de concurrencia Delta y cuarentena, congela emisiones inmutables para evaluación en vivo sin fuga temporal y expone productos listos para consumo analítico y probabilístico (`Roca v3.2`).

| Fuentes públicas reales | Arquitectura | Tests unitarios | Aislamiento `dev`/`prod` | Costo operativo |
| :---: | :---: | :---: | :---: | :---: |
| **6** (JSON, ZIP/TXT, XML, CSV, NetCDF, PNG) | **Medallion** (`Bronze` → `Silver` → `Gold`) | **220** (~5 s, sin cluster) | **100 % verificado por AST** | **USD 0 / mes** |

---

## Arquitectura

El sistema separa estrictamente almacenamiento crudo, normalización incremental y consumo gobernado dentro de un único catálogo de **Unity Catalog (`clima_vm`)**, con entornos aislados (`dev` con prefijo `dev_` y schedules `PAUSED`; `prod` automatizado en Lakeflow Serverless).

```mermaid
flowchart LR
    subgraph Sources["Fuentes públicas reales (USD 0)"]
        OM["Open-Meteo API<br/>Forecast · Historical · Single Runs · Ensemble · Vertical"]
        SMN["SMN Argentina<br/>tiepre ZIP · ACP GeoRSS · Radar RMA16 · WRF S3"]
        IEM["IEM ASOS / METAR<br/>Estación SAOR (METAR + SPECI)"]
        REM["REM San Luis<br/>Estaciones 42, 60 y 88"]
        GOES["NOAA GOES-19 S3<br/>Rayos GLM · IR ABI C13"]
    end

    subgraph Bronze["clima_vm.bronze (Raw inmutable + SHA-256)"]
        B_OM["open_meteo_*_raw"]
        B_SMN["smn_observaciones_raw · smn_acp_raw<br/>smn_radar_raw · smn_wrf_raw"]
        B_IEM["iem_metar_saor_raw"]
        B_REM["rem_san_luis_raw"]
        B_GOES["goes19_glm_raw · goes19_abi_c13_raw"]
    end

    subgraph Silver["clima_vm.silver (Incremental · Contratos · Cuarentena)"]
        S_OM["pronostico_horario · historico<br/>corridas · ensamble · perfil_vertical"]
        S_SMN["smn_observaciones · smn_boletin_nacional<br/>smn_boletin_cuarentena · smn_acp"]
        S_IEM["metar_saor_eventos · metar_saor_horario"]
        S_REM["rem_observaciones_horarias"]
        S_GOES["goes19_glm_ventanas · goes19_abi_c13<br/>radar_frames · radar_objetos"]
        S_CTRL["control_procesamiento<br/>(LEFT ANTI JOIN + auditoría)"]
    end

    subgraph Gold["clima_vm.gold + MLflow UC"]
        G_DS["dataset_tormentas_horario<br/>dataset_lluvia_horario"]
        ML["UC Model Registry<br/>roca_tormentas_3h @prod<br/>tormenta_prob_3h @prod"]
        G_EM["predicciones_emitidas (appendOnly)<br/>→ pronostico_vigente_horario"]
        G_EV["evaluacion_tormentas_vivo<br/>eventos_granizo · ensamble_intervalos"]
    end

    subgraph Consumption["Consumo de Gold (20 %)"]
        BI["Databricks AI/BI Lakeview<br/>Dashboard operativo y MLOps"]
        WEB["Web local + Mapa Leaflet<br/>Modo Simple / Técnico"]
    end

    OM --> B_OM --> S_OM
    SMN --> B_SMN --> S_SMN
    IEM --> B_IEM --> S_IEM
    REM --> B_REM --> S_REM
    GOES --> B_GOES --> S_GOES

    S_OM -.-> S_CTRL
    S_SMN -.-> S_CTRL
    S_REM -.-> S_CTRL
    S_GOES -.-> S_CTRL

    S_OM --> G_DS --> ML
    S_IEM --> G_DS
    S_REM --> G_DS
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

## Fuentes reales y desafíos de ingesta

Trabajar con datos meteorológicos públicos implica convivir con formatos dispares, caídas transitorias, cambios silenciosos de contrato y errores de sensores. Cada ingesta resuelve problemas concretos antes de tocar Silver:

| Fuente | Formato / Protocolo | Frecuencia | Desafío real resuelto en ingeniería |
| :--- | :--- | :--- | :--- |
| **Open-Meteo** (Forecast, Historical, Single Runs, Ensemble, Vertical) | REST JSON | Cada 3 h (`prod`) + histórico | Idempotencia por `ingest_id`/SHA-256, validación estricta de unidades y longitudes (tolerando series totalmente nulas de `ecmwf_ifs025`), mitigación de `HTTP 429` y reconstrucción por corrida identificada sin fuga temporal. |
| **SMN Observaciones (`tiepre`)** | ZIP con TXT nacional (`Latin-1`) | Horaria (`prod`) | Verificación CRC del ZIP, deduplicación por huella SHA-256, parsing de 121 estaciones con manejo de negaciones en texto libre (*"tormenta sin precipitación"*, *"relámpagos sin truenos"*, *"a la vista"*) y envío de líneas inválidas a **cuarentena** (`silver.smn_boletin_cuarentena`). |
| **SMN Avisos a Corto Plazo (ACP)** | GeoRSS XML + polígonos | Horaria (`prod`) | Parseo de polígonos geográficos + detección espacial *point-in-polygon* para Villa Mercedes, creación de esquema Delta incluso en capturas sin avisos y 3 estados explícitos en consumo (`ok` con aviso / `ok` sin aviso / `unverified`). |
| **IEM ASOS / METAR (`SAOR`)** | CSV histórico (`report_type=3,4`) | Backfill / lote | Incorporación de reportes especiales sub-horarios `SPECI` junto a `METAR` horarios (capturando tormentas y granizo entre horas enteras con `32.4 min` de anticipación promedio) y reconstrucción sobre grilla UTC continua. |
| **REM San Luis** (Estaciones `42`, `60`, `88`) | API / CSV municipal | Horaria (`prod`) + backfill en chunks de 90 días | Normalización robusta de encabezados con caracteres ordinales (`ºC`, `º`), manejo heterogéneo de sensores por estación (`radiacion_wm2`, `presion_estacion_hpa`) y banderas de calidad (`altitud_confiable=false` en estación 88). |
| **NOAA GOES-19 & SMN WRF / Radar** *(lab `dev`)* | S3 público anónimo (NetCDF/HDF5) + tiles PNG | Bajo demanda (`dev`) | Lectura directa desde AWS S3 sin credenciales: proyección geoestacionaria GOES-R para ABI Banda 13, separación de eventos/grupos/destellos GLM con filtro DQF, proyección Lambert 2D exacta para WRF 4 km y georreferenciación Web Mercator para seguimiento de celdas de radar. |

---

## Decisiones clave de Data Engineering

### 1. Aislamiento `dev` / `prod` garantizado por pruebas AST
- Toda resolución de tablas, modelos y experimentos pasa obligatoriamente por [environment.py](src/clima_vm/environment.py) (`dev_` como prefijo en `dev`, nombres canónicos en `prod`).
- La suite [test_environment.py](tests/test_environment.py) inspecciona el **AST** (árbol de sintaxis del código fuente) de todos los módulos: verifica que toda función `run(..., *, env)` valide `Environment(env)` en su primera línea y prohíbe cadenas hardcodeadas como `clima_vm.bronze.` o `clima_vm.gold.`.
- En [databricks.yml](databricks.yml), los schedules del bundle quedan `PAUSED` en `dev` y `UNPAUSED` únicamente en `prod`, sin hosts personales ni correos versionados.

### 2. Procesamiento incremental, cuarentena y control de concurrencia Delta
- [observability.py](src/clima_vm/observability.py) centraliza `silver.control_procesamiento`: cada transformador Silver identifica lotes pendientes con `LEFT ANTI JOIN` contra artefactos ya procesados (segunda corrida sin novedades = `0` filas reprocesadas), registra métricas por corrida/intento y redacta credenciales o tokens (`sanitize_error`) antes de guardar errores.
- **Concurrencia Delta resuelta de raíz:** ante escrituras concurrentes sobre `control_procesamiento`, el `MERGE INTO` acota explícitamente por `t.transformer = '...'`, incorpora reintentos con *exponential backoff + jitter*, y en [clima_vm_smn.job.yml](resources/clima_vm_smn.job.yml) se secuencian los dos consumidores de `smn_observaciones_raw` para lograr **0 reintentos en producción**.
- **Patrón de cuarentena:** [smn_boletin_nacional.py](src/clima_vm/silver/smn_boletin_nacional.py) aísla registros malformados en `silver.smn_boletin_cuarentena` sin detener el pipeline ni contaminar Silver.

### 3. Integridad temporal y cero fuga de datos (*zero data leakage*)
- **Grilla horaria UTC continua ([historical_storm_dataset.py](src/clima_vm/silver/historical_storm_dataset.py)):** antes de calcular `LAG`, tendencias de presión o acumulados móviles, se genera una secuencia horaria continua por ubicación (`sequence(..., INTERVAL 1 HOUR)`) y se anexan observaciones vía `LEFT JOIN`. Así, un hueco de sensor nunca deforma las ventanas temporales.
- **Emisiones congeladas inmutables ([forecast_current.py](src/clima_vm/gold/forecast_current.py)):** `gold.predicciones_emitidas` opera con `delta.appendOnly=true` y `MERGE` de solo inserción por `(run_id, location_id, hora_valida_utc, modelo_version)` usando `{{job.run_id}}` de Lakeflow. Un *Repair run* nunca sobrescribe ni borra una predicción ya emitida.
- **Evaluación en vivo honesta ([live_evaluation.py](src/clima_vm/gold/live_evaluation.py)):** solo evalúa emisiones congeladas con `emitida_at_utc < hora_valida_utc`, separando observación de superficie (`smn_observaciones`) de avisos de corto plazo (`smn_acp`).

### 4. Orquestación como código (Lakeflow Jobs + DABs)
- Todos los workflows están declarados como código en `resources/*.job.yml` y validados con `databricks bundle validate --strict` tanto para `dev` como para `prod`.
- Un único entrypoint serverless ([run_job.py](src/run_job.py)) despacha cada tarea con ejecución `STANDARD` sin clusters interactivos ociosos, manteniendo el costo en **USD 0/mes**.

### 5. Calidad de software aplicada a pipelines de datos
- **220 tests unitarios** en `tests/` que corren en **~5 segundos** localmente (sin necesidad de abrir sesión Spark remota), cubriendo: contratos AST de entorno, idempotencia incremental, redacción de secretos, negaciones del boletín SMN, cruces de medianoche, splits temporales sin fuga, ensambles y geometría de radar/satélite.
- Linter estático con **Ruff** (`ruff check src tests scripts`) integrado en el flujo de verificación.

### 6. MLOps gobernado sobre Unity Catalog (`Roca v3.2`)
- Entrenamiento reproducible con **MLflow** y registro en **Unity Catalog** (`clima_vm.gold.roca_tormentas_3h` con aliases `@prod` y `@challenger`).
- Split temporal estricto (`70 % / 15 % / 15 %`) con **purga de 3 horas** entre bloques, calibración sigmoide *out-of-fold* con `GroupKFold(5)` semanal y etiqueta de inicio estricto `(t, t+3h]` (`y_inicio_tormenta_3h`) excluyendo horas con tormenta ya activa.

---

## Métricas verificadas en producción (`prod`)

| Componente | Alcance verificado | Evidencia cuantitativa |
| :--- | :--- | :--- |
| **Histórico `gold.dataset_tormentas_horario`** | `2025-08-31` → `2026-12-12` ART | `11.232` filas continuas, `0` huecos Open-Meteo, `307` huecos METAR trazados, `10.466` ventanas elegibles (`296` inicios a 3 h) |
| **Cobertura `SAOR` METAR + SPECI** | `2025-09-01` → `2026-12-17` (`report_type=3,4`) | `11.280` reportes (`11.015` METAR + `265` SPECI), `294` episodios (`12` exclusivos SPECI), anticipación media `32.4 min` (máx. `55.0 min`) |
| **Boletín nacional `silver.smn_boletin_nacional`** | `prod` (corridas horarias automatizadas) | `6.650+` reportes en `121` estaciones, **`0` líneas en cuarentena**, **`0` textos en revisión** |
| **Estabilidad operativa Lakeflow (`prod`)** | 3 jobs programados `UNPAUSED` | `open_meteo` y `rem` `100 %` `SUCCESS`; **`0` errores de concurrencia Delta** tras secuenciación + backoff |
| **Modelo `roca_tormentas_3h` v3 (`@prod`)** | Evaluación fuera de muestra (`test`) | Brier `0.04442` (**BSS `+15.01 %`**), Log Loss `0.16057`, ROC-AUC `0.87538`, PR-AUC `0.29242`, ECE `0.01645` |
| **Evaluación en vivo `gold.evaluacion_tormentas_vivo`** | `1.044` emisiones evaluadas (`prod`) | `MAE temp 1.81 °C`; en `767` emisiones pareadas contra observación pura, `Roca v3.2` marca Brier **`0.0389` vs `0.0597`** de v1 (**`-34.8 %`**) |

---

## Orquestación Lakeflow (DABs)

| Definición DAB | Schedule (`America/Argentina/San_Luis`) | DAG de tareas (Serverless) |
| :--- | :--- | :--- |
| [clima_vm_open_meteo.job.yml](resources/clima_vm_open_meteo.job.yml) | Cada 3 horas (`0 0 */3 * * ?`) | `bronze_open_meteo` → `silver_pronostico_horario` → `gold_pronostico_vigente` |
| [clima_vm_smn.job.yml](resources/clima_vm_smn.job.yml) | Horario (`0 5 * * * ?`) | `bronze_smn_observaciones` → `silver_smn_observaciones` → `silver_smn_boletin_nacional`; en paralelo `bronze_smn_acp` → `silver_smn_acp`; `gold_evaluacion_vivo` al cierre |
| [clima_vm_rem.job.yml](resources/clima_vm_rem.job.yml) | Horario (`0 12 * * * ?`) | `bronze_rem_san_luis` → `silver_rem_observaciones` |
| [clima_vm_train_roca_v3.job.yml](resources/clima_vm_train_roca_v3.job.yml) | Manual | Entrenamiento, calibración OOF y registro de `roca_tormentas_3h` (`@challenger`) |
| [clima_vm_train_roca_lluvia.job.yml](resources/clima_vm_train_roca_lluvia.job.yml) | Manual | Entrenamiento y evaluación de `roca_lluvia_3h` (`dev`) |
| [clima_vm_train_roca_vertical.job.yml](resources/clima_vm_train_roca_vertical.job.yml) | Manual | Ablación experimental con perfil vertical (`dev`) |
| [clima_vm_validation.job.yml](resources/clima_vm_validation.job.yml) | Manual | Validación de permisos y acceso por capa (`bronze` → `silver` → `gold`) |

![Ejecución real del DAG Lakeflow en producción](docs/assets/lakeflow_dag.png)
*Corrida real en producción (`[prod] Clima VM · SMN`): ingesta paralela en Bronze, secuenciación controlada en Silver para evitar conflictos de escritura en `control_procesamiento` y evaluación en vivo en Gold.*

---

## Estructura del repositorio

```text
├── README.md                      # Arquitectura, ingeniería de datos y guía de uso
├── databricks.yml                 # Declarative Automation Bundle (dev / prod)
├── pyproject.toml                 # Dependencias, Ruff y Python 3.12
├── docs/                          # Documentación técnica y capturas (docs/assets/)
├── dashboards/
│   └── clima_vm_tormentas.lvdash.json  # Dashboard AI/BI Lakeview versionado como JSON
├── fixtures/                      # Semillas de referencia curadas (sin datos personales)
├── resources/                     # Lakeflow Jobs declarativos (YAML)
├── scripts/
│   ├── check_remote_spark.py      # Verificación de sesión serverless y Unity Catalog
│   └── serve_weather.py           # API local sobre Databricks SQL Statement Execution
├── src/
│   ├── run_job.py                 # Entrypoint unificado para tareas serverless
│   └── clima_vm/
│       ├── environment.py         # Resolución cerrada dev / prod (validada por AST)
│       ├── observability.py       # Control incremental, redacción y reintentos Delta
│       ├── bronze/                # Ingesta Open-Meteo, SMN, REM, IEM METAR, GOES-19 y WRF
│       ├── silver/                # Normalización, cuarentena, METAR+SPECI y radar
│       ├── gold/                  # Emisiones appendOnly, vigente, evaluación y catálogo
│       └── ml/                    # Features físicas, splits con purga y entrenamiento UC
├── tests/                         # 220 tests unitarios rápidos sin sesión remota
└── web/                           # Capa de consumo local (Modo Simple / Mapa / Técnico)
```

---

## Resultado de la capa Gold: consumo

Toda la arquitectura Medallion alimenta dos superficies de consumo livianas y transparentes sobre `clima_vm.gold` y `clima_vm.silver`:

### 1. Dashboard operativo y de MLOps (Databricks AI/BI Lakeview)
Versionado como código en [dashboards/clima_vm_tormentas.lvdash.json](dashboards/clima_vm_tormentas.lvdash.json) sobre `Serverless Starter Warehouse`. Expone KPIs en vivo (pico probabilístico, CAPE, precipitación, Brier Score en producción), evolución horaria, evaluación en vivo frente a la estación oficial SMN Villa Reynolds y climatología histórica `SAOR`.

![Dashboard operativo y MLOps en Databricks AI/BI Lakeview](docs/assets/lakeview_dashboard.png)

### 2. Aplicación web local (`serve_weather.py` + Leaflet)
Servida en `http://127.0.0.1:8765` consultando Databricks SQL Statement Execution API con caché TTL de 5 minutos y degradación explícita ante fallos:
- **Modo Simple:** resumen de próximas 6 horas en lenguaje cotidiano, consenso multi-modelo, mapa Leaflet con zonas locales, polígonos oficiales ACP del SMN, rayos GOES-19 GLM y capa de radar.
- **Modo Técnico:** estación oficial SMN, métricas físicas (CAPE, cizalladura, isoterma 0 °C, Δ presión), tabla de evaluación en vivo de `Roca` y registros Gold completos.

![Aplicación web local consumiendo la capa Gold y satélite GOES-19 en vivo](docs/assets/web_mapa.png)

---

## Comandos reproducibles (Windows PowerShell)

### 1. Entorno local, linter y tests unitarios

```powershell
uv sync --dev
.\.venv\Scripts\python.exe -m ruff check src tests scripts
.\.venv\Scripts\python.exe -m pytest -q
```

### 2. Validación de bundle y conectividad Databricks

Con el CLI de Databricks en `PATH` y un perfil autenticado (por ejemplo `DEFAULT`):

```powershell
databricks bundle validate --strict --target dev --profile DEFAULT
databricks bundle validate --strict --target prod --profile DEFAULT
.\.venv\Scripts\python.exe scripts/check_remote_spark.py --env dev --profile DEFAULT --catalog clima_vm
```

### 3. Reconstrucción histórica y diagnóstico regional

```powershell
$env:PYTHONPATH = "src"
.\.venv\Scripts\python.exe -m clima_vm.bronze.historical.iem_metar_saor --env dev --start-date 2025-09-01 --end-date 2026-12-17 --report-types 3,4 --profile DEFAULT
.\.venv\Scripts\python.exe -m clima_vm.silver.historical_storm_dataset --env dev --profile DEFAULT
.\.venv\Scripts\python.exe -m clima_vm.silver.regional_diagnostics --env dev --profile DEFAULT
```

### 4. Aplicación web local

```powershell
.\.venv\Scripts\python.exe scripts/serve_weather.py --env prod --profile DEFAULT
```

Disponible en `http://127.0.0.1:8765`. Para pruebas de desarrollo usar `--env dev`.

---

## Seguridad y publicación en GitHub

Este repositorio es público. Antes de confirmar (`commit`) o subir (`push`) cualquier cambio a GitHub, se deben cumplir estrictamente estas reglas:

- **Cero credenciales ni secretos:** nunca subir tokens, claves API, contraseñas, certificados (`*.pem`, `*.key`, `*.pfx`), archivos `.env` ni `.databrickscfg`.
- **Cero datos sensibles o privados:** no incluir correos personales, hosts/URLs reales del workspace de Databricks, rutas locales con nombres de usuario ni datos personales de terceros. Usar siempre variables de entorno o placeholders parametrizados (como `${workspace.current_user.userName}`).
- **Sin archivos internos en el repo público:** las notas de trabajo, bitácoras internas, borradores y archivos de instrucciones para herramientas locales permanecen fuera del control de versiones (listados en `.gitignore`).
- **Revisión previa y consulta ante la duda:** revisar siempre `git status` y `git diff` antes de publicar. **Si existe cualquier duda sobre si un archivo, dato o configuración es seguro para subir a GitHub, frenar y consultar primero al responsable del repositorio antes de hacer `commit` o `push`.**

---

## Documentación técnica

- [Índice de documentación técnica](docs/README.md)
- [Revisión inicial del entorno Databricks](docs/revision_databricks.md)
- [Capa Bronze](src/clima_vm/bronze/README.md) · [Capa Silver](src/clima_vm/silver/README.md) · [Capa Gold](src/clima_vm/gold/README.md) · [Pruebas locales](tests/README.md)
