# CLIMA VM

Plataforma meteorológica end-to-end para **Villa Mercedes (San Luis, Argentina)** construida sobre **Databricks** (Unity Catalog, Delta Lake, Serverless Compute, Lakeflow Jobs, MLflow y AI/BI Lakeview) con presupuesto operativo **USD 0**, orientada a la ingesta confiable de fuentes públicas, evaluación en vivo sin fuga temporal y predicción probabilística de tormentas (`Roca v3.2`).

---

## Contenido

- [Arquitectura](#arquitectura)
- [Decisiones técnicas clave](#decisiones-técnicas-clave)
- [Métricas verificadas (`prod`)](#métricas-verificadas-prod)
- [Orquestación Lakeflow (DABs)](#orquestación-lakeflow-dabs)
- [Estructura del repositorio](#estructura-del-repositorio)
- [Comandos reproducibles](#comandos-reproducibles-windows-powershell)
- [Seguridad y publicación en GitHub](#seguridad-y-publicación-en-github)
- [Documentación técnica](#documentación-técnica)

---

## Arquitectura

El sistema implementa una arquitectura **Medallion (`clima_vm.bronze` → `clima_vm.silver` → `clima_vm.gold`)** con aislamiento estricto de entornos (`dev` / `prod`) mediante prefijos y registro de modelos en Unity Catalog.

```mermaid
flowchart LR
    subgraph Sources["Fuentes públicas (USD 0)"]
        OM["Open-Meteo Forecast, Historical & Ensemble API"]
        SMN["SMN (tiepre ZIP, ACP GeoRSS, RMA16, WRF)"]
        IEM["IEM ASOS/METAR SAOR (METAR + SPECI)"]
        REM["REM San Luis (Estaciones 42, 60, 88)"]
        GOES["NOAA GOES-19 (GLM + ABI)"]
    end

    subgraph Bronze["clima_vm.bronze (Delta raw + SHA-256)"]
        B_OM["open_meteo_raw / historical / single_runs / ensemble / vertical"]
        B_SMN["smn_observaciones_raw / smn_acp_raw / smn_radar_raw / wrf"]
        B_IEM["iem_metar_saor_raw"]
        B_REM["rem_san_luis_raw"]
        B_GOES["goes19_glm_raw / goes19_abi_c13_raw"]
    end

    subgraph Silver["clima_vm.silver (Normalizado, incremental y cuarentena)"]
        S_OM["pronostico_horario / historico / corridas / ensamble / perfil_vertical"]
        S_SMN["smn_observaciones / smn_boletin_nacional / smn_boletin_cuarentena / smn_acp"]
        S_IEM["metar_saor_eventos / metar_saor_horario"]
        S_REM["rem_observaciones_horarias"]
        S_GOES["goes19_glm_ventanas / goes19_abi_c13"]
        S_CTRL["control_procesamiento"]
    end

    subgraph Gold["clima_vm.gold + MLflow UC"]
        G_DS["dataset_tormentas_horario / dataset_lluvia_horario"]
        ML["MLflow + UC Models (roca_tormentas_3h @prod / tormenta_prob_3h @prod)"]
        G_EM["predicciones_emitidas (appendOnly) -> pronostico_vigente_horario"]
        G_EV["evaluacion_tormentas_vivo"]
    end

    subgraph Consumption["Consumo"]
        WEB["Web local (serve_weather.py + Leaflet)"]
        BI["Lakeview AI/BI Dashboard"]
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

    G_EM --> WEB
    G_EV --> WEB
    S_SMN --> WEB
    G_EM --> BI
    G_EV --> BI
```

---

## Decisiones técnicas clave

- **Aislamiento cerrado `dev` / `prod` ([environment.py](src/clima_vm/environment.py), [test_environment.py](tests/test_environment.py)):**
  - Un único catálogo `clima_vm` con prefijo `dev_` en tablas, modelos registrados y experimentos de MLflow.
  - Contrato validado por AST: toda función `run(..., *, env)` comienza con `env = Environment(env)` y prohíbe nombres de catálogo o esquema fijos en el código.
  - En [databricks.yml](databricks.yml), los schedules del bundle quedan `PAUSED` en `dev` y `UNPAUSED` únicamente en `prod`, sin credenciales ni hosts personales versionados.

- **Emisiones inmutables y evaluación sin fuga ([forecast_current.py](src/clima_vm/gold/forecast_current.py), [live_evaluation.py](src/clima_vm/gold/live_evaluation.py)):**
  - `gold.predicciones_emitidas` opera con `delta.appendOnly=true` y `MERGE` de solo inserción por `(run_id, location_id, hora_valida_utc, modelo_version)` usando el `{{job.run_id}}` de Lakeflow.
  - `gold.evaluacion_tormentas_vivo` evalúa únicamente predicciones congeladas con `emitida_at_utc < hora_valida_utc`, separando observación de superficie (`smn_observaciones`) de avisos de corto plazo (`smn_acp`).

- **Grilla horaria continua y etiqueta de inicio estricto ([historical_storm_dataset.py](src/clima_vm/silver/historical_storm_dataset.py)):**
  - Construye una grilla horaria UTC continua por `location_id` (`sequence(..., INTERVAL 1 HOUR)`) antes de calcular lags y acumulados móviles, anexando `metar_saor_horario` vía `LEFT JOIN` para que los huecos observacionales no deformen las derivadas temporales.
  - Define `y_inicio_tormenta_3h` sobre la ventana estrictamente futura `(t, t+3h]` (`rangeBetween(1, 3 * 3600)`), excluyendo horas con tormenta ya activa al corte o cobertura futura incompleta (`motivo_elegibilidad_inicio_3h`).
  - Incorpora reportes especiales `SPECI` (`report_type=3,4`) de Villa Reynolds (`SAOR` / WIGOS `0-20000-0-87448`) en `silver.metar_saor_eventos`.

- **Incrementalidad, semántica meteorológica y concurrencia Delta ([observability.py](src/clima_vm/observability.py), [smn_boletin_nacional.py](src/clima_vm/silver/smn_boletin_nacional.py)):**
  - `silver.control_procesamiento` filtra entradas ya procesadas (`LEFT ANTI JOIN`), registra métricas por corrida/intento y redacta credenciales o tokens (`sanitize_error`) antes de persistir fallos.
  - El registro de control incluye predicado explícito `t.transformer = '...'` en el `MERGE INTO` y reintento acotado con backoff exponencial + jitter ante conflictos de concurrencia Delta; en [clima_vm_smn.job.yml](resources/clima_vm_smn.job.yml) se secuencian los dos consumidores de `smn_observaciones_raw` para evitar colisiones de escritura.
  - `smn_boletin_nacional` interpreta negaciones y fenómenos en proximidad (`"tormenta sin precipitación"`, `"relámpagos sin truenos"`, `"en la hora anterior"`, `"a la vista"`) y deriva líneas inválidas a `silver.smn_boletin_cuarentena`.

- **Modelado probabilístico `Roca v3.2` ([roca_features.py](src/clima_vm/ml/roca_features.py), [splits.py](src/clima_vm/ml/splits.py), [train_roca_v3.py](src/clima_vm/ml/train_roca_v3.py)):**
  - 31 features físicas y de trayectoria prevista en `(t, t+3h]` (`lifted_index`, `cin_abs`, `cape`, `chaparrones_convectivos`, nubosidad por capa, presión, ráfagas y estacionalidad cíclica).
  - Split temporal en 3 bloques (`70 % / 15 % / 15 %`) con purga de 3 horas entre fronteras, calibración sigmoide *out-of-fold* con `GroupKFold(5)` sobre bloques semanales de 7 días y selección de modelo exclusivamente sobre validación.

- **Web local transparente ([serve_weather.py](scripts/serve_weather.py), [web/](web/index.html)):**
  - Sirve en `http://127.0.0.1:8765` consultando `clima_vm.gold` y `clima_vm.silver` vía Databricks SQL Statement Execution API con caché TTL de 5 minutos, resumen de próximas 6 horas, consenso multi-modelo, capas en vivo (rayos GOES-19 GLM, radar y polígonos GeoRSS ACP) y estados explícitos de error (nunca oculta fallos como listas vacías).

---

## Métricas verificadas (`prod`)

| Componente | Alcance observado | Métricas clave |
|---|---|---|
| Histórico `gold.dataset_tormentas_horario` | `2025-08-31 21:00` → `2026-12-12 20:00` ART | `11.232` filas, `0` huecos Open-Meteo, `307` huecos METAR, `281` horas con tormenta, `10.466` ventanas elegibles (`296` inicios a 3h) |
| Cobertura `SAOR` METAR + SPECI | `2025-09-01` → `2026-12-17` (`report_type=3,4`) | `11.280` reportes (`11.015` METAR + `265` SPECI), `11.016` horas, `294` episodios (`78` con SPECI, `12` exclusivos SPECI), anticipación promedio `32.4 min` (máx. `55.0 min`) |
| Boletín nacional `silver.smn_boletin_nacional` | `2026-12-12 00:00` → `2026-12-17 12:00` UTC | `4.115` reportes en `121` estaciones, `0` líneas en cuarentena, `0` textos en revisión |
| Modelo `clima_vm.gold.roca_tormentas_3h` v3 (`@prod`) | Evaluación en `test` sobre `y_inicio_tormenta_3h` | `roca_v32_hgb_reg_oof_sigmoid`: Brier `0.04442` (**BSS `+15.01 %`**), Log Loss `0.16057`, ROC-AUC `0.87538`, PR-AUC `0.29242`, ECE `0.01645` |

---

## Orquestación Lakeflow (DABs)

| Archivo | Schedule (`America/Argentina/San_Luis`) | Flujo de tareas |
|---|---|---|
| [resources/clima_vm_open_meteo.job.yml](resources/clima_vm_open_meteo.job.yml) | Cada 3 horas (`0 0 */3 * * ?`) | `bronze_open_meteo` → `silver_pronostico_horario` → `gold_pronostico_vigente` |
| [resources/clima_vm_smn.job.yml](resources/clima_vm_smn.job.yml) | Horario (`0 5 * * * ?`) | `bronze_smn_observaciones` → `silver_smn_observaciones` → `silver_smn_boletin_nacional`; en paralelo `bronze_smn_acp` → `silver_smn_acp`; `gold_evaluacion_vivo` tras ambos Silver |
| [resources/clima_vm_rem.job.yml](resources/clima_vm_rem.job.yml) | Horario (`0 12 * * * ?`) | `bronze_rem_san_luis` → `silver_rem_observaciones` |
| [resources/clima_vm_train_roca_v3.job.yml](resources/clima_vm_train_roca_v3.job.yml) | Manual | Entrenamiento y registro de `roca_tormentas_3h` (`@challenger`) |
| [resources/clima_vm_train_roca_lluvia.job.yml](resources/clima_vm_train_roca_lluvia.job.yml) | Manual | Entrenamiento y evaluación de `roca_lluvia_3h` (`dev`) |
| [resources/clima_vm_train_roca_vertical.job.yml](resources/clima_vm_train_roca_vertical.job.yml) | Manual | Entrenamiento experimental con perfil vertical (`dev`) |
| [resources/clima_vm_train_storm.job.yml](resources/clima_vm_train_storm.job.yml) | Manual | Entrenamiento baseline `tormenta_prob_3h` |
| [resources/clima_vm_train_storm_v2.job.yml](resources/clima_vm_train_storm_v2.job.yml) | Manual | Entrenamiento candidato v2 de `tormenta_prob_3h` |
| [resources/clima_vm_validation.job.yml](resources/clima_vm_validation.job.yml) | Manual | Validación de acceso por capa (`bronze` → `silver` → `gold`) |

---

## Estructura del repositorio

```text
├── README.md                      # Visión general, arquitectura y guía de uso
├── databricks.yml                 # Configuración Declarative Automation Bundle (dev / prod)
├── pyproject.toml                 # Dependencias y configuración Ruff / Python 3.12
├── docs/                          # Documentación técnica e informes de verificación
├── dashboards/
│   └── clima_vm_tormentas.lvdash.json  # Dashboard AI/BI Lakeview
├── fixtures/                      # Semillas y datos curados de referencia sin datos personales
├── resources/                     # Definiciones de Lakeflow Jobs
├── scripts/
│   ├── check_remote_spark.py      # Verificación de sesión serverless y acceso UC
│   └── serve_weather.py           # Servidor HTTP local + API sobre SQL Warehouse
├── src/
│   ├── run_job.py                 # Entrypoint unificado para tareas serverless
│   └── clima_vm/
│       ├── environment.py         # Resolución cerrada dev / prod
│       ├── observability.py       # Control incremental, redacción y reintentos Delta
│       ├── bronze/                # Ingesta Open-Meteo, SMN, REM, IEM METAR, GOES-19 y WRF
│       ├── silver/                # Normalización, boletín nacional, METAR+SPECI y radar
│       ├── gold/                  # Emisiones congeladas, vigente, evaluación y catálogo
│       └── ml/                    # Features, splits con purga, ensambles y entrenamiento
├── tests/                         # Suite unitaria sin sesión remota (220 tests)
└── web/                           # Interfaz Simple / Mapa Leaflet / Modo Técnico
```

---

## Comandos reproducibles (Windows PowerShell)

### 1. Entorno local, linter y tests unitarios

```powershell
uv sync --dev
.\.venv\Scripts\python.exe -m ruff check src tests scripts
.\.venv\Scripts\python.exe -m pytest -q
```

### 2. Validación de bundle y conectividad Databricks

Asegurate de tener el CLI de Databricks en `PATH` y un perfil autenticado (por ejemplo `DEFAULT`):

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
