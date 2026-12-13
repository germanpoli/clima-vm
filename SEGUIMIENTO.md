# Seguimiento de CLIMA VM

Última revisión el 13 de diciembre de 2026, hora argentina.

| Etapa | Estado | Evidencia o decisión pendiente |
| --- | --- | --- |
| Entorno | Verificado previamente | Python 3.12 en Windows, Databricks Connect, uv y perfil DEFAULT. Acceso a las tres capas. |
| Bundle | Validado | Ejemplo de taxis retirado. Validación estricta en dev y prod. El job de comprobación queda sin desplegar. |
| Bronze · red | Verificado | Worker Python serverless accedió a la Forecast API de Open-Meteo y recibió HTTP 200. |
| Bronze · captura | Implementada | Tabla Delta `clima_vm.bronze.open_meteo_raw`. Captura `4a39de12-b97f-4f8a-b322-ced83d45de4e` a las 00:30:39 UTC del día 12 (21:30:39 ART del 11). |
| Bronze · integridad | Verificada | SHA-256 `7447bc3f326878027e04192c6d5a63fd59c739ef8da025283572d4ac1d5e2343`. Tras repetir el mismo ID quedó una fila. Se comprobaron 72 horas consecutivas y 11 variables sin faltantes en esta captura. |
| Bronze · revisión | Avance a Silver autorizado | [Captura y verificación](src/clima_vm/bronze/README.md). |
| Bronze · radar RMA16 | Verificada | Fotograma del visor SINARAME, 12/12/2026 17:50 según etiqueta. PNG 512 × 512, 53.342 bytes. Lectura de Delta con SHA-256 coincidente y reintento con cero filas afectadas. Archivo volumétrico público de este radar aún sin verificar. |
| Bronze · ACP SMN | Verificada | GeoRSS nacional de 7.659 bytes, 7 avisos, incluido el 4861 emitido a las 16:41 HOA. La carga y el replay verificaron el mismo SHA-256 con una sola fila. |
| Bronze · observaciones SMN | Verificada | ZIP nacional de 3.197 bytes con 121 filas en el TXT. Una fila de Villa Reynolds del 12/12/2026 a las 17:00 según la fuente. SHA-256 verificado y reintento idempotente. |
| Silver · primera carga | Verificada | Bronze versión 2. Una captura y 72 filas (24 previas modeladas, 48 pronóstico), cero nulos en las once variables. La fila del 12/12, 09–10 ART, indica 80 % y 13,9 mm pronosticados. |
| Silver · reejecución | Verificada | Primera MERGE insertó 72 filas. La segunda afectó 0 y conservó las 72. En ambas ejecuciones se confirmó igualdad de filas y valores con Bronze transformada. |
| Silver · revisión con el usuario | Aprobada | [Consulta y procedimiento de actualización](src/clima_vm/silver/README.md). Revisada y aprobada para avanzar a Gold. |
| Web local | Conectada a Gold + ML + SMN | Servida en `http://127.0.0.1:8765` vía `scripts/serve_weather.py`. Muestra pronóstico Gold, probabilidad ML de tormenta (`prob_tormenta_3h_pct` + pestaña de gráfico), observación real SMN Villa Reynolds y banner/referencia de avisos ACP de Villa Mercedes. |
| Gold · v2 (con ML) | Verificada en `dev` y `prod` | `clima_vm.gold.pronostico_vigente_horario` (117 filas vía MERGE) ahora incluye `prob_tormenta_3h_ml`, `prob_tormenta_3h_pct` y `modelo_tormenta_version` puntuados con `models:/clima_vm.gold.tormenta_prob_3h@prod`. |
| Job automatizado (Open-Meteo) | Desplegado en `dev` y `prod` | Lakeflow Job `clima_vm_open_meteo` (`resources/clima_vm_open_meteo.job.yml`), serverless `STANDARD`, 3 tareas (`Bronze → Silver → Gold`). Corrida en `dev` exitosa y schedule activo en `prod` cada 3 horas (`clima_vm.bronze.open_meteo_raw` ya acumula 15 capturas). |
| Silver · SMN (observaciones y ACP) | Verificada | `clima_vm.silver.smn_observaciones` (1 fila Villa Reynolds, idempotente) y `clima_vm.silver.smn_acp` (7 avisos, ACP 4861 detectado por polígono y Gral. Pedernera para Villa Mercedes, idempotente). |
| Job automatizado (SMN) | Desplegado en `dev` y `prod` | `resources/clima_vm_smn.job.yml` (4 tareas serverless `STANDARD`, cron horario `:05`). Corrida en `dev` exitosa (4/4 tareas en verde: 14 avisos ACP y 2 observaciones de Villa Reynolds en Silver). Desplegado en `prod` con schedule activo. |
| Dataset histórico de tormentas | Materializado en Gold | `clima_vm.bronze.open_meteo_historical_raw` (6 chunks) + `clima_vm.bronze.iem_metar_saor_raw` (10.901 obs `SAOR`) → `clima_vm.gold.dataset_tormentas_horario` (10.901 horas `2025-09-08` a `2026-12-11`; `y_tormenta_hora`: 260, `prox_3h`: 544, `prox_6h`: 781). API REM San Luis (`id=42` Villa Mercedes) también verificada HTTP 200. |
| ML Baseline · Tormentas 3h | Promovido a `@prod` en UC | `resources/clima_vm_train_storm.job.yml` ejecutado en `dev` (MLflow experiment `/Users/yosoyelpoli@gmail.com/clima_vm/tormenta_prob_3h_baseline`). Modelo ganador `hist_gbdt_sigmoid` promovido como `clima_vm.gold.tormenta_prob_3h` v1 (`@prod`): ROC-AUC `0.864`, PR-AUC `0.481`, Brier `0.0728` (BSS `+25.2 %`), ECE `0.0149`. Validación fuera de muestra del 12/12: `61.8 %` a las 16:00 y `55.4 %` a las 17:00 coincidiendo con ACP 4861 y tormenta real en Villa Reynolds. |

La operación es manual, en serie y de una sola ciudad. El workspace usa Free Edition. Los targets comparten catálogo y esquemas; antes de automatizar se deberá decidir el aislamiento. La revisión histórica del entorno está en `REVISION_DATABRICKS.md`.
