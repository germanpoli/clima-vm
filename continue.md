# CLIMA VM — Estado del proyecto

Actualizado el 12 de diciembre de 2026 (Villa Mercedes).

**Dos fuentes SMN verificadas en Bronze.** `clima_vm.bronze.smn_acp_raw` conserva el GeoRSS completo de siete avisos, incluido el ACP 4861 por tormentas fuertes y granizo. `clima_vm.bronze.smn_observaciones_raw` conserva el ZIP de 121 filas con una observación «Nublado con tormenta» de Villa Reynolds a las 17:00 según el TXT (zona sin especificar). Ambas primeras cargas insertaron una fila y sus reintentos afectaron cero; se verificaron hashes en Delta. [Procedimiento y consultas](src/clima_vm/bronze/README.md).

**Radar de Villa Reynolds en Bronze.** Se guardó el PNG original RMA16 obtenido del visor público SINARAME (etiqueta 12/12/2026 17:50, zona no explicitada). La tabla Delta `clima_vm.bronze.smn_radar_raw` conserva el binario y su procedencia. La lectura verificó 53.342 bytes y la huella SHA-256. El reintento afectó cero filas. El [procedimiento manual](src/clima_vm/bronze/README.md) explica cómo seleccionar y conservar otro fotograma. El checkpoint Git anterior precede a este avance.

**Lakeflow Job automatizado en `prod` (cada 3 horas).** Se creó [clima_vm_open_meteo.job.yml](resources/clima_vm_open_meteo.job.yml) con 3 tareas serverless encadenadas (`bronze_open_meteo` → `silver_pronostico_horario` → `gold_pronostico_vigente`, `performance_target: STANDARD`, `environment_version: "5"`, cron `0 0 */3 * * ?` en `America/Argentina/San_Luis`). Se probó exitosamente en `dev` (3 tareas en verde; Silver llegó a 216 filas / 3 capturas y Gold actualizó 96 filas) y se desplegó en `prod`.

**Gold v1 creada y verificada.** Tras aprobar Silver, se implementó [forecast_current.py](src/clima_vm/gold/forecast_current.py) y se materializó la tabla Delta `clima_vm.gold.pronostico_vigente_horario` (96 filas vigentes vía `MERGE`). Toma la captura vigente por hora desde Silver, calcula variaciones horarias (`delta_temp_1h`, `delta_presion_1h`) y asigna `nivel_riesgo_tormenta` (`bajo` / `moderado` / `alto`). También se movió `open_meteo` fuera de `bronze/smn/` a `src/clima_vm/bronze/open_meteo/forecast.py`. [Consultar Gold](src/clima_vm/gold/README.md).

**Silver aprobada.** La tabla Delta `clima_vm.silver.pronostico_horario` contiene 72 filas de la primera captura de Open-Meteo (24 horas previas modeladas y 48 de pronóstico). Conserva cada versión del pronóstico, sus unidades y la hora civil de Villa Mercedes. Las 11 variables meteorológicas están completas en esta captura. [Consultar Silver](src/clima_vm/silver/README.md).

Bronze conserva el JSON original de las 21:30 ART del 11 de diciembre. La primera captura se descargó desde serverless y se verificó por SHA-256 y reintento. [Revisar Bronze](src/clima_vm/bronze/README.md).

Ya se retiró la plantilla de taxis, se corrigió Python para Windows y se validó el bundle para `dev` y `prod`. La ingesta actual es manual en Free Edition y usa una única tabla canónica en Bronze. Las restricciones de red se comprobaron para el endpoint de pronóstico.

La web local fue rediseñada en modo claro minimalista y ahora consume directamente `clima_vm.gold.pronostico_vigente_horario` mediante `databricks-sdk` (SQL Statement Execution API sobre `Serverless Starter Warehouse`). Se inicia con `.\.venv\Scripts\python.exe scripts/serve_weather.py` y sirve `http://127.0.0.1:8765`. Los históricos y la normalización en Silver de las fuentes del SMN siguen pendientes. [Seguimiento](SEGUIMIENTO.md).

El repositorio Git tiene su raíz junto a `databricks.yml`. En el workspace, la carpeta personal `clima_vm/checkpoints/<commit>` conserva el historial Git en `clima_vm.bundle` y la captura JSON por separado. Para restaurar, descargar ambos archivos, ejecutar `git clone clima_vm.bundle clima_vm` y colocar el JSON en `clima_vm/.databricks/bronze-captures/`. La web requiere únicamente Python y esa captura. Para el desarrollo en Databricks instalar el entorno con `uv sync --dev --locked` y configurar el perfil local.
