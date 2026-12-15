# Pronósticos horarios de Villa Mercedes

Los comandos de desarrollo usan `--env dev` y tablas `dev_*`. Las consultas con nombres sin prefijo ilustran producción. Para consultar datos de desarrollo agregá `dev_` al nombre de cada tabla.

`clima_vm.silver.pronostico_horario` es una tabla Delta. Cada fila describe una hora de una captura del producto `forecast` en `villa_mercedes_centro`. La clave es `(ingest_id, hora_valida_utc)`. Así, dos descargas con pronósticos para la misma hora se pueden consultar por separado.

## Leer la tabla

En una sesión SQL con zona UTC, `fetched_at_utc` indica cuándo se descargó el pronóstico. `hora_valida_local` y `inicio_hora_precipitacion_local` conservan la hora civil de Villa Mercedes como TIMESTAMP_NTZ, con `zona_horaria = America/Argentina/San_Luis`. Para acumulados de precipitación y su probabilidad, la etiqueta de las 10 abarca las 09–10. La temperatura corresponde a la hora indicada. [Definiciones de Open-Meteo](https://open-meteo.com/en/docs#hourly_parameter_definition)

```sql
SELECT ingest_id, fetched_at_utc, inicio_hora_precipitacion_local, hora_valida_local,
       prob_precipitacion_pct, precipitacion_mm, rafaga_kmh
FROM clima_vm.silver.pronostico_horario
WHERE hora_valida_local = TIMESTAMP_NTZ '2026-12-12 10:00:00'
ORDER BY fetched_at_utc;
```

`tramo_api` marca las primeras `past_hours` como `previa_modelada` y las siguientes `forecast_hours` como `pronostico`, de acuerdo con los parámetros originales. Ambos tramos provienen del modelo. `run_init_utc` permanece nulo para best_match cuando no se conoce la corrida.

## Actualización manual

Desde la carpeta que contiene `databricks.yml`, con la CLI en PATH y el perfil DEFAULT autenticado:

```powershell
.\.venv\Scripts\python.exe -m clima_vm.silver.forecast_hourly --env dev --profile DEFAULT
```

El proceso lee una versión fija de Bronze, comprueba la huella del JSON, la continuidad horaria, la longitud de las series, los identificadores únicos y las unidades esperadas antes de escribir. Conserva los nulos meteorológicos como NULL y los informa por columna. Las unidades quedan explícitas en los nombres. La clave y el hash permiten volver a la respuesta original. Ante un cambio incompatible de unidades o del contrato, la actualización falla y permite revisar la captura.

Una reejecución en serie conserva las filas existentes mediante MERGE. Al terminar, compara todas las filas y columnas de las capturas procesadas con la tabla Silver usando diferencias en ambos sentidos, con multiplicidad. El reprocesamiento completo simplifica la revisión inicial con el volumen actual.

---

## Fuentes del SMN en Silver

### `clima_vm.silver.smn_observaciones`
- Origen: `clima_vm.bronze.smn_observaciones_raw` (boletín `tiepre`, estación **Villa Reynolds**, WIGOS `0-20000-0-87448`).
- Clave natural: `(wigos_id, hora_observacion_local)` vía `MERGE` idempotente (conservando el reporte más reciente por hora).
- Parsea temperatura, humedad, sensación térmica, visibilidad, dirección/velocidad de viento, presión, texto `tiempo_presente` y banderas booleanas `indica_tormenta`, `indica_lluvia`, `indica_granizo`.
- Ejecución manual: `.\.venv\Scripts\python.exe -m clima_vm.silver.smn_observations --env dev --profile DEFAULT`.

### `clima_vm.silver.smn_acp`
- Origen: `clima_vm.bronze.smn_acp_raw` (GeoRSS de Avisos a Muy Corto Plazo del SMN).
- Clave natural: `(aviso_numero, emitido_utc)` vía `MERGE` idempotente, conservando `primera_captura_utc` y `ultima_captura_utc`.
- Extrae fenómeno, banderas (`menciona_tormenta`, `menciona_granizo`, `menciona_rafagas`, `menciona_lluvias_intensas`), zonas afectadas y filtro espacial por polígono GeoRSS (`incluye_villa_mercedes_poligono`, `incluye_villa_reynolds_poligono`) más departamento (`menciona_gral_pedernera`) resumidos en `afecta_villa_mercedes`.
- Ejecución manual: `.\.venv\Scripts\python.exe -m clima_vm.silver.smn_acp --env dev --profile DEFAULT`.

---

## Históricos para modelado probabilístico de tormentas

- `clima_vm.silver.open_meteo_historico_horario`: pronóstico histórico horario de Open-Meteo (`historical-forecast-api`) con las mismas 10 variables meteorológicas y unidades que el pronóstico operativo (evitando *train-serving skew*).
- `clima_vm.silver.metar_saor_horario`: observaciones reales horarias de **Villa Reynolds (OACI `SAOR` / OMM `87448`)** descargadas desde IEM ASOS/METAR con banderas oficiales `indica_tormenta` (`TS`), `indica_granizo` (`GR`/`GS`) e `indica_lluvia`.
- El módulo `clima_vm.silver.historical_storm_dataset` construye ambas tablas Silver y materializa el dataset unido en `clima_vm.gold.dataset_tormentas_horario`.
