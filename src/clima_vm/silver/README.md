# Pronósticos horarios de Villa Mercedes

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
.\.venv\Scripts\python.exe -m clima_vm.silver.forecast_hourly --profile DEFAULT
```

El proceso lee una versión fija de Bronze, comprueba la huella del JSON, la continuidad horaria, la longitud de las series, los identificadores únicos y las unidades esperadas antes de escribir. Conserva los nulos meteorológicos como NULL y los informa por columna. Las unidades quedan explícitas en los nombres. La clave y el hash permiten volver a la respuesta original. Ante un cambio incompatible de unidades o del contrato, la actualización falla y permite revisar la captura.

Una reejecución en serie conserva las filas existentes mediante MERGE. Al terminar, compara todas las filas y columnas de las capturas procesadas con la tabla Silver usando diferencias en ambos sentidos, con multiplicidad. El reprocesamiento completo simplifica la revisión inicial con el volumen actual.
