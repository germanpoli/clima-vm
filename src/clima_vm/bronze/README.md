# Bronze de Villa Mercedes

La tabla Delta administrada `clima_vm.bronze.open_meteo_raw` conserva una fila por captura. El primer producto es `forecast` de la [Forecast API de Open-Meteo](https://open-meteo.com/en/docs). Las consultas son manuales.

## Qué se guarda

- `location_id = villa_mercedes_centro` identifica el punto de consulta (-33.67571, -65.45783). La grilla efectiva y las unidades están dentro de `payload_json`.
- `product`, `endpoint` y `request_params_json` identifican la consulta, con `models=best_match`. La selección automática puede cambiar entre capturas.
- `payload_json` conserva el texto original. `payload_sha256` permite comprobarlo al leer Delta.
- `fetched_at_utc` registra cuándo terminó la descarga. `run_init_utc` admite nulos porque la respuesta de este producto no identifica una única corrida. Las horas del pronóstico están en GMT/UTC.
- `extraction_origin` identifica dónde se descargó el JSON. El modo predeterminado hace la petición desde un worker Python serverless mediante Databricks Connect.
- La ventana cubre 24 horas previas y 48 de pronóstico. Las horas previas son datos modelados. Contiene temperatura, humedad, punto de rocío, presión, probabilidad y cantidad de precipitación, código de tiempo, CAPE, velocidad y dirección del viento y ráfagas. Se verifican continuidad horaria, unidades y longitudes, y se cuentan los nulos por variable.
- Cada captura recibe un UUID `ingest_id`, incluso si Open-Meteo aún devuelve el mismo pronóstico. El historial permite comparar qué devolvió el servicio en distintos momentos.

## Operación manual en PowerShell

Desde la carpeta que contiene `databricks.yml`, con el perfil `DEFAULT` autenticado y la CLI en PATH (véase el README principal):

```powershell
.\.venv\Scripts\python.exe -m clima_vm.bronze.open_meteo.forecast
```

El programa guarda el sobre de la respuesta en `.databricks/bronze-captures/<uuid>.json` antes de escribir en Delta. Si falla la escritura, reintentar con el identificador impreso y desde la misma copia del proyecto. `MERGE` conserva la primera fila del identificador y el programa relee su contenido para comprobar unicidad y hash. Para repetir la primera captura:

```powershell
.\.venv\Scripts\python.exe -m clima_vm.bronze.open_meteo.forecast --replay 4a39de12-b97f-4f8a-b322-ced83d45de4e
```

Una invocación sin `--replay` obtiene una nueva captura. Si la red serverless cambia, `--origin local` permite descargar desde la PC y persistir con el mismo contrato. Cada invocación debe ejecutarse en serie. El archivo local sirve para reintentos y se excluye de la sincronización.

## Revisión en Databricks SQL

```sql
SELECT ingest_id, fetched_at_utc, location_id, extraction_origin,
       json_array_length(get_json_object(payload_json, '$.hourly.time')) AS horas,
       sha2(payload_json, 256) = payload_sha256 AS json_integro
FROM clima_vm.bronze.open_meteo_raw
ORDER BY fetched_at_utc DESC;
```

Para ver la respuesta completa, seleccionar `payload_json` en Catalog Explorer. La revisión se limita al pronóstico operativo. Los productos históricos y las corridas individuales se evaluarán por separado.
