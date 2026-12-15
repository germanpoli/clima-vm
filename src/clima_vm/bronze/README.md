# Bronze de Villa Mercedes

Los comandos de desarrollo usan `--env dev` y tablas `dev_*`. Las consultas con nombres sin prefijo ilustran producción. Para consultar datos de desarrollo agregá `dev_` al nombre de cada tabla.

## Avisos y observaciones del SMN

El módulo `clima_vm.bronze.smn.reports` consulta dos productos oficiales independientes y conserva bytes originales en Delta. Una fila representa una versión del archivo nacional. La clave combina la URL y la huella SHA-256. Si el organismo publica contenido idéntico, el reintento conserva la primera fecha de descarga de esa versión.

| Producto | Tabla | Contenido y alcance |
| --- | --- | --- |
| [ACP GeoRSS](https://ssl.smn.gob.ar/feeds/avisocorto_GeoRSS.xml) | `clima_vm.bronze.smn_acp_raw` | XML completo con títulos, descripciones, fechas y polígonos publicados. Es una ventana rotativa de avisos oficiales. Un aviso menciona fenómenos previstos para un área. |
| [Estado del tiempo presente](https://ssl.smn.gob.ar/dpd/zipopendata.php?dato=tiepre) | `clima_vm.bronze.smn_observaciones_raw` | ZIP original con TXT nacional. Se comprueba el CRC del miembro y se identifica por coincidencia completa del nombre una única fila de Villa Reynolds. La referencia WIGOS 0-20000-0-87448 procede del [catálogo oficial](https://w2b.smn.gov.ar/oapi/collections/stations/items/0-20000-0-87448?f=json). El nombre y la hora observados se preservan como texto. |

Desde la raíz del proyecto, con el perfil DEFAULT disponible:

```powershell
.\.venv\Scripts\python.exe -m clima_vm.bronze.smn.reports --env dev acp
.\.venv\Scripts\python.exe -m clima_vm.bronze.smn.reports --env dev observaciones
```

La descarga es local. El archivo original para repetir la carga queda en `.databricks/smn-reportes/<producto>/<artifact_id>/` y el programa verifica el binario leído desde Delta. Para reintentar sin volver a consultar el servicio, añadir `--replay <artifact_id>`. La ejecución es manual y en serie. La presencia de un aviso por granizo y una estación que informó tormenta son dos evidencias distintas; la confirmación de granizo en superficie requiere una observación explícita con hora y lugar.

```sql
SELECT fetched_at_utc, byte_length, sha2(payload,256) = payload_sha256 AS integro,
       get_json_object(metadata_json,'$.items') AS avisos
FROM clima_vm.bronze.smn_acp_raw ORDER BY fetched_at_utc DESC;

SELECT fetched_at_utc, get_json_object(metadata_json,'$.station_name_reported') AS estacion,
       get_json_object(metadata_json,'$.date_label') AS fecha_fuente,
       get_json_object(metadata_json,'$.time_label') AS hora_fuente,
       get_json_object(metadata_json,'$.present_weather_label') AS tiempo_reportado
FROM clima_vm.bronze.smn_observaciones_raw ORDER BY fetched_at_utc DESC;
```

## Radar de Villa Reynolds

`clima_vm.bronze.smn_radar_raw` conserva en Delta los bytes originales del PNG que publica SINARAME para el radar RMA16. El visor muestra una escala de reflectividad en dBZ. El archivo es una imagen de visualización procesada. La variable volumétrica, el barrido, la elevación y la proyección exacta no están especificados en ese PNG. No usar el color de un píxel como medición de granizo en superficie.

Para descubrir un fotograma, abrir el [visor oficial](https://radares.hidricosargentina.gob.ar/), elegir **Radar individual → Villa Reynolds (RMA16)** y esperar a que aparezca la fecha del frame. En las herramientas del navegador, filtrar las peticiones de red por `/cache/RMA16/` y copiar la URL del PNG que corresponde al fotograma. También se puede leer la URL pública cargada con `document.querySelector('img.leaflet-image-layer[src*="/cache/RMA16/"]')?.src`. Usar una URL observada en el visor, porque los archivos en caché pueden expirar. Solo se realiza un GET por captura manual.

```powershell
.\.venv\Scripts\python.exe -m clima_vm.bronze.smn.radar --env dev --url https://radares.hidricosargentina.gob.ar/cache/RMA16/20261212175000.png
.\.venv\Scripts\python.exe -m clima_vm.bronze.smn.radar --env dev --replay ed2c71c8b6dc29cb16b6af6f239b0a5b272ee597846f5e796f0013dbdfc0dede
```

El GET se hace desde la PC y Databricks Connect persiste el binario con el perfil DEFAULT. El PNG y los metadatos para reintentos quedan bajo `.databricks/smn-radar/<artifact_id>/`, fuera de Git. La clave combina URL y hash del contenido para conservar posibles revisiones de un mismo fotograma. La carga manual en serie comprueba la estructura y el CRC del PNG y verifica en Delta el SHA-256, el tamaño, la URL y la unicidad tras el MERGE.

El campo `frame_time_label` guarda la fecha que exhibe el visor, sin asignarle una zona que no especifica. `fetched_at_utc` es el instante de descarga y `last_modified_http` es el encabezado del servidor. El archivo no contiene la cartografía de fondo del visor. La atribución corresponde a SINARAME, Subsecretaría de Recursos Hídricos. La [página oficial de condiciones de interpretación](https://www.argentina.gob.ar/obras-publicas/recursos-hidricos/sistema-nacional-de-radares-meteorologicos-sinarame/imagenes) remite al SMN para alertas. No se verificó una licencia específica de redistribución de estos PNG ni un endpoint público de volúmenes HDF5 de RMA16.

```sql
SELECT radar_id, frame_time_label, fetched_at_utc, width_px, height_px,
       length(payload) AS bytes, sha2(payload,256) = payload_sha256 AS integro
FROM clima_vm.bronze.smn_radar_raw ORDER BY fetched_at_utc DESC;
```

## Open-Meteo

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
.\.venv\Scripts\python.exe -m clima_vm.bronze.open_meteo.forecast --env dev
```

El programa guarda el sobre de la respuesta en `.databricks/bronze-captures/<uuid>.json` antes de escribir en Delta. Si falla la escritura, reintentar con el identificador impreso y desde la misma copia del proyecto. `MERGE` conserva la primera fila del identificador y el programa relee su contenido para comprobar unicidad y hash. Para repetir la primera captura:

```powershell
.\.venv\Scripts\python.exe -m clima_vm.bronze.open_meteo.forecast --env dev --replay 4a39de12-b97f-4f8a-b322-ced83d45de4e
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
