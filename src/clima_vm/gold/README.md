# Gold

Los comandos de desarrollo usan `--env dev` y tablas `dev_*`. Las consultas con nombres sin prefijo ilustran producción. Para consultar datos de desarrollo agregá `dev_` al nombre de cada tabla.

Destino: `clima_vm.gold`. Publicar agregados y productos listos para consumo (web local, dashboards AI/BI o futuros modelos de ML).

## `clima_vm.gold.pronostico_vigente_horario`

Tabla Delta generada por `clima_vm.gold.forecast_current` a partir de `clima_vm.silver.pronostico_horario` para `villa_mercedes_centro`:

- Conserva una única fila por `(location_id, hora_valida_utc)` usando la captura más reciente (`fetched_at_utc DESC`).
- Calcula variaciones horarias (`delta_temp_1h`, `delta_presion_1h`) con funciones ventana (`LAG`).
- Clasifica cada hora con un semáforo explicable `nivel_riesgo_tormenta` (`bajo`, `moderado`, `alto`) basado en código WMO, CAPE, probabilidad de precipitación, ráfagas y milímetros previstos.

### Emisiones congeladas

`forecast_current` fija una versión Delta de Silver y resuelve el alias de MLflow una sola vez.
Carga `models:/<modelo>/<versión>` y conserva esa URI en `modelo_tormenta_version`.
La publicación usa el mismo lote puntuado para las dos escrituras.

1. En la primera ejecución con datos válidos crea la única nueva tabla Delta
   `clima_vm.gold.predicciones_emitidas` o su equivalente `dev_predicciones_emitidas`,
   con `delta.appendOnly=true`. Solo incluye la última captura por ubicación, tramo
   `pronostico`, probabilidad presente y hora UTC en curso o futura. No se reconstruye el pasado.
2. Un [MERGE de solo inserción](https://docs.databricks.com/aws/en/delta/merge)
   usa la clave `(run_id, location_id, hora_valida_utc, modelo_version)`.
   [Lakeflow](https://docs.databricks.com/aws/en/jobs/dynamic-value-references) pasa
   `{{job.run_id}}`. Para ejecuciones locales sin `--run-id` se utiliza `ingest_id`
   como identidad de la corrida. Repetir una clave conserva el primer valor.
3. Una vez completado el histórico, el MERGE de la tabla vigente sigue usando ubicación y hora.
   Ante un error al congelar se interrumpe la publicación. Las escrituras son independientes.
   Si falla la segunda, reintentar la misma corrida con la misma captura y versión.

La tabla conserva las columnas del pronóstico, la versión numérica `modelo_version`,
la corrida y el instante UTC de emisión de Gold (`emitida_at_utc`). Una hora iniciada
puede ofrecer menos de tres horas de anticipación. Para evaluar el tiempo real disponible
usar ese instante, evitando atribuir anticipación anterior. Este registro no acredita
que la web haya leído el lote. La evaluación en vivo existente no se modificó para
consumir el histórico en esta entrega.

La tarea sigue serializada por job. Evitar otro escritor simultáneo sobre el mismo destino.
En desarrollo, después de una ejecución autorizada, estas consultas permiten examinar
la protección de Delta y detectar claves duplicadas. La última debe devolver cero filas.

```sql
SHOW TBLPROPERTIES clima_vm.gold.dev_predicciones_emitidas ('delta.appendOnly');

SELECT run_id, location_id, hora_valida_utc, modelo_version, COUNT(*) AS filas
FROM clima_vm.gold.dev_predicciones_emitidas
GROUP BY run_id, location_id, hora_valida_utc, modelo_version
HAVING COUNT(*) > 1;
```

### Ejecución manual en PowerShell

Con el perfil `DEFAULT` autenticado y la CLI de Databricks en `PATH`:

```powershell
# Vista previa de desarrollo sin escribir en Delta
.\.venv\Scripts\python.exe -m clima_vm.gold.forecast_current --env dev --dry-run

# Carga / actualización idempotente vía MERGE
.\.venv\Scripts\python.exe -m clima_vm.gold.forecast_current --env dev --profile DEFAULT
```

### Consulta rápida en Databricks SQL

```sql
SELECT hora_valida_local, temperatura_c, delta_temp_1h, delta_presion_1h,
       cape_j_kg, rafaga_kmh, codigo_tiempo_wmo, nivel_riesgo_tormenta
FROM clima_vm.gold.pronostico_vigente_horario
ORDER BY hora_valida_local;
```

## `clima_vm.gold.dataset_tormentas_horario`

Dataset histórico horario listo para entrenamiento y evaluación probabilística de tormentas en MLflow, construido por `clima_vm.silver.historical_storm_dataset`:

- **Features (`X`):** variables horarias de `clima_vm.silver.open_meteo_historico_horario` + derivadas (`delta_temp_1h`, `delta_presion_1h`, `delta_presion_3h`, `depresion_punto_rocio_c`, `cape_max_3h`, `rafaga_max_3h`, `precip_acum_3h`, `hora_del_dia`, `mes`).
- **Targets (`y`):** etiquetas reales de superficie provenientes de `clima_vm.silver.metar_saor_horario` (estación Villa Reynolds `SAOR` / OMM `87448`):
  - `y_tormenta_hora`: tormenta reportada (`TS` en METAR) en esa hora.
  - `y_tormenta_prox_3h`: tormenta reportada en la ventana `[t, t+3h]`.
  - `y_tormenta_prox_6h`: tormenta reportada en la ventana `[t, t+6h]`.
