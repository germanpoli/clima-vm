# Gold

Destino: `clima_vm.gold`. Publicar agregados y productos listos para consumo (web local, dashboards AI/BI o futuros modelos de ML).

## `clima_vm.gold.pronostico_vigente_horario`

Tabla Delta generada por `clima_vm.gold.forecast_current` a partir de `clima_vm.silver.pronostico_horario` para `villa_mercedes_centro`:

- Conserva una única fila por `(location_id, hora_valida_utc)` usando la captura más reciente (`fetched_at_utc DESC`).
- Calcula variaciones horarias (`delta_temp_1h`, `delta_presion_1h`) con funciones ventana (`LAG`).
- Clasifica cada hora con un semáforo explicable `nivel_riesgo_tormenta` (`bajo`, `moderado`, `alto`) basado en código WMO, CAPE, probabilidad de precipitación, ráfagas y milímetros previstos.

### Ejecución manual en PowerShell

Con el perfil `DEFAULT` autenticado y la CLI de Databricks en `PATH`:

```powershell
# Vista previa del 12/12 sin escribir en Delta
.\.venv\Scripts\python.exe -m clima_vm.gold.forecast_current --dry-run

# Carga / actualización idempotente vía MERGE
.\.venv\Scripts\python.exe -m clima_vm.gold.forecast_current --profile DEFAULT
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
