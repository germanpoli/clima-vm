# Pruebas locales

Desde la raíz del repositorio, con el entorno de desarrollo instalado:

```powershell
.\.venv\Scripts\python.exe -m pytest -q
.\.venv\Scripts\ruff.exe check src scripts tests
```

Las pruebas usan datos sintéticos y dobles locales. Verifican el bloqueo de escrituras sin
entorno válido, la configuración de las tareas, la separación de nombres, la versión numérica
del modelo, la clase positiva, el orden de escrituras y la ausencia de escrituras en vista previa.
No abren sesiones remotas. El contrato de [Gold](../src/clima_vm/gold/README.md) también se verificó en Databricks.

## Comprobar un reintento real en desarrollo

1. Usar el job de Open-Meteo del bundle de desarrollo, con el horario pausado. Anotar el
   `run_id`, el `ingest_id`, la versión de Silver y la versión numérica de
   `clima_vm.gold.dev_tormenta_prob_3h@baseline`. Si la descarga desde el job recibe HTTP 429,
   se puede cargar [Bronze desde la PC](../src/clima_vm/bronze/README.md) con
   `--env dev --origin local` y seleccionar solo Silver y Gold en Lakeflow.
2. Guardar la versión Delta de cada tabla después de la primera publicación. Comprobar que
   el primer MERGE del histórico preceda al del vigente y que el lote tenga pronósticos.
3. En la misma ejecución de Lakeflow, usar **Repair run** solo para
   `gold_pronostico_vigente`. Mantener fijos Silver y el alias del modelo. Lanzar un job nuevo
   cambia la identidad de la emisión. Comprobar que el MERGE del histórico recibió filas y
   devolvió cero inserciones, actualizaciones y eliminaciones.
4. Comparar ambas versiones en los dos sentidos. `EXCEPT ALL` conserva multiplicidades y
   detecta tanto duplicados como cambios de valor en cualquier columna. La tabla vigente
   puede registrar actualizaciones físicas aunque todos sus valores sean iguales.

Consultas de lectura en desarrollo para la corrida `502361741931416`. La versión 1 fue la
publicación inicial de ambas tablas. Para otra prueba, ajustar el identificador y las
versiones según el historial de cada tabla mientras estén disponibles en Delta.

```sql
SHOW TBLPROPERTIES clima_vm.gold.dev_predicciones_emitidas ('delta.appendOnly');
DESCRIBE HISTORY clima_vm.gold.dev_predicciones_emitidas;
DESCRIBE HISTORY clima_vm.gold.dev_pronostico_vigente_horario;

SELECT count(*) AS filas,
       count(DISTINCT struct(run_id, location_id, hora_valida_utc, modelo_version)) AS claves,
       count(DISTINCT emitida_at_utc) AS instantes,
       count_if(prob_tormenta_3h_ml IS NULL OR prob_tormenta_3h_ml NOT BETWEEN 0 AND 1) AS invalidas
FROM clima_vm.gold.dev_predicciones_emitidas
WHERE run_id = '502361741931416';

-- Repetir para dev_pronostico_vigente_horario con sus propias versiones.
WITH antes AS (SELECT * FROM clima_vm.gold.dev_predicciones_emitidas VERSION AS OF 1),
     despues AS (SELECT * FROM clima_vm.gold.dev_predicciones_emitidas VERSION AS OF 2)
SELECT 'faltantes' AS diferencia, count(*) AS filas
FROM (SELECT * FROM antes EXCEPT ALL SELECT * FROM despues)
UNION ALL
SELECT 'agregadas', count(*)
FROM (SELECT * FROM despues EXCEPT ALL SELECT * FROM antes);
```
