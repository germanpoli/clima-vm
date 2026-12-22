# Revisión inicial de Databricks

> Informe histórico de la revisión inicial del entorno, anterior a la implementación completa de las capas Medallion.
> Para el estado actual de arquitectura, jobs y métricas verificadas, consultar el [README principal](../README.md).

Fecha: 11 de diciembre de 2026. Perfil autorizado: `DEFAULT`.

## Resultado

La instalación del entorno Python del proyecto funciona y se pudo ejecutar
PySpark remoto mediante Databricks Connect con compute serverless.
La autenticación corresponde a `<workspace-user>` en
`https://<databricks-workspace-host>`.

| Comprobación | Resultado |
| --- | --- |
| Databricks CLI incluida en la extensión de VS Code | 1.28.0, operativa |
| Python del entorno `.venv` | 3.12.16 |
| Databricks Connect | 18.2.9 |
| Databricks SDK | 0.175.0 |
| `uv pip check --python .venv/Scripts/python.exe` | 59 paquetes compatibles |
| `uv lock --check --offline` | Correcto |
| Versiones instaladas respecto de `uv.lock` | Sin diferencias |
| Restricciones de dependencias del proyecto | Sin incumplimientos entre los paquetes instalados |
| Paquete independiente `pyspark` | Ausente; se usa el incluido por Databricks Connect |
| Bundle `dev`, validación estricta | Validation OK, código 0 |
| Bundle `prod`, validación estricta | Validation OK, código 0 |
| PySpark remoto: suma de `spark.range(10)` | 45, código de salida 0 |
| Tests existentes mediante `python -m pytest -q` | 1 passed |

## Catálogo y esquemas

Se ejecutó `USE CATALOG clima_vm`, `SHOW SCHEMAS`, `USE SCHEMA` y
`SHOW TABLES` para cada esquema visible, sin errores.

| Esquema | Acceso USE y listado | Tablas visibles |
| --- | --- | --- |
| bronze | OK | 0 |
| silver | OK | 0 |
| gold | OK | 0 |
| default | OK | 0 |
| information_schema | OK | 29 vistas de metadatos |

Esto comprueba acceso y enumeración de metadatos para este usuario.
No se probaron escrituras ni permisos SELECT sobre futuras tablas de negocio.
Los listados de Unity Catalog dependen de los permisos del usuario.
El test existente sí ejecutó una lectura de `samples.nyctaxi.trips`.

## Qué es el bundle

Un bundle es la definición versionable del proyecto Databricks: código,
notebooks y archivos YAML que describen los recursos y sus configuraciones.
El CLI permite validar esa definición, desplegarla y ejecutar sus recursos.
Actualmente se denomina Declarative Automation Bundle; anteriormente,
Databricks Asset Bundle.

En este proyecto, `databricks.yml` incluye `resources/*.yml`, define los
destinos `dev` y `prod`, y configura el catálogo `clima_vm`.

## Observaciones iniciales del proyecto

- En esta revisión inicial, el código correspondía todavía a la plantilla base previa al ETL meteorológico.
- `.vscode/settings.json` usaba `.venv/bin/python` (Linux/macOS); en Windows el intérprete es `.venv/Scripts/python.exe`.
- La CLI de Databricks se encontraba en el directorio de la extensión de VS Code y no en el `PATH` persistente del usuario.

## Repetir la comprobación remota

Desde la carpeta que contiene `databricks.yml`, con la CLI disponible en `PATH`:

```powershell
.\.venv\Scripts\python.exe scripts/check_remote_spark.py --profile DEFAULT --catalog clima_vm
databricks bundle validate --target dev --profile DEFAULT --strict
databricks bundle validate --target prod --profile DEFAULT --strict
$env:DATABRICKS_CONFIG_PROFILE = 'DEFAULT'
$env:DATABRICKS_SERVERLESS_COMPUTE_ID = 'auto'
.\.venv\Scripts\python.exe -m pytest -q
```

El script no escribe datos ni crea recursos y cierra su sesión Spark al terminar.

Referencias oficiales:

- https://docs.databricks.com/aws/en/dev-tools/bundles/
- https://docs.databricks.com/aws/en/dev-tools/databricks-connect/python/tutorial-serverless
- https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/
