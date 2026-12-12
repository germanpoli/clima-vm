# Revision de Databricks

> Informe historico de la revision inicial, anterior a la limpieza de la plantilla.
> El estado vigente esta en `continue.md` y `SEGUIMIENTO.md`.

Fecha: 11 de diciembre de 2026. Perfil autorizado: `DEFAULT`.

## Resultado

La instalacion del entorno Python del proyecto funciona y se pudo ejecutar
PySpark remoto mediante Databricks Connect con compute serverless.
La autenticacion corresponde a `yosoyelpoli@gmail.com` en
`https://dbc-6eb5bcc7-a40e.cloud.databricks.com`.

| Comprobacion | Resultado |
| --- | --- |
| Databricks CLI incluida en la extension de VS Code | 1.28.0, operativa |
| Python del entorno `.venv` | 3.12.16 |
| Databricks Connect | 18.2.9 |
| Databricks SDK | 0.175.0 |
| `uv pip check --python .venv/Scripts/python.exe` | 59 paquetes compatibles |
| `uv lock --check --offline` | Correcto |
| Versiones instaladas respecto de `uv.lock` | Sin diferencias |
| Restricciones de dependencias del proyecto | Sin incumplimientos entre los paquetes instalados |
| Paquete independiente `pyspark` | Ausente; se usa el incluido por Databricks Connect |
| Bundle `dev`, validacion estricta | Validation OK, codigo 0 |
| Bundle `prod`, validacion estricta | Validation OK, codigo 0 |
| PySpark remoto: suma de `spark.range(10)` | 45, codigo de salida 0 |
| Tests existentes mediante `python -m pytest -q` | 1 passed |

## Catalogo y esquemas

Se ejecuto `USE CATALOG clima_vm`, `SHOW SCHEMAS`, `USE SCHEMA` y
`SHOW TABLES` para cada esquema visible, sin errores.

| Esquema | Acceso USE y listado | Tablas visibles |
| --- | --- | --- |
| bronze | OK | 0 |
| silver | OK | 0 |
| gold | OK | 0 |
| default | OK | 0 |
| information_schema | OK | 29 vistas de metadatos |

Esto comprueba acceso y enumeracion de metadatos para este usuario.
No se probaron escrituras ni permisos SELECT sobre futuras tablas de negocio.
Los listados de Unity Catalog dependen de los permisos del usuario.
El test existente si ejecuto una lectura de `samples.nyctaxi.trips`.

## Que es el bundle

Un bundle es la definicion versionable del proyecto Databricks: codigo,
notebooks y archivos YAML que describen los recursos y sus configuraciones.
El CLI permite validar esa definicion, desplegarla y ejecutar sus recursos.
Actualmente se denomina Declarative Automation Bundle; anteriormente,
Databricks Asset Bundle.

En este proyecto, `databricks.yml` incluye `resources/*.yml`, define los
destinos `dev` y `prod`, y configura el catalogo `clima_vm`.
Los recursos son el job `sample_job` y la pipeline `clima_vm_etl`.
El job ejecuta un notebook y despues actualiza la pipeline.

Se validaron ambos destinos; no se desplegaron ni ejecutaron el job o la pipeline.
Una validacion correcta no demuestra que la logica completa del ETL funcione.

## Observaciones del proyecto

- El codigo sigue siendo la plantilla de taxis de NYC, no un ETL de clima.
- `dev` apunta al esquema `yosoyelpoli` y `prod` al esquema `prod`.
  Ninguno aparece en el listado actual del catalogo. Conviene definir el destino
  de las tablas antes del primer despliegue; no se modifico esa configuracion.
- `.vscode/settings.json` usa `.venv/bin/python`, una ruta de Linux/macOS.
  En Windows el interprete es `.venv/Scripts/python.exe`.
- La terminal de esta sesion no encuentra `databricks` ni `uv` por nombre.
  `uv` ya figura en el PATH persistente del usuario, pero no en el proceso actual.
  La CLI de Databricks se encontro en el directorio de la extension de VS Code;
  no esta en el PATH persistente del usuario. Se usaron rutas absolutas para
  la comprobacion y PATH temporal para los procesos Python.
- `ruff check src tests` reporto 18 observaciones: imports, un f-string innecesario
  y nombres globales (`spark`, `dbutils`) que Databricks proporciona en notebooks
  y pipelines. Esas observaciones no impidieron la prueba remota.
- No se encontro un repositorio Git inicializado en el directorio del proyecto.

## Repetir la comprobacion remota

Desde la carpeta que contiene `databricks.yml`, con la CLI disponible en PATH:

```powershell
.\.venv\Scripts\python.exe scripts/check_remote_spark.py --profile DEFAULT --catalog clima_vm
databricks bundle validate --target dev --profile DEFAULT --strict
databricks bundle validate --target prod --profile DEFAULT --strict
$env:DATABRICKS_CONFIG_PROFILE = 'DEFAULT'
$env:DATABRICKS_SERVERLESS_COMPUTE_ID = 'auto'
.\.venv\Scripts\python.exe -m pytest -q
```

El script no escribe datos ni crea recursos y cierra su sesion Spark al terminar.
El script agregado paso Ruff.

Referencias oficiales:

- https://docs.databricks.com/aws/en/dev-tools/bundles/
- https://docs.databricks.com/aws/en/dev-tools/databricks-connect/python/tutorial-serverless
- https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/
