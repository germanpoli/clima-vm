# clima_vm

Proyecto Databricks para datos climaticos con arquitectura bronze → silver → gold.

| Capa | Destino | Responsabilidad prevista |
| --- | --- | --- |
| Bronze | `clima_vm.bronze` | Datos originales y metadatos de ingesta |
| Silver | `clima_vm.silver` | Limpieza, normalizacion y deduplicacion |
| Gold | `clima_vm.gold` | Agregados y productos de consumo |

La [ingesta manual Bronze de Open-Meteo](src/clima_vm/bronze/README.md)
conserva pronósticos reales para Villa Mercedes en Delta.
La [transformación Silver](src/clima_vm/silver/README.md) conserva una fila por hora
y captura, con unidades explícitas, hora UTC y hora civil de Villa Mercedes.
El bundle define un job manual de verificacion de acceso, con tres tareas
en orden bronze → silver → gold. No crea esquemas ni tablas y no tiene schedule.
La pipeline de ejemplo se retiro; no se configuran pipelines vacias.

## Desarrollo en Windows

Abrir esta carpeta (la que contiene `databricks.yml`) en VS Code.
El interprete configurado es `${workspaceFolder}/.venv/Scripts/python.exe`.
Python requerido: 3.12. Instalar las dependencias con `uv sync --dev`.

```powershell
.\.venv\Scripts\python.exe scripts/check_remote_spark.py --profile DEFAULT --catalog clima_vm
databricks bundle validate --target dev --profile DEFAULT --strict
databricks bundle validate --target prod --profile DEFAULT --strict
```

La CLI de Databricks debe estar en PATH. En esta maquina tambien esta disponible en
`C:\Users\German\.vscode\extensions\databricks.databricks-3.3.0-win32-x64\bin\databricks.exe`.
Si `uv` no se reconoce, abrir una terminal nueva o usar
`C:\Users\German\.local\bin\uv.exe`.

## Bundle y entornos

`databricks.yml` define el catalogo y los esquemas como variables.
`resources/clima_vm_validation.job.yml` define el job serverless y su entorno 5,
compatible con el entorno Python del proyecto. Se conserva la version 5 ya
configurada y comprobada en este workspace.
`src/clima_vm/check_layer.py` contiene la comprobacion de acceso del job.

Los destinos `dev` y `prod` tienen identidad y rutas de despliegue distintas,
pero apuntan al mismo catalogo y los mismos tres esquemas: no hay aislamiento
de datos entre entornos. La ingesta manual usa la tabla canónica de Bronze.
Las variables del bundle se pueden sobreescribir por destino si se decide usar
catalogos separados.

La validacion del bundle comprueba su configuracion; no ejecuta el job.
El job de comprobación del bundle sigue pendiente de despliegue.
Ver [continue.md](continue.md) y [SEGUIMIENTO.md](SEGUIMIENTO.md).

Documentacion oficial: [bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/)
y [entornos serverless](https://docs.databricks.com/aws/en/compute/serverless/dependencies/).
