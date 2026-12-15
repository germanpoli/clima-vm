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
.\.venv\Scripts\python.exe scripts/check_remote_spark.py --env dev --profile DEFAULT --catalog clima_vm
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

Todos los módulos de ingesta, transformación, entrenamiento y consulta requieren
`--env dev` o `--env prod`. Los jobs lo toman de `${bundle.target}` mediante
[src/run_job.py](src/run_job.py). El [resolvedor](src/clima_vm/environment.py)
mantiene los tres esquemas. El prefijo se aplica al nombre de tabla o modelo.
También se separan los experimentos de MLflow. No hay sustitución de un entorno
por otro cuando falta una tabla o un modelo.

| Destino | Ejemplo de tabla | Modelo operativo | Horarios del bundle |
|---|---|---|---|
| dev | `clima_vm.gold.dev_predicciones_emitidas` | `clima_vm.gold.dev_tormenta_prob_3h@baseline` | Pausados |
| prod | `clima_vm.gold.predicciones_emitidas` | `clima_vm.gold.tormenta_prob_3h@prod` | Activos |

Para preparar un desarrollo limpio, una vez autorizado, cargar los históricos de Open-Meteo e IEM
con `--env dev`, construir `clima_vm.silver.historical_storm_dataset --env dev`
y entrenar el modelo base en el job de desarrollo. El entrenamiento base establece
`@baseline` únicamente en el modelo dev. Entrenar v2 puede cambiar `@challenger`
sin alterar la firma utilizada por el pronóstico. En producción el entrenamiento
sigue actualizando solo `@challenger`. La falta del modelo propio detiene la publicación.

Para abrir la web local sobre los datos actuales de producción en modo de lectura,
usar `.\.venv\Scripts\python.exe scripts/serve_weather.py --env prod`.
Para pruebas locales apuntar a `--env dev`. Ver el [contrato de emisiones](src/clima_vm/gold/README.md)
y las [pruebas sin sesión remota](tests/README.md).

El aislamiento es de resolución de nombres en la aplicación. No cambia permisos de Unity Catalog.
Las versiones previamente desplegadas conservan su comportamiento hasta actualizar el bundle.
La validación comprueba configuración, sin desplegar ni ejecutar jobs.
Ver [continue.md](continue.md) y [SEGUIMIENTO.md](SEGUIMIENTO.md).

Documentacion oficial: [bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/)
y [entornos serverless](https://docs.databricks.com/aws/en/compute/serverless/dependencies/).
