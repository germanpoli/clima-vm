# CLIMA VM — Estado del proyecto

Actualizado el 12 de diciembre de 2026 (Villa Mercedes).

**Silver lista para revisión.** La tabla Delta `clima_vm.silver.pronostico_horario` contiene 72 filas de la primera captura de Open-Meteo (24 horas previas modeladas y 48 de pronóstico). Conserva cada versión del pronóstico, sus unidades y la hora civil de Villa Mercedes. Las 11 variables meteorológicas están completas en esta captura. [Consultar Silver](src/clima_vm/silver/README.md).

Bronze conserva el JSON original de las 21:30 ART del 11 de diciembre. La primera captura se descargó desde serverless y se verificó por SHA-256 y reintento. [Revisar Bronze](src/clima_vm/bronze/README.md).

Ya se retiró la plantilla de taxis, se corrigió Python para Windows y se validó el bundle para `dev` y `prod`. La ingesta actual es manual en Free Edition y usa una única tabla canónica en Bronze. Las restricciones de red se comprobaron para el endpoint de pronóstico.

La web local ya muestra el resumen del día y el detalle horario del temporal. Se inicia con `python scripts/serve_weather.py` desde esta carpeta y toma el último JSON en `.databricks/bronze-captures/`. Gold, las capturas históricas y las estaciones observadas siguen pendientes. [Seguimiento](SEGUIMIENTO.md).

El repositorio Git tiene su raíz junto a `databricks.yml`. En el workspace, la carpeta personal `clima_vm/checkpoints/<commit>` conserva el historial Git en `clima_vm.bundle` y la captura JSON por separado. Para restaurar, descargar ambos archivos, ejecutar `git clone clima_vm.bundle clima_vm` y colocar el JSON en `clima_vm/.databricks/bronze-captures/`. La web requiere únicamente Python y esa captura. Para el desarrollo en Databricks instalar el entorno con `uv sync --dev --locked` y configurar el perfil local.
