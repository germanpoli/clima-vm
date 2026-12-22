# Documentación técnica — CLIMA VM

Índice de la documentación técnica del proyecto:

- [Operaciones, métricas y comandos de backfill](operations_and_metrics.md) — Métricas verificadas en producción, catálogo completo de jobs Lakeflow (incluyendo `dev`), fuentes experimentales y comandos PowerShell de reconstrucción histórica.
- [Revisión inicial del entorno Databricks](revision_databricks.md) — Informe histórico de verificación de Databricks Connect, Serverless Compute, Unity Catalog y DABs.
- [Capa Bronze](../src/clima_vm/bronze/README.md) — Ingesta cruda e integridad SHA-256 (Open-Meteo, SMN, REM San Luis, IEM METAR/SPECI, GOES-19, WRF-SMN).
- [Capa Silver](../src/clima_vm/silver/README.md) — Normalización horaria, incrementalidad, boletín nacional y cuarentena.
- [Capa Gold](../src/clima_vm/gold/README.md) — Pronóstico vigente, emisiones congeladas (`appendOnly`), evaluación en vivo y productos derivados.
- [Pruebas locales](../tests/README.md) — Suite unitaria sin sesión remota y verificación de reintentos.
