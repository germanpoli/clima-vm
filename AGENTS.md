# CLIMA VM — Agent Instructions

## Objetivo
Construir una plataforma meteorológica para Villa Mercedes que permita analizar datos reales y predecir probabilísticamente tormentas.

## Reglas
- Databricks First: priorizar Databricks Free Edition, PySpark, Delta Lake, Unity Catalog, Lakeflow y MLflow.
- Mantener la arquitectura Medallion: `clima_vm.bronze`, `clima_vm.silver` y `clima_vm.gold`.
- Mantener un presupuesto de USD 0. Usar herramientas externas solo cuando aporten valor o resuelvan una limitación.
- Priorizar soluciones simples, reproducibles y verificables. Evitar dependencias innecesarias.
- No inventar datos ni resultados. Validar cambios y documentar errores o limitaciones.
- No exponer credenciales ni modificar recursos de otros proyectos.
- No desplegar recursos ni avanzar de etapa sin autorización del usuario.
- Se autoriza recomendar, cuando sea necesario, añadir tecnologías complementarias gratuitas o con licencia libre (como Apache Airflow o dbt, entre otras), siempre que aporten valor real al potencial del proyecto y al aprendizaje, sin caer en sobreingeniería ni incorporar herramientas redundantes o que choquen entre sí.
- Leer `CONTINUE.md` al iniciar cada sesión y actualizarlo después de cambios relevantes.
