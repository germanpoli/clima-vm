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
- Se autoriza al agente principal (Opus, Neon, Carbon, Astra) a usar subagentes de nivel básico para tareas de lectura, investigación o trabajos mecánicos que considere convenientes. Hydrogen, Luna y Haiku serán las principales opciones; solo se usará un subagente más capaz si el agente principal lo considera realmente necesario. Ningún subagente puede tocar `prod` ni desplegar recursos.
- El agente principal tiene libertad para organizar las tareas como considere mejor, pero tiene la obligación de analizar y entregar el mejor resultado posible, optimizando velocidad y consumo económico de tokens.
- El agente principal puede efectuar directamente cualquier tarea en la que considere que su criterio puede marcar la diferencia, así como tareas de alta sensibilidad o riesgo elevado.
- El agente debe consultar siempre las decisiones que puedan ser vitales, así como todo aquello que no llegue a entender o donde necesite guía del usuario para desempeñar un mejor papel.
- El output que dé el agente evitará demasiados tecnicismos o explicaciones tediosas; cuando haga falta un término técnico, lo explicará en una frase simple. Se recuerda que la idea del proyecto es aprender y ayudar a las demás personas.
