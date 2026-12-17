# Auditoría Astra · CLIMA VM

**Guía de implementación, verificación y aprendizaje para Germán y Neon**  
Villa Mercedes, San Luis · 14 de diciembre de 2026 · Edición 1  
Base revisada en Git `3d9b83c`, documentación local y capturas disponibles durante la auditoría. Presupuesto mensual y de puesta en marcha **USD 0**.

> **Alcance.** Este documento es una propuesta. No despliega recursos, no certifica el estado remoto de Databricks y no autoriza el paso de etapa. Las métricas históricas provienen del seguimiento del proyecto. Los ejemplos de código son diseños para revisar en desarrollo. No se ejecutaron contra Delta, MLflow ni servicios externos durante la redacción.

## Cómo leer esta guía

La pregunta que ordena el trabajo es **«Si salí a las 14 con sol, ¿qué podía saber entonces sobre la lluvia o la piedra hasta las 17 en mi zona?»**. Para contestarla necesitamos saber qué se publicó, cuándo estuvo disponible, dónde se observó el fenómeno y qué faltó medir.

El primer hito técnico de fondo es el registro de emisiones y la reconstrucción del 12 de diciembre. Antes, aseguren el entorno y corrijan las señales engañosas de la web. Si van a incorporar una sola fuente, empezaría con la REM urbana. Si van a probar una sola mejora de ROCA, usaría las condiciones previstas durante las tres horas siguientes **dentro de la misma emisión**. Las tres decisiones se complementan.

| Para trabajar en… | Ir a |
|---|---|
| Prioridades y evidencias | [01 · Plan](#p01) · [02 · Hallazgos](#p02) · [03 · Caso real](#p03) |
| Diseño en Databricks | [04 · Tiempo](#p04) · [05 · Tablas](#p05) · [06 · Incrementalidad](#p06) · [07 · Entornos](#p07) |
| Verdad observada | [08 · Objetivos](#p08) · [09 · Geografía](#p09) · [10 · SMN](#p10) · [11 · METAR](#p11) · [12 · REM](#p12) |
| Nuevos pronósticos | [13 · Corridas](#p13) · [14 · Ensambles](#p14) · [15 · WRF](#p15) |
| Ingeniería de variables | [16 · Señales locales](#p16) · [17 · Perfil vertical](#p17) |
| Piedra y muy corto plazo | [18 · Granizo](#p18) · [19 · Radar](#p19) · [20 · GOES](#p20) |
| Modelos y evidencia | [21 · Familias ROCA](#p21) · [22 · Evaluación](#p22) · [23 · MLflow](#p23) |
| Aplicación | [24 · Web y ACP](#p24) · [25 · Publicación](#p25) · [26 · Laboratorio](#p26) |
| Operación y práctica | [27 · Pruebas](#p27) · [28 · Incidentes y costos](#p28) · [29 · Entregas](#p29) · [30 · Referencias](#p30) |

**Convenciones de evidencia**

- **Observado** significa que hay código, un archivo o una captura local que permite comprobar el hallazgo.
- **Documentado** significa que se informó en [el estado del proyecto](continue.md) o en [el seguimiento](SEGUIMIENTO.md). Conviene repetir la medición en Delta antes de basar una decisión en ella.
- **Derivado** indica un cálculo hecho con el material disponible. Se explicitan los supuestos.
- **Propuesto** identifica tablas, nombres, intervalos, modelos o decisiones todavía pendientes. Las frecuencias y umbrales experimentales se validan con datos locales.
- **Pendiente de acceso** significa que existe una referencia pública, pero faltan una prueba desde el entorno, continuidad, licencia o cobertura concreta. Una página visible en un navegador no garantiza acceso automatizado desde Free Edition.

<a id="p01"></a>

## 01 · Orden de implementación

Prioridad P0 protege la validez de lo que ya se muestra. P1 busca utilidad cotidiana. P2 incorpora modelos y observaciones regionales. P3 requiere series más largas o mayor complejidad operativa. Cada fila tiene una condición de salida comprobable.

**Cómo avanzar de a poco.** Hagan una entrega por vez. Una entrega puede ocupar varias sesiones. Si solo tienen una hora, implementen una de las pruebas o una transformación pequeña, dejen anotado el resultado y paren en un estado reproducible. No hace falta crear las tablas del resto de la guía. Los números de los capítulos agrupan temas. **El orden de ejecución es el de la tabla siguiente y las fichas del [capítulo 29](#p29).**

### Primera semana de trabajo, sin fecha límite

1. **Primera sesión.** Identificar qué escribiría un job de desarrollo y dejar una prueba de destinos seguros. Registrar el estado de partida. Cero escrituras en producción.
2. **Segunda sesión.** Reproducir en una prueba el error del feed ACP. Cambiar solo esa ruta en desarrollo y comprobar los tres estados de la interfaz.
3. **Tercera sesión.** Probar el cruce de medianoche y la franja horaria de lluvia. Separar severidad de probabilidad. Si queda un error de la entrega 02, dedicarle la siguiente sesión.
4. **Siguiente objetivo.** Guardar una sola emisión de prueba en un destino aislado y demostrar que un reintento no la modifica. Esta es la primera pieza de ingeniería temporal.

Si hoy solo pueden decidir una cosa, empiecen por **01**. Los capítulos avanzados se pueden leer ahora y ejecutar meses después. Eviten abrir a la vez el desarrollo de un modelo, una fuente y una pantalla. Cuando un cambio toca los tres componentes, congelen primero el contrato de datos y pruébenlo con un ejemplo.

| N.º | Prioridad | Entrega | Evidencia mínima para cerrarla |
|---:|:---:|---|---|
| 01 | P0 | Aislar desarrollo y agregar pruebas | Una ejecución de desarrollo solo escribe en destinos permitidos |
| 02 | P0 | Corregir vigencia, ACP, horarios y severidad de la web | Fuente caída nunca produce un mensaje de tranquilidad |
| 03 | P0 | Congelar predicciones y publicaciones | Una captura posterior deja intacta la emisión anterior |
| 04 | P0 | Dimensiones horaria, geográfica y de grilla | Segunda localidad no duplica ni borra la primera |
| 05 | P0 | Separar inicio, persistencia y ausencia de cobertura | Pruebas de límites, huecos y ventanas incompletas |
| 06 | P0 | Reparar evaluación y selección de modelos | Una evaluación reproduce la misma pregunta del entrenamiento |
| 07 | P1 | Ingestas incrementales y observabilidad | Reintento, lote tardío y corrida sin novedades documentados |
| 08 | P1 | Explotar ZIP nacional y ampliar METAR | Se conoce cobertura, hora, tipo y ubicación de cada reporte |
| 09 | P1 | REM 42, 60 y 88, luego 12 y 13 | Acumulados, faltantes y coordenadas verificados |
| 10 | P1 | Catálogo de granizo | Reportes corroborados, duplicados y desconocidos separados |
| 11 | P1 | Corridas históricas identificadas | Se reconstruye qué podía conocerse en cada corte |
| 12 | P1 | Variables futuras de la misma emisión | Ninguna variable proviene de una descarga posterior al corte |
| 13 | P1 | ROCA Lluvia y experimento del paraguas | Comparación con alternativas en salidas inicialmente secas |
| 14 | P2 | Errores recientes y revisiones entre corridas | Mejora medida sobre las mismas emisiones y episodios |
| 15 | P2 | Ensambles y pronóstico por intervalo | Probabilidades coherentes para 1, 3 y 6 h |
| 16 | P2 | Viento en altura y nivel de congelación | Unidades, alturas y disponibilidad verificadas |
| 17 | P2 | WRF-SMN regional | Caso de prueba con datos horarios, proyección y latencia válidos |
| 18 | P3 | Radar RMA16 y GOES | Secuencias georreferenciadas con tiempo y calidad comprobables |
| 19 | P3 | Movimiento y llegada | Ventaja medida frente a persistencia y extrapolación simple |
| 20 | P3 | ROCA Granizo por área | Validación independiente de granizo en superficie y cobertura local suficiente |

**Trabajo que conviene empezar a diseñar temprano.** La recolección de granizo, los pronósticos originales y las imágenes que caducan tienen valor histórico difícil de recuperar. Cuando se autorice cada fuente, empezaría por una captura pequeña y reproducible. El entrenamiento puede esperar. Para ahorrar tiempo, mantendría un único documento de decisiones por entrega con hipótesis, riesgo, costo, prueba y resultado.

<a id="p02"></a>

## 02 · Auditoría concreta del repositorio

Conservaría la secuencia Bronze → Silver → Gold, las huellas SHA-256, las comprobaciones de integridad, la conservación de originales, la distinción entre horas previas modeladas y pronósticos, y el registro de modelos en Unity Catalog. Son el punto de partida para resolver lo que sigue.

| Evidencia | Riesgo | Acción concreta |
|---|---|---|
| [Histórico y etiquetas](src/clima_vm/silver/historical_storm_dataset.py#L178) usan `rangeBetween(0, 3*3600)` y su equivalente de 6 h | Se consideran hasta cuatro y siete marcas horarias, incluida la presente | Definir inicio futuro con tiempo exacto, madurez y cobertura |
| [Cruce histórico](src/clima_vm/silver/historical_storm_dataset.py#L166) usa `inner` antes de los retardos | La falta de un METAR elimina también una hora válida de pronóstico | Calcular variables sobre una grilla continua y anexar evidencia después |
| [ROCA v3.1](src/clima_vm/ml/train_roca_v3.py#L96) aplica `shift(3)` y `rolling(7)` | Tres filas pueden abarcar más de tres horas. Siete acumulados horarios representan siete horas | Unir por tiempo exacto. Distinguir muestra instantánea de acumulación |
| [Histórico Open-Meteo](src/clima_vm/silver/historical_storm_dataset.py#L49) deduplica solo por hora | Una segunda ubicación o modelo puede desaparecer | Incluir punto, modelo, corrida, revisión y hora válida según el producto |
| [Gold vigente](src/clima_vm/gold/forecast_current.py#L43) elige la última captura por hora y [actualiza coincidencias](src/clima_vm/gold/forecast_current.py#L247) | Una captura pasada modelada altera la serie que luego se evalúa | Separar emisiones inmutables, contexto modelado y vista vigente |
| [Evaluación en vivo](src/clima_vm/gold/live_evaluation.py#L32) cruza una hora con ACP previos y [actualiza por ubicación y hora](src/clima_vm/gold/live_evaluation.py#L114) | Cambian la etiqueta y la predicción. Dos modelos o anticipaciones pueden pisarse | Evaluar por predicción, versión de evidencia y definición de objetivo |
| [Entrenamiento base](src/clima_vm/ml/train_storm_baseline.py#L215) y [ROCA](src/clima_vm/ml/train_roca_v3.py#L281) eligen ganador según prueba | El conjunto final participa en la selección | Reservar un período posterior, congelar protocolo y evaluar una vez |
| [Validación v2](src/clima_vm/ml/train_storm_v2.py#L321) combina métricas de modelos para el ensamble | La media ponderada de precisión promedio no equivale a medir el ensamble | Combinar probabilidades fuera de muestra y calcular la métrica sobre el resultado |
| [Ingesta IEM](src/clima_vm/bronze/historical/iem_metar_saor.py#L60) pide solo tipo 3 | Se pueden perder reportes especiales entre horas | Comparar tipos 3 y 4 por fecha y minuto |
| [SMN Silver](src/clima_vm/silver/smn_observations.py#L118) filtra Reynolds y busca subcadenas | Se pierden estaciones y se confunden negaciones con lluvia | Conservar boletín completo, diccionario y cuarentena |
| [ACP Silver](src/clima_vm/silver/smn_acp.py#L224) actualiza metadatos ante coincidencia | Si cambia el contenido del aviso, su geometría o texto pueden quedar viejos | Guardar cada revisión y derivar la vigente |
| [Servidor](scripts/serve_weather.py#L207) conserva caché sin vencimiento y convierte un error de ACP en lista vacía | El usuario puede leer un estado desactualizado o falsamente tranquilizador | Tres estados de verificación y vencimiento por fuente |
| [Interfaz](web/app.js#L318) usa umbrales 40 y 45, además de reglas físicas | Una probabilidad hipotética de 42 % con regla baja produce mensajes discordantes | Centralizar una única política de presentación versionada |
| [Dashboard](dashboards/clima_vm_tormentas.lvdash.json#L6) consulta todo el histórico acumulado | Máximos y sumas pueden incluir el pasado | Vistas con ventana, emisión, zona y cobertura explícitas |

### Tres cálculos que justifican revisar antes de reentrenar

1. **260 / 544 = 47,8 %**. Según los recuentos documentados y la ventana inclusiva, esa fracción de filas positivas de tres horas ya contiene tormenta en la hora base. Son filas horarias, no episodios independientes. Tampoco es una estimación del porcentaje de errores del modelo.
2. **11.027 − 10.901 = 126**. Entre el 08/09/2025 a las 10 y el 11/12/2026 a las 20 locales caben 11.027 horas inclusivas. Si cada fila representa una hora única, hay 126 huecos internos. Confirmar con recuento distinto y listar las fechas faltantes.
3. **0,07280 − 0,07265 ≈ 0,00015**. Es la diferencia aproximada entre Brier publicados para el modelo base y v3. Sin incertidumbre por episodios, paridad temporal y prueba independiente, sería prematuro promover un modelo por esta distancia.

El Brier en vivo de 0,0898 documentado inicialmente corresponde a tres horas bajo otra definición de evento. Guardarlo como antecedente histórico, etiquetado con su versión. No usarlo como evidencia de producción consolidada.

<a id="p03"></a>

## 03 · Caso de referencia del 12 de diciembre de 2026

### Evidencia local para reconstruir

Los archivos bajo `.databricks/` son locales y pueden no acompañar un clon de Git. Conservar su procedencia. Para pruebas versionadas usar un recorte mínimo cuya distribución esté permitida o una muestra sintética identificada como tal.

| Elemento | Evidencia revisada | Qué permite afirmar |
|---|---|---|
| Captura `4a39de12-b97f-4f8a-b322-ced83d45de4e` | 11/12 a las 21:30:39 ART | Había una respuesta de Open-Meteo antes del evento |
| Captura `bf9ce46a-f38b-40e5-bfe2-cca75c9fcab6` | 12/12 a las 21:09:57 ART | Había una estimación posterior para las mismas horas |
| ACP 4861 | Emisión 16:41 ART, copia local descargada 18:16:14 ART | En esa copia hay unos 95 minutos entre emisión y descarga. Otras capturas podrían haber llegado antes |
| ZIP del SMN | Villa Reynolds, etiqueta 17:00, 18,1 °C, humedad 95 %, visibilidad 3,5 km, tormenta | Evidencia en la estación. Verificar zona horaria del TXT |
| RMA16 | Etiqueta 17:50, PNG de 512 × 512, 53.342 bytes | Existe un fotograma. Su reloj y georreferenciación requieren comprobación |
| [Crónica local](https://elchorrillero.com/nota/2026/12/12/687331-fuerte-temporal-en-villa-mercedes-el-granizo-cubrio-las-calles-y-hubo-voladuras-de-techos/amp/) | Describe lluvia desde el mediodía y granizo después de las 16:30 | Evidencia documental urbana con incertidumbre temporal y espacial |

### Diferencias verificadas entre ambas capturas de Open-Meteo

| Hora ART del 12/12 | Variable | Captura del 11 | Captura posterior del 12 |
|---|---|---:|---:|
| 10:00 | Temperatura | 17,6 °C | 23,8 °C |
| 09–10 | Precipitación | 13,9 mm | 0 mm |
| 10:00 | CAPE | 470 J/kg | 1010 J/kg |
| 14:00 | Temperatura | 24,7 °C | 21,5 °C |
| 14:00 | CAPE | 1690 J/kg | 950 J/kg |
| 15–16 | Precipitación | 1 mm | 0,3 mm |
| 16:00 | Código WMO | 95 | 51 |
| 17:00 | Humedad | 89 % | 67 % |

Ambas columnas son valores modelados. La revisión de 13,9 a 0 mm no permite determinar cuánto llovió realmente. Para eso hace falta un instrumento con cobertura del mismo intervalo y lugar.

### Receta de reconstrucción

1. Armar una línea de tiempo de capturas con sus hashes y estado de disponibilidad. Convertir a ART únicamente al presentar.
2. Fijar cortes a las 08, 11, 14, 15, 16 y 17. Para cada uno, recuperar exclusivamente versiones disponibles antes de ese instante.
3. Consultar, si existen, los registros de publicación. Si solo se conserva la captura, rotular el cálculo como reconstrucción. Si falta el modelo de aquella fecha, identificar la versión retrospectiva usada.
4. Para cada corte comparar predicción, evidencia posterior, retrasos y decisiones. Conservar la distinción entre lluvia iniciada, tormenta y primera piedra.
5. Repetir incluyendo todas las capturas posteriores en la base. El resultado obtenido para un corte anterior debe ser idéntico.
6. Contrastar con un día seco y otro con inestabilidad sin precipitación comprobada. Elegirlos con una regla previa y documentar la cobertura.

**Resultado esperado.** Poder explicar qué estaba disponible y dónde hay incertidumbre. Los porcentajes retrospectivos documentados de 61,8 % y 55,4 % no acreditan por sí solos que alguien los haya visto antes del temporal.

---

<a id="p04"></a>

## 04 · Tiempo, disponibilidad y emisiones inmutables

### 04.1 Los relojes que hay que conservar

| Campo propuesto | Definición | Ejemplo de error que evita |
|---|---|---|
| `run_init_utc` | Inicialización de la corrida meteorológica, si se conoce | Usar como disponible un modelo que todavía se estaba calculando |
| `issued_at_utc` | Instante de emisión comunicado por el proveedor | Confundir un ACP emitido hace una hora con uno nuevo |
| `observed_at_utc` | Instante de observación o lectura | Asignar el horario de descarga a todas las estaciones |
| `valid_from_utc`, `valid_to_utc` | Intervalo físico que describe el dato | Mostrar el acumulado anterior como lluvia futura |
| `fetched_at_utc` | Llegada efectiva del contenido | Atribuir al sistema una captura que recibió tarde |
| `available_at_utc` | Primera vez que el registro quedó utilizable tras validación | Introducir una corrección en un cálculo anterior |
| `cutoff_utc` | Último instante permitido para datos de entrada | Mezclar fuentes descargadas durante y después del cálculo |
| `scored_at_utc` | Fin del cálculo del modelo | Desconocer la demora de inferencia |
| `published_at_utc` | Primera disponibilidad verificable de la publicación | Medir anticipación desde una predicción que nadie pudo consultar |
| `expires_at_utc` | Vencimiento del producto, separado del estado de sus fuentes | Mantener recomendaciones caducadas |

Usar UTC internamente y `America/Argentina/San_Luis` para presentar. Establecer explícitamente la zona de sesión en las transformaciones. Guardar texto original, zona informada, zona inferida y motivo de la inferencia. Cuando no haya certeza, impedir que esa fuente defina la hora exacta de un evento.

**Distinción esencial.** Un pronóstico puede referirse a las 17 aunque se haya descargado a las 13. Su validez futura es legítima. Una observación de las 13 recibida a las 15 queda excluida del conjunto de entradas de las 14. Puede servir más tarde para verificar una emisión anterior.

### 04.2 Unidad de análisis

Para la primera entrega implementar un solo lugar, un solo modelo y tres horas. Ejemplo de contrato para desarrollo. Los nombres `dev_` son ilustrativos y deben pasar por el mecanismo de aislamiento del capítulo 07.

```sql
-- Borrador de diseño para un entorno de desarrollo autorizado.
CREATE TABLE IF NOT EXISTS clima_vm.gold.dev_predicciones_emitidas (
  prediction_id STRING NOT NULL,
  decision_id STRING NOT NULL,
  location_id STRING NOT NULL,
  target_version STRING NOT NULL,
  cutoff_utc TIMESTAMP NOT NULL,
  window_start_utc TIMESTAMP NOT NULL,
  window_end_utc TIMESTAMP NOT NULL,
  scored_at_utc TIMESTAMP NOT NULL,
  model_name STRING NOT NULL,
  model_version STRING NOT NULL,
  feature_version STRING NOT NULL,
  input_manifest_id STRING NOT NULL,
  probability DOUBLE NOT NULL,
  output_sha256 STRING NOT NULL,
  origin STRING NOT NULL
) USING DELTA
```

- `decision_id` identifica la misma oportunidad de pronóstico para comparar candidatos. Combina lugar, corte, ventana y versión del objetivo.
- `prediction_id` agrega nombre y versión numérica del modelo, versión de transformación, manifiesto de entradas y tipo de ejecución. Serializar de forma estable, campos ordenados, UTC y nulos explícitos. No usar la hora de reintento, un UUID accidental o el valor pronosticado para definir esta identidad.
- `output_sha256` resume la salida lógica reproducible, sin campos volátiles. Mismo identificador y distinta salida es un conflicto a investigar.
- `origin` distingue operación, ejecución en paralelo y reconstrucción. La existencia de una fila en Gold acredita un cálculo, no su publicación.
- Registrar fallos de inferencia en una tabla de intentos. Una probabilidad ausente jamás se convierte en 0.
- Una publicación puede servir muchas predicciones o republicar una anterior. Guardar `publication_id`, `prediction_id`, instante, vencimiento, hash del paquete y estado en una tabla de publicaciones. Para anticipación usar la primera publicación válida asociada al pronóstico.

**Reintento.** Antes del `MERGE` rechazar claves duplicadas en origen y conflictos contra destino, comprobar probabilidades finitas entre 0 y 1, ventana positiva y disponibilidad de entradas. Usar un único escritor por producto y verificar la unicidad después de escribir. La siguiente cláusula por sí sola no detecta conflictos.

```sql
MERGE INTO clima_vm.gold.dev_predicciones_emitidas AS t
USING lote_validado AS s
ON t.prediction_id = s.prediction_id
WHEN NOT MATCHED THEN INSERT *
```

### 04.3 Consulta histórica desde Silver

Consulta pedagógica para buscar una captura previa que contenga las tres horas futuras de precipitación, con corte local 14:00 del 12/12, equivalente a 17:00 UTC. Ejecutar únicamente si la sesión está en UTC. Las marcas son finales de acumulaciones horarias.

```sql
WITH param AS (
  SELECT TIMESTAMP '2026-12-12 17:00:00' AS corte
), candidatas AS (
  SELECT s.location_id, s.ingest_id, s.fetched_at_utc,
         COUNT(DISTINCT s.hora_valida_utc) AS horas,
         COUNT(*) AS filas, COUNT(s.precipitacion_mm) AS validas
  FROM clima_vm.silver.pronostico_horario s
  CROSS JOIN param p
  WHERE s.location_id = 'villa_mercedes_centro'
    AND s.fetched_at_utc <= p.corte
    AND s.tramo_api = 'pronostico'
    AND s.hora_valida_utc > p.corte
    AND s.hora_valida_utc <= p.corte + INTERVAL 3 HOURS
  GROUP BY s.location_id, s.ingest_id, s.fetched_at_utc
)
SELECT * FROM candidatas
WHERE horas = 3 AND filas = 3 AND validas = 3
ORDER BY fetched_at_utc DESC, ingest_id DESC
LIMIT 1
```

El resultado solo identifica una captura candidata. El histórico actual permite acotar por descarga. No acredita procesamiento, publicación ni visibilidad en la aplicación. Si no aparece ninguna fila, conservar el hueco. Para una reconstrucción estricta validar además el horario, el conjunto completo de variables y la edad admisible de la captura.

**Cuando el cálculo termina tarde.** Si la emisión 14–17 se publica a las 14:12, mostrar el intervalo real e informar antigüedad. No anunciar tres horas completas desde las 14:12. Si el evento comenzó a las 14:05, esa entrega no cuenta como aviso anticipado.

<a id="p05"></a>

## 05 · Modelo Medallion recomendado

Este es un mapa de evolución, no una lista de tablas para crear juntas. Mantener `clima_vm.bronze`, `clima_vm.silver` y `clima_vm.gold`. Reutilizar tablas existentes cuando su granularidad y contrato sean adecuados.

| Capa y objeto sugerido | Una fila representa | Clave lógica o invariantes |
|---|---|---|
| `bronze.intentos_ingesta` | Una consulta física, incluso fallida | `attempt_id`, ejecución, fuente, fecha prevista y real |
| `bronze.*_raw` existentes | Un contenido o captura original según fuente | Procedencia, petición normalizada, hash y cuerpo |
| `bronze.control_procesamiento` | Estado de transformación de una entrada | Entrada, transformador, versión, destino |
| `silver.rechazos` | Un elemento que no cumplió contrato | Artefacto, posición, regla, versión y causa |
| `silver.dim_hora` | Una hora UTC | Sin huecos ni duplicados |
| `silver.dim_estacion` | Una versión de la ubicación e instrumentos de una estación | Fuente, estación, vigencia desde y hasta |
| `silver.dim_grilla_modelo` | Una relación entre lugar solicitado y celda devuelta | Modelo, versión, punto, coordenadas y vigencia |
| `silver.pronostico_horario` | Un valor horario por captura y punto | Conservar `ingest_id` y, al ampliar, modelo y miembro |
| `silver.observaciones_estacion` | Reporte con precisión original | Estación, instante, tipo y revisión |
| `silver.avisos_revision` | Una revisión de un aviso | Organismo, identificador, emisión, hash de contenido |
| `silver.aviso_zona` | Intersección o mención geográfica | Revisión, zona, versión de geometría y método |
| `silver.reportes_meteorologicos` | Una evidencia documental o ciudadana | Fuente, identificador, hora del fenómeno y procedencia |
| `gold.eventos_meteorologicos` | Un episodio correlacionado | `event_id`, área, intervalo, fenómeno, calidad, versión |
| `gold.evento_evidencia` | Vínculo de episodio con evidencia | Permite varias pruebas de un mismo evento |
| `gold.variables_por_emision` | Valores disponibles para una decisión | Decisión, versión de variables y manifiesto |
| `gold.predicciones_emitidas` | Una probabilidad calculada | Identidad estable del apartado 04 |
| `gold.publicaciones` | Inclusión de una predicción en una versión pública | Paquete, predicción y primera disponibilidad |
| `gold.predicciones_reconstruidas` | Simulación retrospectiva | Puede ser vista filtrada por origen |
| `gold.evaluacion_predicciones` | Resultado de una predicción bajo una revisión de evidencia | Predicción, definición de métrica y revisión de la verdad observada |
| `gold.metricas_modelos` | Resumen comparativo de un conjunto de casos | Período, lugar, objetivo, horizonte, modelo, población y política |
| `gold.estado_fuentes` | Salud de una fuente y producto | Intento más reciente, último éxito, último dato y vigencia |

**No confundir el contenido con su disponibilidad.** Un archivo idéntico obtenido varias veces se puede almacenar una vez. Los intentos, la captura lógica, los parámetros y las publicaciones continúan siendo hechos distintos. Para una previsión calculada con varias fuentes, guardar una relación de entradas con sus hashes, revisiones, funciones y fechas disponibles.

**Evolución de esquemas.** Al sumar CIN o nubosidad, [el contrato actual de Silver](src/clima_vm/silver/forecast_hourly.py#L52) exigiría los nuevos campos a las capturas antiguas al releerlas. Introducir `contract_version`, mantener lectura del formato original, aceptar nulos estructurales identificados y exigir las nuevas variables solo a productos que las prometen. Probar una captura anterior y una posterior en el mismo lote.

<a id="p06"></a>

## 06 · Incrementalidad, reintentos y calidad

### 06.1 Algoritmo inicial de bajo consumo

1. Crear un identificador lógico de tarea a partir de fuente, producto, franja programada y parámetros. Asignar un identificador físico distinto a cada intento.
2. Registrar comienzo, duración, respuesta, bytes, hash, cantidad de registros, máximo instante de fuente y error saneado. No persistir secretos, encabezados sensibles ni URLs con tokens.
3. Validar tipo de contenido, tamaño, estructura y límites antes de descomprimir. Guardar original verificable o motivo de rechazo según el contrato.
4. Consultar qué entradas aún no se completaron para esa versión del transformador. Usar la captura lógica si tiene significado temporal aunque repita contenido.
5. Transformar únicamente pendientes. Comparar duplicados, cobertura, nulos y claves. Aplicar `MERGE` determinista al destino.
6. Leer el resultado afectado y verificar invariantes. Marcar éxito después de la validación. El registro de control y el destino pueden quedar en estados diferentes ante un corte entre escrituras. El reintento debe poder reconciliarlos.
7. Recalcular exclusivamente ventanas derivadas afectadas. Ejecutar una conciliación histórica de menor frecuencia, separada del trabajo diario.

```sql
-- Vistas de entrada propuestas. Ajustar antes al contrato de cada fuente.
SELECT e.*
FROM entradas_disponibles e
LEFT ANTI JOIN procesamiento_completado c
  ON e.input_id = c.input_id
 AND c.transformer = 'silver_observaciones'
 AND c.transformer_version = 'v2'
 AND c.status = 'ok'
```

Un filtro basado únicamente en `MAX(fecha_evento)` omite archivos tardíos. La clave de progreso debe poder distinguir una corrección de un duplicado. Si el volumen crece, acotar la búsqueda ordinaria a llegadas recientes y mantener una conciliación periódica que encuentre las pendientes antiguas.

### 06.2 Qué rehacer ante una corrección

| Situación | Acción |
|---|---|
| Se interrumpe después de escribir Silver | Reintentar el mismo lote. Confirmar igualdad de claves y contenido antes de marcar éxito |
| Observación de las 17 corregida | Revisar ventanas futuras `(t,t+3h]` de las 14, 15 y 16, y la condición inicial de las 17 si corresponde |
| Cambió la geometría de un aviso | Insertar nueva revisión y recalcular relación con zonas. Preservar lo que se conocía antes |
| El proveedor cambia un valor histórico | Conservar ambas versiones en Bronze. La anterior sigue disponible para reconstrucciones |
| Mismo ZIP durante tres consultas | Tres intentos, un contenido y la antigüedad real del último dato |
| Cambio inesperado de unidad | Aislar producto, contabilizar rechazo, conservar última publicación íntegra hasta su vencimiento |

El histórico de [IEM](src/clima_vm/bronze/historical/iem_metar_saor.py#L88) y [Open-Meteo](src/clima_vm/bronze/historical/open_meteo_historical.py#L82) actualiza por intervalo cuando cambia el hash. Para futuras versiones incluir identidad de petición, variables, estación, tipo de reporte, modelo y versión del cuerpo. Evitar que agregar SPECI o ampliar campos destruya la versión previa del mismo período.

### 06.3 Costos específicos de Spark

- [Silver de pronóstico](src/clima_vm/silver/forecast_hourly.py#L87) vuelve a validar el conjunto histórico. Mantener las comparaciones de igualdad, aplicadas al lote afectado. Reservar la comparación integral para una auditoría.
- Descomprimir cada ZIP una vez por versión de parser y extraer todas las estaciones útiles en esa pasada. Preferir expresiones nativas Spark tras la decodificación.
- [Gold](src/clima_vm/gold/forecast_current.py#L156) convierte a Pandas para inferencia. Con pocas filas es razonable si se filtra antes por emisión y columnas, se controla el tamaño y se mide memoria. Evitar recopilar todo el pasado cada tres horas.
- Agrupar ventanas por lugar, modelo, corrida y miembro cuando corresponda. Eliminar ventanas globales accidentales. Revisar `explain("formatted")`, filas de entrada y salida, tiempos y movimientos de datos.
- No particionar Delta por hora, estación y fenómeno por costumbre. En una ciudad el volumen inicial permite tablas simples. Optimizar ante evidencia medible de lecturas costosas.

<a id="p07"></a>

## 07 · Entornos de Databricks y flujo de trabajo

**Implementar esta protección antes de las demás entregas.** [databricks.yml](databricks.yml) distingue destinos. Varios scripts fijan tablas y modelos por nombre completo. Desplegar dos bundles distintos puede dejar compartidos los datos y los alias.

1. Inventariar los nombres de tablas, modelos, experimentos, rutas, trabajos y vistas que utiliza cada script. Incluir el dashboard y el servidor.
2. Propagar el destino a cada tarea. Un único resolvedor acepta solo ambientes conocidos y objetos permitidos. Si falta configuración, impedir escrituras. Evitar reemplazos de texto sobre SQL libre.
3. Mantener el catálogo y las tres capas. Para desarrollo usar nombres como `clima_vm.gold.dev_predicciones_emitidas` y un modelo separado. Permitir lecturas puntuales de datos canónicos solo cuando correspondan.
4. Desactivar explícitamente horarios de desarrollo y revisar la configuración efectiva antes de autorizar un despliegue. Los YAML compartidos contienen horarios activos. Esto no demuestra por sí solo qué está corriendo en el workspace.
5. Separar construir, validar, registrar y promover. Una prueba no debería mover un alias consumido por la aplicación.
6. Usar ramas y cambios pequeños cuando Germán lo autorice. Cada cambio debe poder explicarse y revertirse sin tocar recursos ajenos.

**Prueba de cierre.** Generar en memoria la lista de destinos de escritura de cada job. Asegurar que todos los de desarrollo estén en la lista permitida y que un nombre de producción produzca error antes del primer acceso de escritura. Repetir la prueba con parámetros omitidos.

**Documentación.** Al implementar cambios efectivos, conciliar [README](README.md), [estado](continue.md), [seguimiento](SEGUIMIENTO.md) y [pruebas](tests/README.md). Hay descripciones históricas de ingesta manual junto a jobs ya documentados como programados. Separar «comprobado en fecha», «configuración declarada» y «pendiente de verificar en el workspace».

---

<a id="p08"></a>

## 08 · Definir lo que se predice y lo que cuenta como evidencia

### 08.1 Contrato de objetivos

| Objetivo propuesto | Población elegible | Etiqueta y fuente principal |
|---|---|---|
| `inicio_lluvia_3h_v1` | Estado seco inicial comprobable | Primera precipitación medible del intervalo en instrumento local |
| `lluvia_acumulada_3h_v1` | Cualquier estado inicial con acumulados válidos | Suma de intervalos disjuntos frente a umbral documentado |
| `inicio_ts_3h_v1` | Sin tormenta activa y estado inicial conocido | Primera evidencia de TS en estación o área definida |
| `persistencia_ts_1h_v1` | Tormenta observada al inicio | Continuidad durante el tramo definido |
| `fin_lluvia_v1` | Lluvia en curso | Primer intervalo seco confirmado según regla de separación |
| `intensificacion_v1` | Episodio activo | Superación observada de una intensidad previamente especificada |
| `granizo_superficie_v1` | Área y período con verificación suficiente | Evidencia de piedra en superficie con calidad explícita |
| `acp_coincidente_v1` | Feed oficial vigente y geometría interpretable | Emisión o vigencia de aviso aplicable, métrica separada |

Para lluvia distinguir «alguna vez llovió» de «se acumularon al menos X mm». Una hora con llovizna puede cambiar la primera respuesta sin alcanzar el umbral de la segunda. Elegir X según resolución del pluviómetro, forma de acumulación y pregunta del usuario. Si se usa la referencia horaria de Open-Meteo, respetar su definición de más de 0,1 mm en la hora precedente. No trasladarla sin revisión al acumulado de tres horas.

### 08.2 Ventanas completas y faltantes

Para un inicio a las 14:00, definir `(14:00, 17:00]`. Con datos horarios puntuales se observan las marcas 15, 16 y 17. Con acumulados se consideran las franjas 14–15, 15–16 y 16–17. Un reporte especial a las 14:18 queda después del corte aunque al truncarlo aparezca a las 14.

- Cuando el estado inicial sea desconocido, excluir el caso del estudio de inicio y registrarlo como tal.
- Con un evento confirmado dentro de la ventana, puede determinarse presencia aunque haya huecos. Si faltan reportes previos al primer positivo, conservar incertidumbre sobre su inicio.
- Si solo hay observaciones negativas y faltan tramos necesarios, dejar la etiqueta desconocida.
- Con fuentes puntuales, tres observaciones negativas significan ausencia en las muestras. Un episodio breve entre observaciones puede quedar sin registrar. Nombrar el objetivo de acuerdo con esa cobertura.
- No cerrar como negativo un intervalo cuyo final todavía no llegó. Esperar además el retraso admisible definido por fuente según su distribución histórica.
- Para evitar que los positivos se incorporen antes que los negativos, calcular métricas oficiales sobre ventanas maduras bajo la misma regla de cierre.

### 08.3 Ejemplo mínimo en PySpark

Este patrón requiere antes una fila por estación y hora, sin duplicados, una grilla UTC completa y una columna `ts_observada` de valores 0, 1 o nulo. Es un ejemplo para muestras horarias. Para SPECI y acumulados de otra duración usar los instantes e intervalos originales.

```python
from pyspark.sql import Window
from pyspark.sql import functions as F

w = (
    Window.partitionBy("station_id")
    .orderBy(F.col("hora_utc").cast("long"))
    .rangeBetween(1, 3 * 3600)
)

etiquetas = (
    grilla
    .withColumn("n_validas", F.count("ts_observada").over(w))
    .withColumn("alguna_ts", F.max("ts_observada").over(w))
    .withColumn(
        "y_inicio_ts_3h",
        F.when(~F.coalesce(F.col("ventana_madura"), F.lit(False)), F.lit(None))
         .when(F.col("ts_observada").isNull(), F.lit(None))
         .when(F.col("ts_observada") == 1, F.lit(None))
         .when(F.col("alguna_ts") == 1, F.lit(1))
         .when(F.col("n_validas") == 3, F.lit(0))
         .otherwise(F.lit(None))
         .cast("int"),
    )
)
```

Agregar en la implementación real una columna `motivo_elegibilidad` que explique cada nulo. Calcular las condiciones observadas posteriores exclusivamente en la rama de etiquetas. El modelo de operación decide con el último estado conocido en el corte y su edad. Al evaluar, informar cuántas veces ese estado operativo difería de la evidencia consolidada.

### 08.4 Separar episodio de fila

Asignar `event_id` al agrupar observaciones por fenómeno, área y continuidad. Una regla inicial de separación temporal se ensaya sobre casos revisados manualmente. Si un corte sin datos separa dos registros, marcar enlace incierto. Conservar pulsos de granizo dentro de una tormenta sin contarlos automáticamente como tormentas independientes. Comparar métricas por emisión y por episodio.

<a id="p09"></a>

## 09 · Geografía, estaciones y grillas

En las capturas revisadas, el punto solicitado fue `(-33.675710, -65.457830)` y la respuesta devolvió `(-33.637962, -65.434235)`, con elevación de 515 m. La [web](web/app.js#L67) representa Centro, La Ribera y Reynolds con marcadores. Verificar la representatividad de cada punto antes de convertirlo en afirmación barrial.

| Par | Distancia aproximada |
|---|---:|
| Centro a grilla devuelta | 4,7 km |
| La Ribera a grilla | 7,5 km |
| Reynolds del mapa a grilla | 11,1 km |
| Centro a Reynolds del mapa | 8,8 km |
| La Ribera a Reynolds del mapa | 4,2 km |

La distancia entre ubicaciones es una fuente de error de representatividad. No equivale a la resolución del pronóstico. En `best_match` la coordenada devuelta tampoco garantiza que todas las variables vengan de una única grilla nativa.

**Implementación gradual**

1. Crear un catálogo mínimo de puntos con identificador estable, coordenadas, fuente, altitud, fecha de vigencia y precisión conocida.
2. Mantener por separado estación REM, estación SMN, punto solicitado y celda devuelta. La estación REM de Reynolds y el marcador del SMN son referencias diferentes aun si están próximas.
3. Calcular distancia geodésica, por ejemplo con Haversine, y rumbo para cada relación. Usar grados para almacenar y radianes dentro de funciones trigonométricas.
4. Solicitar dos puntos en una prueba pequeña. Medir coordenadas devueltas, serie por variable e identificador de modelo. Si dos barrios comparten información, mostrar esa resolución común.
5. Probar una segunda ubicación en todas las ventanas, deduplicaciones y uniones. Una unión solo por hora entre dos puntos y dos estaciones genera cuatro combinaciones. Definir previamente qué comparaciones tienen sentido.
6. Crear una relación `zona_estacion` con fecha de vigencia, función y distancia. Para un barrio sin observación, informar que se verifica en una estación cercana.

**Acumulados y horario.** Materializar la grilla de horas antes de calcular cambios. En un acumulado que termina a las 17, sumar los tres valores horarios terminados a las 15, 16 y 17. Para una diferencia de temperatura a tres horas comparar dos instantes, 14 y 17. Un máximo de una variable instantánea sobre un intervalo cerrado puede incluir los dos extremos si está documentado. No reducir todas las ventanas de modo mecánico.

<a id="p10"></a>

## 10 · SMN nacional y avisos a muy corto plazo

### 10.1 Recuperar valor del ZIP ya descargado

El boletín guardado del 12/12 contiene 121 filas. Se contaron 78 con etiqueta 17:00, 41 con 15:00, una con 09:00 y una con 21:00. Revisar también la fecha de cada fila. Una misma descarga no implica simultaneidad.

| Estación con etiqueta 17:00 | Temperatura | Humedad | Viento informado |
|---|---:|---:|---|
| Villa Reynolds | 18,1 °C | 95 % | Sudoeste 27 km/h |
| San Luis | 28,2 °C | 49 % | Sudoeste 11 km/h |
| Río Cuarto | 29,0 °C | 49 % | Norte 55 km/h |
| Villa Dolores | 30,2 °C | 38 % | Noroeste 18 km/h |
| Laboulaye | 27,6 °C | 37 % | Noreste 24 km/h |
| San Rafael | 22,6 °C | 59 % | Sudeste 18 km/h |

Son datos de una sola captura. No permiten por sí solos inferir trayectoria. Primero conservar todas las estaciones. Después seleccionar las que aporten señal, por distancia, cobertura, dirección e independencia.

**Pasos sobre [reports.py](src/clima_vm/bronze/smn/reports.py) y [smn_observations.py](src/clima_vm/silver/smn_observations.py)**

1. Mantener validación de ZIP, límites y codificación original. Extraer un registro por línea con número de origen. Conciliar líneas válidas, encabezados y rechazadas.
2. Mapear nombres a identificadores de estación con una dimensión explícita. Evitar elegir por similitud un nombre ambiguo. Nunca asignar el WIGOS de Reynolds a todas las estaciones.
3. Comparar varias marcas de fecha, temperatura, viento y tiempo presente con METAR de SAOR y documentación de origen para validar el reloj. Registrar el resultado. Evitar elegir un huso solo porque maximiza los aciertos de ROCA.
4. Distinguir presión a nivel de estación de presión reducida al nivel del mar. Para gradientes regionales usar magnitudes comparables. Mientras tanto, comenzar con diferencias respecto de la misma estación.
5. Preservar el texto meteorológico original y la versión de interpretación. Poner descripciones nuevas en revisión y contar su frecuencia.

| Texto local observado | Interpretación recomendada |
|---|---|
| Tormenta sin precipitación | Tormenta presente, precipitación explícitamente ausente en ese reporte |
| Tormenta en la hora anterior | Evidencia de intervalo anterior, no prueba de tormenta en el instante actual |
| Precipitación a la vista | Evidencia en proximidad, lluvia sobre el instrumento desconocida |
| Relámpagos sin truenos | Señal eléctrica diferenciada |
| Nublado con tormenta | Tormenta observada. Determinar lluvia con evidencia adicional si falta |
| Texto vacío o desconocido | Desconocido y motivo de revisión |

Resolver primero expresiones específicas y negaciones. Después aplicar reglas generales. Probar la convivencia de varias cláusulas. El ejemplo «tormenta sin precipitación» contiene la cadena que el código actual usa para identificar lluvia.

### 10.2 ACP

El [GeoRSS del SMN](https://ssl.smn.gob.ar/feeds/avisocorto_GeoRSS.xml) es una ventana rotativa. Registrar intentos exitosos incluso con cero avisos. Conservar emisión, primera recepción, última verificación, revisiones y alcance. Un aviso ausente de un feed posterior puede haber salido de la ventana. Revisar la semántica oficial antes de tratarlo como cancelación.

- Validar geometría, orden de coordenadas y rango. GeoRSS usa pares latitud-longitud. Si se genera GeoJSON convertir explícitamente a longitud-latitud.
- Al normalizar, cerrar el anillo si falta el último vértice, comprobar al menos tres puntos distintos y definir cómo tratar un punto en el borde.
- Mantener separados `incluye_punto`, `intersecta_area` y `menciona_departamento`. Una mención de General Pedernera no prueba que todo el departamento esté incluido.
- Conservar fecha final oficial cuando esté disponible. Si falta, registrar la regla o vigencia desconocida en vez de presentar «tres horas» como un dato recibido.
- Filtrar primero zona, vigencia y calidad. Aplicar el límite de filas al final. El [servidor actual](scripts/serve_weather.py#L91) mezcla avisos locales con avisos nacionales recientes antes del límite.
- No usar el ACP como verdad de tormenta ni granizo. Si algún experimento lo incorpora como predictor, exigir disponibilidad real en el corte y medir también la versión sin ACP.

<a id="p11"></a>

## 11 · METAR, SPECI y recuperación histórica

[IEM documenta](https://mesonet.agron.iastate.edu/cgi-bin/request/asos.py?help=) el tipo 3 como rutinario y el 4 como especial. [El código](src/clima_vm/bronze/historical/iem_metar_saor.py#L35) descarga el 3. La disponibilidad real del tipo 4 para SAOR debe medirse.

**Experimento en dos lotes**

1. Elegir un período corto con tormenta conocida y otro de control. Pedir los tipos 3 y 4 con parámetros repetidos según el contrato. Conservar versión previa y respuesta ampliada.
2. Verificar encabezados, zona UTC, estación, unidad y orden. Sustituir dependencias de posiciones rígidas por asignación por encabezado y un lector CSV que respete comillas.
3. Preservar minuto, reporte original, tipo, correcciones, indicadores de calidad y primera disponibilidad. Deduplicar un mismo reporte descargado en períodos solapados antes de calcular promedios.
4. Separar tres magnitudes. Para estado actual usar el último dato disponible. Para presencia usar evidencia positiva de todo el intervalo. Para medias considerar la frecuencia irregular de los reportes especiales.
5. Contar cuántos reportes especiales nuevos hay, cuánto cambia el primer instante conocido y en cuántos episodios aparece evidencia adicional. Si no hay SPECI útiles, documentarlo y cerrar la investigación sin agregar complejidad.

| Señal | Tratamiento |
|---|---|
| `TS`, `TSRA` | Tormenta y, en el segundo caso, lluvia |
| `VCTS` | Tormenta en proximidad, distinta de la observada sobre el punto |
| `GR` | Granizo según el código aeronáutico |
| `GS` | Granizo menudo o nieve granulada. Mantener categoría propia |
| `RA`, `DZ` | Lluvia y llovizna, separadas si el objetivo lo requiere |
| `SH` | Descriptor de chaparrón. Interpretar junto con el fenómeno asociado |
| `CB`, `TCU` | Señales en grupos nubosos. Revisar el mensaje completo y no solo `wxcodes` |
| `M`, `T`, blanco | Distinguir faltante, traza y ausencia de código según el campo |

Interpretar los grupos según su posición en el reporte. Los grupos de tiempo reciente o tendencia tienen otro significado. No buscar subcadenas sobre todo el mensaje. La [RAAC 203](https://www.argentina.gob.ar/sites/default/files/raac_parte_203.pdf) distingue GR y GS. La [interfaz de IEM](https://mesonet.agron.iastate.edu/request/download.phtml) advierte sobre precipitación fuera de Estados Unidos. No usar `p01m` para entrenar milímetros en SAOR sin confirmar que el campo existe en la salida, su unidad y su cobertura.

**Extender años de historia.** Explorar [GHCNh de NOAA](https://www.ncei.noaa.gov/products/global-historical-climatology-network-hourly) para buscar disponibilidad anterior de Villa Reynolds por OMM 87448, ubicación y período. Es una vía para estimar climatología y auditar observaciones. Medir años realmente disponibles, cambios de instrumento, variables faltantes y solapamiento con METAR. Dos distribuidores del mismo reporte no son dos observadores independientes.

<a id="p12"></a>

## 12 · REM San Luis y el experimento del sol

La REM es la primera incorporación urbana que probaría. El seguimiento informa que se verificó acceso a la API de algunas estaciones. Las fichas públicas permiten priorizar puntos. Antes de automatizar confirmar términos, frecuencia, histórico, zona horaria y política de atribución. Preferir acceso estructurado documentado o informes exportables.

| Orden | Estación | Distancia al Centro | Para qué sirve el piloto |
|---:|---|---:|---|
| 1 | [Villa Mercedes · 42](https://clima.sanluis.gob.ar/Estacion.aspx?Estacion=42) | 4,3 km | Pluviómetro y radiación solar |
| 2 | [Villa Reynolds · 60](https://clima.sanluis.gob.ar/Estacion.aspx?Estacion=60) | 8,7 km | Comparación con estación SMN cercana sin asumir identidad |
| 3 | [AgroZAL · 88](https://clima.sanluis.gob.ar/Estacion.aspx?Estacion=88) | 8,0 km | Contraste hacia el noreste. Verificar metadatos de altitud |
| 4 | [Fraga · 12](https://clima.sanluis.gob.ar/Estacion.aspx?Estacion=12) | 36,5 km | Precipitación y cambios hacia el noroeste |
| 5 | [Justo Daract · 13](https://clima.sanluis.gob.ar/Estacion.aspx?Estacion=13) | 32,7 km | Contraste hacia el sudeste |

### 12.1 Una estación por vez

- Empezar con `42` y documentar para cada variable unidad, reloj, período de integración, resolución, valor faltante y mecanismo de corrección. Comparar la estación devuelta con la solicitada, no confiar solo en un HTTP 200.
- Comparar, cuando esté permitido, consultas consecutivas con el [informe por período](https://clima.sanluis.gob.ar/InformePorPeriodo.aspx) y la información de faltantes. Registrar la frecuencia real de cambio y el retraso observado.
- Para lluvia verificar si «última hora» es una suma móvil o un intervalo fijo. Cuatro consultas separadas por 15 minutos pueden representar ventanas superpuestas. Sumarlas podría multiplicar la lluvia.
- Si existe contador acumulado, obtener diferencias entre lecturas consecutivas válidas y detectar reinicios de día, año, mantenimiento y correcciones. Nunca convertir diferencias negativas automáticamente en cero.
- Si solo hay acumulados móviles, usarlos para las ventanas exactas observadas o construir intervalos no solapados con cobertura comprobada. No afirmar el minuto de inicio si la fuente solo acota una hora.
- Validar la nueva estación frente a lecturas independientes del mismo período. Registrar discrepancias. Evitar rellenar lluvia con el mismo pronóstico que se pretende evaluar.

### 12.2 Medir si todavía había sol al emitir

La [ficha de Villa Mercedes](https://clima.sanluis.gob.ar/Estacion.aspx) publica radiación en W/m². Comprobar si el dato disponible es instantáneo o promedio antes de compararlo.

```text
indice_claridad = radiacion_observada / radiacion_esperada_cielo_despejado
```

1. Construir una referencia de cielo despejado para esa posición, fecha y hora. Una primera aproximación empírica puede usar un percentil alto por franja y estación del año, calculado solo en entrenamiento y con suficiente historia.
2. Excluir noche, sol muy bajo, denominadores próximos a cero, sensores congelados y lecturas vencidas. Conservar valores anómalos para revisión. Registrar posibles problemas de sombra o suciedad.
3. Crear cambios de 15, 30 y 60 minutos solo si la resolución observada los permite. Comparar radiación prevista y observada en la misma unidad y período.
4. Predefinir «seco y con sol» antes de mirar el resultado de lluvia. Evaluar anticipación en esa subpoblación y publicar su cobertura. La caída de radiación puede corresponder a una nube pasajera.
5. Comparar el modelo con y sin esta familia de señales. Si ayuda solo cuando ya empezó a llover, descartarla para inicio y reconsiderarla para persistencia.

---

<a id="p13"></a>

## 13 · Open-Meteo por corrida y anticipación

### 13.1 Elegir el producto correcto

| Producto | Uso recomendado | Riesgo que hay que controlar |
|---|---|---|
| [Forecast API](https://open-meteo.com/en/docs) | Capturas prospectivas de lo que recibió CLIMA VM | `best_match` puede combinar modelos y corridas. Guardar petición y respuesta |
| [Historical Forecast](https://open-meteo.com/en/docs/historical-forecast-api) | Series continuas y exploración meteorológica | Concatena las primeras horas de corridas sucesivas. No reconstruye toda una emisión antigua |
| [Single Runs](https://open-meteo.com/en/docs/single-runs-api) | Trayectoria de una inicialización por modelo y plazo | La inicialización no determina la primera disponibilidad y hay reconstrucciones retrospectivas |
| [Previous Runs](https://open-meteo.com/en/docs/previous-runs-api) | Comparar desplazamientos a anticipaciones fijas de días | No resuelve por sí sola cortes horarios de 1, 3 y 6 horas |
| [Ensemble API](https://open-meteo.com/en/docs/ensemble-api) | Miembros y probabilidad por intervalo | Revisar miembros, resolución nativa, completitud y cuota |

La documentación revisada de Single Runs informa archivo de ECMWF IFS HRES desde marzo de 2024 y de muchos otros modelos desde el 2 de abril de 2026. Identificar segmentos calculados retrospectivamente, cambios de ciclo y modelos cubiertos. No prometer que todas las variables estén disponibles desde esas fechas.

### 13.2 Piloto barato y reproducible

1. Elegir un modelo global concreto y una ubicación. Pedir una corrida UTC válida, un período corto y pocas variables presentes también en la operación. Empezar por temperatura y precipitación.
2. Persistir `provider`, `model_id`, `model_cycle`, `run_init_utc`, `valid_time_utc`, `lead_hours`, miembro, punto, celda, hash, contrato y modo histórico u operativo.
3. Calcular `lead_hours = valid_time_utc − run_init_utc` en horas. Calcular también anticipación desde la publicación al inicio de la ventana y al evento observado. No mezclar los tres conceptos.
4. Comparar dos corridas para la misma hora válida. Verificar que permanecen ambas y que ninguna variable cambia de procedencia a mitad de trayectoria.
5. Medir cuánto tarda en aparecer una corrida en el uso prospectivo. Si hay un hueco usar la última corrida completa todavía admisible y registrar su edad.
6. Para un archivo histórico sin constancia de llegada, usar una hipótesis conservadora de publicación, probar retrasos alternativos y etiquetar `available_at_estimated`. Separar los resultados del historial efectivamente publicado.
7. Recién después ampliar a GFS, ICON u otros modelos con cobertura verificada. No descargar años completos para descubrir al final una variable ausente.

**Prueba negativa.** A las 14 está disponible una corrida anterior completa y una posterior que recién aparece a las 14:20. La fila generada para las 14 debe seguir usando la primera al repetir el cálculo al día siguiente.

<a id="p14"></a>

## 14 · Ensambles y la pregunta del paraguas

El objetivo es estimar la probabilidad de que se cumpla una condición durante todo el recorrido del usuario. Mantener juntos los valores del mismo miembro y corrida. Si se combinan horas de distintos miembros se inventa una trayectoria.

### 14.1 Procedimiento

1. Definir la pregunta antes del cálculo. Ejemplo de contrato A, al menos una franja de una hora supera el umbral acordado. Contrato B, el acumulado de toda la salida supera un umbral. No son intercambiables.
2. Validar que la resolución nativa soporta cada franja. Si un producto distribuye artificialmente acumulados de tres horas entre horas, evaluar al horizonte nativo y evitar prometer una hora de inicio precisa.
3. Seleccionar solo miembros con todas las franjas presentes y válidas. Registrar miembros esperados, recibidos, completos y descartados. Establecer el mínimo de cobertura antes del ensayo.
4. Para cada miembro, calcular su indicador de evento. La frecuencia inicial es la cantidad de miembros positivos dividida por los miembros completos. Dejar el resultado ausente si falla la regla de cobertura.
5. Medir calibración local por temporada y horizonte. Los miembros comparten supuestos y no son ensayos independientes. Una frecuencia bruta no garantiza una probabilidad calibrada.
6. Validar el mismo intervalo con un instrumento local. Si el usuario elige 14:25–17:10 y solo tenemos franjas enteras, informar la aproximación o permitir ventanas cerradas compatibles.

```python
# Función de referencia. Cada fila ya corresponde a un miembro único
# de la misma corrida y contiene acumulados horarios disjuntos en mm.
from math import isfinite

def frecuencia_alguna_hora(miembros, n_horas, umbral_mm, minimo_completos):
    if n_horas < 1 or minimo_completos < 1 or not isfinite(umbral_mm) or umbral_mm < 0:
        raise ValueError("Contrato de intervalo inválido")
    completos = [
        fila for fila in miembros
        if len(fila) == n_horas
        and all(x is not None and isfinite(x) and x >= 0 for x in fila)
    ]
    if len(completos) < minimo_completos:
        return None, len(completos)
    positivos = sum(any(x > umbral_mm for x in fila) for fila in completos)
    return positivos / len(completos), len(completos)
```

**Control sintético.** Para cinco miembros completos, de los cuales tres superan el umbral al menos una vez, la frecuencia es 0,60. Un sexto miembro con un hueco se informa como incompleto. Si se exigían seis completos, no se publica la frecuencia.

### 14.2 Comparar contra alternativas cotidianas

Fijar horarios de salida antes del estudio, por ejemplo 07, 12, 14, 17 y 20 ART. Conservar para cada salida el último paquete efectivamente disponible. Comparar llevar siempre, nunca, regla simple del proveedor para un objetivo equivalente y ROCA. Separar días secos al emitir, secos y soleados, lluvia en curso y datos inciertos.

Informar por 100 salidas verificables cuántas veces habría sorprendido la lluvia, cuántas veces se habría llevado un paraguas sin lluvia, cuántas recomendaciones faltaron y cuánto tiempo de anticipación hubo. Una recomendación binaria necesita una política de preferencias independiente de la probabilidad. Mostrar alternativas para quien prioriza evitar mojarse y para quien prefiere cargar menos. No transformar esas preferencias en una política de avisos oficiales.

<a id="p15"></a>

## 15 · WRF-SMN de alta resolución

El [registro público del SMN](https://registry.opendata.aws/smn-ar-wrf-dataset/) describe grilla de 4 km, horizonte de hasta 72 horas, ciclos de 00 y 12 UTC, variables horarias de superficie y licencia CC BY 2.5 Argentina. El acceso publicado al repositorio `s3://smn-ar-wrf/` es anónimo. La continuidad de archivos recientes y la conectividad desde Free Edition siguen pendientes. Consultar [documentación](https://odp-aws-smn.github.io/documentation_wrf_det/) y [ejemplos de acceso](https://odp-aws-smn.github.io/documentation_wrf_det/Acceso_a_los_datos/).

### Piloto de una corrida

- Comprobar primero que existe un objeto reciente y revisar metadatos, tamaño y fecha. Si la fuente dejó de actualizarse, limitar el uso a investigación histórica.
- Seleccionar un plazo y una variable de superficie. Inspeccionar dimensiones, coordenadas, compresión, atributo de unidad, valor de relleno y calendario del NetCDF. No asumir correspondencia lineal de píxeles y coordenadas en la proyección Lambert.
- Encontrar la celda geográficamente más próxima al punto solicitado usando coordenadas de la grilla. Guardar índices, distancia y versión de proyección. Verificar manualmente un segundo punto.
- Identificar si la precipitación viene acumulada desde el inicio de corrida, por paso o en otra unidad. Si es acumulativa, restar solo pasos consecutivos de la misma corrida y verificar reinicios. No restar el último plazo de un ciclo al primero del siguiente.
- Medir bytes transferidos y memoria. Leer una subregión puede seguir requiriendo el archivo entero. Si la lectura selectiva no es viable, limitarse a casos elegidos o evaluar extracción local autorizada, preservando en Bronze la procedencia y distinguiendo recorte de original.
- Probar una vecindad de 3 × 3 celdas frente a una única celda. Registrar máximo, mediana, proporción de celdas húmedas y distancia al máximo. La proporción espacial es una variable candidata, no una probabilidad del barrio.
- Comparar WRF, ECMWF, ICON y GFS en ventanas y unidades comunes. WRF-SMN usa GFS como condición de entrada. Evitar contar su acuerdo como votos independientes.

**Criterio de continuidad.** Conservar la fuente si entrega corridas a tiempo, cabe en el presupuesto de cómputo y agrega habilidad o diversidad útil en episodios nuevos. Una resolución más fina no garantiza por sí sola una mejor predicción.

<a id="p16"></a>

## 16 · Ingeniería de variables para ROCA

### 16.1 Una sola transformación para entrenar y servir

En [Gold actual](src/clima_vm/gold/forecast_current.py#L15) el modelo base consume 21 entradas. El [script actual de ROCA](src/clima_vm/ml/train_roca_v3.py#L66) identifica 22 variables podadas. La captura operativa pide 11 variables y el histórico enriquecido define 19. Coincidir en cantidad no garantiza coincidir en significado.

Propondría un módulo compartido de construcción de variables y un manifiesto por versión. Para cada variable registrar nombre, definición, unidad, reloj, zona, código, fuente permitida, límite de antigüedad, tratamiento de nulos y prueba. Calcular primero las transformaciones en Spark y utilizar el mismo conjunto materializado para entrenamiento y comparación en paralelo. Si una parte requiere Pandas, mantener una función única y un ensayo de paridad.

### 16.2 Aprovechar el futuro conocido en el corte

Para una salida a las 14, una emisión ya disponible puede prever valores a las 15, 16 y 17. Seleccionar una captura completa antes de agregar. Una hora faltante no se rellena con la emisión siguiente.

| Variable candidata | Cálculo | Control |
|---|---|---|
| `cape_max_next_3h` | Máximo previsto en los plazos futuros elegidos | J/kg y convención de marcas |
| `cin_abs_min_next_3h` | Mínimo de la magnitud de inhibición prevista | Verificar signo y definición por modelo |
| `showers_sum_next_3h` | Suma de tres acumulados disjuntos | No duplicar lluvia total y componente convectiva |
| `gust_max_next_3h` | Máxima ráfaga prevista | Unificar m/s y km/h |
| `pressure_drop_next_3h` | Presión base menos presión prevista a tres horas | Signo positivo significa caída. Misma referencia de presión |
| `time_to_cape_peak` | Minutos hasta el primer máximo de la ventana | Convención para empates |
| `rain_onset_forecast` | Primera franja prevista que cumple el umbral | Distinguir sin lluvia de sin cobertura |
| `cloud_growth_next_3h` | Cambio de nubosidad por nivel | Puntos porcentuales, no cambio relativo |
| `convective_fraction` | Chaparrones divididos por total donde el producto lo permite | Denominador cero y cantidades incompatibles se marcan |

### 16.3 Revisiones entre emisiones

Mantener fijos ubicación, hora válida, modelo y variable. Ordenar por disponibilidad y comparar versiones sucesivas. Registrar edad y separación entre corridas. Una misma corrida descargada tres veces no son tres pronósticos independientes.

- `revision_lluvia_mm` = última cantidad prevista menos cantidad de la emisión anterior para el mismo intervalo.
- `revision_inicio_min` = desplazamiento del primer intervalo húmedo sobre una ventana fija. Si desaparece la lluvia, usar categoría «se retiró la señal».
- `persistencia_senal` = número de corridas distintas consecutivas que sostienen el evento.
- `dispersion_modelos` = dispersión de cantidades y horas de inicio comparables. Informar número y conjunto de modelos disponibles.
- `volatilidad_revisiones` = dispersión de revisiones recientes. Conservar ausencia si faltan corridas para medirla.

### 16.4 Corrección estadística local

Para un instante observado `s` usar un pronóstico emitido antes de `s`, con plazo comparable al que se desea corregir. Incorporar el residuo únicamente si la observación ya llegó al corte de la nueva predicción.

```text
residuo(s) = observación(s) − pronóstico_original(s)
sesgo_6h = promedio de residuos verificables disponibles en las últimas 6 h
```

Medir temperatura, punto de rocío, humedad, viento y radiación. Para viento usar componentes vectoriales. Agregar cantidad de pares válidos y edad del último. Entrenar cualquier corrector solo con datos anteriores al bloque que se evalúa. Comparar con el proveedor directo y con una corrección simple por temporada.

### 16.5 Señales regionales

| Familia | Primer ensayo | Error que evitaría |
|---|---|---|
| Contrastes espaciales | Temperatura Fraga menos Villa Mercedes, humedad AgroZAL menos Reynolds | Comparar reportes de edades incompatibles |
| Viento | Cambios de componentes y convergencia aproximada entre estaciones | Interpretar 359° a 1° como giro de 358° |
| Señales de paso | Caída térmica, salto de viento, cambio de presión y humedad | Atribuir una señal posterior al inicio como anticipación |
| Lluvia alrededor | Distancia a estación húmeda, primera detección regional, fracción húmeda | Usar estaciones sin cobertura en el denominador |
| Dirección | Comparar estaciones en sectores a favor y en contra del desplazamiento estimado | Asumir que las tormentas siempre llegan del oeste o siguen al viento superficial |
| Ciclo local | Hora solar aproximada, época del año y radiación matinal | Aprender exclusivamente la temporada de una muestra corta |

**Consejo experimental.** Agregar una familia por vez. Si al retirar `codigo_tiempo_wmo` se pierde casi toda la habilidad, medir cuánto aporta ROCA sobre una regla que usa solo ese código. La dependencia de una variable fuerte no prueba fuga temporal. Sí exige establecer su procedencia y su aporte incremental.

<a id="p17"></a>

## 17 · Perfiles verticales, convección y granizo

Un [estudio sobre entornos de granizo en Sudamérica](https://rmets.onlinelibrary.wiley.com/doi/10.1002/qj.5029) destaca la cizalladura profunda y efectiva. Tomarlo como hipótesis regional. La cizalladura entre dos alturas fijas y la cizalladura efectiva son magnitudes diferentes. No asignarles el mismo nombre.

### Primera tanda de variables

| Grupo | Entradas | Transformación propuesta |
|---|---|---|
| Viento profundo | Viento y geopotencial en niveles disponibles | Diferencia vectorial entre superficie y 3 o 6 km sobre terreno |
| Congelación | Altitud de la isoterma de 0 °C y terreno | Altura relativa al suelo. Conservar valor original y referencia |
| Gradiente térmico | Temperatura y altura a 700 y 500 hPa | `(T700 − T500) / ((Z500 − Z700) / 1000)` en °C/km si Z está en metros |
| Humedad | Humedad a 850 y 700 hPa, punto de rocío, agua precipitable | Transporte húmedo y contraste entre capas |
| Inestabilidad | CAPE, CIN, Lifted Index, chaparrones | Evolución conjunta a lo largo de la misma corrida |

Consultar [variables y niveles en Open-Meteo](https://open-meteo.com/en/docs). Verificar cobertura por modelo, ciclo y fecha. La presencia en el catálogo de variables no garantiza disponibilidad para Villa Mercedes ni para todo el histórico.

### Viento y altura

Para dirección meteorológica de procedencia, medida desde el norte en sentido horario, convertir el viento a componentes hacia el este y el norte. Si la velocidad llega en km/h, dividir primero por 3,6.

```python
from math import radians, sin, cos, hypot

def componentes_desde(velocidad_ms, grados):
    if velocidad_ms is None or velocidad_ms < 0:
        return None
    if velocidad_ms == 0:
        return (0.0, 0.0)
    if grados is None or not 0 <= grados <= 360:
        return None
    angulo = radians(grados)
    return (-velocidad_ms * sin(angulo), -velocidad_ms * cos(angulo))

def cizalladura_ms(inferior, superior):
    if inferior is None or superior is None:
        return None
    return hypot(superior[0] - inferior[0], superior[1] - inferior[1])
```

**Pruebas.** Viento desde el norte de 10 m/s produce aproximadamente `(0, -10)`. Viento desde el este produce `(-10, 0)`. Dos vectores iguales producen cizalladura cero. Revisar [la convención actual](src/clima_vm/ml/train_roca_v3.py#L126) antes de usar dirección para trayectoria. Invertir ambos signos conserva la magnitud de una diferencia vectorial, pero invierte el sentido del movimiento interpretado.

Restar elevación del terreno a las alturas referidas al nivel del mar. Rechazar capas bajo superficie. Interpolar componentes entre niveles que realmente encierren la altura objetivo. Si falta soporte vertical, devolver nulo. Documentar si el viento de 10 m se usa como aproximación de superficie.

### Segunda tanda, solo con perfiles útiles

Estudiar altura del cero de bulbo húmedo, nivel de condensación por ascenso (LCL), energía potencial de corrientes descendentes (DCAPE), CAPE de la parcela más inestable (MUCAPE) y cizalladura efectiva. Registrar método de parcela, perfil, humedad, unidades y versión de librería si se incorpora alguna. Comparar primero contra cálculos de referencia en casos conocidos. El nivel de congelación y el cero húmedo no son intercambiables.

---

<a id="p18"></a>

## 18 · Granizo en superficie y hemeroteca local

### 18.1 Separar cuatro productos

1. **Ambiente favorable.** Los perfiles previstos sugieren condiciones compatibles con granizo. Es una estimación del entorno.
2. **Tormenta observada con señales compatibles.** Existen mediciones recientes de evolución convectiva. Informar edad, procedencia y área.
3. **Aviso oficial.** El SMN dispone de un aviso aplicable. Mostrar texto, fuente, vigencia y alcance sin atribuirlo a ROCA.
4. **Granizo observado en superficie.** Existe una observación verificable con ubicación y horario. No inferir caída de piedra por intensidad de lluvia, un píxel intenso o descargas eléctricas.

La [explicación de NOAA sobre granizo](https://www.nssl.noaa.gov/education/svrwx101/hail/forecasting/) describe el problema de distinguir formación en altura de llegada al suelo. La aplicación debe reflejar esa incertidumbre.

### 18.2 Fuentes y primeros episodios para investigar

Investigar [SAMHI del CIMA](https://samhi.cima.fcen.uba.ar/), sus condiciones de acceso y uso. Consultar Villa Mercedes, General Pedernera y regiones vecinas únicamente si el permiso lo permite. Priorizar localidad, fecha real, fenómeno, calidad y trazabilidad. El mapa público no implica acceso irrestricto a la base completa.

| Fecha de referencia | Enlace para revisión | Tarea inicial |
|---|---|---|
| 22/01/2014 | [Agencia San Luis](https://agenciasanluis.com/2014/01/22/161812-grandes-danos-tras-fuerte-tormenta/) | Distinguir publicación del episodio del día anterior |
| 08/01/2015 | [Agencia San Luis](https://agenciasanluis.com/2015/01/08/245044-intensa-tormenta-azoto-a-villa-mercedes/) | Revisar horario, sector y descripción |
| 26/10/2017 | [El Diario de la República](https://www.eldiariodelarepublica.com/nota/2017-10-26-16-8-17-cayeron-piedras-en-justo-daract-y-naschel) | Separar localidades incluidas en la misma noticia |
| 26/10/2023 | [El Chorrillero](https://elchorrillero.com/nota/2023/10/26/422525-la-tormenta-en-villa-mercedes-trajo-otra-vez-viento-y-granizo-hubo-caida-de-arboles/amp/) | Distinguir daños por viento de piedra observada |
| 24/02/2025 | [El Chorrillero](https://elchorrillero.com/nota/2025/02/24/525279-una-tormenta-con-fuerte-actividad-electrica-y-caida-de-granizo-paso-por-villa-mercedes/amp/) | Revisar actividad eléctrica y evidencia disponible |
| 03/02/2026 | [El Diario de la República](https://www.eldiariodelarepublica.com/nota/2026-2-3-17-45-0-temporal-de-lluvia-y-fuerte-granizo-en-villa-mercedes) | Cruzar con reportes aeronáuticos y archivo disponible |
| 12/12/2026 | [El Chorrillero](https://elchorrillero.com/nota/2026/12/12/687331-fuerte-temporal-en-villa-mercedes-el-granizo-cubrio-las-calles-y-hubo-voladuras-de-techos/amp/) | Reconstruir el día y distinguir pulsos de caída |

Son candidatos documentales para revisión humana. Cada medio puede basarse en una misma fuente primaria. La disponibilidad de una noticia de 2014 tampoco implica que existan pronósticos históricos comparables para ese día.

### 18.3 Extracción responsable

- Empezar con registro manual de URL, medio, fecha de publicación y hechos normalizados. Automatizar únicamente si las condiciones lo permiten. Preferir RSS, archivos y API públicos. Respetar límites, exclusiones y restricciones. Evitar guardar o republicar artículos, fotografías o identidades personales sin permiso.
- Cuando se autorice una fuente, consultar con frecuencia baja, respetar indicaciones de reintento, registrar código HTTP y detectar cambios de plantilla. No interpretar una página de error como día sin eventos.
- Extraer `evento_desde` y `evento_hasta`, precisión temporal, localidad, barrio aproximado, fenómeno, tamaño reportado con unidad, método de estimación, fuente original y estado de revisión.
- Resolver expresiones relativas como «ayer por la tarde» usando fecha local de publicación y conservar un intervalo. Una actualización editorial no debería cambiar automáticamente la fecha del evento.
- Detectar primero duplicados exactos de URL y luego coincidencias por intervalo, zona, fenómeno y procedencia. Vincular las evidencias en lugar de borrar discrepancias. Auditar manualmente episodios cercanos antes de fusionarlos.
- Diferenciar «pronostican granizo», «se observó granizo» y «hubo daños». No deducir diámetro a partir del daño.

### 18.4 Reportes ciudadanos y ausencia de evidencia

Para una futura beta voluntaria pedir hora aproximada, zona amplia y fenómeno observado. Ofrecer «sin precipitación», «lluvia sin granizo», «granizo», «no pude observar». Evitar nombre, dirección privada o coordenada precisa. Registrar si la respuesta fue espontánea o solicitada y si el usuario vio antes una predicción. Conservar solo datos necesarios, definir vencimiento y revisar duplicados.

Para obtener negativos útiles conviene contar con observadores que reporten también días tranquilos y tormentas sin piedra, siguiendo el mismo protocolo. El silencio de usuarios o medios queda como desconocido. Si solo se dispone de positivos notorios, se puede construir una colección de casos y estudiar qué señales aparecieron. No se debería estimar una frecuencia poblacional de granizo, calibrar porcentajes barriales o publicar una tasa de falsas alarmas sin denominador verificable.

<a id="p19"></a>

## 19 · Radar RMA16 de Villa Reynolds

[El módulo actual](src/clima_vm/bronze/smn/radar.py) valida firma PNG, estructura, dimensiones y CRC. Conservar esos controles. El [procedimiento de Bronze](src/clima_vm/bronze/README.md) advierte sobre las limitaciones del fotograma. Revisar [condiciones del SINARAME](https://www.argentina.gob.ar/obras-publicas/recursos-hidricos/sistema-nacional-de-radares-meteorologicos-sinarame/imagenes) y [visor del SMN](https://ws2.smn.gob.ar/radar) antes de automatizar o redistribuir.

| Paso | Implementación mínima | Criterio de salida |
|---|---|---|
| 18A.1 | Registrar dos o más fotogramas consecutivos obtenidos por un mecanismo permitido | Producto, fecha, zona horaria, edad y procedencia identificados |
| 18A.2 | Verificar extensión, proyección, orientación y escala con puntos conocidos | Transformación píxel ↔ ubicación comprobada en varios puntos |
| 18A.3 | Clasificar píxeles según la leyenda válida de esa versión | Separación entre eco, transparencia, fuera de alcance, error y sin datos |
| 18A.4 | Identificar áreas conectadas y resumir cada objeto | Área, centroide, borde cercano y calidad reproducibles |
| 19.1 | Asociar objetos entre fotogramas | Control de fusiones, divisiones, desaparición y huecos |
| 19.2 | Estimar aproximación y comparar con lo observado | Error de llegada y falsas aproximaciones sobre episodios posteriores |

**Protocolo de tiempo.** Mantener la etiqueta del fotograma tal como vino, fecha HTTP, descarga y primera disponibilidad. Contrastar varios fotogramas con el visor, incluyendo cambio de día. La fecha HTTP puede indicar actualización de archivo. No convertirla en hora de barrido sin validación. La carpeta local contiene ejemplos de días distintos. Esos ejemplos no constituyen una secuencia de movimiento.

**Georreferenciación.** El PNG de 512 × 512 no documenta por sí solo el ángulo de elevación, la altura del haz ni el volumen. Verificar proyección y límites antes de pasar de píxeles a km. Controlar cambios de paleta, píxeles transparentes y ecos fijos. Si no hay leyenda confiable, mantener análisis cualitativo y limitar afirmaciones cuantitativas.

**Movimiento.** Empezar por persistencia, luego traslación de áreas por desplazamiento entre cuadros. Usar tiempo real entre fotogramas y suavizar con varias observaciones cuando la asociación sea estable. Calcular distancia al borde, velocidad de aproximación y distancia lateral de la trayectoria a la zona. Un centroide que se acerca puede pasar al costado. Si el objeto se divide o crece rápido, ampliar la incertidumbre o suspender la llegada estimada.

**Evaluación.** Medir aciertos por zona y plazo, falsas llegadas, anticipación desde la primera publicación útil y error absoluto de llegada solo en eventos emparejados. Informar también los eventos que nunca llegaron o nunca se anticiparon. Elegir días sin precipitación y días con movimiento lateral como controles. Conservar el método simple si el modelo complejo no mejora.

**Límite.** Los datos volumétricos y productos polarimétricos requieren acceso y esquema propios. Un PNG de reflectividad no demuestra granizo en superficie ni permite reconstruir íntegramente un volumen de radar.

<a id="p20"></a>

## 20 · GOES-19, GLM y ABI

[NOAA publica el archivo GOES](https://registry.opendata.aws/noaa-goes/) con acceso anónimo. La transición operativa de GOES-East a GOES-19 ocurrió en abril de 2025. Versionar satélite, instrumento y producto para comparaciones históricas. Investigar un recorte y un evento antes de diseñar una captura continua.

### 20.1 GLM, actividad eléctrica

1. Elegir un intervalo con tormenta y otro de control. Identificar archivos esperados y efectivamente disponibles. Registrar huecos.
2. Distinguir eventos ópticos, grupos y destellos. Para contar destellos usar el nivel correcto del producto, identidad temporal y controles de calidad. Evitar contar cada grupo como un rayo adicional.
3. Recortar por región. Crear anillos candidatos de 0–25, 25–50 y 50–100 km como experimento, sin atribuir precisión barrial. Comparar tasas por minuto observado y, si se comparan anillos, considerar su superficie.
4. Calcular mínimo de distancia, tendencia, cambios de actividad y desplazamiento agregado. Un período sin archivos tiene cobertura desconocida. Un período con archivos completos puede registrar cero.
5. Separar actividad eléctrica total de descargas a tierra y de granizo. El [instrumento GLM](https://www.goes-r.gov/spacesegment/glm.html) mide actividad eléctrica total.

### 20.2 ABI, nubes e infrarrojo

- Elegir un producto con definición física clara. No mezclar temperatura de brillo de un canal con un producto derivado de temperatura de tope.
- Registrar resolución, unidades, coordenadas de proyección, máscara de calidad e instante de barrido. Validar geolocalización y considerar desplazamiento aparente de nubes altas por geometría de observación.
- Extraer temperatura mínima robusta, percentiles fríos, área bajo un umbral experimental, velocidad de enfriamiento y crecimiento de la zona fría. Seguir el mismo objeto cuando se pueda, porque el mínimo de dos imágenes puede pertenecer a nubes distintas.
- Para un ensayo conjunto fijar un corte y utilizar el producto más reciente de cada sensor ya disponible. Incluir sus edades. Medir qué mejora sumar ABI sobre GLM y radar en los mismos casos.

**Decisión de costo.** Si obtener una ventana breve requiere demasiado volumen o la red del workspace no admite la fuente, conservar la investigación por casos. No comprometer los jobs de pronóstico y observación para sostener una descarga experimental.

---

<a id="p21"></a>

## 21 · Familias de ROCA y hora de inicio

Mantener tres productos conceptuales con objetivos y evidencias independientes. ROCA Lluvia se verifica con precipitación local. ROCA Tormentas se verifica con una definición explícita de tormenta en punto o área. ROCA Granizo necesita eventos confirmados en superficie. Un mismo modelo puede explorar varios horizontes siempre que se evalúen por separado.

### 21.1 Escalera de experimentos

| Experimento | Cambio respecto de la base | Qué debe responder |
|---|---|---|
| E0 | Climatología por temporada y horario solo con entrenamiento | ¿Cuánto explica la frecuencia local? |
| E1 | Persistencia, proveedor y regla simple de código WMO según objetivo | ¿Qué consigue una alternativa barata? |
| E2 | Modelo base reentrenado con objetivos y tiempos corregidos | ¿Qué aporta el aprendizaje con datos actuales? |
| E3 | Trayectoria futura de la misma emisión | ¿Mejora el inicio cuando aún está seco? |
| E4 | Revisiones y corrección estadística | ¿Los errores recientes contienen señal? |
| E5 | Estaciones regionales y radiación | ¿Hay ventaja local adicional? |
| E6 | Ensambles o WRF por separado | ¿Aportan distribución o señal espacial? |
| E7 | Perfil vertical | ¿Mejora la identificación de episodios convectivos? |
| E8 | Radar, GLM y ABI de a uno | ¿Mejora la anticipación útil después de considerar latencia? |

Comenzar por una regresión logística regularizada y un modelo de árboles de referencia. Evaluar el valor de los datos antes de ampliar algoritmos. Mantener fijos los cortes, la población y el método de calibración durante cada comparación. Hacer dos informes, uno para casos comunes y otro para todas las oportunidades reales, contando la pérdida de servicio por fuente faltante.

### 21.2 Tiempo hasta la primera lluvia

Como segunda versión, probar riesgo condicional en intervalos discretos. Para cada emisión inicialmente seca generar una fila por tramo hasta el primer inicio observado o hasta el fin de la cobertura confiable. Cada fila contiene las variables conocidas al emitir y el horizonte del tramo. Eliminar del conjunto en riesgo los intervalos posteriores al primer evento. Censurar cuando se pierde la observación sin marcar el futuro como seco.

Si `h_k` es la probabilidad de inicio en el tramo k condicionada a que no haya comenzado antes, la supervivencia es el producto acumulado de `1 − h_k`. No aplicar esta fórmula a probabilidades horarias marginales independientes de un proveedor.

```python
from math import isfinite

def distribucion_inicio(riesgos_condicionales):
    sigue_seco = 1.0
    resultado = []
    for k, h in enumerate(riesgos_condicionales, start=1):
        if h is None or not isfinite(h) or not 0 <= h <= 1:
            raise ValueError("Riesgo condicional inválido")
        p_inicio_tramo = sigue_seco * h
        sigue_seco *= 1 - h
        resultado.append((k, p_inicio_tramo, 1 - sigue_seco))
    return resultado, sigue_seco
```

Pruebas sintéticas con riesgos 0,2 y 0,5. La probabilidad del primer inicio en el segundo tramo es 0,4. La acumulada a dos tramos es 0,6. La suma de primeras ocurrencias y supervivencia final debe ser 1, dentro de tolerancia numérica. Para ventanas anidadas de la misma emisión respetar `P(1h) ≤ P(3h) ≤ P(6h)`. Verificar calibración en cada plazo.

### 21.3 Analizar regímenes antes de entrenar especialistas

Separar tarde cálida y húmeda, ingreso de aire frío, tormenta nocturna, precipitación estratiforme, convección aislada, sistemas organizados y alta inestabilidad con inhibición fuerte. Documentar si cada categoría se conoce al emitir o se asignó luego mediante análisis del evento. Una clasificación retrospectiva sirve para explicar errores. No puede decidir qué modelo usar en vivo si requiere observaciones futuras.

<a id="p22"></a>

## 22 · Evaluación estadística y utilidad para el vecino

### 22.1 Diseño temporal

1. Ordenar por corte y disponibilidad. Mantener una etiqueta por decisión verificable. Restringir las entradas al estado de conocimiento de cada corte.
2. Definir varios bloques de entrenamiento creciente o móvil, calibración posterior y validación posterior a la calibración. En cada uno ajustar imputación, escalado y selección de variables únicamente con datos permitidos.
3. Purgar filas cuya ventana objetivo cruce el inicio del siguiente bloque. Para entrenar como se habría hecho en una fecha, exigir que las etiquetas ya hubieran madurado entonces. Usar fechas reales, no solo número de filas.
4. Evitar que el mismo episodio quede repartido entre bloques. Las filas superpuestas de una tormenta están relacionadas. Para grupos espaciales agrupar además zonas afectadas por el mismo sistema.
5. Seleccionar variables, familias, hiperparámetros, calibrador y umbral usando validación. Una vez decidido el protocolo, reservar un período posterior sin consultar para la prueba final.
6. Después de revisar esa prueba, tratarla como evidencia pasada. La siguiente ronda necesita un período nuevo o predicciones en paralelo aún no evaluadas.

```text
Bloque 1   entrenar A      | calibrar B | validar C
Bloque 2   entrenar A+B    | calibrar C | validar D
Bloque 3   entrenar A+B+C  | calibrar D | validar E
Final      protocolo congelado          | prueba F reservada
```

Los bloques son ilustrativos. Insertar purgas en cada frontera. Si no hay positivos suficientes para calibrar o comparar una métrica, informar el tamaño de muestra y ampliar el período. No sustituir una métrica indefinida por un cero.

### 22.2 Qué calcular

| Métrica | Fórmula o criterio | Precaución |
|---|---|---|
| Brier | Promedio de `(p − y)²` | Usar probabilidades sin redondeo de presentación |
| Brier Skill Score | `1 − Brier_modelo / Brier_referencia` | Mismos casos, mismo objetivo, referencia explícita y denominador positivo |
| Log loss | Penaliza especialmente errores muy seguros | Declarar recorte numérico y base usada |
| Precision | `TP / (TP + FP)` | Qué fracción de avisos acertó |
| Recall | `TP / (TP + FN)` | Qué fracción de eventos se detectó |
| Fracción de avisos falsos | `FP / (TP + FP)` | Distinguirla de la tasa sobre todos los negativos |
| Average precision | Métrica calculada por `average_precision_score` | Etiquetarla como AP. No intercambiarla sin aclaración con área trapezoidal PR |
| ROC-AUC | Capacidad de ordenar positivos sobre negativos | No equivale a porcentaje de aciertos |
| Calibración | Promedio predicho y observado por rango, con conteos | Revisar rangos poco frecuentes además del ECE global |
| Cobertura operativa | Emisiones publicadas a tiempo / decisiones previstas | Una ausencia de modelo reduce cobertura |
| Cobertura de verificación | Casos evaluables / oportunidades del estudio | Desglosar motivos de desconocido |
| Anticipación | Inicio observado menos primera publicación útil | Reportar distribución, eventos perdidos y falsas alarmas |

Recalcular la referencia de Brier en cada conjunto evaluado con probabilidades de referencia aprendidas del pasado. En el código de entrenamiento aparece un denominador calculado con `y_test` que también se pasa al informe de validación. Corregirlo evita mezclar poblaciones. Para la calibración, guardar cantidad de ejemplos, positivos, media pronosticada y frecuencia observada de cada rango. Comparar calibradores simples antes de adoptar uno flexible con pocos eventos.

### 22.3 Emparejar avisos con episodios

Definir antes del ensayo qué umbral de decisión se usa, durante cuánto tiempo persiste un aviso, qué zona cubre y qué intervalo predice. Agrupar avisos consecutivos del mismo fenómeno y política en un episodio de aviso. Emparejar solo cuando zona y ventana cubren el inicio observado. No conceder crédito a una señal antigua ya vencida.

- Informar fracción de episodios anticipados al menos 30, 60, 120 y 180 minutos, usando todos los episodios verificables en el denominador.
- Informar mediana y dispersión de la anticipación de los detectados, junto con la cantidad de omitidos. Cuando solo se conoce un intervalo de inicio, propagar ese intervalo en lugar de inventar un minuto.
- Contar avisos sin episodio solo si hubo observación suficiente. Medir además tiempo total bajo recomendación, porque una señal encendida todo el día puede aparentar gran anticipación.
- Calcular incertidumbre de las diferencias mediante remuestreo pareado de bloques de días o episodios completos, preservando días secos. Si quedan pocos grupos, declarar evidencia insuficiente.
- Revisar errores por zona, temporada, hora, condición inicial, antigüedad de fuente y disponibilidad. Conservar ejemplos de aciertos, falsos positivos y sorpresas sin aviso.

<a id="p23"></a>

## 23 · MLflow, paridad y operación en paralelo

### 23.1 Inventario de modelos

La web obtiene predicciones generadas en [forecast_current.py](src/clima_vm/gold/forecast_current.py#L13) con `clima_vm.gold.tormenta_prob_3h@prod`. [ROCA v3.1](src/clima_vm/ml/train_roca_v3.py#L41) se registra en `clima_vm.gold.roca_tormentas_3h`. Son dos modelos registrados diferentes. El alias `challenger` de uno no cambia el otro. Confirmar en Unity Catalog la versión efectiva antes de atribuir resultados.

1. Exportar en el momento autorizado un inventario de modelos, versiones numéricas, alias, firma, ejecución, datos y función de predicción. Conservar el código que permita reproducir la versión de 46 variables mencionada en seguimiento. El script actual se centra en 22.
2. Resolver el alias una vez al inicio de cada lote y cargar exactamente esa versión numérica. Guardar tanto la referencia solicitada como la resuelta y el identificador de ejecución.
3. Comprobar el orden de clases y seleccionar la probabilidad de la clase positiva explícitamente. Probar la ruta de carga efectiva. Si se declara una firma de `predict_proba`, verificar que cualquier interfaz alternativa de servicio entregue probabilidades y las mismas dimensiones.
4. Construir un lote de paridad con casos completos, faltantes, medianoche, viento norte y primera hora de una captura. Confirmar igualdad de columnas, orden, tipos, unidades, significado y resultado dentro de tolerancia predefinida.
5. Ejecutar candidato en paralelo, conservar sus pronósticos y mantener la aplicación usando la versión estable. Si falla el candidato, registrar el incidente y continuar con el producto válido.

### 23.2 Registro mínimo de cada experimento

| Grupo | Información |
|---|---|
| Código | Revisión Git, dependencias, semilla, versión de transformación, firma y parámetros |
| Datos | Versiones Delta, manifiesto, cobertura, estaciones, modelos de origen, distribución de faltantes |
| Diseño | Inicio y fin de cada bloque, fecha de corte, purga, etiqueta, elegibilidad y criterios de evento |
| Resultados | Métricas por horizonte, muestras, episodios, calibración, costos, latencia y fallos |
| Artefactos | Predicciones fuera de muestra, curvas, intervalos, ejemplos de error y decisión justificada |

Una versión de Delta puede dejar de ser recuperable al cambiar la retención. Conservar un manifiesto reproducible de fuentes y transformaciones, y un conjunto de control pequeño permitido. Evaluar retención y espacio antes de guardar muchas copias.

### 23.3 Criterio de promoción y vuelta atrás

Acordar antes del ensayo qué mejora mínima vale el cambio y qué sacrificios de falsas alarmas, latencia y cobertura se aceptan. Congelar esos criterios. Si la ventaja está dentro de la incertidumbre, conservar la opción simple. No promover automáticamente al final del entrenamiento.

Con autorización, guardar versión anterior, paquete de variables, política de decisión y última publicación íntegra antes de cambiar el modelo. Ante incompatibilidad o degradación, restaurar el conjunto compatible completo, comprobar un caso conocido y generar una publicación nueva. Conservar el historial original de ambas versiones y documentar el incidente.

---

<a id="p24"></a>

## 24 · Web, avisos y dashboard

### 24.1 Primera corrección visible

Empezar por [el servidor](scripts/serve_weather.py#L231) y [la presentación de zonas](web/app.js#L529). Separar la salud de la consulta, la antigüedad de los datos y el resultado meteorológico.

| Resultado | Presentación | Control |
|---|---|---|
| Consulta válida y aviso vigente aplicable | «Aviso vigente del SMN» con enlace, emisión y zona | Validar geometría, vigencia y fecha de consulta |
| Consulta válida y completa sin aviso aplicable | «Sin avisos activos verificados para esta zona» | Solo durante la vigencia de la verificación |
| Error, datos vencidos, respuesta incompleta o geometría incierta | «No pudimos verificar los avisos para esta zona» | Mostrar última comprobación y enlace oficial |
| Aviso conocido todavía vigente y falla la actualización | Conservar aviso identificado y advertir que no se pudo actualizar | Nunca extender el vencimiento original ni afirmar que no hay novedades |

Si la consulta falla, evitar convertir el resultado en `[]` sin indicador de error. Registrar última consulta, último éxito, último cambio de contenido y edad del fenómeno. `Cache-Control: no-store` en HTTP no invalida la caché interna de Python. Implementar vencimiento por producto y bloquear actualizaciones simultáneas duplicadas.

### 24.2 Una política de presentación

- Mantener probabilidad, evidencia de intensidad y ACP en campos distintos. El texto de una tormenta fuerte solo puede apoyarse en evidencia de severidad identificada. No atribuirlo a la probabilidad de cualquier TS.
- Definir `policy_version` y una regla compartida para tarjetas, gráfico, barra, puntos y leyenda. Verificar 19,9, 20, 39,9, 40, 42, 44,9 y 45 % como casos de frontera del comportamiento actual. Los umbrales definitivos se eligen en validación.
- Separar «ahora observado», «modelo para la hora seleccionada» y «durante las próximas horas». Si se selecciona mañana, evitar el texto relativo a «ahora».
- Conservar `inicio_hora_precipitacion_local` de [Silver](src/clima_vm/silver/forecast_hourly.py#L75) en Gold y la publicación. Para 10–11 usar el acumulado terminado a las 11. Para el total del día incluir la franja que termina a las 00 del siguiente día y excluir la que termina a las 00 del día actual.
- Mostrar faltantes como «sin dato» y acumulados parciales con cobertura. Una temperatura puntual y un acumulado pueden compartir marca final sin describir la misma duración.
- El mapa debe indicar «punto de referencia dentro del área del aviso» cuando se trata de un marcador. Un polígono de ACP no describe epicentro, trayectoria ni certeza de impacto en todo el barrio.
- Al recuperar el foco de la pestaña, al cambiar de día y al restablecer conexión volver a comprobar hora, vigencia y versión del paquete. Una pantalla abierta durante horas también puede quedar vencida.

### 24.3 Dashboard y aplicación sobre las mismas definiciones

Crear vistas lógicas para la emisión vigente, próximas horas, día local y evaluaciones maduras. Usar nombres totalmente calificados o contexto de catálogo explícito. Recortar antes de agregar. Un máximo de probabilidades de ventanas solapadas se etiqueta «mayor probabilidad entre las ventanas consultadas». No es la probabilidad del día completo.

Compartir período, filtro de zona y versión de objetivo entre web y dashboard. Si la tabla web muestra doce casos recientes, identificar si su indicador corresponde a esos doce o a todo el histórico. Mostrar cantidad de observaciones, eventos y cobertura junto al Brier.

<a id="p25"></a>

## 25 · Publicación gratuita por etapas

**Punto recomendado para la primera beta** después de la entrega 13, siempre que se hayan resuelto vigencia, cobertura, atribución, validación y autorización. No hace falta esperar a completar granizo. Si la evidencia del modelo es insuficiente, comunicar el pronóstico atribuido al proveedor, mantener ROCA como experimental o en paralelo y explicar sus límites.

```text
Gold validada → exportación pequeña → paquete versionado → manifiesto vigente
                                                           ↓
                                                web estática pública
```

### 25.1 Empezar localmente

1. Generar un paquete con campos públicos permitidos. Excluir referencias internas del warehouse, perfil, identificadores personales, credenciales, trazas de errores y datos privados. [El servidor actual](scripts/serve_weather.py#L250) incluye metadatos útiles para desarrollo que no hacen falta en la exportación.
2. Para el primer piloto alcanza un solo archivo autocontenido. Cuando crezca, separar `pronostico.json`, `zonas.json`, `avisos.json`, `estado.json` y `metricas.json` bajo una versión única.
3. Validar esquema, tiempos, zona, existencia de archivos, hashes y consistencia. Publicar el manifiesto al final. Si se interrumpe el proceso, conservar la referencia a la versión anterior con su caducidad original.
4. Comprobar el paquete en una página local con el SQL Warehouse desconectado. Moverse entre zonas o recargar la página no debería generar ninguna consulta adicional.
5. Cuando se autorice evaluar alojamiento, revisar condiciones vigentes de alternativas estáticas gratuitas, por ejemplo GitHub Pages o Cloudflare Pages. Verificar tamaño, frecuencia de publicación, transferencia, licencia de mapas y permiso de redistribución. No hacer público el repositorio de trabajo para servir la aplicación.

Ejemplo de contrato sintético para probar el caso de una fuente no verificable. Los horarios son ilustrativos y no representan una publicación efectuada.

```json
{
  "schema_version": 1,
  "publication_id": "ejemplo-local-001",
  "published_at_utc": "2026-12-12T17:00:00Z",
  "location_id": "villa_mercedes_centro",
  "forecast": {
    "status": "unavailable",
    "probability": null,
    "window_start_utc": "2026-12-12T17:00:00Z",
    "window_end_utc": "2026-12-12T20:00:00Z"
  },
  "smn_acp": {
    "status": "unverified",
    "last_success_at_utc": null,
    "active_notices": null
  }
}
```

### 25.2 Producto gradual

- **Beta mínima.** Carga rápida en celular, sin usuario obligatorio, zona representada, intervalo de lluvia, hora de actualización, advertencias oficiales y fuente.
- **Segunda entrega.** Selector de regreso, explicación basada en variables reales, historial con denominadores, instalación PWA y modo sin conexión con advertencia de vencimiento.
- **Más adelante.** Reportes voluntarios, animación de secuencias de radar con licencia compatible y notificaciones opcionales. Probar primero sin enviar a usuarios. Definir deduplicación, retiro del consentimiento y cancelación cuando los datos caduquen.

La web es un complemento de consulta. Enlazar al [Servicio Meteorológico Nacional](https://www.smn.gob.ar/) y mantener diferenciados sus avisos. No ofrecer continuidad garantizada con infraestructura gratuita.

<a id="p26"></a>

## 26 · Laboratorio de tormentas

**Primero una tabla SQL, después una pantalla.** Crear un registro por instante de corte con la última captura admisible, observaciones disponibles, predicción de cada candidato, avisos recibidos, cobertura y decisión que habría tomado la aplicación. Completar por separado la evidencia conocida al finalizar el caso.

| Control | Comportamiento esperado |
|---|---|
| Fecha y selector horario | Cambiar el corte aplica la misma restricción a todos los paneles |
| Modo «lo que se sabía» | Oculta observaciones y correcciones posteriores |
| Modo «resultado posterior» | Muestra la verdad consolidada, hora de llegada y fuentes |
| Comparación de modelos | Misma población, versión y ventana identificadas |
| Mapa y línea temporal | Posición real de estaciones, zonas y resolución de grillas |
| Informe de errores | Primera señal útil, avisos fallidos, omisiones y desfases de dato |

Para la primera versión usar el caso del capítulo 03. Preparar un informe posterior por episodio con cinco respuestas. ¿Qué vio el usuario? ¿Qué ocurrió y dónde? ¿Cuánto antes hubo señal? ¿Qué parte del error provino de captura, geografía, modelo o interfaz? ¿Qué hipótesis concreta se probará con otros días?

Convertir hallazgos repetidos en pruebas de regresión. No ajustar umbrales para que un único temporal famoso quede bien predicho.

---

<a id="p27"></a>

## 27 · Plan de pruebas

Utilizar primero las herramientas existentes del proyecto. Separar funciones puras que se pueden probar localmente de pruebas de integración que requieran Spark, Delta o Unity Catalog. No crear sesiones remotas al importar pruebas unitarias. Usar muestras sintéticas rotuladas para casos extremos y recortes reales autorizados para regresión.

| ID | Entrada o fallo provocado | Qué comprobar |
|---|---|---|
| T01 | Configuración sin destino o destino ajeno | Rechazo antes de escritura |
| T02 | Doble ingesta de un mismo contenido | Hash conservado, intentos diferenciados y resultado sin duplicados |
| T03 | Corte entre escritura Silver y registro de éxito | Reintento recupera el lote sin alterar los valores |
| T04 | ZIP roto o formato cambiado | Rechazo trazable, sin ceros inventados |
| T05 | ZIP válido sin Reynolds | Ausencia de estación registrada y demás estaciones preservadas |
| T06 | Tres horarios distintos en un boletín | Cada fila mantiene su propia hora y fecha |
| T07 | Tormenta sin precipitación o lluvia anterior | Negación e intervalo interpretados correctamente |
| T08 | Reporte SPECI a las 14:18 | Cuenta para el futuro de las 14, sin retrocederlo a la hora base |
| T09 | Falta la hora 15 entre 14 y 16 | El retardo de una hora a las 16 queda faltante |
| T10 | TS a las 14 y estado activo | Fuera de la cohorte de inicio a las 14 |
| T11 | TS a las 17 y corte a las 14 | Positivo en `(14,17]` |
| T12 | TS a las 17:01 | Fuera de esa ventana de tres horas |
| T13 | Últimas horas del dataset sin futuro completo | Pendientes o desconocidas según cobertura y madurez |
| T14 | Corrección recibida mañana | Nueva evaluación sin modificar publicación original |
| T15 | Dos zonas, modelos o miembros comparten hora | Se preservan claves sin producto cartesiano accidental |
| T16 | Dos barrios comparten grilla | Etiqueta de resolución común y sin duplicar evidencia independiente |
| T17 | Intervalo de 23 a 02 con lluvia solo entre 00 y 01 | Acumulación única, asignación al día correcto |
| T18 | Tres mediciones móviles superpuestas | No sumar varias veces el mismo período |
| T19 | Viento desde 359° a 1°, calma y dirección ausente | Giro mínimo, calma diferenciada y faltante explícito |
| T20 | Cuatro acumulados horarios consecutivos de 1 mm | Últimas tres franjas completas dan 3 mm |
| T21 | Corrida inicializada pero aún no publicada | Excluida del corte |
| T22 | Cambio de esquema v1 a v2 | Lectura histórica v1 intacta y contrato v2 comprobado |
| T23 | Igual entrada a entrenamiento e inferencia | Paridad de variables, orden, unidades y resultado |
| T24 | Modelo devuelve NaN, valor fuera de rango o columnas invertidas | Bloqueo o corrección explícita según firma, nunca publicación silenciosa |
| T25 | Cambio de alias durante un lote | Cada predicción conserva una misma versión numérica resuelta |
| T26 | Polígono inválido, en borde o solo mención departamental | Resultado espacial y grado de certeza explícitos |
| T27 | Más de diez avisos nacionales simultáneos | Aviso local recuperado antes del límite |
| T28 | Feed vacío, repetido, caído o vencido | Estados diferenciados y antigüedad correcta |
| T29 | Pestaña en segundo plano durante el vencimiento | Actualiza vigencia sin recarga manual |
| T30 | Probabilidad 42 % y regla base baja | Política única coherente entre componentes |
| T31 | Interrupción al subir un paquete | Última versión íntegra y vencimiento original |
| T32 | Visitantes cambian de zona y recargan | Cero consultas al warehouse por visitante |
| T33 | Hora futura en una variable observada | Falla el control de disponibilidad |
| T34 | Cien emisiones de una misma tormenta | Un solo episodio para anticipación |
| T35 | Medio replica la misma noticia | Varias referencias, un evento corroborable |
| T36 | Un período sin imágenes o descargas GLM | Cobertura insuficiente, distinta de cero actividad |

**Primera tanda recomendada.** T01 para aislamiento, T28–T30 y T17 para la interfaz, T02 y T14 para emisiones, T09–T13 y T20 para objetivos. El resto se agrega con la implementación correspondiente. No hace falta escribir 36 pruebas antes de ver el primer avance.

### Consultas de control

```sql
-- Confirmar granularidad y huecos de la serie actual de una ubicación.
-- Al ampliar el histórico, agrupar por ubicación y serie.
SELECT MIN(hora_valida_utc) AS comienzo,
       MAX(hora_valida_utc) AS fin,
       COUNT(*) AS filas,
       COUNT(DISTINCT hora_valida_utc) AS horas_distintas,
       COUNT(*) - COUNT(DISTINCT hora_valida_utc) AS exceso_filas,
       TIMESTAMPDIFF(HOUR, MIN(hora_valida_utc), MAX(hora_valida_utc)) + 1
          - COUNT(DISTINCT hora_valida_utc) AS horas_faltantes
FROM clima_vm.gold.dataset_tormentas_horario
```

```sql
-- Localizar discontinuidades sin asumir que tres filas son tres horas.
WITH horas AS (
  SELECT DISTINCT hora_valida_utc AS t
  FROM clima_vm.gold.dataset_tormentas_horario
  WHERE hora_valida_utc IS NOT NULL
), pares AS (
  SELECT t, LAG(t) OVER (ORDER BY t) AS anterior FROM horas
)
SELECT anterior, t, TIMESTAMPDIFF(HOUR, anterior, t) - 1 AS faltantes
FROM pares
WHERE t > anterior + INTERVAL 1 HOUR
ORDER BY t
```

```sql
-- Diagnóstico de la definición vieja. Medir antes de corregirla.
SELECT COUNT_IF(y_tormenta_prox_3h = 1) AS positivas,
       COUNT_IF(y_tormenta_prox_3h = 1 AND y_tormenta_hora = 1) AS ya_activas,
       COUNT_IF(y_tormenta_prox_3h = 1 AND y_tormenta_hora = 0) AS sin_ts_inicial
FROM clima_vm.gold.dataset_tormentas_horario
```

Para comparar antes y después, conservar versiones o instantáneas identificables. Un recuento diferente del informe original puede deberse a una actualización posterior. Verificar nulos en la clave de tiempo por separado. Estas consultas son propuestas de lectura para cuando corresponda utilizar cómputo.

<a id="p28"></a>

## 28 · Operación con USD 0 y respuesta ante incidentes

### 28.1 Presupuesto técnico

Databricks Free Edition tiene cuotas de uso, salida a internet restringida, un máximo de cinco tareas concurrentes de Jobs por cuenta según la documentación consultada, y aplicaciones que se detienen tras 24 horas. La cuota puede dejar el cómputo temporalmente indisponible. Consultar las [limitaciones oficiales](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) antes de cambiar frecuencia o arquitectura.

Open-Meteo limita el uso gratuito a fines no comerciales y aplica cuotas. Sus [condiciones](https://open-meteo.com/en/terms) indican mantenerse por debajo de 10.000 llamadas diarias, 5.000 por hora y 600 por minuto. La [página de cómputo de llamadas](https://open-meteo.com/en/pricing) explica que más de diez variables o más de dos semanas pueden computar varias unidades. Mantener atribución y registrar transformaciones. No depender de pruebas gratuitas con vencimiento, facturación por exceso o tarjetas.

| Fuente | Punto de partida | Decisión antes de acelerar |
|---|---|---|
| Open-Meteo | [Job cada 3 horas](resources/clima_vm_open_meteo.job.yml), 8 corridas teóricas por día | Medir si cada captura trae una nueva corrida útil |
| SMN | [Job horario al minuto 05](resources/clima_vm_smn.job.yml), 24 corridas teóricas por día | Medir puntualidad y edad por producto |
| ACP | Hoy comparte job horario | Evaluar una consulta liviana más frecuente solo si está permitida y aporta anticipación |
| REM | Una estación en piloto | Probar 15–30 min únicamente si hay actualizaciones reales y se permite |
| WRF y modelos individuales | Por corrida nueva | Detectar disponibilidad sin descargar plazos innecesarios |
| Radar y GOES | Episodios acotados | Medir bytes, demora, almacenamiento, permisos y beneficio |
| Noticias | Manual o diario si se admite | Deduplicar por URL y revisión |
| Entrenamiento | Bajo demanda | Reentrenar por evidencia nueva, cambio de contrato o deriva verificable |

Con las definiciones actuales de tres tareas Open-Meteo y cinco SMN, un solo entorno operando sin fallos tendría 8 × 3 + 24 × 5 = **144 ejecuciones de tareas por día**. Esta cifra teórica no representa concurrencia, consumo real ni llamadas a API. Revisar tiempos de inicio de tareas, reintentos y diferencias entre configuración y ejecución efectiva. Si la sobrecarga de arranque domina, medir la opción de agrupar pasos relacionados conservando controles internos y capacidad de recuperación.

### 28.2 Panel de salud y fallos

| Incidente | Qué mostrar o hacer | Recuperación |
|---|---|---|
| HTTP 429 o indisponibilidad temporal | Estado degradado, reintentos acotados con espera creciente y respeto a la indicación del proveedor | Retomar pendientes sin tormenta de solicitudes |
| Datos iguales durante varias consultas | Separar último éxito de último cambio | Comprobar marca del proveedor y frecuencia normal antes de declarar falla |
| Contrato roto | Cuarentena y causa por campo | Actualizar parser versionado y repetir solo entradas afectadas |
| Falta una fuente opcional | Modelo alternativo previamente validado o producto parcial claramente indicado | Registrar qué versión se usó y por qué |
| Cuota agotada o cómputo detenido | Servir última versión íntegra hasta vencimiento, luego modo histórico | Recuperar primero capturas principales, después evaluación y experimentos |
| Publicación vencida | Ocultar recomendaciones actuales, mostrar hora de la última y acceso al SMN | Verificar origen, procesamiento y distribución por separado |
| Cambio de distribución | Revisar nulos, unidades, grilla, temporada y modificación del proveedor | Comparar contra historia equivalente antes de decidir reentrenar |

Registrar por producto p50 y p95 de demora, tasa de éxito, edad del último dato, porcentaje de intervalos útiles, bytes, tiempo de ejecución, lotes pendientes y casos rechazados. Definir vencimientos por producto a partir de su utilidad y retrasos medidos. Un dato que llega siempre tarde puede ser útil para reconstruir y quedar excluido del pronóstico en vivo.

**Plan de contingencia gratuito.** Si se autoriza y la política de la fuente lo permite, una PC disponible puede reunir capturas pequeñas y transferir lotes con trazabilidad a Databricks, como antecedente del radar manual. Documentar cuándo estuvo apagada y qué intervalos se perdieron. Evitar sustituir un servicio gratuito por infraestructura que exija funcionamiento permanente o costos ocultos.

---

<a id="p29"></a>

## 29 · Fichas de trabajo para avanzar de a poco

El número de cada entrega coincide con el [orden inicial](#p01). Elegir la primera pendiente con sus dependencias resueltas. Si una investigación se bloquea por disponibilidad o cuotas, documentarla como bloqueada y continuar solo con una entrega independiente autorizada. Un experimento que demuestra que una fuente no aporta valor también es un resultado útil.

### Hito A · Confiar en lo que se ve

**01 · Aislar desarrollo.** Sin dependencias. Leer [07](#p07).  
- [ ] Inventariar escrituras y resolver nombres por ambiente. Limitar la primera modificación al control de destinos.
- [ ] Probar T01 y revisar horarios declarados. Conservar la lista de destinos como evidencia.

**Parar acá** si cualquier prueba escribe en producción. Dejar para después el rediseño de los jobs y la creación masiva de tablas.

**02 · Corregir la web en tres sesiones.** Depende de 01. Leer [24](#p24).  
- [ ] Sesión A. Hacer distinguibles feed vacío, fallo y respuesta vencida. T28 y T29.
- [ ] Sesión B. Corregir intervalos, medianoche y cobertura de los acumulados. T17.
- [ ] Sesión C. Unificar política de riesgo, quitar severidad inferida y filtrar avisos locales antes de limitar. T27 y T30.

**Salida.** Una demostración local con una fuente caída y una fecha que cambia. Todavía no publicar.

**03 · Congelar una predicción.** Depende de 01. Leer [03](#p03) y [04](#p04).  
- [ ] Recuperar una captura del caso real y definir decisión, modelo numérico y ventana.
- [ ] Insertar en desarrollo una emisión identificada como reconstrucción. Repetirla y añadir la captura posterior.
- [ ] Separar la evidencia de publicación real. Verificar T02, T14 y T25.

**Salida.** Explicar por qué una captura de la noche no cambia un pronóstico de la mañana. A partir de aquí, si se autoriza la operación, iniciar el registro prospectivo con el modelo vigente, incluso mientras se mejora la evaluación.

### Hito B · Medir con una regla justa

**04 · Ordenar horarios y geografía.** Depende de 03. Leer [09](#p09).  
- [ ] Ejecutar cuando se autorice los tres diagnósticos de [27](#p27). Obtener horas distintas, huecos y casos activos.
- [ ] Implementar grilla horaria para una ubicación. Después añadir una segunda ubicación de prueba. T09, T15, T16 y T20.

**Salida.** Explicar la diferencia entre tres horas, tres filas y tres acumulados. Diferir el mapa por barrios hasta validar resolución.

**05 · Construir la primera etiqueta corregida.** Depende de 04. Leer [08](#p08).  
- [ ] Comenzar solo con inicio de tormenta a tres horas en SAOR. Mantener la etiqueta anterior para comparar.
- [ ] Contar por separado activos, elegibles, positivos, negativos, desconocidos y pendientes. T08–T13.

**Salida.** Revisar manualmente ventanas con y sin huecos. No entrenar todavía variantes de seis horas.

**06 · Evaluar un único candidato.** Depende de 03 y 05. Leer [22](#p22) y [23](#p23).  
- [ ] Crear cohortes temporales y referencias. Separar ACP de observación y horas de episodios.
- [ ] Probar un modelo simple, verificar paridad y guardar las predicciones fuera de muestra. T23, T24, T33 y T34.
- [ ] Reservar un bloque nuevo para evaluación final. No consumirlo en cada iteración.

**Salida.** Un informe con anticipación, falsas alarmas, calibración, tamaño de muestra y cobertura. No mover `@prod`.

### Hito C · Obtener observaciones mejores

**07 · Hacer incremental una sola tarea.** Depende de 01 y 03. Leer [06](#p06).  
- [ ] Migrar primero Silver de Open-Meteo. Comparar contra el resultado completo en un lote pequeño.
- [ ] Simular reintento, interrupción y llegada tardía. T02–T04 y T22. Repetir luego el patrón en SMN.

**Salida.** Igual resultado y menos datos reprocesados en una segunda ejecución. Registrar la medición real.

**08 · Recuperar observaciones regionales.** Depende de 04 y 07. Leer [10](#p10) y [11](#p11).  
- [ ] Primero, extraer estaciones del ZIP ya disponible y probar las negaciones. T05–T07.
- [ ] Después, probar METAR de tipos 3 y 4 en intervalos pequeños. Verificar reloj y deduplicación. T08.

**Salida.** Un cuadro por estación con primera y última fecha, cantidad de reportes, faltantes, antigüedad y episodios nuevos. El piloto METAR puede cerrarse sin ampliar la ingesta si no se observan SPECI útiles.

**09 · Incorporar REM en escalones.** Depende de 04 y 07. Leer [12](#p12).  
- [ ] Piloto con 42. Identificar semántica de lluvia y radiación. Probar T18.
- [ ] Solo tras verificar el contrato, agregar 60 y 88. Evaluar 12 y 13 por separado cuando se necesite señal regional.

**Salida.** Una serie de lluvia local con ventanas verificables. Si el acceso automático no es viable, registrar el bloqueo y mantener un producto de estación identificado con precisión.

**10 · Empezar la hemeroteca.** La clasificación manual puede empezar después de 04, sin esperar a REM. Leer [18](#p18).  
- [ ] Revisar primero dos episodios con fuentes diferentes. Después, ampliar al resto.
- [ ] Probar la separación entre fecha periodística y evento, y T35. Medir zonas con cobertura insuficiente.

**Salida.** Catálogo consultable con procedencia y calidad. Dejar para más adelante la automatización y el clasificador de piedra.

### Hito D · Entregar una respuesta útil para el paraguas

**11 · Recuperar una corrida identificada.** Depende de 04 y 07. Leer [13](#p13).  
- [ ] Una ubicación, un modelo, dos corridas, una hora objetivo común. T21.
- [ ] Documentar qué disponibilidad es real y cuál estimada. Si el archivo retrospectivo falla, buscar el equivalente en capturas propias.

**12 · Probar una trayectoria futura.** Depende de 06 y 11. Leer [16](#p16).  
- [ ] Elegir máximo de CAPE, lluvia prevista por tramo y hora del pico. Verificar cada entrada a mano.
- [ ] Comparar E2 contra E3 con casos comunes. T23 y T33. Ampliar solo si mejora la pregunta buscada.

**13 · Primera versión de ROCA Lluvia.** Depende de 06, 09 y una trayectoria verificable de 11–12. Leer [14](#p14), [21](#p21) y [25](#p25).  
- [ ] Empezar con 3 h y salidas inicialmente secas. Construir referencia del proveedor equivalente o declarar que no está disponible.
- [ ] Informar salidas con lluvia sorpresiva, paraguas innecesarios y cobertura. Añadir el subconjunto soleado cuando haya radiación útil.
- [ ] Probar un paquete público exclusivamente en local. T31 y T32. Evaluar después si están dadas las condiciones para solicitar una beta.

**Salida del hito.** Un usuario puede entender qué intervalo se pronostica, cuándo se actualizó y dónde se pudo verificar. Es válido quedarse en este hito mientras se reúnen eventos. Publicar requiere autorización propia.

### Hito E · Investigar una mejora por vez

| Entrega | Depende de | Primer experimento | Cuándo dejarlo en pausa |
|---|---|---|---|
| 14 · Corrección local | 08, 09, 11, 13 | Un residuo de temperatura y una revisión de lluvia por separado | Si mezcla horarios o desaparece la ventaja al controlar la edad |
| 15 · Ensambles | 11, 13 | Un modelo y una ventana de 3 h con miembros completos | Si la fuente no permite resolver ese intervalo o consume demasiada cuota |
| 16 · Perfil vertical | 06, 11 | Una cizalladura y altura de congelación con pruebas físicas | Si no hay niveles o unidades compatibles |
| 17 · WRF-SMN | 07, 11, 13 | Un archivo, dos puntos y un control manual de precipitación | Si no se puede verificar actualidad, geografía o costo |
| 18A · Radar | 04, 07 | Una secuencia corta del mismo evento. Revisar T36 | Si faltan hora, georreferencia o permiso de automatización |
| 18B · GOES | 04, 07 | Primero GLM, luego ABI como ensayo independiente. T36 | Si faltan cobertura, calidad o capacidad de procesamiento |
| 19 · Movimiento | 18A con cuadros válidos | Comparar persistencia y traslación simple | Si los cuadros son demasiado espaciados o el movimiento no es estable |
| 20 · Granizo | 06, 10, 16 y evidencia local suficiente | Separar ambiente, detección y superficie. Probar solo con observaciones independientes | Si faltan negativos verificables o eventos para calibrar por zona |

La investigación de granizo puede continuar como análisis de casos aunque no sea posible producir un porcentaje público. La utilidad de ROCA Lluvia y la continuidad de la plataforma tienen prioridad frente a nuevas fuentes experimentales.

### Plantilla para cerrar cada sesión

Copiar la siguiente ficha al seguimiento cuando se implemente una entrega. La primera tarea pendiente que tenga dependencias resueltas indica por dónde seguir.

```text
Entrega y fecha
Objetivo pequeño de esta sesión
Concepto de ingeniería que queremos poder explicar
Archivos y tablas permitidos
Fuentes usadas y versión de los datos
Prueba que debía fallar antes del cambio
Cambio realizado
Prueba posterior y resultado observado
Filas, faltantes, latencia y consumo medidos
Qué no se pudo verificar
Cómo volver al estado previo
Próxima acción concreta y autorización pendiente
```

**Autoevaluación de Germán.** Antes de cerrar una entrega, intentá explicar qué representa una fila, por qué su clave es única, qué pasa si el job corre dos veces, qué cambia si un dato llega tarde, cómo detectar un fallo y cómo reconstruir lo que se publicó. Si alguna respuesta es incierta, esa es la próxima práctica.

<a id="p30"></a>

## 30 · Mapa de referencias y mantenimiento

### Archivos locales para retomar

| Área | Entradas principales |
|---|---|
| Estado y reglas | [AGENTS](AGENTS.md) · [Continuidad](continue.md) · [Seguimiento](SEGUIMIENTO.md) · [Revisión histórica](REVISION_DATABRICKS.md) |
| Despliegue y ejecución | [Bundle](databricks.yml) · [Job de pronóstico](resources/clima_vm_open_meteo.job.yml) · [Job SMN](resources/clima_vm_smn.job.yml) · [Job ROCA](resources/clima_vm_train_roca_v3.job.yml) |
| Ingestas | [Open-Meteo](src/clima_vm/bronze/open_meteo/forecast.py) · [Histórico](src/clima_vm/bronze/historical/open_meteo_historical.py) · [IEM](src/clima_vm/bronze/historical/iem_metar_saor.py) · [SMN](src/clima_vm/bronze/smn/reports.py) · [Radar](src/clima_vm/bronze/smn/radar.py) |
| Normalización | [Pronóstico](src/clima_vm/silver/forecast_hourly.py) · [Observaciones](src/clima_vm/silver/smn_observations.py) · [ACP](src/clima_vm/silver/smn_acp.py) · [Histórico de entrenamiento](src/clima_vm/silver/historical_storm_dataset.py) |
| Cálculo y modelos | [Gold](src/clima_vm/gold/forecast_current.py) · [Evaluación](src/clima_vm/gold/live_evaluation.py) · [Base](src/clima_vm/ml/train_storm_baseline.py) · [v2](src/clima_vm/ml/train_storm_v2.py) · [ROCA](src/clima_vm/ml/train_roca_v3.py) |
| Consumo | [Servidor](scripts/serve_weather.py) · [Interfaz](web/index.html) · [Lógica web](web/app.js) · [Estilos](web/style.css) · [Dashboard](dashboards/clima_vm_tormentas.lvdash.json) |

### Revisión de fuentes externas antes de activarlas

Los capítulos 10–20 y 28 enlazan las fuentes oficiales, publicaciones científicas y casos periodísticos junto a cada propuesta. Para cada fuente conservar una ficha con proveedor, URL, fecha de consulta, modalidad de acceso, licencia, atribución requerida, redistribución admitida, frecuencia, idioma, zona horaria, variables, unidades, vigencia, acceso desde Free Edition, tamaño medio y alternativa si desaparece.

Revisar las condiciones nuevamente antes de automatizar o publicar. Registrar expresamente «sin verificar» en lo que todavía no se conoce. Los identificadores, líneas del repositorio y límites externos corresponden al momento de esta auditoría.

---

**Definición de éxito.** Poder reconstruir una decisión real de un vecino, demostrar con qué datos se tomó, cuánto antes se comunicó, qué ocurrió en la ubicación verificable y qué aprendizaje dejó el error. Para el primer ciclo alcanza con una estación, una ventana, un modelo y una prueba reproducible.
