# Amazon Reviews 2023 — Plataforma Analítica End-to-End (Línea NoSQL)

**Pipeline Distribuido de Big Data**: Ingesta Reproducible → Lakehouse Medallion (MinIO) → ETL & MLlib (PySpark 3.5) → Persistencia Documental (MongoDB Replica Set `rs0`) → Gobierno y Auditoría de Datos.

**Integrantes del Equipo:**

- Kitzia María Araujo Pérez
- Adair Hernández Valdivia
- Luis Axel Zarate Lozano

---

## 1. Problema Analítico y Preguntas de Investigación

### Pregunta Principal

- **¿Qué factores de producto, temporalidad y verificación de compra determinan la satisfacción del cliente (`rating` 1–5) y la polarización de opiniones en más de 2.1 millones de reseñas de electrodomésticos en Amazon?**

### Preguntas Secundarias

1. **Evolución Temporal y Verificación:** ¿Cómo ha evolucionado el volumen anual de reseñas y la calificación promedio entre 2000 y 2023, y qué efecto tiene la compra verificada (`verified_purchase`) sobre la estabilidad de las calificaciones y la utilidad percibida por otros usuarios?
2. **Segmentación y Desempeño de Catálogo:** ¿Qué categorías y artículos específicos concentran los mayores niveles de satisfacción o rechazo recurrente, y qué perfiles de productos emergen al aplicar agrupamiento no supervisado (_K-Means_)?

### Justificación Big Data (Volumen, Variedad y Velocidad)

- **Volumen (Escala):** **2,105,948 reseñas** depuradas y **23,354 productos únicos** (~516.6 MB de ingesta cruda en zona `bronze`, organizados en **762 particiones** columnares Parquet en `silver`).
- **Variedad (Esquema Polimórfico):** Integración de texto no estructurado (`title`, `text`), arreglos y metadatos anidados en JSON (`features`, `categories`, `details`), valores numéricos y marcas temporales.
- **Velocidad (Ingesta en Flujo y Particionamiento):** Lectura _streaming_ directa sobre archivos comprimidos `.jsonl.gz` mediante `gzip.open` con verificación criptográfica SHA-256 y procesamiento distribuido en memoria con Apache Spark.

---

## 2. Arquitectura Real del Pipeline

```text
┌──────────────┐    ┌──────────────┐    ┌──────────────┐    ┌──────────────┐    ┌──────────────┐
│  UCSD Lab    │───▶│ Ingesta Py   │───▶│ MinIO Bronze │───▶│ PySpark ETL  │───▶│ MinIO Silver │
│ (Amazon 2023)│    │ (SHA-256)    │    │ (3 obj raw)  │    │ (Join + PII) │    │ (762 Parquet)│
└──────────────┘    └──────────────┘    └──────────────┘    └──────────────┘    └──────┬───────┘
                                                                                       │
                    ┌──────────────┐    ┌──────────────┐    ┌──────────────┐           │
                    │  Gobierno    │◀───│  MinIO Gold  │◀───│              │           │
                    │ (18 Checks)  │    │  (5 Tablas)  │    │              │           │
                    └──────────────┘    └──────────────┘    └──────────────┘           │
                                                                                       ▼
                    ┌──────────────┐    ┌──────────────┐    ┌──────────────┐    ┌──────────────┐
                    │ Entregables  │◀───│ Analítica ML │◀───│ MongoDB rs0  │◀───│  mongo_qry   │
                    │ (Docx/Pptx)  │    │ (SQL/KMeans) │    │ (2.1M docs)  │    │ (pymongo)    │
                    └──────────────┘    └──────────────┘    └──────────────┘    └──────────────┘
```

| Capa / Servicio               | Tecnología Implementada         | Responsabilidad en el Ecosistema                                                                                                                                                                     |
| :---------------------------- | :------------------------------ | :--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Almacenamiento Lakehouse**  | MinIO (S3-Compatible)           | Separa las zonas `bronze` (datos crudos inmutables), `silver` (datos limpios particionados por `year` y `rating`) y `gold` (agregados analíticos) mediante volúmenes persistentes.                   |
| **Procesamiento Distribuido** | Apache Spark 3.5 (PySpark)      | Ejecuta depuración, _left join_ distribuido, anonimización SHA-256 de `user_id`, auditoría de calidad y modelos de analítica/MLlib.                                                                  |
| **Base de Datos NoSQL**       | MongoDB 7.0 Replica Set (`rs0`) | Almacena **2,105,948 documentos BSON** enriquecidos (`bigdata_amazon.appliances_analytics`) garantizando consistencia fuerte (**CP**) y recuperación automática (_failover_).                        |
| **Gobierno y Calidad**        | Python + PySpark                | Evalúa 18 reglas automatizadas (completitud, validez, unicidad y consistencia) y documenta el diccionario de datos y linaje columna a columna.                                                       |
| **Orquestación**              | Docker Compose + Bash           | Despliega los servicios en una red puente aislada (`bigdata-net`) e inicializa el clúster mediante `init-cluster.sh`.                                                                                |
| **Consultas MongoDB**         | Python + PyMongo                | Recrea índices post-ETL, ejecuta 3 queries de verificación (count, find con explain/IXSCAN, aggregation pipeline) y persiste resultados en `documentos_proyecto/results/mongo_queries_results.json`. |

---

## 3. Línea NoSQL: Modelado Documental, Teorema CAP y Consultas

### Justificación de Selección Tecnológica

Se seleccionó **MongoDB 7.0** frente a alternativas clave-valor (Redis), columnares (Cassandra) o grafos (Neo4j) porque los productos de electrodomésticos presentan atributos técnicos heterogéneos que se modelan de forma natural como documentos BSON sin generar nulos estructurales. Bajo el **Teorema CAP**, el Replica Set de 3 nodos (`rs0`) opera como un sistema **CP** (consistencia fuerte ante particiones mediante `w:majority`), asegurando que las lecturas analíticas reflejen lotes íntegros y confirmados.

### Evidencia de Consultas Ejecutadas en MongoDB (`bigdata_amazon`)

#### Consulta 1 — Verificación de Carga e Integridad de Colección

```javascript
db.appliances_analytics.countDocuments();
// Salida real verificada: 2105948
```

#### Consulta 2 — Recuperación Filtrada sobre Índices Compuestos (`year`, `rating`)

```javascript
db.appliances_analytics
  .find(
    { year: 2021, rating: 5, verified_purchase: true },
    { parent_asin: 1, product_title: 1, rating: 1, helpful_vote: 1, _id: 0 },
  )
  .limit(5);
```

#### Consulta 3 — Aggregation Pipeline (`$match` + `$group` + `$sort`)

```javascript
db.appliances_analytics.aggregate([
  { $match: { verified_purchase: true } },
  {
    $group: {
      _id: "$rating",
      total_resenas: { $sum: 1 },
      promedio_votos_utiles: { $avg: "$helpful_vote" },
      longitud_promedio_texto: { $avg: { $strLenCP: "$text_clean" } },
    },
  },
  { $sort: { _id: -1 } },
]);
```

_Hallazgo de la agregación:_ Las reseñas verificadas de **1 estrella** acumulan el mayor promedio de votos útiles (`helpful_vote`) y mayor longitud textual, demostrando que los compradores consultan activamente las críticas detalladas antes de adquirir electrodomésticos de alto costo.

---

## 4. Resultados Analíticos, Indicadores Clave y Visualizaciones

### Tres Indicadores Clave Validados

1. **Polarización Bimodal (`69.85%` vs. `11.74%`):** De los **2,105,948 registros** en `silver`, **1,470,933** tienen calificación de 5 estrellas y **247,203** de 1 estrella, configurando una distribución en forma de J típica del comercio electrónico.
2. **Crecimiento Histórico Sostenido (`341,000+` reseñas en 2021):** Expansión superior a 20× entre 2012 y 2021 con una calificación promedio estabilizada entre `4.2` y `4.3` estrellas durante la última década.
3. **Diferenciación por Tipo de Artículo (`23,354` productos únicos):** Las refacciones y accesorios específicos (filtros, interruptores, perillas) dominan el Top 10 (~5.0 estrellas), mientras que lavadoras y refrigeradores completos concentran las quejas en el Bottom 10.

### Evidencia Gráfica (`documentos_proyecto/results/`)

#### 1. Distribución Global de Calificaciones (1–5 Estrellas)

![Distribución de Calificaciones](documentos_proyecto/results/rating_distribution.png)

#### 2. Comparativa Top 10 vs. Bottom 10 Productos (Mínimo 20 Reseñas)

![Top y Bottom Productos](documentos_proyecto/results/top_bottom_products.png)

#### 3. Evolución Histórica Anual de Reseñas y Calificación Media (2000–2023)

![Tendencias Anuales](documentos_proyecto/results/yearly_trends.png)

### Limitaciones Metodológicas y Decisiones Sustentadas

- **Limitación 1 (Sesgo de Autoselección):** Los compradores con experiencias neutras (2 y 3 estrellas) participan en menor proporción que aquellos altamente satisfechos o insatisfechos.
- **Limitación 2 (Corte Temporal 2023):** El dataset público de UCSD cubre parcialmente el año 2023, explicando el descenso aparente en la última barra anual.
- **Decisión de Negocio:** Priorizar auditorías de control de calidad sobre líneas de electrodomésticos mayores del Bottom 10 y reforzar el inventario de refacciones de alta rotación.

> _Nota:_ El pipeline analítico completo (`business_insights.py`) genera además 4 visualizaciones complementarias de NLP, anomalías y agrupamiento K-Means (`negative_keywords.png`, `review_length_by_rating.png`, `temporal_anomalies.png` y `product_clusters.png`) almacenadas directamente en `documentos_proyecto/results/`. El script `mongo_queries.py` genera `documentos_proyecto/results/mongo_queries_results.json` con los resultados de las 3 consultas de verificación ejecutadas sobre MongoDB.

---

## 5. Tolerancia a Fallos y Auditoría de Calidad

### Prueba Real de Failover en MongoDB Replica Set (`rs0`)

| Métrica de Resiliencia                        | Resultado Medido      | Evidencia                                                                 |
| :-------------------------------------------- | :-------------------- | :------------------------------------------------------------------------ |
| **Detección de caída (`docker stop mongo1`)** | ~2 – 3 segundos       | Pérdida de _heartbeats_ detectada por `mongo2` y `mongo3`.                |
| **Tiempo de elección (RTO)**                  | **~10 – 12 segundos** | `mongo2:27017` promovido automáticamente a `PRIMARY` (term 4).            |
| **Pérdida de datos (RPO)**                    | **0 documentos**      | Conteo intacto de **2,105,948 documentos** durante y después del fallo.   |
| **Recuperación (`docker start mongo1`)**      | ~20 – 25 segundos     | Sincronización automática de `oplog` y retorno de los 3 nodos saludables. |

### Auditoría de Calidad de Datos (`governance/data_quality_checks.py`)

- **Resultado Global:** **18 reglas ejecutadas → 16 PASS, 2 WARN, 0 FAIL** (reporte almacenado en `gold/governance/data_quality_report.json`).
- **Privacidad (PII):** El identificador `user_id` se transforma en `silver` mediante hash determinístico **SHA-256** (`user_id_hash`), eliminando el identificador original.

---

## 6. Guía de Reproducibilidad

### Prerrequisitos

- **Docker Desktop** con al menos 4 GB de RAM asignados.
- Puertos disponibles: `9000`, `9001`, `8080`, `8081`, `27017`, `27018`, `27019`.

### Compatibilidad Multiplataforma (Windows / Linux / macOS)

Todos los scripts Python incluyen **autodetección de entorno** (Docker vs. Host) mediante `os.path.exists("/.dockerenv")` y respetan las variables de entorno `MINIO_ENDPOINT` y `MONGO_URI`:

| Entorno                        | MinIO Endpoint          | MongoDB URI                                                     |
| :----------------------------- | :---------------------- | :-------------------------------------------------------------- |
| **Docker** (contenedores)      | `http://minio:9000`     | `mongodb://mongo1:27017,mongo2:27017,mongo3:27017/...`          |
| **Host** (Windows/Linux/macOS) | `http://localhost:9000` | `mongodb://localhost:27017,localhost:27018,localhost:27019/...` |

### Ejecución Completa Paso a Paso

#### En Windows PowerShell

```powershell
# 1. Clonar repositorio y levantar infraestructura
git clone https://github.com/ShyAd1/proyecto-big-data-nosql.git
cd proyecto-big-data-nosql
docker compose up -d
bash init-cluster.sh

# 2. Ingesta desde UCSD McAuley Lab (con caché local SHA-256 en data/downloads/)
docker exec spark-master pip install -q -r /app/src/ingest/requirements.txt
docker exec spark-master python3 /app/src/ingest/ingest.py

# 3. ETL Distribuido en PySpark (Bronze -> Silver Parquet + Gold Parquet + MongoDB)
docker exec spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --conf spark.jars.ivy=/tmp/.ivy2 `
  --conf spark.executor.memory=6g `
  --conf spark.driver.memory=6g `
  --conf spark.memory.fraction=0.6 `
  --packages org.apache.hadoop:hadoop-aws:3.3.4,org.mongodb.spark:mongo-spark-connector_2.12:10.3.0 `
  /app/src/etl/etl.py

# 4. Auditoría de Calidad de Datos (18 checks)
docker exec spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --conf spark.jars.ivy=/tmp/.ivy2 `
  --packages org.apache.hadoop:hadoop-aws:3.3.4 `
  /app/governance/data_quality_checks.py

# 5. Analítica Descriptiva y MLlib (generación de métricas y gráficas)
docker exec spark-master pip install -q -r /app/src/analytics/requirements.txt
docker exec spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --driver-memory 4g `
  --executor-memory 4g `
  --conf spark.driver.maxResultSize=2g `
  --conf spark.jars.ivy=/tmp/.ivy2 `
  --packages org.apache.hadoop:hadoop-aws:3.3.4 `
  /app/src/analytics/business_insights.py

# 6. Consultas MongoDB (recrear índices y ejecutar 3 queries de verificación)
docker exec spark-master pip install -q pymongo
docker exec spark-master python3 /app/src/analytics/mongo_queries.py
```

#### En Linux / macOS / Windows Git Bash (MINGW64)

En Windows Git Bash, evita que MSYS2 traduzca rutas POSIX (/app/...)

```bash
export MSYS_NO_PATHCONV=1
```

1. Levantar infraestructura e inicializar Replica Set rs0 + buckets MinIO

```powershell
docker compose up -d
./init-cluster.sh
```

2. Ingesta

```powershell
docker exec spark-master pip install -q -r /app/src/ingest/requirements.txt
docker exec spark-master python3 /app/src/ingest/ingest.py
```

3. ETL Distribuido en PySpark

```powershell
docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages org.apache.hadoop:hadoop-aws:3.3.4,org.mongodb.spark:mongo-spark-connector_2.12:10.3.0 \
  /app/src/etl/etl.py
```

4. Auditoría de Calidad de Datos

```powershell
docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages org.apache.hadoop:hadoop-aws:3.3.4 \
  /app/governance/data_quality_checks.py
```

5. Analítica Descriptiva y MLlib

```powershell
docker exec spark-master pip install -q -r /app/src/analytics/requirements.txt
docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --driver-memory 4g \
  --executor-memory 4g \
  --conf spark.driver.maxResultSize=2g \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages org.apache.hadoop:hadoop-aws:3.3.4 \
  /app/src/analytics/business_insights.py
```

6. Consultas MongoDB (recrear índices y ejecutar 3 queries de verificación)

```powershell
docker exec spark-master pip install -q pymongo
docker exec spark-master python3 /app/src/analytics/mongo_queries.py
```

### Servicios Web Disponibles Durante la Ejecución

- **Consola MinIO (S3):** `http://localhost:9001` (`minioadmin` / `minioadmin123`)
- **Spark Master UI:** `http://localhost:8080`
- **MongoDB Replica Set (`rs0`):** `mongodb://localhost:27017`

---

## 7. Estructura del Proyecto

```text
proyecto_big_data/
├── docker-compose.yml                        # Orquestación de MinIO, Spark y MongoDB (3 nodos)
├── init-cluster.sh                           # Inicialización de Replica Set rs0 y buckets S3
├── README.md                                 # Documentación ejecutiva y guía reproducible
├── documentos_proyecto/
│   ├── INVESTIGACION_NOSQL_DOCUMENTAL.docx   # Investigación documental NoSQL (5–8 págs. + referencias)
│   ├── PRESENTACION_PROYECTO_BIGDATA.pptx    # Presentación documental de 8 diapositivas
│   ├── INFORME_TECNICO.md                    # Bitácora técnica detallada y salidas reales
│   └── results/                              # Gráficas PNG generadas por PySpark
├── governance/
│   ├── data_dictionary.md                    # Diccionario de datos (Bronze, Silver, Gold y MongoDB)
│   ├── data_quality_checks.py                # Validador automatizado de 18 reglas de calidad
│   └── lineage_and_security.md               # Linaje end-to-end, anonimización SHA-256 y RBAC
└── src/
    ├── ingest/                               # Descarga UCSD, validación SHA-256 y carga a Bronze
    ├── etl/                                  # Limpieza, join, particionamiento y carga a Gold/MongoDB
    └── analytics/                            # Estadística descriptiva, NLP, anomalías, K-Means y consultas MongoDB (mongo_queries.py)
```

---

## 8. Declaración de Transparencia, Procedencia y Uso de IA

- **Procedencia de los Datos:** Conjunto de datos público _Amazon Reviews 2023 (Appliances)_ recopilado y publicado para investigación académica por McAuley Lab, University of California San Diego (Hou et al., 2024).
- **Código Reutilizado y Dependencias:** Se emplearon bibliotecas y conectores oficiales de código abierto (`org.apache.hadoop:hadoop-aws:3.3.4`, `org.mongodb.spark:mongo-spark-connector_2.12:10.3.0`, `pyspark`, `boto3`, `python-docx`, `python-pptx`) junto con plantillas estándar de Docker Compose.
- **Apoyo de Inteligencia Artificial:** Se utilizaron asistentes de inteligencia artificial (_Claude Code_ y _Gemini_) como herramienta de apoyo para la estructuración modular del código PySpark, depuración de compatibilidad en contenedores Windows/Docker y edición de entregables documentales. Todos los scripts, consultas, validaciones de calidad y pruebas de _failover_ fueron ejecutados y verificados directamente por el autor en su entorno local.
- **Protección de Credenciales y Datos:** No se publican credenciales productivas ni datos personales sin anonimizar (`user_id` transformado mediante SHA-256; archivos crudos excluidos mediante `.gitignore`).
