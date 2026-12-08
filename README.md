# Amazon Reviews 2023 - Appliances Analytics Platform

**End-to-End Big Data Pipeline**: Ingesta → Procesamiento Distribuido → Almacenamiento NoSQL → Gobierno de Datos → Analítica de Negocio

---

## 🏗️ Arquitectura

```
┌─────────────┐    ┌─────────────┐    ┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│   FUENTE    │───▶│  INGESTA    │───▶│   BRONZE    │───▶│    ETL      │───▶│  SILVER     │
│  (UCSD      │    │  (Python)   │    │  (MinIO)    │    │  (PySpark)  │    │  (Parquet)  │
│  McAuley)   │    │             │    │             │    │             │    │             │
└─────────────┘    └─────────────┘    └─────────────┘    └─────────────┘    └──────┬──────┘
                                                                                   │
                    ┌─────────────┐    ┌─────────────┐    ┌─────────────┐          │
                    │ GOBERNANZA  │◀───│    GOLD     │◀───│             │          │
                    │  (Checks)   │    │  (Parquet)  │    │             │          │
                    └─────────────┘    └─────────────┘    └─────────────┘          │
                                                                                   ▼
                    ┌─────────────┐    ┌─────────────┐    ┌─────────────┐    ┌─────────────┐
                    │  INFORME    │◀───│ ANALÍTICA   │◀───│   MONGO     │◀───│             │
                    │  TÉCNICO    │    │ (PySpark/ML)│    │  (Replica)  │    │             │
                    └─────────────┘    └─────────────┘    └─────────────┘    └─────────────┘
```

**Stack**: Docker Compose · MinIO (S3) · Apache Spark 3.5 · MongoDB 7.0 Replica Set · PySpark MLlib

---

## 🚀 Inicio Rápido

### Prerrequisitos

- **Docker Desktop** (Windows/Mac/Linux) con 4GB+ RAM asignados
- **Git Bash** (Windows) o terminal Unix
- Puertos libres: `9000, 9001, 27017, 27018, 27019, 8080, 8081`

### 1. Levantar Infraestructura

```bash
cd proyecto_big_data
docker compose up -d
./init-cluster.sh
```

> `init-cluster.sh` inicializa MongoDB Replica Set `rs0` (3 nodos) y crea buckets MinIO: `bronze`, `silver`, `gold`.

### 2. Ejecutar Pipeline Completo

```bash
# Ingesta: descarga UCSD → cache local SHA-256 → MinIO Bronze (3 objetos)
docker exec spark-master pip install -q -r /app/src/ingest/requirements.txt
docker exec spark-master python /app/src/ingest/ingest.py

# ETL: Bronze → Silver (particionado year/rating) + Gold (5 tablas) + MongoDB
docker exec spark-master python /app/src/etl/etl.py

# Gobierno: quality checks → reporte JSON en gold/governance/
docker exec spark-master python /app/governance/data_quality_checks.py

# Analítica: 7 gráficos + JSON + CSV en docs/results/
docker exec spark-master pip install -q -r /app/src/analytics/requirements.txt
docker exec spark-master python /app/src/analytics/business_insights.py
```

### 3. Verificar Resultados

| Servicio            | URL                         | Credenciales                   |
| ------------------- | --------------------------- | ------------------------------ |
| **MinIO Console**   | http://localhost:9001       | `minioadmin` / `minioadmin123` |
| **Spark Master UI** | http://localhost:8080       | -                              |
| **Spark Worker UI** | http://localhost:8081       | -                              |
| **MongoDB Primary** | `mongodb://localhost:27017` | Replica Set `rs0`              |

```bash
# Verificar datos en MinIO
docker exec spark-master aws s3 ls s3://bronze/ --endpoint-url http://minio:9000 --recursive
docker exec spark-master aws s3 ls s3://silver/ --endpoint-url http://minio:9000 --recursive
docker exec spark-master aws s3 ls s3://gold/ --endpoint-url http://minio:9000 --recursive

# Verificar MongoDB
docker exec mongo1 mongosh --eval 'db.appliances_analytics.countDocuments()' bigdata_amazon

# Ver resultados analíticos
ls -la docs/results/
```

---

## 📁 Estructura del Proyecto

```
proyecto_big_data/
├── docker-compose          # Orquestación 6 servicios
├── init-cluster.sh         # Init MongoDB RS + MinIO buckets
├── GUIA_PROYECTO.md        # Especificación original
├── README.md               # Este archivo
├── docs/
│   ├── INFORME_TECNICO.md  # Documentación completa (arquitectura, modelo, gov, analytics, fault tolerance)
│   └── results/            # Gráficos PNG, JSON, CSV generados por analytics
├── governance/
│   ├── data_dictionary.md  # Catálogo campos Bronze/Silver/Gold/Mongo
│   ├── data_quality_checks.py  # Validador completitud/validez/unicidad/consistencia
│   └── lineage_and_security.md # Linaje completo + seguridad + RBAC + CAP
├── src/
│   ├── ingest/
│   │   ├── ingest.py       # Descarga UCSD + cache SHA-256 + enriquecimiento + MinIO
│   │   └── requirements.txt
│   ├── etl/
│   │   ├── etl.py          # Spark: clean, join, Silver partitionBy, Gold agg, MongoDB write
│   │   └── requirements.txt
│   └── analytics/
│       ├── business_insights.py  # PySpark SQL + MLlib (descriptiva, NLP, anomalías, KMeans)
│       └── requirements.txt
└── data/downloads/         # Cache local archivos .gz + manifest JSON
```

---

## 🔧 Detalles Técnicos Clave

### Ingesta Robusta (`src/ingest/ingest.py`)

- **Fuente oficial**: `https://mcauleylab.ucsd.edu/public_datasets/data/amazon_2023/raw/review_categories/Appliances.jsonl.gz` + `meta_categories/meta_Appliances.jsonl.gz`
- **Caché local**: `data/downloads/cache_manifest.json` con SHA-256; reutiliza descargas previas
- **Lectura streaming**: `gzip.open` directo sin descomprimir intermedio
- **Enriquecimiento**: Agregados reviews+meta → `enriched_products.json`
- **Subida MinIO**: `boto3` sin callbacks progreso (evita errores compatibilidad)

### ETL en Spark (`src/etl/etl.py`)

```python
# Configuración crítica para MinIO + MongoDB
spark = SparkSession.builder \
    .config("spark.jars.packages",
        "org.apache.hadoop:hadoop-aws:3.3.4,"
        "com.amazonaws:aws-java-sdk-bundle:1.12.480,"
        "org.mongodb.spark:mongo-spark-connector_2.12:10.3.0") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .getOrCreate()
```

- **Limpieza**: Nulls en claves, rating ∈ [1,5], deduplicación `(user_id_hash, parent_asin, timestamp)`
- **Anonimización**: `user_id` → `sha2(user_id, 256)` (original dropped)
- **Join**: Left join reviews ⟕ meta ON `parent_asin` (preserva todas reviews)
- **Silver**: Parquet particionado `year`, `rating`
- **Gold**: 5 tablas analíticas (product, yearly, category, rating_dist, top_products)
- **MongoDB**: Overwrite collection `bigdata_amazon.appliances_analytics` con índices

### Gobierno de Datos (`governance/`)

| Archivo                   | Propósito                                                              |
| ------------------------- | ---------------------------------------------------------------------- |
| `data_dictionary.md`      | Esquema completo 4 capas con origen/tipo/transformación                |
| `data_quality_checks.py`  | 5 categorías checks → `gold/governance/data_quality_report.json`       |
| `lineage_and_security.md` | Grafo lineage, anonimización, clasificación, RBAC, CAP, procedimientos |

### Analítica (`src/analytics/business_insights.py`)

1. **Descriptiva**: Evolución temporal, distribución rating, top/bottom productos, verified purchase
2. **NLP/MLlib**: Keywords reviews negativas (CountVectorizer), correlación longitud-rating, LogisticRegression sentimiento
3. **Anomalías**: Productos polarizados (stddev>1.5), picos temporales (z-score>3), usuarios intensivos, reviews sospechosas
4. **Clustering**: KMeans k=4 sobre features producto escaladas → perfiles de cluster + CSV asignaciones

**Outputs**: `docs/results/*.png` (7 gráficos), `analytics_results.json`, `product_cluster_assignments.csv`

---

## 🛡️ Prueba de Tolerancia a Fallos (MongoDB Replica Set)

```bash
# 1. Estado inicial
docker exec mongo1 mongosh --eval 'rs.status()' --quiet
# mongo1: PRIMARY (priority 2), mongo2/3: SECONDARY

# 2. Simular caída primario
docker stop mongo1

# 3. Verificar failover automático (~5-10s)
docker exec mongo2 mongosh --eval 'rs.status()' --quiet
# mongo2: PRIMARY, mongo3: SECONDARY, mongo1: DOWN

# 4. Verificar continuidad operativa
docker exec mongo2 mongosh --eval 'db.appliances_analytics.countDocuments()' bigdata_amazon

# 5. Recuperar nodo
docker start mongo1
docker exec mongo1 mongosh --eval 'rs.status()' --quiet
# mongo1: SECONDARY (sync automático)
```

**Resultados**: RTO < 30s, RPO = 0 (escrituras `w:majority`), 0 pérdida datos. Documentado en `docs/INFORME_TECNICO.md` §6.

---

## 📊 Evidencia de Ejecución

Tras pipeline completo:

```
docs/results/
├── yearly_trends.png              # Reviews/año + rating medio
├── rating_distribution.png        # Histograma 1-5 estrellas
├── top_bottom_products.png        # Top/Bottom 10 productos
├── negative_keywords.png          # Top 20 términos reviews negativas
├── review_length_by_rating.png    # Longitud vs rating vs verified
├── temporal_anomalies.png         # Serie diaria + outliers z-score
├── product_clusters.png           # 4 clusters perfil radar
├── analytics_results.json         # Todos los métricas consolidados
└── product_cluster_assignments.csv # parent_asin → cluster_id
```

---

## 🔐 Seguridad y Privacidad

- **PII**: `user_id` hasheado SHA-256 en Silver (determinístico, original eliminado)
- **Red**: Docker bridge `bigdata-net` aisla servicios; solo puertos declarados expuestos
- **Credenciales**: Desarrollo en `docker-compose.yml`; producción → Docker Secrets / Vault
- **Clasificación**: Bronze (público), Silver/Gold/Mongo (interno, anonimizado)

---

## 📚 Documentación Completa

- **Informe Técnico**: `docs/INFORME_TECNICO.md` (arquitectura, modelado, ETL, gobierno, analítica, fault tolerance)
- **Diccionario de Datos**: `governance/data_dictionary.md`
- **Linaje y Seguridad**: `governance/lineage_and_security.md`
- **Guía Original**: `GUIA_PROYECTO.md`

---

## 🛠️ Troubleshooting Común

| Problema                          | Solución                                                                               |
| --------------------------------- | -------------------------------------------------------------------------------------- |
| `docker compose up` falla puertos | `docker compose down -v` y liberar puertos 9000, 27017, 8080                           |
| MinIO `401 Unauthorized`          | Usar imagen `cgr.dev/chainguard/minio:latest` (no quay.io)                             |
| Spark jars no descargan           | `user: root` en compose + `/root/.ivy2` writable                                       |
| MongoDB keyFile permisos Windows  | **No usar keyFile**; Replica Set sin auth para dev local                               |
| Rutas Windows en Git Bash         | `MSYS_NO_PATHCONV=1` en `init-cluster.sh`                                              |
| Memoria Spark insuficiente        | Aumentar `SPARK_WORKER_MEMORY` en compose o `docker compose up --scale spark-worker=3` |

---

## 📄 Licencia

Proyecto académico - Amazon Reviews 2023 (McAuley Lab) dataset público para investigación.
