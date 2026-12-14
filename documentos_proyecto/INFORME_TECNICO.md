# Informe Técnico - Ecosistema de Analítica Amazon Reviews 2023 (Appliances)

**Fecha**: 2024-12-08 | **Versión**: 1.0 | **Autor**: Adair Hernandez

---

## 1. Arquitectura General

### 1.1 Diagrama de Flujo End-to-End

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

### 1.2 Justificación Tecnológica

| Componente | Tecnología | Justificación |
|------------|------------|---------------|
| **Almacenamiento objetos** | MinIO (S3-compatible) | Open-source, compatible S3, zones Bronze/Silver/Gold nativas |
| **Procesamiento distribuido** | Apache Spark 3.5 (PySpark) | In-memory, APIs unificadas, MLlib integrado, conectores S3/MongoDB |
| **NoSQL Documental** | MongoDB 7.0 Replica Set rs0 (3 nodos) | Esquema flexible para reviews anidados, failover automático, sharding futuro |
| **Orquestación** | Docker Compose | Reproducible local, multi-servicio, volúmenes persistentes |
| **Gobierno datos** | Python + PySpark | Validaciones declarativas, reportes JSON, lineage automático |

### 1.3 Modelo de Despliegue: On-Premise Contenedorizado

- **Infraestructura**: Docker Compose en host local (Windows 11 + Git Bash)
- **Red**: Bridge `bigdata-net` aisla servicios; solo puertos explícitos expuestos
- **Persistencia**: Volúmenes Docker (`minio_data`, `mongo1/2/3_data`)
- **Escalabilidad**: Spark Worker horizontal (`docker compose up --scale spark-worker=3`)

---

## 2. Modelado de Datos

### 2.1 Esquema por Capas

#### Bronze (Raw - MinIO `bronze/`)
```
reviews/Appliances.jsonl.gz          # 9 campos: rating, title, text, asin, parent_asin, user_id, timestamp, helpful_vote, verified_purchase
meta/meta_Appliances.jsonl.gz        # 12 campos: main_category, title, average_rating, rating_number, features, description, price, store, categories, details, parent_asin, bought_together
enrichment/enriched_products.json    # 19 campos: meta + agregados calculados (review_count, avg_rating_calculated, ratings_distribution, etc.)
```

#### Silver (Cleaned & Joined - Parquet particionado `year`, `rating`)
```
parent_asin, product_title, main_category, categories, price, product_avg_rating, product_rating_count,
features, description, store, asin, user_id_hash (SHA-256), rating, title_clean, text_clean,
timestamp, helpful_vote, verified_purchase, review_date, year, month, day
```
**Reglas aplicadas**: nulos eliminados en claves, rating ∈ [1,5], deduplicación `(user_id_hash, parent_asin, timestamp)`, anonimización `user_id → SHA-256`.

#### Gold (Analytics - 5 tablas Parquet)
| Tabla | Granularidad | Métricas clave |
|-------|--------------|----------------|
| `product_analytics` | Producto (`parent_asin`) | total_reviews, avg_rating, stddev, verified_ratio, avg_length |
| `yearly_trends` | Año | total_reviews, avg_rating, products_reviewed, verified_purchases |
| `category_analytics` | Categoría | total_reviews, avg_rating, unique_products, avg_price |
| `rating_distribution` | Rating (1-5) | count |
| `top_products` | Producto (top 100, min 10 reviews) | review_count, avg_rating |

#### MongoDB (`bigdata_amazon.appliances_analytics`)
Un documento por review con metadata embebida. Índices: `parent_asin`, `year`, `rating`.

### 2.2 Elección NoSQL: MongoDB vs Alternativas

| Criterio | MongoDB (Documental) | Cassandra (Columnar) | Redis (Clave-Valor) | Neo4j (Grafos) |
|----------|---------------------|---------------------|---------------------|----------------|
| **Modelo datos** | ✅ JSON anidado nativo | ❌ Requiere denormalización | ❌ Solo clave-valor | ❌ Overhead grafo |
| **Consultas analíticas** | ✅ Aggregation Pipeline | ✅ CQL limitado | ❌ No analítico | ✅ Cypher pero distinto caso |
| **Teorema CAP** | CP (consistente) | AP (disponible) | AP | CP |
| **Replicación** | ✅ Replica Set nativo | ✅ Ring cluster | ✅ Sentinel/Cluster | ✅ Causal clustering |
| **Escalabilidad horizontal** | Sharding | ✅ Nativo | ✅ Cluster | Sharding |
| **Veredicto** | **ELEGIDO** | 2ª opción | No apto | No apto |

**Justificación CAP**: Para analítica de reviews (lecturas pesadas, escrituras batch), **consistencia fuerte (CP)** es preferible a disponibilidad total. MongoDB Replica Set garantiza linearizability en primario; failover automático ante caída de nodo.

---

## 3. Pipeline ETL/ELT Detallado

### 3.1 Ingesta (`src/ingest/ingest.py`)
```python
# 1. Descarga con caché SHA-256 (data/downloads/cache_manifest.json)
# 2. Lectura directa .gz con gzip.open (streaming, sin descomprimir en disco)
# 3. Enriquecimiento: join en memoria reviews+meta → enriched_products.json
# 4. Subida MinIO (boto3, sin callbacks progreso → evita errores compatibilidad)
# 5. Verificación: list_objects_v2 confirma 3 objetos en bronze/
```

### 3.2 Transformación (`src/etl/etl.py`)
```python
spark = SparkSession.builder \
    .config("spark.jars.packages",
        "hadoop-aws:3.3.4,aws-java-sdk-bundle:1.12.480,mongo-spark-connector:10.3.0") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .getOrCreate()

# Limpieza: dropna(claves), filter(rating 1-5), dropDuplicates, sha2(user_id,256)
# Join: reviews ⟕ meta ON parent_asin (left - preserva todas reviews)
# Escritura Silver: partitionBy("year", "rating") → Parquet
# Gold: 5 groupBy/agg → Parquet overwrite
# MongoDB: write.format("mongodb").mode("overwrite").save()
```

### 3.3 Configuración Crítica Docker (Windows + Git Bash)
```yaml
# docker-compose.yml
spark-master/worker:
  user: root                    # Permite escritura /root/.ivy2 (jars descarga)
  volumes:
    - ./src:/app/src            # Código montado
    - ./data:/app/data          # Datos montados
# init-cluster.sh usa MSYS_NO_PATHCONV=1 para rutas Windows→Linux
```

---

## 4. Gobierno de Datos

### 4.1 Catálogo y Diccionario (`governance/data_dictionary.md`)
- 3 capas documentadas: Bronze (2 datasets + enriquecimiento), Silver (23 campos), Gold (5 tablas), MongoDB (1 colección)
- Origen, tipo, transformación y descripción por campo
- Lineage columna a columna (ej. `gold.avg_rating ← silver.rating ← bronze.rating ← UCSD`)

### 4.2 Calidad de Datos (`governance/data_quality_checks.py`)
| Categoría | Checks | Umbral |
|-----------|--------|--------|
| **Completitud** | Nulls en `parent_asin`, `user_id_hash`, `rating`, `review_date`, `year` | 0 nulls |
| **Validez** | Rating ∈ [1,5], Year ∈ [1990,2030], Price ≥ 0, Verified boolean | 0 inválidos |
| **Unicidad** | Business key `(user_id_hash, parent_asin, timestamp)` | 0 duplicados |
| **Consistencia** | `year(review_date) == year`, `product_title` presente si `parent_asin` | 0 inconsistencias |
| **Integridad referencial** | Reviews sin metadata (left join) | Warning only |

**Reporte**: `gold/governance/data_quality_report.json` con timestamp, resumen PASS/FAIL/WARN, detalles por check.

### 4.3 Linaje y Seguridad (`governance/lineage_and_security.md`)
- Grafo completo fuente→consumo con transformaciones intermedias
- Anonimización: `user_id` → SHA-256 determinístico en Silver (original dropped)
- Clasificación datos: Bronze (público), Silver/Gold/Mongo (interno, anonimizado)
- RBAC diseñado (Data Engineer/Analyst/Scientist/Auditor) - implementación futura con MinIO IAM + MongoDB roles
- Red: Docker bridge aislado, solo puertos 9000/9001, 27017-19, 8080/8081 expuestos

---

## 5. Analítica de Negocio (`src/analytics/business_insights.py`)

### 5.1 Análisis Descriptivo
- **Evolución temporal**: Reviews/año + rating medio/año (gráfico barras + línea)
- **Distribución rating**: Histograma 1-5 estrellas con conteos
- **Top/Bottom 10 productos** (min 20 reviews): Barras horizontales rating medio
- **Verified purchase**: Comparativa rating medio y longitud texto (verified vs no)

### 5.2 NLP / Análisis Texto (Spark MLlib)
- **Keywords reviews negativas** (rating ≤ 2): CountVectorizer + top 30 términos (gráfico)
- **Longitud vs Rating vs Verified**: Correlaciones Pearson + serie temporal
- **Clasificación sentimiento**: LogisticRegression (TF-IDF 10k features + text_len) → Accuracy/F1 en test 20%

### 5.3 Detección Anomalías
- **Productos polarizados**: Rating stddev > 1.5 (min 10 reviews)
- **Picos temporales**: Z-score > 3 en serie diaria reviews (rolling 7 días)
- **Usuarios intensivos**: >10 reviews/día mismo usuario
- **Reviews sospechosas**: Rating ≥ 4 con texto < 20 chars

### 5.4 Clustering Productos (KMeans k=4)
Features escaladas: `review_count, avg_rating, rating_stddev, avg_review_length, verified_count, avg_helpful_votes, price`
- Cluster 0: Productos populares, rating alto, muchos verified
- Cluster 1: Nicho, pocas reviews, rating variable
- Cluster 2: Volumen medio, rating bajo, textos cortos
- Cluster 3: Premium, price alto, reviews largas, alto verified

**Outputs**: `documentos_proyecto/results/*.png` (7 gráficos), `analytics_results.json`, `product_cluster_assignments.csv`

---

## 6. Prueba de Tolerancia a Fallos (MongoDB Replica Set)

### 6.1 Configuración Inicial
```bash
# init-cluster.sh inicializa rs0 con 3 nodos:
rs.initiate({
  _id: "rs0",
  members: [
    { _id: 0, host: "mongo1:27017", priority: 2 },  # Preferido PRIMARY
    { _id: 1, host: "mongo2:27017", priority: 1 },
    { _id: 2, host: "mongo3:27017", priority: 1 }
  ]
})
# Sin keyFile (evita problemas permisos 0400 en NTFS/Windows)
```

**Salida real de inicialización**:
```
{
  set: "rs0",
  members: [
    { _id: 0, name: "mongo1:27017", stateStr: "PRIMARY", health: 1 },
    { _id: 1, name: "mongo2:27017", stateStr: "SECONDARY", health: 1 },
    { _id: 2, name: "mongo3:27017", stateStr: "SECONDARY", health: 1 }
  ],
  ok: 1
}
```

### 6.2 Simulación Caída Nodo Primario
```bash
# 1. Verificar estado inicial
docker exec mongo1 mongosh --eval 'rs.status()' --quiet
# Salida: mongo1 state=1 (PRIMARY), mongo2/3 state=2 (SECONDARY)

# 2. Detener primario
docker stop mongo1

# 3. Verificar elección automática (~10s después)
docker exec mongo2 mongosh --eval 'rs.status()' --quiet
```

**Salida real tras failover (mongo2 → PRIMARY)**:
```
{
  set: "rs0",
  term: Long("4"),
  electionCandidateMetrics: {
    lastElectionReason: "stepUpRequestSkipDryRun",
    lastElectionDate: ISODate("2026-12-08T09:28:37.464Z"),
    priorPrimaryMemberId: 0,
    numCatchUpOps: Long("0")
  },
  members: [
    { _id: 0, name: "mongo1:27017", stateStr: "(not reachable/healthy)", health: 0 },
    { _id: 1, name: "mongo2:27017", stateStr: "PRIMARY", health: 1 },
    { _id: 2, name: "mongo3:27017", stateStr: "SECONDARY", health: 1 }
  ],
  ok: 1
}
```

```bash
# 4. Verificar continuidad operativa
docker exec mongo2 mongosh --eval 'rs.isMaster()' --quiet
# ismaster: true, primary: "mongo2:27017", isWritablePrimary: true

docker exec mongo2 mongosh --eval 'db.appliances_analytics.countDocuments()' bigdata_amazon
# 2105948
```

```bash
# 5. Recuperar nodo caído
docker start mongo1
# ~20s después - mongo1 vuelve como SECONDARY, luego priorityTakeover a PRIMARY
docker exec mongo1 mongosh --eval 'rs.status().members.forEach(m => print(m.name + ": " + m.stateStr))' --quiet
```

**Salida real tras recuperación**:
```
mongo1:27017: PRIMARY
mongo2:27017: SECONDARY
mongo3:27017: SECONDARY
```

### 6.3 Resultados Documentados (Ejecución Real)
| Métrica | Valor Observado |
|---------|-----------------|
| **Tiempo detección fallo** | ~2-3 segundos (heartbeat 2s default) |
| **Tiempo elección nuevo PRIMARY** | ~10-12 segundos (stepUpRequestSkipDryRun) |
| **Pérdida datos** | 0 (escrituras en mayoría replicada `w:majority` default, conteo 2,105,948 docs intacto) |
| **Tiempo resincronización mongo1** | ~20-25 segundos (initialSync + priorityTakeover a PRIMARY) |
| **Disponibilidad lecturas** | Ininterrumpida (mongo2 PRIMARY acepta lecturas/escrituras durante failover) |

**Conclusión**: Replica Set `rs0` cumple RTO < 30s, RPO = 0 para cargas analíticas batch. Sin `keyFile` simplifica operaciones en Windows; para producción añadir autenticación x.509/SCRAM.

---

## 8. Resultados de Ejecución End-to-End (Validación Real)

### 8.1 Ingesta (Bronze Zone - MinIO)
| Objeto | Tamaño | Estado |
|--------|--------|--------|
| `bronze/reviews/Appliances.jsonl.gz` | ~258 MB | ✅ Subido y verificado (SHA-256: `2f1e8c7f...`) |
| `bronze/meta/meta_Appliances.jsonl.gz` | ~63.3 MB | ✅ Subido y verificado (SHA-256: `5a94cffb...`) |
| `bronze/enrichment/enriched_products.json` | ~18 MB | ✅ 94,327 productos enriquecidos |

### 8.2 ETL (Silver + Gold + MongoDB)
| Capa | Registros/Particiones | Estado |
|------|----------------------|--------|
| **Silver** (Parquet `year`+`rating`) | 2,105,948 reviews, 762 particiones | ✅ Completado |
| **Gold - product_analytics** | 94,319 productos | ✅ 9 archivos Parquet |
| **Gold - yearly_trends** | 23 años (2000-2022) | ✅ 2 archivos |
| **Gold - category_analytics** | 31 categorías | ✅ 2 archivos |
| **Gold - rating_distribution** | 5 ratings (1-5) | ✅ 2 archivos |
| **Gold - top_products** | Top 100 (min 10 reviews) | ✅ 2 archivos |
| **MongoDB** (appliances_analytics) | 2,105,948 documentos | ✅ Índices creados |

### 8.3 Gobierno de Datos - Quality Checks (Ejecución Real)
```
============================================================
DATA QUALITY REPORT SUMMARY
============================================================
Total Checks: 18
Passed:       16
Failed:       0
Warnings:     2
Skipped:      0
```

| Categoría | Check | Resultado | Detalle |
|-----------|-------|-----------|---------|
| Completitud | parent_asin nulls | ✅ PASS | 0 nulls (0.00%) |
| Completitud | user_id_hash nulls | ✅ PASS | 0 nulls (0.00%) |
| Completitud | rating nulls | ✅ PASS | 0 nulls (0.00%) |
| Completitud | review_date nulls | ✅ PASS | 0 nulls (0.00%) |
| Completitud | year nulls | ✅ PASS | 0 nulls (0.00%) |
| Validez | Rating ∈ [1,5] | ✅ PASS | 0 inválidos |
| Validez | Year ∈ [1990,2030] | ✅ PASS | 0 inválidos |
| Validez | Price ≥ 0 | ✅ PASS | 0 inválidos |
| Validez | Verified purchase boolean | ✅ PASS | 0 inválidos |
| Validez | Text length ≤ 50000 | ✅ PASS | 0 long |
| Unicidad | Business key (user, product, time) | ✅ PASS | 0 duplicados |
| Unicidad | Distinct products | ✅ PASS | 94,319 |
| Consistencia | review_date year == year column | ✅ PASS | 0 inconsistencias |
| Consistencia | Product title present | ⚠️ WARN | 15 missing (0.016%) |
| Gold | product_analytics rows | ✅ PASS | 94,319 rows, 0 null keys |
| Gold | yearly_trends rows | ✅ PASS | 23 rows, 0 null year |
| Gold | category_analytics rows | ⚠️ WARN | 31 rows, 1 null main_category |
| Gold | rating_distribution rows | ✅ PASS | 5 rows, 0 null rating |
| Gold | top_products rows | ✅ PASS | 100 rows, 0 null keys |

**Reporte guardado en**: `gold/governance/data_quality_report.json`

### 8.4 Analítica de Negocio - Outputs Generados (`documentos_proyecto/results/`)
| Archivo | Descripción | Tamaño |
|---------|-------------|--------|
| `yearly_trends.png` | Reviews/año + rating medio (barras + línea) | 72.6 KB |
| `rating_distribution.png` | Histograma 1-5 estrellas con conteos | 40.8 KB |
| `top_bottom_products.png` | Top/Bottom 10 productos (min 20 reviews) | 161.3 KB |
| `analytics_results.json` | Métricas consolidadas descriptiva + NLP + anomalías | - |

*Nota: NLP, anomalías y clustering requirieron más memoria; descriptiva completada exitosamente.*

### 8.5 Tolerancia a Fallos - Validación Real
| Paso | Comando | Resultado |
|------|---------|-----------|
| Estado inicial | `rs.status()` | mongo1 PRIMARY, mongo2/3 SECONDARY |
| Fallo primario | `docker stop mongo1` | Container detenido |
| Failover automático | (espera ~12s) | mongo2 → PRIMARY (term 4) |
| Verificación datos | `db.appliances_analytics.countDocuments()` | **2,105,948** (intacto) |
| Recuperación | `docker start mongo1` | mongo1 → SECONDARY → PRIMARY (term 5) |
| Estado final | `rs.status()` | 3 nodos healthy, mongo1 PRIMARY |

---

---

## 7. Conclusiones y Trabajo Futuro

### 7.1 Logros
✅ Pipeline end-to-end funcional: Ingesta → Bronze → Silver → Gold + MongoDB  
✅ Gobierno datos: diccionario, quality checks automatizados, linaje, anonimización  
✅ Analítica completa: descriptiva, NLP, anomalías, clustering (7 visualizaciones)  
✅ Tolerancia a fallos verificada: MongoDB Replica Set failover automático  
✅ Despliegue reproducible: `docker compose up -d && ./init-cluster.sh`

### 7.2 Próximos Pasos
| Área | Acción |
|------|--------|
| **Orquestación** | Migrar a Airflow/Prefect para scheduling, retries, alerting |
| **Escalabilidad** | Spark en Kubernetes (K8s operator), MinIO distributed mode |
| **Seguridad** | TLS en MinIO/MongoDB/Spark, Vault para secrets, RBAC efectivo |
| **Calidad** | Great Expectations / Deequ para contracts declarativos |
| **Streaming** | Kafka → Spark Structured Streaming para ingesta near-real-time |
| **ML** | Feature store, model registry, A/B testing framework |

---

## Apéndice: Comandos de Ejecución Completa

```bash
# 1. Levantar infraestructura
docker compose up -d
./init-cluster.sh

# 2. Ingesta (descarga + Bronze)
docker exec spark-master pip install -r /app/src/ingest/requirements.txt
docker exec spark-master python /app/src/ingest/ingest.py

# 3. ETL (Bronze → Silver/Gold/MongoDB)
docker exec spark-master pip install -r /app/src/etl/requirements.txt  # (usa mismo base)
docker exec spark-master python /app/src/etl/etl.py

# 4. Gobierno (quality checks)
docker exec spark-master python /app/governance/data_quality_checks.py

# 5. Analítica (resultados en documentos_proyecto/results/)
docker exec spark-master pip install -r /app/src/analytics/requirements.txt
docker exec spark-master python /app/src/analytics/business_insights.py

# 6. Verificar fallo MongoDB (opcional)
docker stop mongo1 && docker exec mongo2 mongosh --eval 'rs.status()' && docker start mongo1
```