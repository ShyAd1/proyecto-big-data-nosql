# Documentación de Linaje y Seguridad de Datos

## 1. Linaje de Datos (Trazabilidad End-to-End)

### 1.1 Visión General del Linaje

El pipeline de Amazon Reviews 2023 Appliances implementa seguimiento completo de linaje de datos desde la fuente hasta el consumo, permitiendo trazabilidad total de cualquier punto de dato hasta su origen.

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                         GRÁFICO COMPLETO DE LINAJE DE DATOS                     │
└─────────────────────────────────────────────────────────────────────────────────┘

┌──────────────┐     ┌──────────────┐     ┌──────────────┐     ┌──────────────┐
│   FUENTE     │────▶│  INGESTA     │────▶│   BRONZE     │────▶│    ETL       │
│  (UCSD       │     │  (ingest.py) │     │  (MinIO)     │     │  (etl.py)    │
│   McAuley)   │     │              │     │              │     │              │
└──────────────┘     └──────────────┘     └──────────────┘     └──────┬───────┘
                                                                       │
                    ┌──────────────┐     ┌──────────────┐             │
                    │  GOBIERNO    │◀───│   SILVER     │◀────────────┘
                    │  (dq_checks) │     │  (Parquet)   │
                    └──────┬───────┘     └──────────────┘
                           │
          ┌────────────────┼────────────────┐
          ▼                ▼                ▼
      ┌──────────┐    ┌──────────┐    ┌──────────┐
      │   GOLD   │    │  MONGO   │    │ANALÍTICA │
      │ (Parquet)│    │  (NoSQL) │    │ (ML/SQL) │
      └──────────┘    └──────────┘    └──────────┘
```

### 1.2 Linaje de Transformación Detallado

#### Etapa 1: Fuente → Bronze (Ingesta)
| Transformación | Entrada | Salida | Herramienta | Checksum |
|----------------|---------|--------|-------------|----------|
| Descarga y verificación | HTTPS (UCSD) | Local `.jsonl.gz` | `ingest.py` | SHA-256 en caché |
| Crear enriquecimiento | Reseñas + Meta | `enriched_products.json` | `ingest.py` | Calculado |
| Subida a MinIO | 3 archivos locales | `s3://bronze/...` | `boto3` | Verificado via list |

**Objetos Bronze**:
- `s3://bronze/reviews/Appliances.jsonl.gz` (reseñas crudas)
- `s3://bronze/meta/meta_Appliances.jsonl.gz` (metadatos crudos)
- `s3://bronze/enrichment/enriched_products.json` (agregados pre-calculados)

#### Etapa 2: Bronze → Silver (Limpieza y Unión ETL)
| Transformación | Lógica | Particionamiento Salida |
|----------------|--------|------------------------|
| Enforcement de esquema | StructType explícito | - |
| Filtrado nulos | Eliminar null `parent_asin`, `user_id`, `rating` | - |
| Deduplicación | `dropDuplicates(["user_id", "parent_asin", "timestamp"])` | - |
| Validación rating | Filtrar `rating BETWEEN 1 AND 5` | - |
| Parseo timestamp | `from_unixtime(timestamp/1000)` → `review_date` | - |
| Extracción fecha | `year()`, `month()`, `dayofmonth()` | Particionar por `year`, `rating` |
| Anonimización PII | `sha2(user_id, 256)` → `user_id_hash`, eliminar `user_id` | - |
| Normalización texto | `trim(regexp_replace(text, '\s+', ' '))` | - |
| Left join | Reseñas ⟕ Meta en `parent_asin` | - |

**Ubicación Silver**: `s3a://silver/appliances_reviews/year=*/rating=*/`

#### Etapa 3: Silver → Gold (Agregaciones Analíticas)
| Tabla Gold | Fuente | Lógica de Agregación |
|------------|--------|---------------------|
| `product_analytics` | Silver | GroupBy `parent_asin` + estadísticas |
| `yearly_trends` | Silver | GroupBy `year` + estadísticas |
| `category_analytics` | Silver | GroupBy `main_category` + estadísticas |
| `rating_distribution` | Silver | GroupBy `rating` + count |
| `top_products` | Silver | GroupBy `parent_asin`, filtrar `count>=10`, top 100 |

#### Etapa 4: Silver → MongoDB (Carga NoSQL)
| Transformación | Lógica |
|----------------|--------|
| Proyección documento | Seleccionar todas las columnas Silver |
| Modo escritura | Overwrite (refresh completo) |
| Colección | `bigdata_amazon.appliances_analytics` |
| Índices | `parent_asin`, `year`, `rating` |

### 1.3 Ejemplo Linaje a Nivel Columna

Rastreo de `avg_rating` en `gold/product_analytics` hasta la fuente:

```
gold/product_analytics.avg_rating
    │
    ▼ (agregación avg("rating"))
silver.appliances_reviews.rating
    │
    ▼ (validado, limpiado)
bronze/reviews/Appliances.jsonl.gz.rating
    │
    ▼ (descargado desde)
HTTPS://mcauleylab.ucsd.edu/.../Appliances.jsonl.gz
    │
    ▼ (fuente original)
UCSD McAuley Lab - Amazon Reviews 2023
```

### 1.4 Captura de Metadatos de Linaje

Cada etapa del pipeline captura metadatos para auditoría:

| Metadato | Capturado En | Almacenado En |
|----------|--------------|---------------|
| URL fuente y timestamp descarga | Ingesta | `data/downloads/cache_manifest.json` |
| SHA-256 archivos fuente | Ingesta | `cache_manifest.json` |
| Conteos registros por etapa | ETL (Spark) | Spark UI / Logs |
| Resultados checks calidad datos | Gobierno | `gold/governance/data_quality_report.json` |
| Conteos filas tablas Gold | ETL | Metadatos Parquet Gold |
| Conteos documentos MongoDB | ETL | Stats colección MongoDB |
| Job IDs y timestamps Spark | ETL | Spark History Server |

---

## 2. Arquitectura de Seguridad

### 2.1 Modelo de Amenazas

| Activo | Amenaza | Mitigación |
|--------|---------|------------|
| Datos crudos (Bronze) | Lectura no autorizada | Credenciales MinIO, aislamiento red |
| PII (user_id) | Exposición | Hash SHA-256 en Silver, original eliminado |
| Datos procesados (Silver/Gold) | Manipulación | Parquet inmutable, pipelines overwrite-only |
| MongoDB | Acceso no autorizado | Replica Set, solo red interna |
| Jobs Spark | Inyección código | Versiones jar fijas, sin código dinámico |
| Red | Escucha | Red bridge Docker, sin exposición host |

### 2.2 Clasificación de Datos

| Capa | Clasificación | Retención | Cifrado |
|------|----------------|-----------|---------|
| Bronze (crudo) | Público (fuente pública) | Inmutable, permanente | En reposo: config MinIO |
| Silver (limpio) | Interno (anonimizado) | Reconstruible desde Bronze | En reposo: config MinIO |
| Gold (analítica) | Interno | Reconstruible desde Silver | En reposo: config MinIO |
| MongoDB | Interno (anonimizado) | Reconstruible desde Silver | TLS configurable |

### 2.3 Manejo PII - Detalles Anonimización

**Campo PII Original**: `user_id` (string, ej. "A2XAMPLE123")

**Transformación** (en `etl.py`):
```python
# Hash SHA-256 sin salt (determinístico para analítica)
user_id_hash = sha2(col("user_id"), 256)

# Columna original eliminada inmediatamente
reviews_clean = reviews_clean.drop("user_id")
```

**Propiedades**:
- ✅ Irreversible (hash criptográfico)
- ✅ Determinístico (mismo usuario → mismo hash, permite analítica a nivel usuario)
- ✅ Sin salt (más simple, pero vulnerable a rainbow tables si hash filtrado)
- ✅ `user_id` original nunca persiste más allá de transformación Silver

**Evaluación Riesgo**: Bajo. Dataset fuente es datos públicos de investigación; user_ids ya seudonimizados por Amazon. Hash adicional provee defense-in-depth.

### 2.4 Control de Acceso (Diseño RBAC)

Aunque el despliegue actual usa credenciales compartidas por simplicidad, la arquitectura soporta RBAC:

| Rol | Bronze | Silver | Gold | MongoDB | Spark UI |
|-----|--------|--------|------|---------|----------|
| Data Engineer | R/W | R/W | R/W | R/W | Admin |
| Data Analyst | R | R | R | R | Ver |
| Data Scientist | R | R | R | R | Ver |
| Auditor | R | R | R | R | Ver |
| Pipeline (automatizado) | W | W | W | W | - |

**Ruta Implementación** (futuro):
1. MinIO: Políticas IAM por bucket/prefijo
2. MongoDB: Roles integrados (readWrite, read, dbAdmin)
3. Spark: Kubernetes RBAC / YARN queue ACLs

### 2.5 Seguridad de Red

```
┌─────────────────────────────────────────────────────────────┐
│                    RED DOCKER: bigdata-net                  │
│  ┌─────────┐  ┌─────────┐  ┌─────────┐  ┌─────────┐        │
│  │  MinIO  │  │ MongoDB │  │ Spark   │  │ Spark   │        │
│  │  :9000  │  │  :27017 │  │ Master  │  │ Worker  │        │
│  └────┬────┘  └────┬────┘  └────┬────┘  └────┬────┘        │
│       │            │            │            │              │
│       └────────────┴────────────┴────────────┘              │
│                        │                                     │
│              ┌─────────┴─────────┐                           │
│              │   Puertos Host    │                           │
│              │ 9000,9001,27017,  │                           │
│              │ 27018,27019,8080, │                           │
│              │ 8081              │                           │
│              └───────────────────┘                           │
└─────────────────────────────────────────────────────────────┘
```

- Toda comunicación entre servicios en red bridge `bigdata-net`
- Solo puertos explícitamente mapeados expuestos a host
- Sin acceso internet externo requerido tras pull imágenes
- Consola MinIO (9001) y Spark UIs (8080, 8081) solo para monitoreo

### 2.6 Gestión de Secretos

| Secreto | Actual | Recomendación Producción |
|---------|--------|--------------------------|
| Credenciales root MinIO | `docker-compose.yml` | Docker secrets / HashiCorp Vault |
| Credenciales MongoDB | Ninguna (dev local) | MongoDB auth + Docker secrets |
| Credenciales AWS Spark | `docker-compose.yml` | IAM roles / AWS Secrets Manager |

**Estado Actual**: Configuración desarrollo con credenciales hardcodeadas por simplicidad.
**Ruta Producción**: Externalizar todos los secretos; rotar regularmente.

---

## 3. Cumplimiento y Auditoría

### 3.1 Capacidades Pista Auditoría

| Pregunta | Respuesta |
|----------|-----------|
| ¿Quién accedió a qué datos? | Logs eventos Spark + logs auditoría MongoDB (si habilitado) |
| ¿Cuándo se transformaron datos? | Timestamps pipeline en reportes calidad |
| ¿Qué transformaciones aplicadas? | Código ETL versionado (`src/etl/etl.py`) |
| ¿Podemos reproducir resultados? | Sí - Bronze inmutable, Silver/Gold reconstruibles |
| ¿Calidad datos en cada etapa? | `governance/data_quality_report.json` |

### 3.2 Consideraciones GDPR/Privacidad

| Requisito | Estado |
|-----------|--------|
| Derecho al olvido | Soportado - reconstruir pipeline excluyendo usuario |
| Minimización datos | ✅ Solo campos requeridos retenidos |
| Limitación propósito | ✅ Solo analítica |
| Limitación almacenamiento | ✅ Bronze inmutable, capas derivadas reconstruibles |
| Integridad y confidencialidad | ✅ Hashing, aislamiento red |
| Responsabilidad proactiva | ✅ Docs linaje, reportes calidad |

### 3.3 Respuesta a Incidentes

| Escenario | Detección | Respuesta |
|-----------|-----------|-----------|
| Corrupción datos Silver | Check calidad FAIL | Re-ejecutar ETL desde Bronze |
| Fallo primario MongoDB | Healthcheck / rs.status() | Failover automático (Replica Set) |
| MinIO no disponible | Healthcheck | Reiniciar container, verificar volumen |
| Fuga PII detectada | Revisión logs auditoría | Rotar hashes, reconstruir Silver |

---

## 4. Procedimientos Operacionales

### 4.1 Checklist Verificación Linaje

Ejecutar tras cada ejecución del pipeline:

```bash
# 1. Verificar objetos Bronze existen
aws s3 ls s3://bronze/ --endpoint-url http://localhost:9000

# 2. Verificar particiones Silver
aws s3 ls s3://silver/appliances_reviews/ --recursive --endpoint-url http://localhost:9000

# 3. Verificar tablas Gold
aws s3 ls s3://gold/ --recursive --endpoint-url http://localhost:9000

# 4. Verificar conteo MongoDB
docker exec mongo1 mongosh --eval 'db.appliances_analytics.countDocuments()' bigdata_amazon

# 5. Ejecutar checks calidad
docker exec spark-master python /app/governance/data_quality_checks.py

# 6. Verificar reporte
cat governance/data_quality_report.json
```

### 4.2 Checklist Endurecimiento Seguridad (Producción)

- [ ] Habilitar TLS MinIO (certificados)
- [ ] Habilitar autenticación MongoDB + TLS
- [ ] Configurar Spark SSL para RPC/UI
- [ ] Implementar gestión secretos (Vault/Sealed Secrets)
- [ ] Habilitar auditoría MongoDB
- [ ] Políticas red (Kubernetes) / reglas firewall
- [ ] Rotación regular credenciales
- [ ] Escaneo vulnerabilidades imágenes base
- [ ] Estrategia backup Bronze (inmutable) + MongoDB

---

## 5. Apéndice: Ejemplos Consultas Linaje

### 5.1 Encontrar todas tablas downstream para un objeto Bronze
```sql
-- Conceptual: Bronze reviews → Silver → {product_analytics, yearly_trends, ...}
-- Implementado via tracking metadatos en reportes calidad
```

### 5.2 Rastrear métrica Gold a registro fuente
```python
# Dado: fila gold/product_analytics para parent_asin=B0001
# Rastreo:
# 1. Silver: SELECT * FROM silver WHERE parent_asin='B0001'
# 2. Bronze: zcat bronze/reviews/Appliances.jsonl.gz | grep B0001
# 3. Fuente: Línea JSONL original UCSD
```

### 5.3 Verificar completitud anonimización
```sql
-- Verificar ningún user_id original en Silver/Gold/MongoDB
SELECT COUNT(*) FROM silver WHERE user_id IS NOT NULL;  -- Debe ser 0
SELECT COUNT(*) FROM gold.product_analytics WHERE user_id IS NOT NULL;  -- Debe ser 0
db.appliances_analytics.find({user_id: {$exists: true}}).count()  -- Debe ser 0
```