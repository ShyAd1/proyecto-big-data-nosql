# Diccionario de Datos - Amazon Reviews 2023 (Categoría Appliances)

## Resumen
Este documento describe el esquema, tipos de datos, orígenes y descripciones para todos los campos a través de las capas Bronze, Silver y Gold del pipeline de datos Amazon Reviews 2023 Appliances.

**Fuente**: UCSD McAuley Lab - Amazon Reviews 2023 Dataset
**Categoría**: Appliances
**Última Actualización**: 2024

---

## Capa Bronze (Datos Crudos)

### Dataset de Reseñas (`bronze/reviews/Appliances.jsonl.gz`)

| Campo | Tipo | Origen | Descripción |
|-------|------|--------|-------------|
| `rating` | double | JSON fuente | Calificación del usuario (1-5 estrellas) |
| `title` | string | JSON fuente | Título/encabezado de la reseña |
| `text` | string | JSON fuente | Cuerpo completo del texto de la reseña |
| `asin` | string | JSON fuente | ASIN hijo (variante específica del producto) |
| `parent_asin` | string | JSON fuente | ASIN padre (identificador de familia de productos) |
| `user_id` | string | JSON fuente | Identificador de usuario original (PII) |
| `timestamp` | long | JSON fuente | Timestamp Unix en milisegundos |
| `helpful_vote` | long | JSON fuente | Número de votos útiles recibidos |
| `verified_purchase` | boolean | JSON fuente | Si la compra fue verificada por Amazon |

### Dataset de Metadatos (`bronze/meta/meta_Appliances.jsonl.gz`)

| Campo | Tipo | Origen | Descripción |
|-------|------|--------|-------------|
| `main_category` | string | JSON fuente | Categoría de nivel superior (ej. "Appliances") |
| `title` | string | JSON fuente | Título del producto |
| `average_rating` | double | JSON fuente | Calificación promedio entre todas las reseñas |
| `rating_number` | long | JSON fuente | Número total de calificaciones |
| `features` | array<string> | JSON fuente | Características/puntos clave del producto |
| `description` | array<string> | JSON fuente | Párrafos de descripción del producto |
| `price` | double | JSON fuente | Precio del producto en USD |
| `store` | string | JSON fuente | Nombre de la tienda/marca |
| `categories` | array<string> | JSON fuente | Jerarquía de ruta de categorías |
| `details` | map<string,string> | JSON fuente | Especificaciones adicionales del producto |
| `parent_asin` | string | JSON fuente | ASIN padre (clave de unión) |
| `bought_together` | array<string> | JSON fuente | ASINs comprados frecuentemente juntos |

### Dataset de Enriquecimiento (`bronze/enrichment/enriched_products.json`)

| Campo | Tipo | Origen | Descripción |
|-------|------|--------|-------------|
| `parent_asin` | string | Derivado (meta) | Identificador de familia de productos |
| `title` | string | JSON fuente | Título del producto |
| `main_category` | string | JSON fuente | Categoría de nivel superior |
| `categories` | array<string> | JSON fuente | Jerarquía de categorías |
| `price` | double | JSON fuente | Precio del producto |
| `average_rating` | double | JSON fuente | Calificación promedio de metadatos |
| `rating_number` | long | JSON fuente | Conteo de calificaciones de metadatos |
| `features` | array<string> | JSON fuente | Características del producto |
| `description` | array<string> | JSON fuente | Descripción del producto |
| `details` | map<string,string> | JSON fuente | Especificaciones del producto |
| `store` | string | JSON fuente | Tienda/marca |
| `bought_together` | array<string> | JSON fuente | ASINs de co-compra |
| `review_count` | long | Derivado (reseñas) | Total de reseñas para este producto |
| `avg_rating_calculated` | double | Derivado (reseñas) | Promedio calculado desde reseñas |
| `rating_min` | double | Derivado (reseñas) | Calificación mínima |
| `rating_max` | double | Derivado (reseñas) | Calificación máxima |
| `verified_purchase_ratio` | double | Derivado (reseñas) | Proporción de compras verificadas |
| `avg_review_length` | double | Derivado (reseñas) | Longitud promedio del texto de reseña |
| `ratings_distribution` | map<string,long> | Derivado (reseñas) | Conteo por valor de calificación (1-5) |

---

## Capa Silver (Limpia y Unida)

**Ubicación**: `s3a://silver/appliances_reviews/` (particionada por `year`, `rating`)
**Formato**: Apache Parquet

| Campo | Tipo | Origen | Transformación | Descripción |
|-------|------|--------|----------------|-------------|
| `parent_asin` | string | Ambos | Clave de unión | Identificador de familia de productos |
| `product_title` | string | Meta | Limpiado (trim, normalizar espacios) | Título del producto |
| `main_category` | string | Meta | Pass-through | Categoría de nivel superior |
| `categories` | array<string> | Meta | Pass-through | Jerarquía de categorías |
| `price` | double | Meta | Validado >= 0 | Precio del producto |
| `product_avg_rating` | double | Meta | Renombrado de average_rating | Calificación promedio de metadatos |
| `product_rating_count` | long | Meta | Renombrado de rating_number | Conteo de calificaciones de metadatos |
| `features` | array<string> | Meta | Pass-through | Características del producto |
| `description` | array<string> | Meta | Pass-through | Descripción del producto |
| `store` | string | Meta | Pass-through | Tienda/marca |
| `asin` | string | Reseñas | Pass-through | ASIN hijo |
| `user_id_hash` | string | Reseñas | SHA-256(user_id) | Identificador de usuario anonimizado |
| `rating` | double | Reseñas | Validado [1,5] | Calificación del usuario |
| `title_clean` | string | Reseñas | Limpiado (trim, normalizar espacios) | Título de la reseña |
| `text_clean` | string | Reseñas | Limpiado (trim, normalizar espacios) | Texto de la reseña |
| `timestamp` | long | Reseñas | Pass-through | Timestamp Unix original (ms) |
| `helpful_vote` | long | Reseñas | Default 0 si null | Votos útiles |
| `verified_purchase` | boolean | Reseñas | Default false si null | Bandera de compra verificada |
| `review_date` | timestamp | Reseñas | from_unixtime(timestamp/1000) | Fecha/hora parseada de la reseña |
| `year` | int | Reseñas | year(review_date) | Columna de partición |
| `month` | int | Reseñas | month(review_date) | Mes de la reseña |
| `day` | int | Reseñas | dayofmonth(review_date) | Día de la reseña |

### Reglas de Calidad de Datos Aplicadas (Silver)
1. **Completitud**: Sin nulos en `parent_asin`, `user_id_hash`, `rating`, `review_date`
2. **Validez**: `rating` ∈ [1,5], `year` ∈ [1990,2030], `price` ≥ 0
3. **Unicidad**: Único en (`user_id_hash`, `parent_asin`, `timestamp`)
4. **Consistencia**: `year(review_date)` == columna `year`
5. **Integridad Referencial**: Todos los `parent_asin` tienen metadatos coincidentes (left join preserva todas las reseñas)
6. **Anonimización**: `user_id` → `user_id_hash` vía SHA-256 (PII original eliminado)

---

## Capa Gold (Agregaciones Analíticas)

### 1. Analítica de Productos (`gold/product_analytics/`)

| Campo | Tipo | Descripción |
|-------|------|-------------|
| `parent_asin` | string | Identificador de producto |
| `product_title` | string | Título del producto |
| `main_category` | string | Categoría |
| `price` | double | Precio del producto |
| `total_reviews` | long | Conteo total de reseñas |
| `avg_rating` | double | Calificación promedio (calculada) |
| `min_rating` | double | Calificación mínima |
| `max_rating` | double | Calificación máxima |
| `rating_stddev` | double | Desviación estándar de la calificación |
| `avg_helpful_votes` | double | Promedio de votos útiles |
| `verified_purchases` | long | Conteo de compras verificadas |
| `verified_purchase_ratio` | double | Proporción verificado/total |
| `avg_review_length` | double | Longitud promedio del texto de reseña |
| `review_years` | array<int> | Años con reseñas |

### 2. Tendencias Anuales (`gold/yearly_trends/`)

| Campo | Tipo | Descripción |
|-------|------|-------------|
| `year` | int | Año |
| `total_reviews` | long | Total de reseñas en el año |
| `avg_rating` | double | Calificación promedio en el año |
| `products_reviewed` | long | Productos distintos reseñados |
| `verified_purchases` | long | Compras verificadas en el año |

### 3. Analítica por Categoría (`gold/category_analytics/`)

| Campo | Tipo | Descripción |
|-------|------|-------------|
| `main_category` | string | Nombre de la categoría |
| `total_reviews` | long | Total de reseñas |
| `avg_rating` | double | Calificación promedio |
| `unique_products` | long | Productos distintos |
| `avg_price` | double | Precio promedio del producto |

### 4. Distribución de Calificaciones (`gold/rating_distribution/`)

| Campo | Tipo | Descripción |
|-------|------|-------------|
| `rating` | double | Valor de calificación (1-5) |
| `count` | long | Número de reseñas |

### 5. Top Productos (`gold/top_products/`)

| Campo | Tipo | Descripción |
|-------|------|-------------|
| `parent_asin` | string | Identificador de producto |
| `product_title` | string | Título del producto |
| `main_category` | string | Categoría |
| `price` | double | Precio del producto |
| `review_count` | long | Número de reseñas (≥10) |
| `avg_rating` | double | Calificación promedio |

---

## Colección MongoDB: `bigdata_amazon.appliances_analytics`

**Estructura del Documento** (un documento por reseña con info de producto embebida):

```json
{
  "parent_asin": "B00001",
  "product_title": "Product Name",
  "main_category": "Appliances",
  "categories": ["Appliances", "Kitchen", "Small Appliances"],
  "price": 49.99,
  "product_avg_rating": 4.2,
  "product_rating_count": 150,
  "features": ["Feature 1", "Feature 2"],
  "description": ["Description paragraph 1"],
  "store": "BrandName",
  "asin": "B00001-CHILD",
  "user_id_hash": "sha256_hash...",
  "rating": 5,
  "title_clean": "Great product!",
  "text_clean": "This product works perfectly...",
  "timestamp": 1699999999000,
  "helpful_vote": 12,
  "verified_purchase": true,
  "review_date": "2023-11-14T10:30:00Z",
  "year": 2023,
  "month": 11,
  "day": 14
}
```

**Índices**:
- `parent_asin` (campo único)
- `year` (campo único)
- `rating` (campo único)

---

## Resumen de Linaje de Datos

```
Fuente (UCSD McAuley Lab)
    │
    ▼
┌─────────────────────────────────────┐
│  INGESTA (src/ingest/ingest.py)     │
│  - Descarga JSONL.GZ                │
│  - Verificación SHA-256 en caché    │
│  - Creación dataset enriquecimiento │
│  - Subida a MinIO Bronze            │
└─────────────────────────────────────┘
    │
    ▼
┌─────────────────────────────────────┐
│  ETL (src/etl/etl.py)               │
│  - Lectura Bronze (Spark)           │
│  - Limpieza y validación            │
│  - Unión reseñas + metadatos        │
│  - Anonimización user_id (SHA-256)  │
│  - Escritura Silver (particionado)  │
│  - Creación agregaciones Gold       │
│  - Escritura MongoDB                │
└─────────────────────────────────────┘
    │
    ▼
┌─────────────────────────────────────┐
│  GOBIERNO (governance/*.py)         │
│  - Controles calidad de datos       │
│  - Generar reporte calidad          │
│  - Documentar linaje y seguridad    │
└─────────────────────────────────────┘
    │
    ▼
┌─────────────────────────────────────┐
│  ANALÍTICA (src/analytics/*.py)     │
│  - Insights de negocio (PySpark SQL)│
│  - Clustering/sentimiento MLlib     │
│  - Generar visualizaciones          │
└─────────────────────────────────────┘
```

---

## Seguridad y Privacidad

| Aspecto | Implementación |
|--------|----------------|
| **Manejo PII** | `user_id` hasheado con SHA-256 en capa Silver; original eliminado |
| **Datos en Reposo** | MinIO: Claves de acceso; MongoDB: Auth Replica Set (configurable) |
| **Datos en Tránsito** | Aislamiento red Docker; sin exposición externa por defecto |
| **Control de Acceso** | RBAC vía capa aplicación (no implementado en capa almacenamiento) |
| **Pista de Auditoría** | Reportes calidad datos + logs eventos Spark |
| **Retención** | Bronze: Crudo inmutable; Silver/Gold: Reconstruible desde Bronze |