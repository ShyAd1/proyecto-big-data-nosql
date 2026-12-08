# Data Dictionary - Amazon Reviews 2023 (Appliances Category)

## Overview
This document describes the schema, data types, origins, and descriptions for all fields across the Bronze, Silver, and Gold layers of the Amazon Reviews 2023 Appliances data pipeline.

**Source**: UCSD McAuley Lab - Amazon Reviews 2023 Dataset
**Category**: Appliances
**Last Updated**: 2024

---

## Bronze Layer (Raw Data)

### Reviews Dataset (`bronze/reviews/Appliances.jsonl.gz`)

| Field | Type | Origin | Description |
|-------|------|--------|-------------|
| `rating` | double | Source JSON | User rating (1-5 stars) |
| `title` | string | Source JSON | Review title/headline |
| `text` | string | Source JSON | Full review text body |
| `asin` | string | Source JSON | Child ASIN (specific product variant) |
| `parent_asin` | string | Source JSON | Parent ASIN (product family identifier) |
| `user_id` | string | Source JSON | Original user identifier (PII) |
| `timestamp` | long | Source JSON | Unix timestamp in milliseconds |
| `helpful_vote` | long | Source JSON | Number of helpful votes received |
| `verified_purchase` | boolean | Source JSON | Whether purchase was verified by Amazon |

### Metadata Dataset (`bronze/meta/meta_Appliances.jsonl.gz`)

| Field | Type | Origin | Description |
|-------|------|--------|-------------|
| `main_category` | string | Source JSON | Top-level category (e.g., "Appliances") |
| `title` | string | Source JSON | Product title |
| `average_rating` | double | Source JSON | Average rating across all reviews |
| `rating_number` | long | Source JSON | Total number of ratings |
| `features` | array<string> | Source JSON | Product features/bullet points |
| `description` | array<string> | Source JSON | Product description paragraphs |
| `price` | double | Source JSON | Product price in USD |
| `store` | string | Source JSON | Store/brand name |
| `categories` | array<string> | Source JSON | Category hierarchy path |
| `details` | map<string,string> | Source JSON | Additional product specifications |
| `parent_asin` | string | Source JSON | Parent ASIN (join key) |
| `bought_together` | array<string> | Source JSON | Frequently bought together ASINs |

### Enrichment Dataset (`bronze/enrichment/enriched_products.json`)

| Field | Type | Origin | Description |
|-------|------|--------|-------------|
| `parent_asin` | string | Derived (meta) | Product family identifier |
| `title` | string | Source JSON | Product title |
| `main_category` | string | Source JSON | Top-level category |
| `categories` | array<string> | Source JSON | Category hierarchy |
| `price` | double | Source JSON | Product price |
| `average_rating` | double | Source JSON | Metadata average rating |
| `rating_number` | long | Source JSON | Metadata rating count |
| `features` | array<string> | Source JSON | Product features |
| `description` | array<string> | Source JSON | Product description |
| `details` | map<string,string> | Source JSON | Product specifications |
| `store` | string | Source JSON | Store/brand |
| `bought_together` | array<string> | Source JSON | Co-purchase ASINs |
| `review_count` | long | Derived (reviews) | Total reviews for this product |
| `avg_rating_calculated` | double | Derived (reviews) | Calculated average from reviews |
| `rating_min` | double | Derived (reviews) | Minimum rating |
| `rating_max` | double | Derived (reviews) | Maximum rating |
| `verified_purchase_ratio` | double | Derived (reviews) | Ratio of verified purchases |
| `avg_review_length` | double | Derived (reviews) | Average review text length |
| `ratings_distribution` | map<string,long> | Derived (reviews) | Count per rating value (1-5) |

---

## Silver Layer (Cleaned & Joined)

**Location**: `s3a://silver/appliances_reviews/` (partitioned by `year`, `rating`)
**Format**: Apache Parquet

| Field | Type | Origin | Transformation | Description |
|-------|------|--------|----------------|-------------|
| `parent_asin` | string | Both | Join key | Product family identifier |
| `product_title` | string | Meta | Cleaned (trim, normalize whitespace) | Product title |
| `main_category` | string | Meta | Pass-through | Top-level category |
| `categories` | array<string> | Meta | Pass-through | Category hierarchy |
| `price` | double | Meta | Validated >= 0 | Product price |
| `product_avg_rating` | double | Meta | Renamed from average_rating | Metadata average rating |
| `product_rating_count` | long | Meta | Renamed from rating_number | Metadata rating count |
| `features` | array<string> | Meta | Pass-through | Product features |
| `description` | array<string> | Meta | Pass-through | Product description |
| `store` | string | Meta | Pass-through | Store/brand |
| `asin` | string | Reviews | Pass-through | Child ASIN |
| `user_id_hash` | string | Reviews | SHA-256(user_id) | Anonymized user identifier |
| `rating` | double | Reviews | Validated [1,5] | User rating |
| `title_clean` | string | Reviews | Cleaned (trim, normalize whitespace) | Review title |
| `text_clean` | string | Reviews | Cleaned (trim, normalize whitespace) | Review text |
| `timestamp` | long | Reviews | Pass-through | Original Unix timestamp (ms) |
| `helpful_vote` | long | Reviews | Default 0 if null | Helpful votes |
| `verified_purchase` | boolean | Reviews | Default false if null | Verified purchase flag |
| `review_date` | timestamp | Reviews | from_unixtime(timestamp/1000) | Parsed review datetime |
| `year` | int | Reviews | year(review_date) | Partition column |
| `month` | int | Reviews | month(review_date) | Review month |
| `day` | int | Reviews | dayofmonth(review_date) | Review day |

### Data Quality Rules Applied (Silver)
1. **Completeness**: No nulls in `parent_asin`, `user_id_hash`, `rating`, `review_date`
2. **Validity**: `rating` ∈ [1,5], `year` ∈ [1990,2030], `price` ≥ 0
3. **Uniqueness**: Unique on (`user_id_hash`, `parent_asin`, `timestamp`)
4. **Consistency**: `year(review_date)` == `year` column
5. **Referential Integrity**: All `parent_asin` have matching metadata (left join preserves all reviews)
6. **Anonymization**: `user_id` → `user_id_hash` via SHA-256 (original PII dropped)

---

## Gold Layer (Analytical Aggregations)

### 1. Product Analytics (`gold/product_analytics/`)

| Field | Type | Description |
|-------|------|-------------|
| `parent_asin` | string | Product identifier |
| `product_title` | string | Product title |
| `main_category` | string | Category |
| `price` | double | Product price |
| `total_reviews` | long | Total review count |
| `avg_rating` | double | Average rating (calculated) |
| `min_rating` | double | Minimum rating |
| `max_rating` | double | Maximum rating |
| `rating_stddev` | double | Rating standard deviation |
| `avg_helpful_votes` | double | Average helpful votes |
| `verified_purchases` | long | Count of verified purchases |
| `verified_purchase_ratio` | double | Verified/total ratio |
| `avg_review_length` | double | Average review text length |
| `review_years` | array<int> | Years with reviews |

### 2. Yearly Trends (`gold/yearly_trends/`)

| Field | Type | Description |
|-------|------|-------------|
| `year` | int | Year |
| `total_reviews` | long | Total reviews in year |
| `avg_rating` | double | Average rating in year |
| `products_reviewed` | long | Distinct products reviewed |
| `verified_purchases` | long | Verified purchases in year |

### 3. Category Analytics (`gold/category_analytics/`)

| Field | Type | Description |
|-------|------|-------------|
| `main_category` | string | Category name |
| `total_reviews` | long | Total reviews |
| `avg_rating` | double | Average rating |
| `unique_products` | long | Distinct products |
| `avg_price` | double | Average product price |

### 4. Rating Distribution (`gold/rating_distribution/`)

| Field | Type | Description |
|-------|------|-------------|
| `rating` | double | Rating value (1-5) |
| `count` | long | Number of reviews |

### 5. Top Products (`gold/top_products/`)

| Field | Type | Description |
|-------|------|-------------|
| `parent_asin` | string | Product identifier |
| `product_title` | string | Product title |
| `main_category` | string | Category |
| `price` | double | Product price |
| `review_count` | long | Number of reviews (≥10) |
| `avg_rating` | double | Average rating |

---

## MongoDB Collection: `bigdata_amazon.appliances_analytics`

**Document Structure** (one document per review with embedded product info):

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

**Indexes**:
- `parent_asin` (single field)
- `year` (single field)
- `rating` (single field)

---

## Data Lineage Summary

```
Source (UCSD McAuley Lab)
    │
    ▼
┌─────────────────────────────────────┐
│  INGESTION (src/ingest/ingest.py)   │
│  - Download JSONL.GZ                │
│  - SHA-256 cache verification       │
│  - Create enrichment dataset        │
│  - Upload to MinIO Bronze           │
└─────────────────────────────────────┘
    │
    ▼
┌─────────────────────────────────────┐
│  ETL (src/etl/etl.py)               │
│  - Read Bronze (Spark)              │
│  - Clean & validate                 │
│  - Join reviews + metadata          │
│  - Anonymize user_id (SHA-256)      │
│  - Write Silver (partitioned)       │
│  - Create Gold aggregations         │
│  - Write MongoDB                    │
└─────────────────────────────────────┘
    │
    ▼
┌─────────────────────────────────────┐
│  GOVERNANCE (governance/*.py)       │
│  - Data quality checks              │
│  - Generate quality report          │
│  - Document lineage & security      │
└─────────────────────────────────────┘
    │
    ▼
┌─────────────────────────────────────┐
│  ANALYTICS (src/analytics/*.py)     │
│  - Business insights (PySpark SQL)  │
│  - MLlib clustering/sentiment       │
│  - Generate visualizations          │
└─────────────────────────────────────┘
```

---

## Security & Privacy

| Aspect | Implementation |
|--------|----------------|
| **PII Handling** | `user_id` hashed with SHA-256 at Silver layer; original dropped |
| **Data at Rest** | MinIO: Access keys; MongoDB: Replica Set auth (configurable) |
| **Data in Transit** | Docker network isolation; no external exposure by default |
| **Access Control** | RBAC via application layer (not implemented at storage layer) |
| **Audit Trail** | Data quality reports + Spark event logs |
| **Retention** | Bronze: Immutable raw; Silver/Gold: Rebuildable from Bronze |