# Data Lineage & Security Documentation

## 1. Data Lineage (End-to-End Traceability)

### 1.1 Lineage Overview

The Amazon Reviews 2023 Appliances pipeline implements comprehensive data lineage tracking from source to consumption, enabling full traceability of any data point back to its origin.

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                         COMPLETE DATA LINEAGE GRAPH                             │
└─────────────────────────────────────────────────────────────────────────────────┘

┌──────────────┐     ┌──────────────┐     ┌──────────────┐     ┌──────────────┐
│   SOURCE     │────▶│  INGESTION   │────▶│   BRONZE     │────▶│    ETL       │
│  (UCSD       │     │  (ingest.py) │     │  (MinIO)     │     │  (etl.py)    │
│   McAuley)   │     │              │     │              │     │              │
└──────────────┘     └──────────────┘     └──────────────┘     └──────┬───────┘
                                                                       │
                    ┌──────────────┐     ┌──────────────┐             │
                    │  GOVERNANCE  │◀───│   SILVER     │◀────────────┘
                    │  (dq_checks) │     │  (Parquet)   │
                    └──────┬───────┘     └──────────────┘
                           │
          ┌────────────────┼────────────────┐
          ▼                ▼                ▼
    ┌──────────┐    ┌──────────┐    ┌──────────┐
    │   GOLD   │    │  MONGO   │    │ANALYTICS │
    │ (Parquet)│    │  (NoSQL) │    │ (ML/SQL) │
    └──────────┘    └──────────┘    └──────────┘
```

### 1.2 Detailed Transformation Lineage

#### Stage 1: Source → Bronze (Ingestion)
| Transformation | Input | Output | Tool | Checksum |
|----------------|-------|--------|------|----------|
| Download & verify | HTTPS (UCSD) | Local `.jsonl.gz` | `ingest.py` | SHA-256 cached |
| Create enrichment | Reviews + Meta | `enriched_products.json` | `ingest.py` | Computed |
| Upload to MinIO | 3 local files | `s3://bronze/...` | `boto3` | Verified via list |

**Bronze Objects**:
- `s3://bronze/reviews/Appliances.jsonl.gz` (raw reviews)
- `s3://bronze/meta/meta_Appliances.jsonl.gz` (raw metadata)
- `s3://bronze/enrichment/enriched_products.json` (pre-computed aggregates)

#### Stage 2: Bronze → Silver (ETL Cleaning & Join)
| Transformation | Logic | Output Partitioning |
|----------------|-------|---------------------|
| Schema enforcement | Explicit StructType | - |
| Null filtering | Drop null `parent_asin`, `user_id`, `rating` | - |
| Deduplication | `dropDuplicates(["user_id", "parent_asin", "timestamp"])` | - |
| Rating validation | Filter `rating BETWEEN 1 AND 5` | - |
| Timestamp parsing | `from_unixtime(timestamp/1000)` → `review_date` | - |
| Date extraction | `year()`, `month()`, `dayofmonth()` | Partition by `year`, `rating` |
| PII anonymization | `sha2(user_id, 256)` → `user_id_hash`, drop `user_id` | - |
| Text normalization | `trim(regexp_replace(text, '\s+', ' '))` | - |
| Left join | Reviews ⟕ Meta on `parent_asin` | - |

**Silver Location**: `s3a://silver/appliances_reviews/year=*/rating=*/`

#### Stage 3: Silver → Gold (Analytical Aggregations)
| Gold Table | Source | Aggregation Logic |
|------------|--------|-------------------|
| `product_analytics` | Silver | GroupBy `parent_asin` + stats |
| `yearly_trends` | Silver | GroupBy `year` + stats |
| `category_analytics` | Silver | GroupBy `main_category` + stats |
| `rating_distribution` | Silver | GroupBy `rating` + count |
| `top_products` | Silver | GroupBy `parent_asin`, filter `count>=10`, top 100 |

#### Stage 4: Silver → MongoDB (NoSQL Load)
| Transformation | Logic |
|----------------|-------|
| Document projection | Select all Silver columns |
| Write mode | Overwrite (full refresh) |
| Collection | `bigdata_amazon.appliances_analytics` |
| Indexes | `parent_asin`, `year`, `rating` |

### 1.3 Column-Level Lineage Example

Tracking `avg_rating` in `gold/product_analytics` back to source:

```
gold/product_analytics.avg_rating
    │
    ▼ (avg("rating") aggregation)
silver.appliances_reviews.rating
    │
    ▼ (validated, cleaned)
bronze/reviews/Appliances.jsonl.gz.rating
    │
    ▼ (downloaded from)
HTTPS://mcauleylab.ucsd.edu/.../Appliances.jsonl.gz
    │
    ▼ (original source)
UCSD McAuley Lab - Amazon Reviews 2023
```

### 1.4 Lineage Metadata Capture

Each pipeline stage captures metadata for auditability:

| Metadata | Captured At | Stored In |
|----------|-------------|-----------|
| Source URL & download timestamp | Ingestion | `data/downloads/cache_manifest.json` |
| SHA-256 of source files | Ingestion | `cache_manifest.json` |
| Record counts per stage | ETL (Spark) | Spark UI / Logs |
| Data quality check results | Governance | `gold/governance/data_quality_report.json` |
| Gold table row counts | ETL | Gold Parquet metadata |
| MongoDB document count | ETL | MongoDB collection stats |
| Spark job IDs & timestamps | ETL | Spark History Server |

---

## 2. Security Architecture

### 2.1 Threat Model

| Asset | Threat | Mitigation |
|-------|--------|------------|
| Raw data (Bronze) | Unauthorized read | MinIO credentials, network isolation |
| PII (user_id) | Exposure | SHA-256 hashing at Silver, original dropped |
| Processed data (Silver/Gold) | Tampering | Immutable Parquet, overwrite-only pipelines |
| MongoDB | Unauthorized access | Replica Set, internal network only |
| Spark jobs | Code injection | Fixed jar versions, no dynamic code |
| Network | Sniffing | Docker bridge network, no host exposure |

### 2.2 Data Classification

| Layer | Classification | Retention | Encryption |
|-------|----------------|-----------|------------|
| Bronze (raw) | Public (source is public) | Immutable, permanent | At rest: MinIO config |
| Silver (cleaned) | Internal (anonymized) | Rebuildable from Bronze | At rest: MinIO config |
| Gold (analytics) | Internal | Rebuildable from Silver | At rest: MinIO config |
| MongoDB | Internal (anonymized) | Rebuildable from Silver | TLS configurable |

### 2.3 PII Handling - Anonymization Details

**Original PII Field**: `user_id` (string, e.g., "A2XAMPLE123")

**Transformation** (in `etl.py`):
```python
# SHA-256 hash with no salt (deterministic for analytics)
user_id_hash = sha2(col("user_id"), 256)

# Original column dropped immediately
reviews_clean = reviews_clean.drop("user_id")
```

**Properties**:
- ✅ Irreversible (cryptographic hash)
- ✅ Deterministic (same user → same hash, enables user-level analytics)
- ✅ No salt (simpler, but vulnerable to rainbow tables if hash leaked)
- ✅ Original `user_id` never persists beyond Silver transformation

**Risk Assessment**: Low. Source dataset is public research data; user_ids are already pseudonymized by Amazon. Additional hashing provides defense-in-depth.

### 2.4 Access Control (RBAC Design)

While the current deployment uses shared credentials for simplicity, the architecture supports RBAC:

| Role | Bronze | Silver | Gold | MongoDB | Spark UI |
|------|--------|--------|------|---------|----------|
| Data Engineer | R/W | R/W | R/W | R/W | Admin |
| Data Analyst | R | R | R | R | View |
| Data Scientist | R | R | R | R | View |
| Auditor | R | R | R | R | View |
| Pipeline (automated) | W | W | W | W | - |

**Implementation Path** (future):
1. MinIO: IAM policies per bucket/prefix
2. MongoDB: Built-in roles (readWrite, read, dbAdmin)
3. Spark: Kubernetes RBAC / YARN queue ACLs

### 2.5 Network Security

```
┌─────────────────────────────────────────────────────────────┐
│                    DOCKER NETWORK: bigdata-net              │
│  ┌─────────┐  ┌─────────┐  ┌─────────┐  ┌─────────┐        │
│  │  MinIO  │  │ MongoDB │  │ Spark   │  │ Spark   │        │
│  │  :9000  │  │  :27017 │  │ Master  │  │ Worker  │        │
│  └────┬────┘  └────┬────┘  └────┬────┘  └────┬────┘        │
│       │            │            │            │              │
│       └────────────┴────────────┴────────────┘              │
│                        │                                     │
│              ┌─────────┴─────────┐                           │
│              │   Host Ports      │                           │
│              │ 9000,9001,27017,  │                           │
│              │ 27018,27019,8080, │                           │
│              │ 8081              │                           │
│              └───────────────────┘                           │
└─────────────────────────────────────────────────────────────┘
```

- All inter-service communication on `bigdata-net` bridge network
- Only explicitly mapped ports exposed to host
- No external internet access required after image pull
- MinIO console (9001) and Spark UIs (8080, 8081) for monitoring only

### 2.6 Secrets Management

| Secret | Current | Production Recommendation |
|--------|---------|---------------------------|
| MinIO root credentials | `docker-compose.yml` | Docker secrets / HashiCorp Vault |
| MongoDB credentials | None (local dev) | MongoDB auth + Docker secrets |
| Spark AWS credentials | `docker-compose.yml` | IAM roles / AWS Secrets Manager |

**Current State**: Development configuration with hardcoded credentials for simplicity.
**Production Path**: Externalize all secrets; rotate regularly.

---

## 3. Compliance & Audit

### 3.1 Audit Trail Capabilities

| Question | Answer |
|----------|--------|
| Who accessed what data? | Spark event logs + MongoDB audit logs (if enabled) |
| When was data transformed? | Pipeline timestamps in quality reports |
| What transformations applied? | Version-controlled ETL code (`src/etl/etl.py`) |
| Can we reproduce results? | Yes - Bronze is immutable, Silver/Gold rebuildable |
| Data quality at each stage? | `governance/data_quality_report.json` |

### 3.2 GDPR/Privacy Considerations

| Requirement | Status |
|-------------|--------|
| Right to erasure | Supported - rebuild pipeline excluding user |
| Data minimization | ✅ Only required fields retained |
| Purpose limitation | ✅ Analytics only |
| Storage limitation | ✅ Bronze immutable, derived layers rebuildable |
| Integrity & confidentiality | ✅ Hashing, network isolation |
| Accountability | ✅ Lineage docs, quality reports |

### 3.3 Incident Response

| Scenario | Detection | Response |
|----------|-----------|----------|
| Data corruption in Silver | Quality check FAIL | Re-run ETL from Bronze |
| MongoDB primary failure | Healthcheck / rs.status() | Auto failover (Replica Set) |
| MinIO unavailable | Healthcheck | Restart container, check volume |
| PII leak detected | Audit log review | Rotate hashes, rebuild Silver |

---

## 4. Operational Procedures

### 4.1 Lineage Verification Checklist

Run after each pipeline execution:

```bash
# 1. Verify Bronze objects exist
aws s3 ls s3://bronze/ --endpoint-url http://localhost:9000

# 2. Verify Silver partitions
aws s3 ls s3://silver/appliances_reviews/ --recursive --endpoint-url http://localhost:9000

# 3. Verify Gold tables
aws s3 ls s3://gold/ --recursive --endpoint-url http://localhost:9000

# 4. Check MongoDB count
docker exec mongo1 mongosh --eval 'db.appliances_analytics.countDocuments()' bigdata_amazon

# 5. Run quality checks
docker exec spark-master python /app/governance/data_quality_checks.py

# 6. Verify report
cat governance/data_quality_report.json
```

### 4.2 Security Hardening Checklist (Production)

- [ ] Enable MinIO TLS (certificates)
- [ ] Enable MongoDB authentication + TLS
- [ ] Configure Spark SSL for RPC/UI
- [ ] Implement secrets management (Vault/Sealed Secrets)
- [ ] Enable MongoDB audit logging
- [ ] Network policies (Kubernetes) / firewall rules
- [ ] Regular credential rotation
- [ ] Vulnerability scanning for base images
- [ ] Backup strategy for Bronze (immutable) + MongoDB

---

## 5. Appendix: Lineage Query Examples

### 5.1 Find all downstream tables for a Bronze object
```sql
-- Conceptual: Bronze reviews → Silver → {product_analytics, yearly_trends, ...}
-- Implemented via metadata tracking in quality reports
```

### 5.2 Trace a Gold metric to source record
```python
# Given: gold/product_analytics row for parent_asin=B0001
# Trace:
# 1. Silver: SELECT * FROM silver WHERE parent_asin='B0001'
# 2. Bronze: zcat bronze/reviews/Appliances.jsonl.gz | grep B0001
# 3. Source: Original UCSD JSONL line
```

### 5.3 Verify anonymization completeness
```sql
-- Check no original user_id in Silver/Gold/MongoDB
SELECT COUNT(*) FROM silver WHERE user_id IS NOT NULL;  -- Should be 0
SELECT COUNT(*) FROM gold.product_analytics WHERE user_id IS NOT NULL;  -- Should be 0
db.appliances_analytics.find({user_id: {$exists: true}}).count()  -- Should be 0
```