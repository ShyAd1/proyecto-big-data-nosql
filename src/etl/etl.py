#!/usr/bin/env python3
"""
ETL Pipeline for Amazon Reviews 2023 - Appliances Category
Reads from MinIO Bronze, processes with PySpark, writes to Silver/Gold zones and MongoDB.
"""

import sys
import json
from datetime import datetime
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, year, month, dayofmonth, to_timestamp, from_unixtime,
    sha2, concat_ws, lit, when, isnan, count, avg, min as spark_min,
    max as spark_max, sum as spark_sum, stddev, collect_list,
    size, split, regexp_replace, lower, trim, udf, length,
    countDistinct
)
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType, DoubleType,
    IntegerType, BooleanType, ArrayType, MapType, TimestampType
)

# Add src to path for shared config
sys.path.insert(0, str(Path(__file__).parent.parent))
from config import (
    MINIO_ENDPOINT, MINIO_ACCESS_KEY, MINIO_SECRET_KEY, MINIO_REGION,
    BRONZE_BUCKET, SILVER_BUCKET, GOLD_BUCKET,
    MONGO_URI, MONGO_DATABASE, MONGO_COLLECTION
)


def create_spark_session() -> SparkSession:
    """Create and configure Spark session with S3/MinIO and MongoDB connectors."""
    spark = SparkSession.builder \
        .appName("AmazonReviewsETL") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
        .config("spark.driver.memory", "4g") \
        .config("spark.executor.memory", "4g") \
        .config("spark.executor.cores", "2") \
        .config("spark.default.parallelism", "8") \
        .config("spark.sql.shuffle.partitions", "8") \
        .config("spark.jars.packages",
                "org.apache.hadoop:hadoop-aws:3.3.4,"
                "com.amazonaws:aws-java-sdk-bundle:1.12.480,"
                "org.mongodb.spark:mongo-spark-connector_2.12:10.3.0") \
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT) \
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY) \
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY) \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider") \
        .config("spark.mongodb.read.connection.uri", MONGO_URI) \
        .config("spark.mongodb.write.connection.uri", MONGO_URI) \
        .config("spark.mongodb.write.database", MONGO_DATABASE) \
        .config("spark.mongodb.write.collection", MONGO_COLLECTION) \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    return spark


def define_schemas():
    """Define schemas for reviews and metadata."""
    reviews_schema = StructType([
        StructField("rating", DoubleType(), True),
        StructField("title", StringType(), True),
        StructField("text", StringType(), True),
        StructField("asin", StringType(), True),
        StructField("parent_asin", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("timestamp", LongType(), True),
        StructField("helpful_vote", LongType(), True),
        StructField("verified_purchase", BooleanType(), True),
    ])

    meta_schema = StructType([
        StructField("main_category", StringType(), True),
        StructField("title", StringType(), True),
        StructField("average_rating", DoubleType(), True),
        StructField("rating_number", LongType(), True),
        StructField("features", ArrayType(StringType()), True),
        StructField("description", ArrayType(StringType()), True),
        StructField("price", DoubleType(), True),
        StructField("store", StringType(), True),
        StructField("categories", ArrayType(StringType()), True),
        StructField("details", MapType(StringType(), StringType()), True),
        StructField("parent_asin", StringType(), True),
        StructField("bought_together", ArrayType(StringType()), True),
    ])

    return reviews_schema, meta_schema


def read_bronze_data(spark: SparkSession):
    """Read raw data from MinIO Bronze zone."""
    reviews_schema, meta_schema = define_schemas()

    print("Reading reviews from Bronze...")
    reviews_df = spark.read \
        .schema(reviews_schema) \
        .json(f"s3a://{BRONZE_BUCKET}/reviews/Appliances.jsonl.gz")

    print("Reading metadata from Bronze...")
    meta_df = spark.read \
        .schema(meta_schema) \
        .json(f"s3a://{BRONZE_BUCKET}/meta/meta_Appliances.jsonl.gz")

    print(f"Reviews count: {reviews_df.count()}")
    print(f"Metadata count: {meta_df.count()}")

    return reviews_df, meta_df


def clean_reviews(reviews_df):
    """Clean and transform reviews data."""
    print("Cleaning reviews...")
    counts = {"bronze_raw": reviews_df.count()}

    # Remove records with null parent_asin or user_id
    reviews_clean = reviews_df.filter(
        col("parent_asin").isNotNull() &
        col("user_id").isNotNull() &
        col("rating").isNotNull()
    )
    counts["after_null_filter"] = reviews_clean.count()
    counts["nulls_removed"] = counts["bronze_raw"] - counts["after_null_filter"]

    # Remove duplicates
    before_dedup = reviews_clean.count()
    reviews_clean = reviews_clean.dropDuplicates(["user_id", "parent_asin", "timestamp"])
    counts["after_dedup"] = reviews_clean.count()
    counts["duplicates_removed"] = before_dedup - counts["after_dedup"]

    # Validate rating range [1, 5]
    before_rating = reviews_clean.count()
    reviews_clean = reviews_clean.filter((col("rating") >= 1) & (col("rating") <= 5))
    counts["after_rating_filter"] = reviews_clean.count()
    counts["invalid_rating_removed"] = before_rating - counts["after_rating_filter"]

    # Convert timestamp to proper datetime
    reviews_clean = reviews_clean.withColumn(
        "review_date", from_unixtime(col("timestamp") / 1000).cast(TimestampType())
    ).withColumn(
        "year", year(col("review_date"))
    ).withColumn(
        "month", month(col("review_date"))
    ).withColumn(
        "day", dayofmonth(col("review_date"))
    )

    # Anonymize user_id with SHA-256
    reviews_clean = reviews_clean.withColumn(
        "user_id_hash", sha2(col("user_id"), 256)
    ).drop("user_id")

    # Clean text fields
    reviews_clean = reviews_clean.withColumn(
        "text_clean", trim(regexp_replace(col("text"), r"\s+", " "))
    ).withColumn(
        "title_clean", trim(regexp_replace(col("title"), r"\s+", " "))
    )

    # Fill nulls
    reviews_clean = reviews_clean.fillna({
        "helpful_vote": 0,
        "verified_purchase": False,
        "title_clean": "",
        "text_clean": ""
    })

    counts["silver_final"] = reviews_clean.count()
    print(f"Clean reviews count: {counts['silver_final']}")
    return reviews_clean, counts


def clean_metadata(meta_df):
    """Clean and transform metadata."""
    print("Cleaning metadata...")
    counts = {"bronze_raw": meta_df.count()}

    # Remove records with null parent_asin
    meta_clean = meta_df.filter(col("parent_asin").isNotNull())
    counts["after_null_filter"] = meta_clean.count()
    counts["nulls_removed"] = counts["bronze_raw"] - counts["after_null_filter"]

    # Remove duplicates
    before_dedup = meta_clean.count()
    meta_clean = meta_clean.dropDuplicates(["parent_asin"])
    counts["after_dedup"] = meta_clean.count()
    counts["duplicates_removed"] = before_dedup - counts["after_dedup"]

    # Fill nulls for numeric fields (price kept as null to avoid skewing averages)
    meta_clean = meta_clean.fillna({
        "average_rating": 0.0,
        "rating_number": 0
    })

    # Validate average_rating range
    before_rating = meta_clean.count()
    meta_clean = meta_clean.filter((col("average_rating") >= 0) & (col("average_rating") <= 5))
    counts["after_rating_filter"] = meta_clean.count()
    counts["invalid_rating_removed"] = before_rating - counts["after_rating_filter"]

    # Clean text fields
    meta_clean = meta_clean.withColumn(
        "title_clean", trim(regexp_replace(col("title"), r"\s+", " "))
    )

    counts["silver_final"] = meta_clean.count()
    print(f"Clean metadata count: {counts['silver_final']}")
    return meta_clean, counts


def join_reviews_metadata(reviews_df, meta_df):
    """Join reviews with product metadata on parent_asin."""
    print("Joining reviews with metadata...")

    # Select relevant metadata columns for join
    meta_select = meta_df.select(
        "parent_asin",
        "title_clean",
        "main_category",
        "categories",
        "price",
        "average_rating",
        "rating_number",
        "features",
        "description",
        "store"
    ).withColumnRenamed("title_clean", "product_title") \
     .withColumnRenamed("average_rating", "product_avg_rating") \
     .withColumnRenamed("rating_number", "product_rating_count")

    # Join
    joined_df = reviews_df.join(meta_select, on="parent_asin", how="left")

    print(f"Joined count: {joined_df.count()}")
    return joined_df


def write_silver(joined_df):
    """Write cleaned, joined data to Silver zone (partitioned by year and rating)."""
    print("Writing to Silver zone...")

    # Select and order columns for Silver
    silver_df = joined_df.select(
        "parent_asin",
        "product_title",
        "main_category",
        "categories",
        "price",
        "product_avg_rating",
        "product_rating_count",
        "features",
        "description",
        "store",
        "asin",
        "user_id_hash",
        "rating",
        "title_clean",
        "text_clean",
        "timestamp",
        "helpful_vote",
        "verified_purchase",
        "review_date",
        "year",
        "month",
        "day"
    )

    # Write partitioned by year and rating
    silver_df.write \
        .mode("overwrite") \
        .partitionBy("year", "rating") \
        .parquet(f"s3a://{SILVER_BUCKET}/appliances_reviews")

    print("Silver zone write complete")
    return silver_df


def create_gold_aggregations(silver_df):
    """Create Gold zone aggregations for analytics."""
    print("Creating Gold zone aggregations...")

    # 1. Product-level aggregations
    product_agg = silver_df.groupBy("parent_asin", "product_title", "main_category", "price") \
        .agg(
            count("*").alias("total_reviews"),
            avg("rating").alias("avg_rating"),
            spark_min("rating").alias("min_rating"),
            spark_max("rating").alias("max_rating"),
            stddev("rating").alias("rating_stddev"),
            avg("helpful_vote").alias("avg_helpful_votes"),
            spark_sum(when(col("verified_purchase"), 1).otherwise(0)).alias("verified_purchases"),
            (spark_sum(when(col("verified_purchase"), 1).otherwise(0)) / count("*")).alias("verified_purchase_ratio"),
            avg(length(col("text_clean"))).alias("avg_review_length"),
            collect_list("year").alias("review_years")
        )

    # 2. Yearly trend aggregations
    yearly_agg = silver_df.groupBy("year") \
        .agg(
            count("*").alias("total_reviews"),
            avg("rating").alias("avg_rating"),
            countDistinct("parent_asin").alias("products_reviewed"),
            spark_sum(when(col("verified_purchase"), 1).otherwise(0)).alias("verified_purchases")
        ).orderBy("year")

    # 3. Category-level aggregations
    category_agg = silver_df.groupBy("main_category") \
        .agg(
            count("*").alias("total_reviews"),
            avg("rating").alias("avg_rating"),
            countDistinct("parent_asin").alias("unique_products"),
            avg("price").alias("avg_price")
        ).orderBy(col("total_reviews").desc())

    # 4. Rating distribution
    rating_dist = silver_df.groupBy("rating") \
        .agg(count("*").alias("count")) \
        .orderBy("rating")

    # 5. Top products by review count
    top_products = silver_df.groupBy("parent_asin", "product_title", "main_category", "price") \
        .agg(count("*").alias("review_count"), avg("rating").alias("avg_rating")) \
        .filter(col("review_count") >= 10) \
        .orderBy(col("review_count").desc()) \
        .limit(100)

    print("Writing Gold zone...")

    # Write all gold tables
    product_agg.write.mode("overwrite").parquet(f"s3a://{GOLD_BUCKET}/product_analytics")
    yearly_agg.write.mode("overwrite").parquet(f"s3a://{GOLD_BUCKET}/yearly_trends")
    category_agg.write.mode("overwrite").parquet(f"s3a://{GOLD_BUCKET}/category_analytics")
    rating_dist.write.mode("overwrite").parquet(f"s3a://{GOLD_BUCKET}/rating_distribution")
    top_products.write.mode("overwrite").parquet(f"s3a://{GOLD_BUCKET}/top_products")

    print("Gold zone write complete")

    return {
        "product_analytics": product_agg,
        "yearly_trends": yearly_agg,
        "category_analytics": category_agg,
        "rating_distribution": rating_dist,
        "top_products": top_products
    }


def write_to_mongodb(silver_df):
    """Write processed data to MongoDB for NoSQL analytics."""
    print("Writing to MongoDB...")

    # Prepare document structure for MongoDB
    mongo_df = silver_df.select(
        "parent_asin",
        "product_title",
        "main_category",
        "categories",
        "price",
        "product_avg_rating",
        "product_rating_count",
        "features",
        "description",
        "store",
        "asin",
        "user_id_hash",
        "rating",
        "title_clean",
        "text_clean",
        "timestamp",
        "helpful_vote",
        "verified_purchase",
        "review_date",
        "year",
        "month",
        "day"
    )

    # Write to MongoDB
    mongo_df.write \
        .format("mongodb") \
        .mode("overwrite") \
        .option("database", MONGO_DATABASE) \
        .option("collection", MONGO_COLLECTION) \
        .option("replaceDocument", "false") \
        .save()

    print("MongoDB write complete")


def run_data_quality_checks(silver_df):
    """Run data quality checks on Silver data."""
    print("\n" + "=" * 50)
    print("DATA QUALITY CHECKS")
    print("=" * 50)

    checks = []

    # 1. Null checks
    null_checks = {
        "parent_asin": silver_df.filter(col("parent_asin").isNull()).count(),
        "user_id_hash": silver_df.filter(col("user_id_hash").isNull()).count(),
        "rating": silver_df.filter(col("rating").isNull()).count(),
        "review_date": silver_df.filter(col("review_date").isNull()).count(),
    }
    for field, null_count in null_checks.items():
        status = "PASS" if null_count == 0 else "FAIL"
        checks.append((f"Null check - {field}", status, f"Null count: {null_count}"))

    # 2. Rating range check [1, 5]
    invalid_rating = silver_df.filter((col("rating") < 1) | (col("rating") > 5)).count()
    checks.append(("Rating range [1,5]", "PASS" if invalid_rating == 0 else "FAIL",
                   f"Invalid ratings: {invalid_rating}"))

    # 3. Uniqueness check (user_id_hash, parent_asin, timestamp)
    total = silver_df.count()
    unique = silver_df.dropDuplicates(["user_id_hash", "parent_asin", "timestamp"]).count()
    dup_count = total - unique
    checks.append(("Uniqueness (user, product, time)", "PASS" if dup_count == 0 else "FAIL",
                   f"Duplicates: {dup_count}"))

    # 4. Referential integrity - all parent_asin should have metadata
    missing_meta = silver_df.filter(col("product_title").isNull()).count()
    checks.append(("Referential integrity (meta)", "PASS" if missing_meta == 0 else "WARN",
                   f"Reviews without metadata: {missing_meta}"))

    # 5. Verified purchase boolean check
    invalid_verified = silver_df.filter(
        ~col("verified_purchase").isin([True, False])
    ).count()
    checks.append(("Verified purchase boolean", "PASS" if invalid_verified == 0 else "FAIL",
                   f"Invalid values: {invalid_verified}"))

    # Print results
    all_pass = True
    for name, status, detail in checks:
        icon = "✓" if status == "PASS" else ("⚠" if status == "WARN" else "✗")
        print(f"  {icon} {name}: {status} - {detail}")
        if status == "FAIL":
            all_pass = False

    print("=" * 50)
    return all_pass, checks


def main():
    print("=" * 60)
    print("Amazon Reviews 2023 - Appliances ETL Pipeline")
    print("=" * 60)

    spark = create_spark_session()

    try:
        # Read from Bronze
        reviews_df, meta_df = read_bronze_data(spark)
        bronze_reviews_count = reviews_df.count()
        bronze_meta_count = meta_df.count()

        # Clean data (track pre-cleaning profiles)
        reviews_clean, reviews_counts = clean_reviews(reviews_df)
        meta_clean, meta_counts = clean_metadata(meta_df)

        # Join
        joined_df = join_reviews_metadata(reviews_clean, meta_clean)
        joined_count = joined_df.count()

        # Write Silver
        silver_df = write_silver(joined_df)
        silver_count = silver_df.count()

        # Create Gold aggregations
        gold_tables = create_gold_aggregations(silver_df)

        # Write to MongoDB
        write_to_mongodb(silver_df)

        # Data quality checks
        dq_pass, dq_results = run_data_quality_checks(silver_df)

        # Save pre-cleaning profile to data_quality_report.json
        pre_cleaning_profile = {
            "timestamp": datetime.now().isoformat(),
            "bronze": {
                "reviews_raw": bronze_reviews_count,
                "metadata_raw": bronze_meta_count
            },
            "reviews_cleaning": reviews_counts,
            "metadata_cleaning": meta_counts,
            "join": {
                "joined_count": joined_count,
                "reviews_lost_in_join": reviews_counts["silver_final"] - joined_count
            },
            "silver_final_count": silver_count
        }

        # Save to local file (governance/data_quality_report.json)
        from pathlib import Path
        report_dir = Path(__file__).resolve().parent.parent.parent / "governance"
        report_dir.mkdir(exist_ok=True)
        report_path = report_dir / "data_quality_report.json"

        # Load existing report if exists and merge
        existing_report = {}
        if report_path.exists():
            try:
                with open(report_path, "r") as f:
                    existing_report = json.load(f)
            except:
                pass

        # Merge pre_cleaning_profile into existing report
        existing_report["pre_cleaning_profile"] = pre_cleaning_profile

        with open(report_path, "w") as f:
            json.dump(existing_report, f, indent=2, default=str)

        print(f"\nPre-cleaning profile saved to: {report_path}")

        print("\n" + "=" * 60)
        if dq_pass:
            print("ETL PIPELINE COMPLETED SUCCESSFULLY")
        else:
            print("ETL PIPELINE COMPLETED WITH WARNINGS/FAILURES")
        print("=" * 60)
        print(f"Silver: s3a://{SILVER_BUCKET}/appliances_reviews (partitioned by year, rating)")
        print(f"Gold:   s3a://{GOLD_BUCKET}/ (5 analytical tables)")
        print(f"MongoDB: {MONGO_DATABASE}.{MONGO_COLLECTION}")

        return 0 if dq_pass else 1

    except Exception as e:
        print(f"\nETL FAILED: {e}")
        import traceback
        traceback.print_exc()
        return 1
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())