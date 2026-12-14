#!/usr/bin/env python3
"""
Data Quality Checks for Amazon Reviews 2023 - Appliances
Validates data at Silver and Gold layers, generates quality report.
"""

import sys
import json
from datetime import datetime
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, avg, min as spark_min, max as spark_max,
    stddev, sum as spark_sum, when, isnan, length, size
)
from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType, IntegerType, BooleanType, TimestampType

# Add src to path for shared config
sys.path.insert(0, str(Path(__file__).parent.parent / "src"))
from config import MINIO_ENDPOINT, MINIO_ACCESS_KEY, MINIO_SECRET_KEY, SILVER_BUCKET, GOLD_BUCKET, BRONZE_BUCKET

# Use relative path with auto-detection for Docker/Host
PROJECT_ROOT = Path(__file__).resolve().parents[1]
REPORT_PATH = PROJECT_ROOT / "governance" / "data_quality_report.json"


def create_spark_session():
    """Create Spark session for data quality checks."""
    return SparkSession.builder \
        .appName("DataQualityChecks") \
        .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.480") \
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT) \
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY) \
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY) \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider") \
        .getOrCreate()


def run_completeness_checks(df, layer_name):
    """Check for null values in critical columns."""
    print(f"\n{'='*60}")
    print(f"COMPLETENESS CHECKS - {layer_name}")
    print(f"{'='*60}")

    critical_columns = ["parent_asin", "user_id_hash", "rating", "review_date", "year"]
    results = {}

    for column in critical_columns:
        if column in df.columns:
            null_count = df.filter(col(column).isNull()).count()
            total_count = df.count()
            pct = (null_count / total_count * 100) if total_count > 0 else 0
            status = "PASS" if null_count == 0 else "FAIL"
            results[column] = {"null_count": null_count, "total": total_count, "pct": pct, "status": status}
            print(f"  {column}: {null_count} nulls ({pct:.2f}%) - {status}")
        else:
            results[column] = {"status": "SKIP", "reason": "Column not in schema"}

    return results


def run_validity_checks(df, layer_name):
    """Check data validity (ranges, formats, constraints)."""
    print(f"\n{'='*60}")
    print(f"VALIDITY CHECKS - {layer_name}")
    print(f"{'='*60}")

    results = {}

    # Rating range [1, 5]
    if "rating" in df.columns:
        invalid = df.filter((col("rating") < 1) | (col("rating") > 5)).count()
        total = df.count()
        status = "PASS" if invalid == 0 else "FAIL"
        results["rating_range"] = {"invalid_count": invalid, "total": total, "status": status}
        print(f"  Rating in [1,5]: {invalid} invalid - {status}")

    # Year range (reasonable)
    if "year" in df.columns:
        invalid_year = df.filter((col("year") < 1990) | (col("year") > 2030)).count()
        total = df.count()
        status = "PASS" if invalid_year == 0 else "FAIL"
        results["year_range"] = {"invalid_count": invalid_year, "total": total, "status": status}
        print(f"  Year in [1990,2030]: {invalid_year} invalid - {status}")

    # Price non-negative
    if "price" in df.columns:
        invalid_price = df.filter(col("price") < 0).count()
        total = df.count()
        status = "PASS" if invalid_price == 0 else "FAIL"
        results["price_non_negative"] = {"invalid_count": invalid_price, "total": total, "status": status}
        print(f"  Price >= 0: {invalid_price} invalid - {status}")

    # Verified purchase boolean
    if "verified_purchase" in df.columns:
        invalid_vp = df.filter(~col("verified_purchase").isin([True, False])).count()
        total = df.count()
        status = "PASS" if invalid_vp == 0 else "FAIL"
        results["verified_purchase_boolean"] = {"invalid_count": invalid_vp, "total": total, "status": status}
        print(f"  Verified purchase is boolean: {invalid_vp} invalid - {status}")

    # Text length reasonable
    if "text_clean" in df.columns:
        long_text = df.filter(length(col("text_clean")) > 50000).count()
        total = df.count()
        status = "PASS" if long_text == 0 else "WARN"
        results["text_length"] = {"long_count": long_text, "total": total, "status": status}
        print(f"  Text length <= 50000: {long_text} long - {status}")

    return results


def run_uniqueness_checks(df, layer_name):
    """Check for duplicate records."""
    print(f"\n{'='*60}")
    print(f"UNIQUENESS CHECKS - {layer_name}")
    print(f"{'='*60}")

    results = {}

    # Check uniqueness on business key
    if all(c in df.columns for c in ["user_id_hash", "parent_asin", "timestamp"]):
        total = df.count()
        unique = df.dropDuplicates(["user_id_hash", "parent_asin", "timestamp"]).count()
        dup_count = total - unique
        status = "PASS" if dup_count == 0 else "FAIL"
        results["business_key_unique"] = {"total": total, "unique": unique, "duplicates": dup_count, "status": status}
        print(f"  Business key (user, product, time): {dup_count} duplicates - {status}")

    # Check parent_asin uniqueness in metadata context
    if "parent_asin" in df.columns:
        total_products = df.select("parent_asin").distinct().count()
        total_rows = df.count()
        results["distinct_products"] = {"distinct_count": total_products, "total_rows": total_rows}
        print(f"  Distinct products: {total_products}")

    return results


def run_consistency_checks(df, layer_name):
    """Check cross-field consistency and referential integrity."""
    print(f"\n{'='*60}")
    print(f"CONSISTENCY CHECKS - {layer_name}")
    print(f"{'='*60}")

    results = {}

    # Review date vs year consistency
    if all(c in df.columns for c in ["review_date", "year"]):
        from pyspark.sql.functions import year as spark_year
        inconsistent = df.filter(spark_year(col("review_date")) != col("year")).count()
        total = df.count()
        status = "PASS" if inconsistent == 0 else "FAIL"
        results["date_year_consistency"] = {"inconsistent": inconsistent, "total": total, "status": status}
        print(f"  review_date year == year column: {inconsistent} inconsistent - {status}")

    # Product title not empty when parent_asin present
    if all(c in df.columns for c in ["parent_asin", "product_title"]):
        missing_title = df.filter(col("parent_asin").isNotNull() & (col("product_title").isNull() | (col("product_title") == ""))).count()
        total = df.filter(col("parent_asin").isNotNull()).count()
        status = "PASS" if missing_title == 0 else "WARN"
        results["product_title_present"] = {"missing": missing_title, "total_with_asin": total, "status": status}
        print(f"  Product title present for parent_asin: {missing_title} missing - {status}")

    return results


def run_gold_layer_checks(spark):
    """Run specific checks on Gold layer analytical tables."""
    print(f"\n{'='*60}")
    print(f"GOLD LAYER ANALYTICAL CHECKS")
    print(f"{'='*60}")

    results = {}

    tables = [
        ("product_analytics", "parent_asin"),
        ("yearly_trends", "year"),
        ("category_analytics", "main_category"),
        ("rating_distribution", "rating"),
        ("top_products", "parent_asin")
    ]

    for table_name, key_col in tables:
        try:
            df = spark.read.parquet(f"s3a://{GOLD_BUCKET}/{table_name}")
            count_rows = df.count()
            null_keys = df.filter(col(key_col).isNull()).count() if key_col in df.columns else 0
            status = "PASS" if count_rows > 0 and null_keys == 0 else ("WARN" if count_rows > 0 else "FAIL")
            results[table_name] = {"rows": count_rows, "null_keys": null_keys, "status": status}
            print(f"  {table_name}: {count_rows} rows, {null_keys} null {key_col} - {status}")
        except Exception as e:
            results[table_name] = {"status": "FAIL", "error": str(e)}
            print(f"  {table_name}: FAIL - {e}")

    return results


def generate_quality_report(all_results):
    """Generate comprehensive data quality report."""
    report = {
        "timestamp": datetime.now().isoformat(),
        "summary": {
            "total_checks": 0,
            "passed": 0,
            "failed": 0,
            "warnings": 0,
            "skipped": 0
        },
        "details": all_results
    }

    # Count statuses
    for layer, checks in all_results.items():
        if isinstance(checks, dict):
            for check_name, result in checks.items():
                if isinstance(result, dict) and "status" in result:
                    report["summary"]["total_checks"] += 1
                    status = result["status"]
                    if status == "PASS":
                        report["summary"]["passed"] += 1
                    elif status == "FAIL":
                        report["summary"]["failed"] += 1
                    elif status == "WARN":
                        report["summary"]["warnings"] += 1
                    elif status == "SKIP":
                        report["summary"]["skipped"] += 1

    return report


def compute_pre_cleaning_profile(spark):
    """Compute pre-cleaning profile: Bronze raw vs Silver cleaned counts."""
    print("\n" + "=" * 60)
    print("PRE-CLEANING PROFILE (Bronze → Silver)")
    print("=" * 60)

    profile = {}

    # Read Bronze raw data
    print("\nReading Bronze layer (raw)...")
    try:
        bronze_df = spark.read.parquet(f"s3a://{BRONZE_BUCKET}/appliances_reviews_raw")
        bronze_count = bronze_df.count()
        print(f"Bronze raw records: {bronze_count}")
        profile["bronze_raw_records"] = bronze_count
    except Exception as e:
        print(f"Could not read Bronze: {e}")
        profile["bronze_raw_records"] = None

    # Read Silver cleaned data
    print("\nReading Silver layer (cleaned)...")
    silver_df = spark.read.parquet(f"s3a://{SILVER_BUCKET}/appliances_reviews")
    silver_count = silver_df.count()
    print(f"Silver cleaned records: {silver_count}")
    profile["silver_cleaned_records"] = silver_count

    # Calculate differences
    if profile["bronze_raw_records"] is not None:
        profile["records_removed"] = profile["bronze_raw_records"] - silver_count
        profile["removal_pct"] = round((profile["records_removed"] / profile["bronze_raw_records"]) * 100, 2)
        print(f"Records removed: {profile['records_removed']} ({profile['removal_pct']}%)")

    # Nulls in critical columns (Bronze)
    if profile["bronze_raw_records"] is not None:
        critical_cols = ["parent_asin", "user_id", "rating", "timestamp", "year"]
        nulls_removed = {}
        for col_name in critical_cols:
            if col_name in bronze_df.columns:
                null_count = bronze_df.filter(col(col_name).isNull()).count()
                nulls_removed[col_name] = null_count
        profile["nulls_removed_per_column"] = nulls_removed
        print(f"Nulls removed per column: {nulls_removed}")

    # Duplicates removed (business key: user_id, parent_asin, timestamp)
    if profile["bronze_raw_records"] is not None:
        if all(c in bronze_df.columns for c in ["user_id", "parent_asin", "timestamp"]):
            total_bronze = bronze_df.count()
            unique_bronze = bronze_df.dropDuplicates(["user_id", "parent_asin", "timestamp"]).count()
            dup_removed = total_bronze - unique_bronze
            profile["duplicates_removed"] = dup_removed
            print(f"Duplicates removed (business key): {dup_removed}")

    # Final target count (should match 2,105,948)
    profile["final_target"] = 2105948
    profile["matches_target"] = silver_count == 2105948
    print(f"Final Silver count matches target (2,105,948): {profile['matches_target']}")

    return profile


def main():
    print("=" * 60)
    print("DATA QUALITY CHECKS - Amazon Reviews Appliances")
    print("=" * 60)

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    all_results = {}

    try:
        # Compute pre-cleaning profile (Bronze vs Silver)
        pre_cleaning_profile = compute_pre_cleaning_profile(spark)

        # Read Silver layer
        print("\nReading Silver layer...")
        silver_df = spark.read.parquet(f"s3a://{SILVER_BUCKET}/appliances_reviews")
        print(f"Silver records: {silver_df.count()}")

        # Run all check categories on Silver
        all_results["silver_completeness"] = run_completeness_checks(silver_df, "Silver")
        all_results["silver_validity"] = run_validity_checks(silver_df, "Silver")
        all_results["silver_uniqueness"] = run_uniqueness_checks(silver_df, "Silver")
        all_results["silver_consistency"] = run_consistency_checks(silver_df, "Silver")

        # Run Gold layer checks
        all_results["gold_layer"] = run_gold_layer_checks(spark)

        # Generate report
        report = generate_quality_report(all_results)
        report["pre_cleaning_profile"] = pre_cleaning_profile

        # Save report
        REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
        with open(REPORT_PATH, "w") as f:
            json.dump(report, f, indent=2, default=str)

        print("\n" + "=" * 60)
        print("DATA QUALITY REPORT SUMMARY")
        print("=" * 60)
        print(f"Total Checks: {report['summary']['total_checks']}")
        print(f"Passed:       {report['summary']['passed']}")
        print(f"Failed:       {report['summary']['failed']}")
        print(f"Warnings:     {report['summary']['warnings']}")
        print(f"Skipped:      {report['summary']['skipped']}")
        print(f"\nReport saved to: {REPORT_PATH}")

        # Also save to MinIO for persistence
        try:
            import boto3
            from botocore.config import Config
            s3 = boto3.client(
                's3',
                endpoint_url='http://minio:9000',
                aws_access_key_id='minioadmin',
                aws_secret_access_key='minioadmin123',
                config=Config(signature_version='s3v4'),
                region_name='us-east-1'
            )
            s3.upload_file(str(REPORT_PATH), "gold", "governance/data_quality_report.json")
            print("Report also uploaded to s3://gold/governance/data_quality_report.json")
        except Exception as e:
            print(f"Could not upload report to MinIO: {e}")

        return 0 if report['summary']['failed'] == 0 else 1

    except Exception as e:
        print(f"Data quality checks failed: {e}")
        import traceback
        traceback.print_exc()
        return 1
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())