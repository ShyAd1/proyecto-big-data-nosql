#!/usr/bin/env python3
"""
Ingestion Pipeline for Amazon Reviews 2023 - Appliances Category
Downloads from UCSD McAuley Lab, caches locally with SHA-256 verification,
and uploads to MinIO Bronze zone.
"""

import os
import sys
import hashlib
import gzip
import json
import shutil
from pathlib import Path
from urllib.request import urlopen, Request
from urllib.error import URLError, HTTPError
import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from tqdm import tqdm

# Add src to path for shared config
sys.path.insert(0, str(Path(__file__).parent.parent))
from config import MINIO_ENDPOINT, MINIO_ACCESS_KEY, MINIO_SECRET_KEY, MINIO_REGION, BRONZE_BUCKET

# Configuration
DATA_DIR = Path(__file__).parent.parent.parent / "data" / "downloads"
BRONZE_DIR = DATA_DIR / "bronze_staging"
DATA_DIR.mkdir(parents=True, exist_ok=True)
BRONZE_DIR.mkdir(parents=True, exist_ok=True)

# Official UCSD McAuley Lab URLs
REVIEWS_URL = "https://mcauleylab.ucsd.edu/public_datasets/data/amazon_2023/raw/review_categories/Appliances.jsonl.gz"
META_URL = "https://mcauleylab.ucsd.edu/public_datasets/data/amazon_2023/raw/meta_categories/meta_Appliances.jsonl.gz"

# Expected SHA-256 hashes (will be computed on first download and cached)
# These are placeholder - actual hashes computed on first run
CACHE_FILE = DATA_DIR / "cache_manifest.json"

# Bronze bucket paths
REVIEWS_OBJECT = "reviews/Appliances.jsonl.gz"
META_OBJECT = "meta/meta_Appliances.jsonl.gz"
ENRICHMENT_OBJECT = "enrichment/enriched_products.json"


def compute_sha256(filepath: Path) -> str:
    """Compute SHA-256 hash of a file."""
    sha256 = hashlib.sha256()
    with open(filepath, "rb") as f:
        for chunk in iter(lambda: f.read(8192), b""):
            sha256.update(chunk)
    return sha256.hexdigest()


def load_cache_manifest() -> dict:
    """Load the cache manifest with known hashes."""
    if CACHE_FILE.exists():
        with open(CACHE_FILE) as f:
            return json.load(f)
    return {}


def save_cache_manifest(manifest: dict):
    """Save the cache manifest."""
    with open(CACHE_FILE, "w") as f:
        json.dump(manifest, f, indent=2)


def download_with_progress(url: str, dest: Path, expected_hash: str = None) -> bool:
    """Download a file with progress bar and optional hash verification."""
    print(f"Downloading: {url}")
    print(f"Destination: {dest}")

    try:
        req = Request(url, headers={"User-Agent": "Mozilla/5.0"})
        with urlopen(req, timeout=30) as response:
            total_size = int(response.headers.get("Content-Length", 0))

            with open(dest, "wb") as f, tqdm(
                total=total_size,
                unit="B",
                unit_scale=True,
                unit_divisor=1024,
                desc=dest.name,
            ) as pbar:
                for chunk in iter(lambda: response.read(8192), b""):
                    f.write(chunk)
                    pbar.update(len(chunk))

        # Verify hash if provided
        if expected_hash:
            actual_hash = compute_sha256(dest)
            if actual_hash != expected_hash:
                print(f"HASH MISMATCH! Expected: {expected_hash}, Got: {actual_hash}")
                dest.unlink(missing_ok=True)
                return False
            print(f"Hash verified: {actual_hash}")
        else:
            # Compute and store hash for future verification
            actual_hash = compute_sha256(dest)
            print(f"Computed hash: {actual_hash}")

        return True

    except (URLError, HTTPError, Exception) as e:
        print(f"Download failed: {e}")
        dest.unlink(missing_ok=True)
        return False


def ensure_file_cached(url: str, filename: str) -> Path:
    """Ensure a file is downloaded and cached locally with hash verification."""
    manifest = load_cache_manifest()
    filepath = DATA_DIR / filename

    # Check if cached file exists and matches hash
    if filepath.exists() and filename in manifest:
        expected_hash = manifest[filename]
        actual_hash = compute_sha256(filepath)
        if actual_hash == expected_hash:
            print(f"Using cached file: {filename} (hash verified)")
            return filepath
        else:
            print(f"Cached file hash mismatch, re-downloading: {filename}")
            filepath.unlink()

    # Download file
    if download_with_progress(url, filepath, manifest.get(filename)):
        # Update manifest with new hash
        manifest[filename] = compute_sha256(filepath)
        save_cache_manifest(manifest)
        return filepath
    else:
        raise RuntimeError(f"Failed to download and verify: {url}")


def create_enrichment_data(reviews_path: Path, meta_path: Path, output_path: Path):
    """Create enriched product data by combining reviews and metadata statistics."""
    print("Creating enrichment data...")

    # Read metadata to get product info
    products = {}
    with gzip.open(meta_path, "rt", encoding="utf-8") as f:
        for line in f:
            try:
                record = json.loads(line.strip())
                parent_asin = record.get("parent_asin")
                if parent_asin:
                    products[parent_asin] = {
                        "parent_asin": parent_asin,
                        "title": record.get("title", ""),
                        "main_category": record.get("main_category", ""),
                        "categories": record.get("categories", []),
                        "price": record.get("price"),
                        "average_rating": record.get("average_rating"),
                        "rating_number": record.get("rating_number"),
                        "features": record.get("features", []),
                        "description": record.get("description", []),
                        "details": record.get("details", {}),
                        "store": record.get("store", ""),
                        "bought_together": record.get("bought_together", []),
                    }
            except json.JSONDecodeError:
                continue

    # Aggregate review statistics
    review_stats = {}
    with gzip.open(reviews_path, "rt", encoding="utf-8") as f:
        for line in f:
            try:
                record = json.loads(line.strip())
                parent_asin = record.get("parent_asin")
                if not parent_asin:
                    continue

                rating = record.get("rating", 0)
                verified = record.get("verified_purchase", False)
                text_len = len(record.get("text", ""))

                if parent_asin not in review_stats:
                    review_stats[parent_asin] = {
                        "review_count": 0,
                        "rating_sum": 0,
                        "rating_min": 5,
                        "rating_max": 1,
                        "verified_count": 0,
                        "total_text_length": 0,
                        "ratings_dist": {1: 0, 2: 0, 3: 0, 4: 0, 5: 0},
                    }

                stats = review_stats[parent_asin]
                stats["review_count"] += 1
                stats["rating_sum"] += rating
                stats["rating_min"] = min(stats["rating_min"], rating)
                stats["rating_max"] = max(stats["rating_max"], rating)
                if verified:
                    stats["verified_count"] += 1
                stats["total_text_length"] += text_len
                stats["ratings_dist"][rating] = stats["ratings_dist"].get(rating, 0) + 1

            except json.JSONDecodeError:
                continue

    # Merge and write enrichment data
    enriched = []
    for parent_asin, product in products.items():
        stats = review_stats.get(parent_asin, {})
        if stats:
            enriched_record = {
                **product,
                "review_count": stats.get("review_count", 0),
                "avg_rating_calculated": round(
                    stats.get("rating_sum", 0) / stats.get("review_count", 1), 2
                ),
                "rating_min": stats.get("rating_min", 0),
                "rating_max": stats.get("rating_max", 0),
                "verified_purchase_ratio": round(
                    stats.get("verified_count", 0) / stats.get("review_count", 1), 2
                ),
                "avg_review_length": round(
                    stats.get("total_text_length", 0) / stats.get("review_count", 1), 2
                ),
                "ratings_distribution": stats.get("ratings_dist", {}),
            }
        else:
            enriched_record = {
                **product,
                "review_count": 0,
                "avg_rating_calculated": None,
                "rating_min": None,
                "rating_max": None,
                "verified_purchase_ratio": 0,
                "avg_review_length": 0,
                "ratings_distribution": {},
            }
        enriched.append(enriched_record)

    # Write as JSON (not JSONL, single array for easier loading)
    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(enriched, f, ensure_ascii=False, indent=2)

    print(f"Enrichment data created: {len(enriched)} products -> {output_path}")
    return output_path


def upload_to_minio(local_path: Path, bucket: str, object_key: str) -> bool:
    """Upload a file to MinIO using boto3."""
    s3 = boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        config=Config(signature_version="s3v4"),
        region_name=MINIO_REGION,
    )

    try:
        print(f"Uploading {local_path.name} to s3://{bucket}/{object_key}...")
        # Use upload_file without callback to avoid progress callback issues
        s3.upload_file(str(local_path), bucket, object_key)
        print(f"  Upload successful: s3://{bucket}/{object_key}")
        return True
    except ClientError as e:
        print(f"  Upload failed: {e}")
        return False


def verify_minio_objects():
    """Verify that all expected objects exist in MinIO bronze bucket."""
    s3 = boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        config=Config(signature_version="s3v4"),
        region_name=MINIO_REGION,
    )

    expected_objects = [REVIEWS_OBJECT, META_OBJECT, ENRICHMENT_OBJECT]
    print("\nVerifying MinIO bronze bucket objects...")

    try:
        response = s3.list_objects_v2(Bucket=BRONZE_BUCKET, Prefix="")
        existing_objects = {obj["Key"] for obj in response.get("Contents", [])}

        all_ok = True
        for obj in expected_objects:
            if obj in existing_objects:
                print(f"  ✓ Found: {obj}")
            else:
                print(f"  ✗ MISSING: {obj}")
                all_ok = False

        return all_ok
    except ClientError as e:
        print(f"  Verification failed: {e}")
        return False


def main():
    print("=" * 60)
    print("Amazon Reviews 2023 - Appliances Ingestion Pipeline")
    print("=" * 60)

    # Step 1: Download and cache source files
    print("\n[1/4] Downloading source datasets...")
    reviews_gz = ensure_file_cached(REVIEWS_URL, "Appliances.jsonl.gz")
    meta_gz = ensure_file_cached(META_URL, "meta_Appliances.jsonl.gz")

    # Step 2: Create enrichment data
    print("\n[2/4] Creating enrichment dataset...")
    enrichment_json = BRONZE_DIR / "enriched_products.json"
    create_enrichment_data(reviews_gz, meta_gz, enrichment_json)

    # Step 3: Upload to MinIO Bronze zone
    print("\n[3/4] Uploading to MinIO Bronze zone...")
    success = True
    success &= upload_to_minio(reviews_gz, BRONZE_BUCKET, REVIEWS_OBJECT)
    success &= upload_to_minio(meta_gz, BRONZE_BUCKET, META_OBJECT)
    success &= upload_to_minio(enrichment_json, BRONZE_BUCKET, ENRICHMENT_OBJECT)

    # Step 4: Verify
    print("\n[4/4] Verifying uploads...")
    verified = verify_minio_objects()

    if success and verified:
        print("\n" + "=" * 60)
        print("INGESTION COMPLETE - All 3 objects in Bronze zone")
        print("=" * 60)
        print(f"  s3://{BRONZE_BUCKET}/{REVIEWS_OBJECT}")
        print(f"  s3://{BRONZE_BUCKET}/{META_OBJECT}")
        print(f"  s3://{BRONZE_BUCKET}/{ENRICHMENT_OBJECT}")
        return 0
    else:
        print("\n" + "=" * 60)
        print("INGESTION FAILED - Check logs above")
        print("=" * 60)
        return 1


if __name__ == "__main__":
    sys.exit(main())
