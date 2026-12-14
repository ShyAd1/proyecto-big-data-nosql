#!/usr/bin/env python3
"""
MongoDB NoSQL Queries for Amazon Reviews 2023 - Appliances
Recreates indexes after ETL overwrite, executes 3 analytical queries with explain(),
and saves results to documentos_proyecto/results/mongo_queries_results.json
"""

import sys
import json
from datetime import datetime
from pathlib import Path

# Add src to path for shared config
sys.path.insert(0, str(Path(__file__).parent.parent))
from config import MONGO_URI, MONGO_DATABASE, MONGO_COLLECTION

try:
    from pymongo import MongoClient, ASCENDING
    from pymongo.errors import OperationFailure
except ImportError:
    print("ERROR: pymongo not installed. Run: pip install pymongo")
    sys.exit(1)


def get_mongo_client():
    """Create MongoDB client with URI from config."""
    return MongoClient(MONGO_URI, serverSelectionTimeoutMS=10000)


def recreate_indexes(collection):
    """Recreate all required indexes after ETL overwrite."""
    print("Recreating MongoDB indexes...")

    indexes_to_create = [
        # Single field indexes
        ([("parent_asin", ASCENDING)], "idx_parent_asin"),
        ([("year", ASCENDING)], "idx_year"),
        ([("rating", ASCENDING)], "idx_rating"),
        ([("verified_purchase", ASCENDING)], "idx_verified_purchase"),
        # Compound index for query 2
        ([("year", ASCENDING), ("rating", ASCENDING), ("verified_purchase", ASCENDING)], "idx_year_rating_verified"),
    ]

    for keys, name in indexes_to_create:
        try:
            collection.create_index(keys, name=name)
            print(f"  Created index: {name} -> {keys}")
        except OperationFailure as e:
            print(f"  Warning: Could not create index {name}: {e}")

    # Verify indexes
    print("\nCurrent indexes:")
    for idx in collection.list_indexes():
        print(f"  {idx}")


def run_query_1_count_documents(collection):
    """Query 1: Count total documents in collection."""
    print("\n" + "=" * 60)
    print("QUERY 1: Count Documents")
    print("=" * 60)

    count = collection.count_documents({})
    print(f"Total documents: {count:,}")

    return {
        "query": "count_documents({})",
        "result": count,
        "timestamp": datetime.now().isoformat()
    }


def run_query_2_filtered_with_explain(collection):
    """Query 2: Filtered query with explain() to show index usage."""
    print("\n" + "=" * 60)
    print("QUERY 2: Filtered Query with Explain (year=2021, rating=5, verified_purchase=true)")
    print("=" * 60)

    filter_query = {
        "year": 2021,
        "rating": 5.0,
        "verified_purchase": True
    }

    projection = {
        "parent_asin": 1,
        "product_title": 1,
        "rating": 1,
        "helpful_vote": 1,
        "_id": 0
    }

    # Run query with explain (pymongo 4.x+ doesn't take verbosity argument)
    explain_result = collection.find(filter_query, projection).limit(5).explain()

    # Extract key metrics
    exec_stats = explain_result.get("executionStats", {})
    total_docs_examined = exec_stats.get("totalDocsExamined", 0)
    total_keys_examined = exec_stats.get("totalKeysExamined", 0)
    execution_time_ms = exec_stats.get("executionTimeMillis", 0)
    winning_plan = explain_result.get("queryPlanner", {}).get("winningPlan", {})
    stage_type = winning_plan.get("stage", "UNKNOWN")

    print(f"Filter: {filter_query}")
    print(f"Projection: {projection}")
    print(f"Limit: 5")
    print(f"Execution time: {execution_time_ms} ms")
    print(f"Total docs examined: {total_docs_examined}")
    print(f"Total keys examined: {total_keys_examined}")
    print(f"Plan stage: {stage_type}")

    # Check if IXSCAN (index scan) was used
    uses_index = "IXSCAN" in stage_type
    print(f"Uses index (IXSCAN): {'YES ✓' if uses_index else 'NO ✗'}")

    # Also get sample results
    sample_results = list(collection.find(filter_query, projection).limit(5))
    print(f"\nSample results ({len(sample_results)}):")
    for doc in sample_results:
        print(f"  {doc}")

    return {
        "query": "find with filter {year: 2021, rating: 5, verified_purchase: true}",
        "filter": filter_query,
        "projection": projection,
        "limit": 5,
        "explain": {
            "executionStats": {
                "executionTimeMillis": execution_time_ms,
                "totalDocsExamined": total_docs_examined,
                "totalKeysExamined": total_keys_examined,
                "stage": stage_type,
                "usesIndex": uses_index
            }
        },
        "sampleResults": sample_results,
        "timestamp": datetime.now().isoformat()
    }


def run_query_3_aggregation_pipeline(collection):
    """Query 3: Aggregation Pipeline with $match + $group + $sort."""
    print("\n" + "=" * 60)
    print("QUERY 3: Aggregation Pipeline ($match + $group + $sort)")
    print("=" * 60)

    pipeline = [
        {"$match": {"verified_purchase": True}},
        {
            "$group": {
                "_id": "$rating",
                "total_resenas": {"$sum": 1},
                "promedio_votos_utiles": {"$avg": "$helpful_vote"},
                "longitud_promedio_texto": {"$avg": {"$strLenCP": "$text_clean"}}
            }
        },
        {"$sort": {"_id": -1}}
    ]

    print("Pipeline:")
    for stage in pipeline:
        print(f"  {json.dumps(stage, ensure_ascii=False)}")

    results = list(collection.aggregate(pipeline))

    print(f"\nResults ({len(results)} rating levels):")
    for doc in results:
        rating = doc.get("_id")
        total = doc.get("total_resenas", 0)
        avg_helpful = doc.get("promedio_votos_utiles", 0)
        avg_len = doc.get("longitud_promedio_texto", 0)
        print(f"  Rating {rating}: {total:,} reviews, avg helpful_votes={avg_helpful:.2f}, avg text_len={avg_len:.1f}")

    return {
        "query": "aggregate([$match, $group, $sort])",
        "pipeline": pipeline,
        "results": results,
        "timestamp": datetime.now().isoformat()
    }


def save_results(all_results):
    """Save all query results to JSON file."""
    output_dir = Path(__file__).resolve().parents[2] / "documentos_proyecto" / "results"
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / "mongo_queries_results.json"

    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(all_results, f, indent=2, default=str, ensure_ascii=False)

    print(f"\nAll MongoDB query results saved to: {output_path}")
    return str(output_path)


def main():
    print("=" * 60)
    print("MongoDB NoSQL Queries - Amazon Reviews Appliances")
    print("=" * 60)

    try:
        client = get_mongo_client()
        # Test connection
        client.admin.command("ping")
        print(f"Connected to MongoDB: {MONGO_URI}")

        db = client[MONGO_DATABASE]
        collection = db[MONGO_COLLECTION]

        # Recreate indexes after ETL overwrite
        recreate_indexes(collection)

        # Run all queries
        all_results = {
            "timestamp": datetime.now().isoformat(),
            "database": MONGO_DATABASE,
            "collection": MONGO_COLLECTION,
            "queries": {}
        }

        all_results["queries"]["query_1_count"] = run_query_1_count_documents(collection)
        all_results["queries"]["query_2_filtered_explain"] = run_query_2_filtered_with_explain(collection)
        all_results["queries"]["query_3_aggregation"] = run_query_3_aggregation_pipeline(collection)

        # Save results
        save_results(all_results)

        print("\n" + "=" * 60)
        print("MONGODB QUERIES COMPLETED SUCCESSFULLY")
        print("=" * 60)

        return 0

    except Exception as e:
        print(f"\nMONGODB QUERIES FAILED: {e}")
        import traceback
        traceback.print_exc()
        return 1
    finally:
        try:
            client.close()
        except:
            pass


if __name__ == "__main__":
    sys.exit(main())