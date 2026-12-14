#!/usr/bin/env python3
"""
Business Insights & Analytics for Amazon Reviews 2023 - Appliances
Uses PySpark SQL and MLlib for descriptive analytics, NLP, and anomaly detection.
Generates visualizations and metrics in documentos_proyecto/results/
"""

import os
import sys
import json
import matplotlib
matplotlib.use('Agg')  # Non-interactive backend
import matplotlib.pyplot as plt
import seaborn as sns
import pandas as pd
import numpy as np
from datetime import datetime
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, avg, min as spark_min, max as spark_max,
    stddev, sum as spark_sum, when, year, month, dayofmonth,
    length, split, size, lower, regexp_replace, desc, asc,
    row_number, collect_list, concat_ws, udf, lit, to_date
)
from pyspark.sql.types import ArrayType, StringType, DoubleType
from pyspark.sql.window import Window

from pyspark.ml.feature import Tokenizer, StopWordsRemover, HashingTF, IDF, CountVectorizer
from pyspark.ml.clustering import KMeans, BisectingKMeans
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import MulticlassClassificationEvaluator, ClusteringEvaluator
from pyspark.ml import Pipeline

# Add src to path for shared config
sys.path.insert(0, str(Path(__file__).parent.parent))
from config import MINIO_ENDPOINT, MINIO_ACCESS_KEY, MINIO_SECRET_KEY, SILVER_BUCKET, GOLD_BUCKET

# Use relative path with auto-detection for Docker/Host
RESULTS_DIR = str(Path(__file__).resolve().parents[2] / "documentos_proyecto" / "results")


def create_spark_session():
    """Create Spark session for analytics."""
    return SparkSession.builder \
        .appName("BusinessInsights") \
        .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.480") \
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT) \
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY) \
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY) \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider") \
        .getOrCreate()


def ensure_results_dir():
    """Create results directory."""
    os.makedirs(RESULTS_DIR, exist_ok=True)


def load_silver_data(spark):
    """Load Silver layer data."""
    print("Loading Silver data...")
    df = spark.read.parquet(f"s3a://{SILVER_BUCKET}/appliances_reviews")
    print(f"Silver records: {df.count()}")
    return df


def save_plot(fig, filename):
    """Save matplotlib figure to results directory."""
    filepath = os.path.join(RESULTS_DIR, filename)
    fig.savefig(filepath, dpi=150, bbox_inches='tight')
    plt.close(fig)
    print(f"  Saved: {filepath}")


def descriptive_analysis(silver_df):
    """1. Descriptive Analysis: Temporal evolution, rating distribution, top/bottom products."""
    print("\n" + "=" * 60)
    print("1. DESCRIPTIVE ANALYSIS")
    print("=" * 60)

    results = {}

    # 1.1 Temporal evolution of reviews
    print("\n1.1 Temporal evolution of reviews...")
    yearly = silver_df.groupBy("year").agg(
        count("*").alias("total_reviews"),
        avg("rating").alias("avg_rating"),
        count("parent_asin").alias("products_reviewed"),
        spark_sum(when(col("verified_purchase"), 1).otherwise(0)).alias("verified_purchases")
    ).orderBy("year")

    yearly_pd = yearly.toPandas()
    results['yearly_trends'] = yearly_pd.to_dict('records')

    # Plot: Reviews per year
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14, 5))
    ax1.bar(yearly_pd['year'], yearly_pd['total_reviews'], color='#2E86AB', alpha=0.8)
    ax1.set_title('Total Reviews per Year')
    ax1.set_xlabel('Year')
    ax1.set_ylabel('Number of Reviews')
    ax1.grid(axis='y', alpha=0.3)

    ax2.plot(yearly_pd['year'], yearly_pd['avg_rating'], marker='o', color='#A23B72', linewidth=2)
    ax2.set_title('Average Rating per Year')
    ax2.set_xlabel('Year')
    ax2.set_ylabel('Average Rating')
    ax2.set_ylim(1, 5)
    ax2.grid(alpha=0.3)
    plt.tight_layout()
    save_plot(fig, 'yearly_trends.png')

    # 1.2 Rating distribution
    print("\n1.2 Rating distribution...")
    rating_dist = silver_df.groupBy("rating").agg(count("*").alias("count")).orderBy("rating")
    rating_pd = rating_dist.toPandas()
    results['rating_distribution'] = rating_pd.to_dict('records')

    fig, ax = plt.subplots(figsize=(8, 5))
    colors = ['#E74C3C', '#F39C12', '#F1C40F', '#2ECC71', '#27AE60']
    bars = ax.bar(rating_pd['rating'], rating_pd['count'], color=colors, alpha=0.8, edgecolor='black')
    for bar, count_val in zip(bars, rating_pd['count']):
        ax.text(bar.get_x() + bar.get_width()/2, bar.get_height() + max(rating_pd['count'])*0.01,
                f'{count_val:,}', ha='center', va='bottom', fontweight='bold')
    ax.set_title('Rating Distribution (1-5 Stars)')
    ax.set_xlabel('Rating')
    ax.set_ylabel('Number of Reviews')
    ax.set_xticks([1, 2, 3, 4, 5])
    ax.grid(axis='y', alpha=0.3)
    plt.tight_layout()
    save_plot(fig, 'rating_distribution.png')

    # 1.3 Top and bottom rated products (min 20 reviews)
    print("\n1.3 Top/bottom rated products (min 20 reviews)...")
    product_ratings = silver_df.groupBy("parent_asin", "product_title", "main_category", "price").agg(
        count("*").alias("review_count"),
        avg("rating").alias("avg_rating"),
        stddev("rating").alias("rating_stddev")
    ).filter(col("review_count") >= 20)

    # Tiebreaker: avg_rating desc, then review_count desc
    top_products = product_ratings.orderBy(desc("avg_rating"), desc("review_count")).limit(10).toPandas()
    bottom_products = product_ratings.orderBy(asc("avg_rating"), asc("review_count")).limit(10).toPandas()

    results['top_rated_products'] = top_products.to_dict('records')
    results['bottom_rated_products'] = bottom_products.to_dict('records')

    # Plot: Top/Bottom products with (n=review_count) in labels
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(16, 6))

    # Top
    y_pos = range(len(top_products))
    ax1.barh(y_pos, top_products['avg_rating'], color='#27AE60', alpha=0.8)
    ax1.set_yticks(y_pos)
    top_labels = [f"{t[:35]}... (n={int(r)})" if len(t) > 35 else f"{t} (n={int(r)})"
                  for t, r in zip(top_products['product_title'], top_products['review_count'])]
    ax1.set_yticklabels(top_labels, fontsize=8)
    ax1.set_xlabel('Average Rating')
    ax1.set_title('Top 10 Rated Products (min 20 reviews)')
    ax1.set_xlim(3.5, 5.0)
    ax1.invert_yaxis()
    ax1.grid(axis='x', alpha=0.3)

    # Bottom
    y_pos = range(len(bottom_products))
    ax2.barh(y_pos, bottom_products['avg_rating'], color='#E74C3C', alpha=0.8)
    ax2.set_yticks(y_pos)
    bottom_labels = [f"{t[:35]}... (n={int(r)})" if len(t) > 35 else f"{t} (n={int(r)})"
                     for t, r in zip(bottom_products['product_title'], bottom_products['review_count'])]
    ax2.set_yticklabels(bottom_labels, fontsize=8)
    ax2.set_xlabel('Average Rating')
    ax2.set_title('Bottom 10 Rated Products (min 20 reviews)')
    ax2.set_xlim(1.0, 3.5)
    ax2.invert_yaxis()
    ax2.grid(axis='x', alpha=0.3)

    plt.tight_layout()
    save_plot(fig, 'top_bottom_products.png')

    # 1.4 Verified purchase analysis
    print("\n1.4 Verified purchase analysis...")
    vp_stats = silver_df.groupBy("verified_purchase").agg(
        count("*").alias("count"),
        avg("rating").alias("avg_rating"),
        avg(length(col("text_clean"))).alias("avg_text_length")
    ).toPandas()
    results['verified_purchase_stats'] = vp_stats.to_dict('records')

    return results


def nlp_analysis(silver_df):
    """2. NLP Analysis: Keywords in negative reviews, sentiment correlation."""
    print("\n" + "=" * 60)
    print("2. NLP / TEXT ANALYSIS")
    print("=" * 60)

    results = {}

    # 2.1 Negative reviews (rating <= 2) - keyword extraction
    print("\n2.1 Extracting keywords from negative reviews...")
    # Clean HTML tags and extra whitespace before tokenizing
    negative_reviews = silver_df.filter(col("rating") <= 2).select(
        regexp_replace(col("text_clean"), r"<[^>]+>", " ").alias("text_clean_html"),
        "parent_asin", "rating"
    )
    neg_count = negative_reviews.count()
    print(f"  Negative reviews (rating <= 2): {neg_count}")

    if neg_count > 0:
        # Tokenize, remove stopwords, and filter short tokens (length > 2)
        tokenizer = Tokenizer(inputCol="text_clean_html", outputCol="words")
        remover = StopWordsRemover(inputCol="words", outputCol="filtered_words")
        cv = CountVectorizer(inputCol="filtered_words", outputCol="features", vocabSize=500, minDF=5)

        pipeline = Pipeline(stages=[tokenizer, remover, cv])
        model = pipeline.fit(negative_reviews)
        vocab = model.stages[-1].vocabulary

        # Get term frequencies using distributed computation (avoid collect of dense vectors)
        tf_df = model.transform(negative_reviews)
        from pyspark.sql.functions import explode
        word_counts = tf_df.select(explode("filtered_words").alias("word")) \
            .groupBy("word").count() \
            .orderBy(desc("count")) \
            .limit(30)
        top_keywords = word_counts.collect()
        results['negative_review_keywords'] = [{"word": row.word, "frequency": int(row['count'])} for row in top_keywords]

        # Plot: Top keywords in negative reviews
        fig, ax = plt.subplots(figsize=(10, 8))
        words = [row.word for row in top_keywords[:20]]
        freqs = [int(row['count']) for row in top_keywords[:20]]
        y_pos = range(len(words))
        ax.barh(y_pos, freqs, color='#E74C3C', alpha=0.8)
        ax.set_yticks(y_pos)
        ax.set_yticklabels(words, fontsize=10)
        ax.set_xlabel('Frequency')
        ax.set_title('Top 20 Keywords in Negative Reviews (Rating ≤ 2)')
        ax.invert_yaxis()
        ax.grid(axis='x', alpha=0.3)
        plt.tight_layout()
        save_plot(fig, 'negative_keywords.png')

    # 2.2 Review length vs verified purchase vs rating
    print("\n2.2 Review length analysis...")
    length_stats = silver_df.withColumn("text_len", length(col("text_clean"))) \
        .groupBy("verified_purchase", "rating") \
        .agg(avg("text_len").alias("avg_length"), count("*").alias("count")) \
        .orderBy("verified_purchase", "rating") \
        .toPandas()
    results['review_length_stats'] = length_stats.to_dict('records')

    # Plot: Review length by rating and verified purchase
    fig, ax = plt.subplots(figsize=(10, 6))
    for vp in [True, False]:
        subset = length_stats[length_stats['verified_purchase'] == vp]
        label = 'Verified Purchase' if vp else 'Non-Verified'
        ax.plot(subset['rating'], subset['avg_length'], marker='o', label=label, linewidth=2)
    ax.set_title('Average Review Length by Rating & Verified Purchase')
    ax.set_xlabel('Rating')
    ax.set_ylabel('Average Text Length (characters)')
    ax.legend()
    ax.grid(alpha=0.3)
    plt.tight_layout()
    save_plot(fig, 'review_length_by_rating.png')

    # 2.3 Correlation: text length vs rating (using distributed stat.corr)
    print("\n2.3 Correlation analysis...")
    silver_with_len = silver_df.withColumn("text_len", length(col("text_clean")))

    correlations = {
        'text_length_vs_rating': silver_with_len.stat.corr("text_len", "rating"),
        'text_length_vs_helpful_votes': silver_with_len.stat.corr("text_len", "helpful_vote"),
        'rating_vs_helpful_votes': silver_df.stat.corr("rating", "helpful_vote")
    }
    results['correlations'] = correlations
    print(f"  Text length vs Rating: {correlations['text_length_vs_rating']:.4f}")
    print(f"  Text length vs Helpful votes: {correlations['text_length_vs_helpful_votes']:.4f}")
    print(f"  Rating vs Helpful votes: {correlations['rating_vs_helpful_votes']:.4f}")

    # 2.4 Simple sentiment prediction (rating <= 2 = negative, >= 4 = positive)
    print("\n2.4 Sentiment classification (Logistic Regression)...")
    try:
        # Prepare data: negative (1-2) vs positive (4-5), exclude neutral (3)
        sentiment_df = silver_df.filter((col("rating") <= 2) | (col("rating") >= 4)) \
            .withColumn("label", when(col("rating") <= 2, 0.0).otherwise(1.0)) \
            .withColumn("text_len", length(col("text_clean"))) \
            .select("text_clean", "label", "text_len", "verified_purchase", "helpful_vote")

        # Split
        train_df, test_df = sentiment_df.randomSplit([0.8, 0.2], seed=42)

        # Feature pipeline
        tokenizer = Tokenizer(inputCol="text_clean", outputCol="words")
        remover = StopWordsRemover(inputCol="words", outputCol="filtered_words")
        hashingTF = HashingTF(inputCol="filtered_words", outputCol="tf_features", numFeatures=10000)
        idf = IDF(inputCol="tf_features", outputCol="tfidf_features")

        # Use text length and verified_purchase as additional features
        from pyspark.ml.feature import VectorAssembler
        assembler = VectorAssembler(
            inputCols=["tfidf_features", "text_len"],
            outputCol="features"
        )

        lr = LogisticRegression(featuresCol="features", labelCol="label", maxIter=20)
        pipeline = Pipeline(stages=[tokenizer, remover, hashingTF, idf, assembler, lr])

        # Train
        model = pipeline.fit(train_df)

        # Evaluate
        predictions = model.transform(test_df)
        evaluator = MulticlassClassificationEvaluator(labelCol="label", predictionCol="prediction", metricName="accuracy")
        accuracy = evaluator.evaluate(predictions)
        f1 = MulticlassClassificationEvaluator(labelCol="label", predictionCol="prediction", metricName="f1").evaluate(predictions)

        results['sentiment_model'] = {
            'accuracy': float(accuracy),
            'f1_score': float(f1),
            'train_size': train_df.count(),
            'test_size': test_df.count()
        }
        print(f"  Accuracy: {accuracy:.4f}")
        print(f"  F1 Score: {f1:.4f}")

        # Feature importance (top words from logistic regression coefficients)
        lr_model = model.stages[-1]
        if hasattr(lr_model, 'coefficients'):
            print("  Model trained successfully")

    except Exception as e:
        print(f"  Sentiment model training skipped: {e}")
        results['sentiment_model'] = {'error': str(e)}

    return results


def anomaly_detection(silver_df):
    """3. Anomaly Detection: Unusual review patterns, spikes."""
    print("\n" + "=" * 60)
    print("3. ANOMALY DETECTION")
    print("=" * 60)

    results = {}

    # 3.1 Products with unusual rating patterns (very high/low variance)
    print("\n3.1 Rating variance anomalies...")
    product_stats = silver_df.groupBy("parent_asin", "product_title").agg(
        count("*").alias("review_count"),
        avg("rating").alias("avg_rating"),
        stddev("rating").alias("rating_stddev"),
        spark_min("rating").alias("min_rating"),
        spark_max("rating").alias("max_rating")
    ).filter(col("review_count") >= 10)

    # High variance products (polarized opinions)
    high_var = product_stats.filter(col("rating_stddev") > 1.5).orderBy(desc("rating_stddev")).limit(10).toPandas()
    results['high_variance_products'] = high_var.to_dict('records')
    print(f"  High variance products (stddev > 1.5): {len(high_var)}")

    # 3.2 Temporal anomalies - unusual spikes in review volume
    print("\n3.2 Temporal volume spikes...")
    daily_counts = silver_df.groupBy(to_date(col("review_date")).alias("day_date")).agg(count("*").alias("daily_reviews")).orderBy("day_date")
    daily_pd = daily_counts.toPandas()
    daily_pd['day_date'] = pd.to_datetime(daily_pd['day_date'])

    # Calculate rolling statistics
    daily_pd['rolling_mean'] = daily_pd['daily_reviews'].rolling(window=7, center=True).mean()
    daily_pd['rolling_std'] = daily_pd['daily_reviews'].rolling(window=7, center=True).std()
    daily_pd['z_score'] = (daily_pd['daily_reviews'] - daily_pd['rolling_mean']) / daily_pd['rolling_std']

    # Flag anomalies (|z| > 3)
    anomalies = daily_pd[abs(daily_pd['z_score']) > 3].sort_values('z_score', ascending=False)
    results['temporal_anomalies'] = anomalies.head(20).to_dict('records')
    print(f"  Days with anomalous volume (|z| > 3): {len(anomalies)}")

    # Plot: Daily review volume with anomalies
    fig, ax = plt.subplots(figsize=(14, 5))
    ax.plot(daily_pd['day_date'], daily_pd['daily_reviews'], color='#2E86AB', alpha=0.6, label='Daily Reviews')
    ax.plot(daily_pd['day_date'], daily_pd['rolling_mean'], color='#A23B72', linewidth=1.5, label='7-Day Rolling Mean')
    if len(anomalies) > 0:
        ax.scatter(anomalies['day_date'], anomalies['daily_reviews'], color='#E74C3C', s=50, zorder=5, label='Anomalies (|z|>3)')
    ax.set_title('Daily Review Volume with Anomaly Detection')
    ax.set_xlabel('Date')
    ax.set_ylabel('Number of Reviews')
    ax.legend()
    ax.grid(alpha=0.3)
    plt.tight_layout()
    save_plot(fig, 'temporal_anomalies.png')

    # 3.3 User behavior anomalies - users with many reviews in short time
    print("\n3.3 User activity anomalies...")
    user_activity = silver_df.groupBy("user_id_hash").agg(
        count("*").alias("total_reviews"),
        spark_min("review_date").alias("first_review"),
        spark_max("review_date").alias("last_review"),
        avg("rating").alias("avg_rating"),
        stddev("rating").alias("rating_stddev")
    ).filter(col("total_reviews") >= 5)

    # Users with many reviews in single day
    user_daily = silver_df.groupBy("user_id_hash", to_date(col("review_date")).alias("day_date")).agg(count("*").alias("daily_count"))
    heavy_users = user_daily.filter(col("daily_count") > 10).orderBy(desc("daily_count")).limit(20).toPandas()
    results['heavy_single_day_users'] = heavy_users.to_dict('records')
    print(f"  Users with >10 reviews in a single day: {len(heavy_users)}")

    # 3.4 Review text anomalies - very short/long reviews for rating
    print("\n3.4 Review text length anomalies...")
    text_anomalies = silver_df.withColumn("text_len", length(col("text_clean"))) \
        .filter((col("rating") >= 4) & (col("text_len") < 20)) \
        .orderBy("text_len").limit(20).toPandas()
    results['short_positive_reviews'] = text_anomalies[['parent_asin', 'rating', 'text_len', 'text_clean']].to_dict('records')
    print(f"  Very short positive reviews (<20 chars, rating>=4): {len(text_anomalies)}")

    return results


def clustering_analysis(silver_df):
    """4. Clustering: Group products by review patterns."""
    print("\n" + "=" * 60)
    print("4. PRODUCT CLUSTERING (MLlib)")
    print("=" * 60)

    results = {}

    # Create product feature vectors
    product_features = silver_df.groupBy("parent_asin", "product_title", "price").agg(
        count("*").alias("review_count"),
        avg("rating").alias("avg_rating"),
        stddev("rating").alias("rating_stddev"),
        avg(length(col("text_clean"))).alias("avg_review_length"),
        spark_sum(when(col("verified_purchase"), 1).otherwise(0)).alias("verified_count"),
        avg("helpful_vote").alias("avg_helpful_votes")
    ).filter(col("review_count") >= 10).fillna(0)

    num_products_segmented = product_features.count()
    total_products = silver_df.select("parent_asin").distinct().count()
    print(f"  Products with review_count >= 10: {num_products_segmented} (out of {total_products} total)")

    # Prepare features for KMeans
    from pyspark.ml.feature import VectorAssembler, StandardScaler
    feature_cols = ["review_count", "avg_rating", "rating_stddev", "avg_review_length", "verified_count", "avg_helpful_votes"]
    assembler = VectorAssembler(inputCols=feature_cols, outputCol="raw_features")
    scaler = StandardScaler(inputCol="raw_features", outputCol="features", withStd=True, withMean=True)

    pipeline = Pipeline(stages=[assembler, scaler])
    model = pipeline.fit(product_features)
    scaled_data = model.transform(product_features)

    # KMeans clustering (k=4)
    kmeans = KMeans(featuresCol="features", k=4, seed=42, maxIter=50)
    kmeans_model = kmeans.fit(scaled_data)
    clustered = kmeans_model.transform(scaled_data)

    # Compute Silhouette score
    evaluator = ClusteringEvaluator(predictionCol="prediction", featuresCol="features", metricName="silhouette", distanceMeasure="squaredEuclidean")
    silhouette_score = evaluator.evaluate(clustered)
    print(f"  Silhouette Score: {silhouette_score:.4f}")
    results['silhouette_score'] = float(silhouette_score)

    # Analyze clusters
    cluster_summary = clustered.groupBy("prediction").agg(
        count("*").alias("product_count"),
        avg("review_count").alias("avg_reviews"),
        avg("avg_rating").alias("avg_rating"),
        avg("rating_stddev").alias("avg_rating_stddev"),
        avg("avg_review_length").alias("avg_review_length"),
        avg("verified_count").alias("avg_verified"),
        avg("price").alias("avg_price")
    ).orderBy("prediction").toPandas()

    results['product_clusters'] = cluster_summary.to_dict('records')
    print(f"\nCluster Summary:")
    print(cluster_summary.to_string(index=False))

    # Plot: Cluster profiles
    fig, axes = plt.subplots(2, 3, figsize=(15, 10))
    axes = axes.flatten()
    metrics = ['avg_reviews', 'avg_rating', 'avg_rating_stddev', 'avg_review_length', 'avg_verified', 'avg_price']
    titles = ['Avg Review Count', 'Avg Rating', 'Avg Rating StdDev', 'Avg Review Length', 'Avg Verified Count', 'Avg Price']

    for i, (metric, title) in enumerate(zip(metrics, titles)):
        ax = axes[i]
        bars = ax.bar(cluster_summary['prediction'], cluster_summary[metric], color=plt.cm.Set2.colors, alpha=0.8)
        ax.set_title(title)
        ax.set_xlabel('Cluster')
        ax.set_ylabel(metric)
        ax.set_xticks([0, 1, 2, 3])
        ax.grid(axis='y', alpha=0.3)

    plt.tight_layout()
    save_plot(fig, 'product_clusters.png')

    # Save cluster assignments
    cluster_assignments = clustered.select("parent_asin", "product_title", "prediction").toPandas()
    cluster_assignments.to_csv(os.path.join(RESULTS_DIR, 'product_cluster_assignments.csv'), index=False)
    print(f"  Cluster assignments saved to {RESULTS_DIR}/product_cluster_assignments.csv")

    return results


def save_all_results(all_results):
    """Save all analytical results to JSON."""
    output_path = os.path.join(RESULTS_DIR, 'analytics_results.json')
    with open(output_path, 'w') as f:
        json.dump(all_results, f, indent=2, default=str)
    print(f"\nAll results saved to: {output_path}")


def main():
    print("=" * 60)
    print("BUSINESS INSIGHTS & ANALYTICS - Amazon Reviews Appliances")
    print("=" * 60)

    ensure_results_dir()
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    all_results = {
        "timestamp": datetime.now().isoformat(),
        "descriptive": {},
        "nlp": {},
        "anomalies": {},
        "clustering": {}
    }

    try:
        # Load data
        silver_df = load_silver_data(spark)

        # Run analyses
        all_results["descriptive"] = descriptive_analysis(silver_df)
        all_results["nlp"] = nlp_analysis(silver_df)
        all_results["anomalies"] = anomaly_detection(silver_df)
        all_results["clustering"] = clustering_analysis(silver_df)

        # Save combined results
        save_all_results(all_results)

        print("\n" + "=" * 60)
        print("ANALYTICS COMPLETE")
        print("=" * 60)
        print(f"Results saved to: {RESULTS_DIR}/")
        print("Generated files:")
        for f in sorted(os.listdir(RESULTS_DIR)):
            print(f"  - {f}")

        return 0

    except Exception as e:
        print(f"\nANALYTICS FAILED: {e}")
        import traceback
        traceback.print_exc()
        return 1
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())