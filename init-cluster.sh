#!/bin/bash
# init-cluster.sh - Initialize MongoDB Replica Set and MinIO buckets
# Run after: docker compose up -d

set -e

echo "========================================="
echo "Initializing Big Data Cluster"
echo "========================================="

# Wait for MongoDB nodes to be ready
echo "Waiting for MongoDB nodes to be healthy..."
for node in mongo1 mongo2 mongo3; do
  echo "  Checking $node..."
  until docker exec $node mongosh --eval "db.runCommand('ping').ok" --quiet >/dev/null 2>&1; do
    sleep 2
  done
  echo "  $node is ready"
done

# Initialize MongoDB Replica Set
echo "Initializing MongoDB Replica Set rs0..."
docker exec mongo1 mongosh --eval '
rs.initiate({
  _id: "rs0",
  members: [
    { _id: 0, host: "mongo1:27017", priority: 2 },
    { _id: 1, host: "mongo2:27017", priority: 1 },
    { _id: 2, host: "mongo3:27017", priority: 1 }
  ]
})
' --quiet

# Wait for primary election
echo "Waiting for PRIMARY election..."
until docker exec mongo1 mongosh --eval 'rs.isMaster().ismaster' --quiet | grep -q true; do
  sleep 2
done

# Verify replica set status
echo "Replica Set Status:"
docker exec mongo1 mongosh --eval 'rs.status()' --quiet

# Create database and collections
echo "Creating database and collections..."
docker exec mongo1 mongosh --eval '
use bigdata_amazon;
db.createCollection("appliances_analytics");
db.appliances_analytics.createIndex({ "parent_asin": 1 });
db.appliances_analytics.createIndex({ "year": 1 });
db.appliances_analytics.createIndex({ "rating": 1 });
' --quiet

echo "MongoDB Replica Set initialized successfully!"

# Wait for MinIO to be ready
echo "Waiting for MinIO to be ready..."
until curl -sf http://localhost:9000/minio/health/live >/dev/null 2>&1; do
  sleep 2
done
echo "MinIO is ready"

# Create MinIO buckets using Python inside spark-master container (no host boto3 dependency)
echo "Creating MinIO buckets (bronze, silver, gold)..."
docker exec spark-master python3 << 'PYEOF'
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

buckets = ['bronze', 'silver', 'gold']
for bucket in buckets:
    try:
        s3.create_bucket(Bucket=bucket)
        print(f"  Created bucket: {bucket}")
    except s3.exceptions.BucketAlreadyExists:
        print(f"  Bucket already exists: {bucket}")
    except s3.exceptions.BucketAlreadyOwnedByYou:
        print(f"  Bucket already owned by you: {bucket}")
    except Exception as e:
        print(f"  Error creating {bucket}: {e}")

# Verify buckets
response = s3.list_buckets()
print("Buckets:", [b['Name'] for b in response['Buckets']])
PYEOF

echo "========================================="
echo "Cluster initialization complete!"
echo "========================================="
echo ""
echo "Services available at:"
echo "  - MinIO Console:     http://localhost:9001 (minioadmin / minioadmin123)"
echo "  - MinIO S3 API:      http://localhost:9000"
echo "  - Spark Master UI:   http://localhost:8080"
echo "  - Spark Worker UI:   http://localhost:8081"
echo "  - MongoDB Primary:   mongodb://localhost:27017 (rs0)"
echo "  - MongoDB Secondary: mongodb://localhost:27018, localhost:27019"