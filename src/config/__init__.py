#!/usr/bin/env python3
"""
Shared configuration module for cross-platform Docker/Host auto-detection.
"""

import os
from typing import Optional


def is_running_in_docker() -> bool:
    """
    Detect if the current process is running inside a Docker container.
    Checks for the existence of /.dockerenv file (standard Docker indicator).
    """
    return os.path.exists("/.dockerenv")


def get_minio_endpoint() -> str:
    """
    Get MinIO endpoint URL with auto-detection for Docker vs Host execution.

    Priority:
    1. MINIO_ENDPOINT environment variable (explicit override)
    2. Auto-detection: http://minio:9000 (Docker) or http://localhost:9000 (Host)
    """
    env_endpoint = os.getenv("MINIO_ENDPOINT")
    if env_endpoint:
        return env_endpoint

    if is_running_in_docker():
        return "http://minio:9000"
    else:
        return "http://localhost:9000"


def get_mongo_uri() -> str:
    """
    Get MongoDB connection URI with auto-detection for Docker vs Host execution.

    Priority:
    1. MONGO_URI environment variable (explicit override)
    2. Auto-detection:
       - Docker: mongodb://mongo1:27017,mongo2:27017,mongo3:27017/bigdata_amazon.appliances_analytics?replicaSet=rs0
       - Host: mongodb://localhost:27017,localhost:27018,localhost:27019/bigdata_amazon.appliances_analytics?replicaSet=rs0
    """
    env_uri = os.getenv("MONGO_URI")
    if env_uri:
        return env_uri

    if is_running_in_docker():
        return "mongodb://mongo1:27017,mongo2:27017,mongo3:27017/bigdata_amazon.appliances_analytics?replicaSet=rs0"
    else:
        return "mongodb://localhost:27017,localhost:27018,localhost:27019/bigdata_amazon.appliances_analytics?replicaSet=rs0"


# Configuration constants (computed at import time)
MINIO_ENDPOINT = get_minio_endpoint()
MONGO_URI = get_mongo_uri()

MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin123"
MINIO_REGION = "us-east-1"

MONGO_DATABASE = "bigdata_amazon"
MONGO_COLLECTION = "appliances_analytics"

BRONZE_BUCKET = "bronze"
SILVER_BUCKET = "silver"
GOLD_BUCKET = "gold"