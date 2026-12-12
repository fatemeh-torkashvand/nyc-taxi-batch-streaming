#!/bin/bash

set -e

PROJECT_DIR="$(cd "$(dirname "$0")" && pwd)"

echo "Starting NYC Taxi Analytics Dashboard..."

docker run --rm -it \
  --name taxi-dashboard \
  -p 8501:8501 \
  -v "$PROJECT_DIR:/app" \
  -w /app \
  python:3.11-slim \
  sh -c "pip install --no-cache-dir -r dashboard/requirements.txt && streamlit run dashboard/app.py --server.address=0.0.0.0 --server.port=8501"
