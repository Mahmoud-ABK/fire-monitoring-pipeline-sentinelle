# Use the official Prefix-dev Pixi image (based on Ubuntu)
FROM ghcr.io/prefix-dev/pixi:latest

# We still install curl for your MinIO health checks, 
# but librdkafka is completely removed here because Pixi handles it!
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Copy ONLY the dependency files first to leverage Docker layer caching.
# This ensures that changing your Python code doesn't force a full reinstall.
COPY pixi.toml pixi.lock ./

# Install the dependencies.
# --locked ensures bit-for-bit reproducibility based on your lockfile.
# -e default ensures we don't install pytest, ruff, or mypy in production.
RUN pixi install --locked -e default

# Copy the rest of the source code
COPY ingestion/       ingestion/
COPY transformations/ transformations/
COPY utils/           utils/
COPY dashboard/       dashboard/
COPY .env.example     .env.example

# Keep your PYTHONPATH configuration
ENV PYTHONPATH=/app

# No CMD here. Each service in docker-compose.yml specifies its own command.
