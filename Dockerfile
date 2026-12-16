# ── Stage 1: install the exact dependency versions from uv.lock ───────────────
FROM python:3.12-slim AS deps

WORKDIR /build

RUN apt-get update && apt-get install -y --no-install-recommends \
        build-essential \
        gcc \
    && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir --upgrade pip uv

COPY pyproject.toml uv.lock ./

# Export the locked runtime dependencies (no dev tools, not the project itself),
# so the image runs the same versions the tests run against.
RUN uv export --frozen --no-dev --no-emit-project --no-hashes -o requirements.txt

# Install into /install so scripts (uvicorn, etc.) land in /install/bin.
# CPU-only PyTorch wheels: the embedding model runs on CPU, and the default
# CUDA build would add several GB to the image. "torch==X" matches "X+cpu".
RUN grep -v -E '^(nvidia-|cuda-|triton==)' requirements.txt > requirements.cpu.txt \
    && pip install --no-cache-dir --prefix /install \
        --extra-index-url https://download.pytorch.org/whl/cpu \
        -r requirements.cpu.txt

# ── Stage 2: lean runtime image ────────────────────────────────────────────────
FROM python:3.12-slim AS runtime

WORKDIR /app

# Runtime system deps (asyncpg needs libpq at runtime)
RUN apt-get update && apt-get install -y --no-install-recommends \
        libpq5 \
        curl \
    && rm -rf /var/lib/apt/lists/*

# Copy installed packages and their command-line scripts (uvicorn, ...)
COPY --from=deps /install /usr/local

# Copy application source
COPY . .

# Non-root user
RUN useradd -m -u 1001 novasupport \
    && chown -R novasupport:novasupport /app
USER novasupport

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH=/app/src:/app

# Default: run the API (override `command` in docker-compose for other services)
CMD ["uvicorn", "novasupport.api.main:app", "--host", "0.0.0.0", "--port", "8000"]
