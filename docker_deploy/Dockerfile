FROM python:3.12-slim-bookworm

ENV PYTHONUNBUFFERED=1 \
    DAGSTER_HOME=/opt/dagster/dagster_home \
    PYTHONPATH=/app \
    # Add DBT-related environment variables for the build stage
    DBT_PROFILES_DIR=/tmp/dbt_build_profile \
    # Every Python dependency ships a wheel, so no C toolchain is installed.
    # Use the image's Python, compile bytecode once at build time, and keep
    # uv's download cache out of the image.
    UV_PYTHON_DOWNLOADS=never \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_NO_CACHE=1

# git: ysws_true_spend_site publishes with git. curl: container health checks.
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    git \
    && rm -rf /var/lib/apt/lists/*

# Pinned (tag and digest) so a uv release cannot change how the lockfile is installed.
COPY --from=ghcr.io/astral-sh/uv:0.13.13@sha256:b22461f453ec935bce4a4c3f81f6a0b108868936a28d19ba268187a561bb27af /uv /uvx /bin/

WORKDIR /app

# Dependencies first, from the lockfile only. This layer (about 1.5 GB) is
# rebuilt only when pyproject.toml or uv.lock change, not on every commit.
# --frozen installs exactly uv.lock, which honours
# [tool.uv] exclude-dependencies, so orjson is never installed. The check
# below fails the build if it ever is (see orpheus_engine_tests/test_no_orjson.py).
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project \
    && if ls .venv/lib/python3.*/site-packages | grep -Eiq '^orjson(-[0-9].*\.dist-info)?$'; then \
         echo "orjson is installed in the image; it must stay excluded (see pyproject.toml)" >&2; exit 1; \
       fi

# Run the venv's tools directly (no `uv run` wrapper). UV_NO_SYNC stops any
# `uv run` inside the container from changing the installed environment.
ENV VIRTUAL_ENV=/app/.venv \
    PATH="/app/.venv/bin:${PATH}" \
    UV_NO_SYNC=1

COPY docker_deploy/dagster.yaml ${DAGSTER_HOME}/dagster.yaml

# Application code last: a source-only commit rebuilds only these small layers.
# orpheus_engine is imported from /app through PYTHONPATH, not installed.
COPY warehouse_catalog.json ./
COPY orpheus_engine ./orpheus_engine
COPY orpheus_engine_dbt ./orpheus_engine_dbt
COPY scripts ./scripts

EXPOSE 3000

CMD ["sh", "/app/scripts/start.sh"]
