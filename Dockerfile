# syntax=docker/dockerfile:1

FROM python:3.15-slim AS builder
COPY --from=ghcr.io/astral-sh/uv:0.13 /uv /bin/uv
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never \
    UV_PYTHON=/usr/local/bin/python3
WORKDIR /app
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-install-project
COPY README.md ./
COPY sma ./sma
RUN uv sync --locked --no-dev --no-editable

FROM python:3.15-slim
RUN groupadd --system --gid 10001 sma \
    && useradd --system --uid 10001 --gid sma --no-create-home --shell /usr/sbin/nologin sma \
    && mkdir /data && chown sma:sma /data
COPY --from=builder /app/.venv /app/.venv
ENV PATH=/app/.venv/bin:$PATH PYTHONUNBUFFERED=1 SMA_DATA_DIR=/data
VOLUME /data
USER sma
EXPOSE 8000
ENTRYPOINT ["python", "-m", "sma"]
CMD ["serve"]
