# Second Brain Remote HTTP MCP + REST/OpenAPI server image
# Bundles Node.js 22 (HTTP/MCP server) + Python 3.12 (persistent bridge.py + retrieval/pipeline)

FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    NODE_ENV=production

# System dependencies: Node.js 22, curl (healthcheck), tesseract/ffmpeg for optional ingestion
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    gnupg \
    tesseract-ocr \
    ffmpeg \
    && mkdir -p /etc/apt/keyrings \
    && curl -fsSL https://deb.nodesource.com/gpgkey/nodesource-repo.gpg.key \
       | gpg --dearmor -o /etc/apt/keyrings/nodesource.gpg \
    && echo "deb [signed-by=/etc/apt/keyrings/nodesource.gpg] https://deb.nodesource.com/node_22.x nodistro main" \
       > /etc/apt/sources.list.d/nodesource.list \
    && apt-get update \
    && apt-get install -y --no-install-recommends nodejs \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# 1. Python dependencies (cached layer)
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

# 2. Node.js MCP/HTTP server dependencies (cached layer)
COPY mcp-server/package.json mcp-server/package-lock.json ./mcp-server/
RUN cd mcp-server && npm ci

# 3. Copy application source & build TypeScript
COPY audit.py bridge.py ./
COPY db ./db
COPY pipeline ./pipeline
COPY retrieval ./retrieval
COPY scripts ./scripts
COPY mcp-server ./mcp-server

RUN cd mcp-server && npm run build

# Non-root runtime user + writable data directory for audit_log / flag queue / HF cache
RUN useradd --create-home --shell /bin/bash secondbrain \
    && mkdir -p /data/hf-cache /data/state \
    && chown -R secondbrain:secondbrain /app /data

USER secondbrain

ENV HF_HOME=/data/hf-cache \
    PYTHON=python3 \
    BRIDGE_CWD=/app \
    SECONDBRAIN_AUDIT_LOG=/data/state/audit_log.jsonl \
    SECONDBRAIN_FLAG_QUEUE=/data/state/flagged_issues.json \
    SECONDBRAIN_HTTP_HOST=0.0.0.0 \
    SECONDBRAIN_HTTP_PORT=3100 \
    SECONDBRAIN_ALLOW_NON_LOOPBACK=1

EXPOSE 3100

HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
  CMD curl -fsS http://127.0.0.1:3100/api/health || exit 1

WORKDIR /app/mcp-server
CMD ["node", "dist/http.js"]
