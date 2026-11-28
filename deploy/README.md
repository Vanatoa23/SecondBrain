# Second Brain — 5-Minute Nebius VM Production Deployment

Deploys the full Second Brain remote stack behind automatic Let's Encrypt HTTPS:

- **PostgreSQL 16 + pgvector** (internal Docker network only)
- **Second Brain Remote HTTP MCP + REST/OpenAPI server** (`dist/http.js` + persistent `python -m bridge serve`)
- **Caddy 2** reverse proxy with automatic TLS (`80`/`443`)

---

## Prerequisites

1. A Nebius Ubuntu 22.04/24.04 VM (recommended: 4+ vCPU, 16 GB RAM for `bge-m3` + `bge-reranker-v2-m3`, 40+ GB disk).
2. Security group / firewall allowing **TCP 22 (SSH)**, **TCP 80 (HTTP/ACME)**, and **TCP 443 (HTTPS)**. Do **not** expose port 5432 or 3100.
3. A DNS `A` record pointing your domain (e.g. `brain.example.com`) to the VM's public IP.

---

## Step 1: Install Docker & Clone Repo

```bash
curl -fsSL https://get.docker.com | sh
sudo usermod -aG docker $USER
newgrp docker

git clone https://github.com/Vanatoa23/SecondBrain.git
cd SecondBrain/deploy
```

## Step 2: Generate Secrets & Create `deploy/.env`

Generate strong random tokens (>= 32 chars):

```bash
cat > .env <<EOF
SECONDBRAIN_DOMAIN=brain.example.com
POSTGRES_USER=postgres
POSTGRES_PASSWORD=$(openssl rand -hex 24)
POSTGRES_DB=secondbrain
SECONDBRAIN_READ_TOKEN=$(openssl rand -hex 32)
SECONDBRAIN_WRITE_TOKEN=$(openssl rand -hex 32)
EOF
chmod 600 .env
```

> **Tip:** Leave `SECONDBRAIN_WRITE_TOKEN=` blank if you want the cloud instance to be strictly read-only.

## Step 3: Launch the Stack

```bash
docker compose -f docker-compose.prod.yml --env-file .env up -d --build
docker compose -f docker-compose.prod.yml logs -f secondbrain-http caddy
```

The first startup downloads `bge-m3` and `bge-reranker-v2-m3` into the persistent `secondbrain_hf_cache` volume (~2–3 minutes once; subsequent restarts are fast).

## Step 4: Verify HTTPS & Auth

```bash
# Public health check
curl -s https://brain.example.com/api/health

# OpenAPI 3.1 schema (for ChatGPT Actions / Gemini / Mistral)
curl -s https://brain.example.com/openapi.json | head -n 20

# Authenticated search
curl -s -X POST https://brain.example.com/api/search \
  -H "Authorization: Bearer <YOUR_SECONDBRAIN_READ_TOKEN>" \
  -H "Content-Type: application/json" \
  -d '{"query": "test", "top_k": 3}'
```

## Step 5: Connect Your Mobile & Web Clients

See [`../mcp-server/examples/chatgpt-action-notes.md`](../mcp-server/examples/chatgpt-action-notes.md) and [`../mcp-server/examples/remote-mcp.json`](../mcp-server/examples/remote-mcp.json) for step-by-step setup with **Claude**, **ChatGPT**, **Mistral**, and **Gemini**.

---

## Operations

- **Backup Postgres**:
  ```bash
  docker exec secondbrain-db pg_dump -U postgres secondbrain | gzip > secondbrain_$(date +%F).sql.gz
  ```
- **Inspect audit log** (append-only, truncated SHA-256 fingerprints only — never raw content or tokens):
  ```bash
  docker exec secondbrain-http tail -n 20 /data/state/audit_log.jsonl
  ```
- **Update**:
  ```bash
  git pull && docker compose -f docker-compose.prod.yml --env-file .env up -d --build
  ```
