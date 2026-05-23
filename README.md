# CDC Pipeline: PostgreSQL -> Meilisearch

This project implements a real-time CDC pipeline from PostgreSQL logical replication (`pgoutput`) into Meilisearch, plus an API and browser UI with SSE live feed.

## Services

- `postgres`: Source database with `wal_level=logical`.
- `meilisearch`: Search index sink.
- `redis`: Event bus for CDC metadata notifications.
- `cdc-consumer`: Custom Python logical replication consumer.
- `api`: FastAPI app for search endpoints, SSE stream, and UI hosting.

## Quick Start

1. Ensure Docker Desktop is running.
2. From project root:

```powershell
docker compose up --build -d
```

3. Check health:

```powershell
docker compose ps
```

4. Open UI:

- http://localhost:8000

## Core Contract Mapping

- `docker-compose.yml` defines all required services and healthchecks.
- PostgreSQL schema/publication/seed data are in `init-db/init.sql`.
- CDC consumer with LSN checkpointing is in `cdc-consumer/consumer.py`.
- SSE endpoint is `GET /api/cdc-stream` in `api/main.py`.
- Required DOM test IDs are in `api/static/index.html`.
- Environment template is `.env.example`.
- Submission config is `submission.json`.

## Verification Commands

### 1) Confirm seeded data and replication setup

```powershell
docker compose exec postgres psql -U cdc_user -d catalog -c "SELECT count(*) FROM products;"
docker compose exec postgres psql -U cdc_user -d catalog -c "SELECT relname, relreplident FROM pg_class WHERE relname IN ('products','inventory');"
docker compose exec postgres psql -U cdc_user -d catalog -c "SELECT pubname FROM pg_publication;"
```

### 2) Insert -> index

```powershell
docker compose exec postgres psql -U cdc_user -d catalog -c "INSERT INTO products(name,description,price,category_id) VALUES ('CDC TEST INSERT','from test',123.45,1);"
```

Query index:

```powershell
curl -X POST "http://localhost:7700/indexes/products/search" ^
  -H "Authorization: Bearer masterKey123" ^
  -H "Content-Type: application/json" ^
  -d "{\"q\":\"CDC TEST INSERT\"}"
```

### 3) Update -> index

```powershell
docker compose exec postgres psql -U cdc_user -d catalog -c "UPDATE products SET price=987.65 WHERE name='CDC TEST INSERT';"
```

### 4) Delete -> remove from index

```powershell
docker compose exec postgres psql -U cdc_user -d catalog -c "DELETE FROM products WHERE name='CDC TEST INSERT';"
```

### 5) LSN recovery test

```powershell
docker compose stop cdc-consumer
docker compose exec postgres psql -U cdc_user -d catalog -c "INSERT INTO products(name,description,price,category_id) VALUES ('CDC TEST RESUME','resume',55.00,1);"
docker compose start cdc-consumer
```

### 6) SSE stream test

```powershell
curl -N http://localhost:8000/api/cdc-stream
```

In another terminal, insert/update/delete in `products`; SSE emits:

```json
{
  "table": "products",
  "operation": "INSERT",
  "timestamp": "2026-05-23T12:00:00+00:00"
}
```
