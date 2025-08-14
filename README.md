# Multi-Tenant Messaging (Go + RabbitMQ + Postgres)

## Quick start

```bash
docker compose up -d
go run ./cmd/server
```

Then:
- `POST /tenants` with `{ "id": "<uuid>" }`
- `PUT /tenants/{id}/config/concurrency` with `{ "workers": 5 }`
- `DELETE /tenants/{id}`
- `GET /messages?tenant_id=<uuid>&cursor=<opaque>`
- Swagger YAML at `/swagger/doc.yaml`
- Prometheus at `/metrics`

JWT: set `Authorization: Bearer <any-string>` for dev (signature checked with `jwt_secret` in config).
