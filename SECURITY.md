# Security Policy

## Supported Versions

| Version | Supported |
| :--- | :---: |
| `1.0.x` (`main`) | Yes |

## Reporting a Vulnerability

If you discover a security vulnerability in this repository (e.g., credential exposure, injection flaw, or insecure default configuration), please **do not** open a public issue. Instead, report it privately via GitHub Security Advisories or direct contact with the repository maintainer.

## Security & Deployment Guidelines

1. **Never commit `.env` files or real credentials.** `.env` is ignored via `.gitignore`.
2. **Override all local defaults before any non-local deployment.** Values in `.env.example` and `docker-compose.yml` (`POSTGRES_PASSWORD`, `MINIO_ROOT_PASSWORD`, `GRAFANA_ADMIN_PASSWORD`, `AIRFLOW_SECRET_KEY`, `AIRFLOW_ADMIN_PASSWORD`) are strictly for local development and evaluation.
3. **Public Market Data Only:** Binance ingestion uses read-only public market-data endpoints (`data-stream.binance.vision` and `data-api.binance.vision`) and requires **no API keys**.
4. **Network Isolation:** When deploying beyond `127.0.0.1`, place FastAPI, Grafana, Prometheus, Redpanda, MinIO, and PostgreSQL behind TLS termination, authentication, and private VPC networking.
