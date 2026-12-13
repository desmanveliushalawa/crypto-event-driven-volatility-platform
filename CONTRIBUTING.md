# Contributing Guide

Thank you for your interest in contributing to the **Real-Time Crypto Streaming Data Platform**.

## Development Setup

```bash
git clone https://github.com/desmanveliushalawa/crypto-event-driven-volatility-platform.git
cd crypto-event-driven-volatility-platform
cp .env.example .env
python -m venv .venv
# Linux/macOS: source .venv/bin/activate
# Windows PowerShell: .venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

## Quality Gates Before Opening a Pull Request

1. **Run the full test suite & coverage check:**
   ```bash
   python -m pytest -v --cov=src --cov=web --cov-report=term-missing
   ```
2. **Preserve causal feature parity:** Any change to `src/features/microstructure_features.py` must pass the offline-vs-online parity test (`rtol=1e-8`, `atol=1e-10`) and anti-leakage tests.
3. **Preserve idempotent DB writes:** All serving-store writes must remain safe under at-least-once redelivery (`ON CONFLICT DO NOTHING / DO UPDATE`).
4. **Never commit secrets or large raw Parquet files:** Keep `.env` and `data/raw/*.parquet` untracked.
