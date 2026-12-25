# Strata

Batch lakehouse over GH Archive: PySpark, Iceberg, Airflow 3, DuckDB for serving. Portfolio project for data engineer recruiters. The approved design is `docs/SPEC.md`; decisions and measured numbers go in `docs/DECISIONS.md`.

## Rules

- No em dash character (U+2014) anywhere: code, comments, docs, UI. Use a colon, comma, parentheses, or rephrase.
- Code, comments and docs in English. The README starts with a short French summary.
- Python through `uv` only (Python 3.12 pinned). Lint with `ruff`, test with `pytest`.
- Everything runs through the Makefile: `make setup`, `make demo`, `make test`, `make lint`.
- Docker: compose project `strata`, host ports 9100 to 9199 only, 1.0 GB total with `mem_limit` on every service. Spark runs on the host: `local[4]`, 3 GB driver at most.
- Never stop or remove containers this project did not start.
- Downloaded data lives under `data/` (gitignored) and is never executed.
- No commit, push, account creation or secret without the owner asking.
- The web app (`web/`) uses a recent Next.js: read `node_modules/next/dist/docs/` before writing Next code.
