# Development

```bash
make setup
poetry run pytest tests/unit tests/integration/research -q
poetry run ruff check src tests
poetry run ruff format --check src tests
make lint-md
```

- **Lint version**: CI uses ruff 0.1.x. Use the version in `poetry.lock`; a newer ruff formats
  differently and produces noisy diffs.
- **Dependencies**: edit `pyproject.toml`, then regenerate `poetry.lock` with the same Poetry
  version that wrote it (see the header of `poetry.lock`); CI fails on a stale lock.
- **New flows**: add the flow, then register it in
  `src/champion/orchestration/deployments.py` and run `champion orchestrate deploy`.
- **Idempotent loads**: a load must check what is already stored. See
  [idempotency](../IDEMPOTENCY.md).
- **Tests**: unit tests live in `tests/unit`, ClickHouse and flow tests in `tests/integration`.
  A handful of ML, validation-report and quarterly-wiring tests fail on a clean `main`.
- **Markdown**: `make lint-md` runs markdownlint with `.markdownlintrc.json`;
  see [markdown linting](../markdown-linting.md).
- **Security**: report issues as described in [SECURITY.md](../../SECURITY.md).
