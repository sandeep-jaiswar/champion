# API reference

- **REST**: interactive Swagger at <http://127.0.0.1:8000/docs> while the API runs. Research
  routes are under `/api/v1/research`; see [research layer](../02_implementation/research-layer.md).
  Request and response models are in `src/champion/research/contracts.py`.
- **MCP**: tool schemas are in `src/champion/research/mcp/schemas.py`; the stdio server is
  `python -m champion.research.mcp.server`.
- **CLI**: `champion --help`, or [CLI usage](../03_user_guides/cli_usage.md).
- **Packages**: see the README in each package under `src/champion/`, for example
  [`api`](../../src/champion/api/README.md), [`parsers`](../../src/champion/parsers/README.md),
  [`validation`](../../src/champion/validation/README.md) and [`ml`](../../src/champion/ml/README.md).
