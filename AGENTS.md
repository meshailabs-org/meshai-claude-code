# Agent guide

meshai-claude-code is the OTel-native MeshAI connector for Claude Code. It records durable telemetry for AI coding agent activity: every hook event is fsynced to a local write-ahead log, then a daemon publishes that log to MeshAI over OTLP. Version 1 runs on macOS, Linux, and WSL.

## Build and test

From a virtual environment:

```bash
pip install -e ".[dev]"
pytest -q
ruff check src/ tests/
```

`pytest` includes the Hypothesis write-ahead log property tests and the hook latency gate. CI runs the same lint and tests on Python 3.10, 3.11, and 3.12.
