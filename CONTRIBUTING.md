# Contributing to Checkpoint

Thanks for considering a contribution.

## Setup

No dependencies are required beyond Python 3.11+.

```bash
python3 -m unittest discover -s tests -v
python3 demo.py
```

## Guidelines

- Keep the core standard-library only; real providers stay env-gated and labelled.
- Add a failing test before fixing a bug; edge cases belong in `tests/`.
- Run `make lint` (Ruff) before opening a pull request.
- Do not add invented metrics, users, or benchmark claims to the README.
  Benchmark numbers must come from `benchmarks/bench.py` on a stated machine.
- Keep mock/local behaviour explicitly labelled as mock/local in code and docs.

## Pull requests

Describe the behaviour change, the tests that cover it, and any
compatibility or migration implications for persisted data.
