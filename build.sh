#!/usr/bin/env bash
set -o errexit   # fail the build loudly instead of starting a broken app

pip install --upgrade pip
pip install -r requirements.txt

# Fail fast if the critical imports aren't actually importable.
# Without this, a silently-failed install only surfaces at startup — which is
# exactly how the last deploy died.
python -c "import fastapi, httpx, bs4; print('build ok: deps importable')"
