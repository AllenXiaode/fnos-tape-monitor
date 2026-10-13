#!/usr/bin/env bash
set -euo pipefail

project_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
python_bin="${PYTHON:-python3}"
node_bin="${NODE:-node}"

"$python_bin" -c 'import sys; assert sys.version_info >= (3, 11), "Python 3.11+ is required"'
cd "$project_root"
export PYTHONPATH="$project_root/app:$project_root/tests${PYTHONPATH:+:$PYTHONPATH}"
"$python_bin" -m compileall -q app tests deploy/host deploy/docker
"$python_bin" -m unittest discover -s tests -p 'test_*.py' -q
"$node_bin" --check app/web/play.js
"$node_bin" --check app/web/settings.js
"$node_bin" --check app/web/movies.js
for check in tests/ui/test_*.js; do
  "$node_bin" "$check"
done
