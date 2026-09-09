#!/usr/bin/env bash
set -euo pipefail

project_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
python_bin="${PYTHON:-python3}"
node_bin="${NODE:-node}"

"$python_bin" -c 'import sys; assert sys.version_info >= (3, 11), "Python 3.11+ is required"'
cd "$project_root/app"
"$python_bin" -m compileall -q . ../deploy/host
"$python_bin" -m unittest -q \
  test_tape_capacity test_tape_capacity_worker \
  test_archive_workflow test_per_file_verify test_task_pause \
  test_batch_workflow test_batch_autocleanup test_concurrent_registration \
  test_offline_staging_cleanup test_tape_reload test_auto_mount_known_media \
  test_register_request_guard test_archive_root_prepare \
  test_import_limits_and_zip_name test_import_compression_api test_zip_compression_profiles \
  test_lan_remux test_fmp4_remux test_playback_security

for check in test_archive_sidebar_ui.js test_verify_progress_ui.js test_batch_workflow_ui.js; do
  "$node_bin" "$check"
done
