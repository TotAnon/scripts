#!/bin/bash
# User Scripts entry: queue_manager (custom-network aware)
set -e

BASE="/mnt/user/appdata/scripts/natorr"

# ── Checks on new downloads ──────────────────────────────────────────────────
# These win over the same settings in queue_manager.yml.

# Season packs: compare the pack's files with Sonarr's episode list.
export QM_PACK_CHECK=true
# Missing MORE than this many episodes: fail it, so Sonarr looks for another.
export QM_PACK_FAIL_OVER=3
# Missing at least this many (up to the number above): pause it and ask you.
# 0 = never pause.
export QM_PACK_PAUSE_FROM=1
# A failed pack stays on Sonarr's blocklist for this many days, so a fixed
# upload with the same name can be grabbed afterwards. 0 = until you clear it.
export QM_PACK_RETRY_DAYS=7

# Loops: a release that was imported and replaced before gets grabbed again.
# It's paused, then finished once nothing else is downloading, never deleted.
export QM_LOOP_CHECK=true
# Also blocklist it, so the next search doesn't grab it again.
export QM_LOOP_BLOCKLIST=true

# Tell you when a download is only matched by its ID and needs a manual import.
export QM_ID_MATCH_CHECK=true
# ─────────────────────────────────────────────────────────────────────────────

# To update queue_manager.py: delete it and let this fetch the latest
# version fresh - same pattern as TRaSH-Guides' mover-tuning script and
# mover.py. queue_manager.py's Discord update notification tells you when
# a newer version is available; this is what actually re-fetches it once
# you (or anything else) removes the file. queue_manager.yml is never
# touched by this - only the .py.
QM_PY_URL="https://raw.githubusercontent.com/TotAnon/scripts/main/queue_manager/queue_manager.py"
if [ ! -f "$BASE/queue_manager.py" ]; then
    echo "queue_manager.py is missing - fetching the latest version from GitHub..."
    curl -fsSL "$QM_PY_URL" -o "$BASE/queue_manager.py"
    echo "Fetched queue_manager.py."
fi

python3 "$BASE/resolve_and_patch.py" "$BASE/queue_manager.yml" \
    radarr:7878 \
    sonarr:8989 \
    qui:7476

"$BASE/python-venv/bin/python3" "$BASE/queue_manager.py"
