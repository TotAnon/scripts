#!/usr/bin/env python3

# ─────────────────────────────────────────────────────────────────────────────
# Setup: Virtual Environment
# ─────────────────────────────────────────────────────────────────────────────
#
# 1. Create the virtual environment (once, in the script's directory):
#
#       python3 -m venv /mnt/user/appdata/scripts/natorr/python-venv
#
# 2. Install dependencies (once, or after updating):
#
#       /mnt/user/appdata/scripts/natorr/python-venv/bin/pip install requests pyyaml
#
# 3. Verify:
#
#       /mnt/user/appdata/scripts/natorr/python-venv/bin/python3 \
#           -c "import requests, yaml; print('OK')"
#
# 4. Run the script:
#
#       /mnt/user/appdata/scripts/natorr/python-venv/bin/python3 \
#           /mnt/user/appdata/scripts/natorr/queue_manager.py
#       ... --config /path/to/queue_manager.yml
#
# Unraid User Scripts: create a script containing:
#
#       #!/bin/bash
#       /mnt/user/appdata/scripts/natorr/python-venv/bin/python3 \
#           /mnt/user/appdata/scripts/natorr/queue_manager.py
#
# ─────────────────────────────────────────────────────────────────────────────

"""
queue_manager.py - Watches Radarr/Sonarr queues for superseded
(quality-upgraded) downloads still in progress in qBittorrent (via qui's
per-instance proxy), pauses the loser, and either purges it below a
progress threshold or tracks it for resume once the winner finishes.

Configuration is read from queue_manager.yml in the same directory (or
the path passed with --config). Every Radarr/Sonarr/qui URL is a plain
http(s) URL you provide directly - no Docker container name resolution
is performed. If your containers aren't reachable via a mapped host
port, point these URLs at whatever address does reach them (container
IP on a custom/macvlan network, reverse proxy, etc.) - this script
doesn't care how you got there.

Dependencies: pip install requests pyyaml
"""

import argparse
import datetime
import fcntl
import json
import logging
import os
import re
import sys
import time
import unicodedata
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import parse_qsl, urlparse

import requests
import yaml

VERSION = "1.9.0"

# ─────────────────────────────────────────────────────────────────────────────
# Config defaults
# ─────────────────────────────────────────────────────────────────────────────

DEFAULT_CONFIG: Dict[str, Any] = {
    "state_dir": None,  # None -> defaults to this script's own directory
    "qui": {
        "url": "",
    },
    "instances": [],
    "settings": {
        "pause_tag": "paused-by-supersede",
        "purge_progress_threshold": 0.10,
        "enable_purge": True,
        "excluded_trackers": [],
        "tracker_overrides": [],  # [{name: str, min_mb: float}, ...]
        "resume_max_attempts_before_alert": 50,
        "stuck_import_minutes": 60,  # 0 disables the stuck import log
        "pack_check": True,
        "pack_fail_over": 3,    # fail a season pack missing more episodes than this
        "pack_pause_from": 1,   # pause it from this many missing episodes; 0 never pauses
        "pack_retry_days": 7,   # days a failed pack stays blocklisted; 0 = until you clear it
        "loop_check": True,
        "loop_blocklist": True,
        "id_match_check": True,
    },
    "discord": {
        "webhook_url": "",
    },
    "logging": {
        "max_bytes": 10 * 1024 * 1024,  # 10 MB
        "backup_count": 5,
    },
    "update": {
        "check_for_updates": True,
        "repo": "TotAnon/scripts",
        "branch": "main",
        "path_prefix": "queue_manager",
    },
}


def load_config(path: Path) -> Dict[str, Any]:
    if not path.exists():
        raise FileNotFoundError(f"Config file not found: {path}")
    with open(path) as f:
        data = yaml.safe_load(f) or {}

    merged = dict(DEFAULT_CONFIG)
    for key in ("qui", "settings", "discord", "logging", "update"):
        merged[key] = {**DEFAULT_CONFIG[key], **(data.get(key) or {})}
    merged["state_dir"] = data.get("state_dir", DEFAULT_CONFIG["state_dir"])
    merged["instances"] = data.get("instances", [])
    apply_env_overrides(merged["settings"])
    return merged


# Settings that queue_manager.sh can set, as QM_<NAME>. They win over the yml.
ENV_SETTINGS = {"pack_check": bool, "pack_fail_over": int, "pack_pause_from": int, "pack_retry_days": int,
                "loop_check": bool, "loop_blocklist": bool, "id_match_check": bool}


def apply_env_overrides(settings: Dict[str, Any]) -> None:
    for name, kind in ENV_SETTINGS.items():
        raw = os.environ.get(f"QM_{name.upper()}", "").strip()
        if not raw:
            continue
        if kind is int and raw.isdigit():
            settings[name] = int(raw)
        elif kind is bool and raw.lower() in ("true", "false"):
            settings[name] = raw.lower() == "true"
        else:
            print(f"Ignoring QM_{name.upper()}={raw!r}: expected {'a whole number' if kind is int else 'true or false'}.")


# ─────────────────────────────────────────────────────────────────────────────
# Globals populated in main() after config load
# ─────────────────────────────────────────────────────────────────────────────

SCRIPT_DIR: Path
LOG_FILE: Path
STATE_FILE: Path
LOCK_FILE: Path
STUCK_STATE_FILE: Path
STUCK_LOG_FILE: Path
CHECKED_STATE_FILE: Path

# Populated from config in main() before any of these are read elsewhere;
# actual defaults live only in DEFAULT_CONFIG above, not duplicated here.
PAUSE_TAG: str
PURGE_PROGRESS_THRESHOLD: float
ENABLE_PURGE: bool
EXCLUDED_TRACKERS: List[str] = []
TRACKER_MB_THRESHOLDS: List[Tuple[str, float]] = []
DISCORD_WEBHOOK_URL: str = ""
RESUME_MAX_ATTEMPTS_BEFORE_ALERT: int
LOOP_BLOCKLIST: bool = True

# Discord embed colors
COLOR_PURGE = 0xE74C3C   # red
COLOR_PAUSE = 0xF39C12   # orange
COLOR_RESUME = 0x2ECC71  # green
COLOR_ERROR = 0x992D22   # dark red

_logger = logging.getLogger("arr_qui_watcher")


def setup_logging(log_file: Path, max_bytes: int, backup_count: int) -> None:
    _logger.setLevel(logging.INFO)
    if not _logger.handlers:
        handler = RotatingFileHandler(log_file, maxBytes=max_bytes, backupCount=backup_count)
        handler.setFormatter(logging.Formatter("[%(asctime)s] %(message)s", datefmt="%Y-%m-%d %H:%M:%S"))
        _logger.addHandler(handler)


def log(msg: str) -> None:
    timestamp = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{timestamp}] {msg}")
    try:
        _logger.info(msg)
    except Exception as e:
        print(f"Failed to write to log file: {e}")


def tracker_matches(configured_name: str, indexer: str) -> bool:
    """Case-insensitive substring match - tolerates Arr appending something
    like '(Prowlarr)'/'(Jackett)' to the raw indexer name."""
    if not configured_name or not indexer:
        return False
    return configured_name.strip().lower() in indexer.strip().lower()


def clean_indexer_label(indexer: str) -> str:
    """Strips a trailing '(Prowlarr)'/'(Jackett)' suffix for display, so
    what's shown is just whatever short name the indexer itself is
    configured with - no separate abbreviation mapping to maintain."""
    if not indexer:
        return ""
    return re.sub(r'\s*\((?:Prowlarr|Jackett)\)\s*$', '', indexer, flags=re.IGNORECASE).strip()


def get_tracker_min_mb(indexer: str, thresholds: List[Tuple[str, float]]) -> Optional[float]:
    for name, min_mb in thresholds:
        if tracker_matches(name, indexer):
            return min_mb
    return None


# ─────────────────────────────────────────────────────────────────────────────
# Discord (batched, grouped by release, labeled by action type)
# ─────────────────────────────────────────────────────────────────────────────

DISCORD_EVENTS: List[Dict[str, Any]] = []


def record_event(kind: str, **fields) -> None:
    """kind: 'error' | 'notice' | 'purge' | 'pause' | 'repause' | 'resume'.
    'notice' takes title, text and color, and gets an embed of its own.
    'repause' (like 'error' and 'resume') takes a single 'text' field.
    'error' and 'resume' take a single 'text' field (a fully formatted line).
    'purge' and 'pause' take: app_name, name, score, amount_display,
    winner_name, winner_score, winner_indexer, loser_indexer, and
    optionally 'note'/'winner_progress' - these get grouped by release
    (season/title) and rendered as Winner/Loser boxes rather than flat
    lines."""
    DISCORD_EVENTS.append({"kind": kind, **fields})


def compute_release_group(app_name: str, name: str) -> Tuple[str, str]:
    """Best-effort grouping key/label so multiple episodes of the same show
    and season collapse into one pair of boxes instead of one line each. A
    movie, a full season pack, or a release that doesn't match the expected
    pattern all fall through to getting their own box."""
    name = name or "unknown release"

    if app_name == "Sonarr":
        m = re.match(r'^(.+?)\.S(\d{2})(?:E\d{1,3})?\b', name, re.IGNORECASE)
        if m:
            base, season = m.group(1), m.group(2)
            return f"{base.lower()}.s{season}", f"📺 {base.replace('.', ' ')} S{season}"
        return name.lower(), f"📺 {name}"

    if app_name == "Radarr":
        m = re.match(r'^(.*?)\.(\d{4})\.', name)
        if m:
            title = m.group(1).replace('.', ' ')
            year = m.group(2)
            return f"{title.lower()}.{year}", f"🎬 {title} ({year})"
        return name.lower(), f"🎬 {name}"

    return name.lower(), name


def build_grouped_embed(kind_events: List[Dict[str, Any]], title: str, color: int) -> Dict[str, Any]:
    groups: Dict[str, Dict[str, Any]] = {}
    group_order: List[str] = []
    for e in kind_events:
        base_key, base_label = compute_release_group(e.get("app_name", ""), e.get("name", ""))
        app_label = e.get("app_label", "")
        key = f"{app_label}|{base_key}"
        label = f"{base_label} ({app_label})" if app_label else base_label
        if key not in groups:
            groups[key] = {"label": label, "items": []}
            group_order.append(key)
        groups[key]["items"].append(e)

    fields = []
    MAX_FIELDS = 24  # Discord's cap is 25; leave room for a truncation notice
    truncated_groups = 0

    for key in group_order:
        if len(fields) >= MAX_FIELDS:
            truncated_groups += 1
            continue

        label = groups[key]["label"]
        items = groups[key]["items"]

        winner_lines, seen_winners = [], set()
        loser_lines = []
        for it in items:
            w_name = it.get("winner_name") or "unknown release"
            w_score = it.get("winner_score")
            w_indexer = it.get("winner_indexer")
            w_progress = it.get("winner_progress")
            w_line = f"{w_name} [CF {w_score}]" if w_score is not None else w_name
            if w_indexer:
                w_line += f" [{w_indexer}]"
            if w_progress is not None:
                w_line += f" — {w_progress * 100:.1f}%"
            if w_line not in seen_winners:
                seen_winners.add(w_line)
                winner_lines.append(w_line)

            l_line = it.get("name", "unknown")
            if it.get("score") is not None:
                l_line += f" [CF {it['score']}]"
            if it.get("loser_indexer"):
                l_line += f" [{it['loser_indexer']}]"
            if it.get("amount_display"):
                l_line += f" — {it['amount_display']}"
            if it.get("note"):
                l_line += f" ({it['note']})"
            loser_lines.append(l_line)

        winner_value = "```\n" + "\n".join(winner_lines) + "\n```"
        loser_value = "```\n" + "\n".join(loser_lines) + "\n```"
        if len(winner_value) > 1024:
            winner_value = winner_value[:1000] + "\n… (truncated)\n```"
        if len(loser_value) > 1024:
            loser_value = loser_value[:1000] + "\n… (truncated)\n```"

        fields.append({"name": f"{label} — Winners", "value": winner_value, "inline": False})
        fields.append({"name": f"{label} — Losers", "value": loser_value, "inline": False})

    if truncated_groups:
        fields.append({"name": "…", "value": f"{truncated_groups} more release(s) not shown", "inline": False})

    return {
        "title": title,
        "color": color,
        "fields": fields,
        "timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat(),
    }


def send_discord_batch(events: List[Dict[str, Any]]) -> None:
    if not DISCORD_WEBHOOK_URL or not events:
        return

    order = ["error", "purge", "pause", "repause", "resume"]
    titles = {
        "error": "⚠️ Errors",
        "purge": "🗑️ Purged",
        "pause": "⏸️ Paused",
        "repause": "⏸️ Re-paused",
        "resume": "▶️ Resumed",
    }
    colors = {
        "error": COLOR_ERROR,
        "purge": COLOR_PURGE,
        "pause": COLOR_PAUSE,
        "repause": COLOR_PAUSE,
        "resume": COLOR_RESUME,
    }

    embeds = [{
        "title": e["title"],
        "description": e["text"][:4000],
        "color": e["color"],
        "timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat(),
    } for e in events if e["kind"] == "notice"]
    for kind in order:
        kind_events = [e for e in events if e["kind"] == kind]
        if not kind_events:
            continue

        if kind in ("purge", "pause"):
            embeds.append(build_grouped_embed(kind_events, titles[kind], colors[kind]))
        else:
            lines = [e["text"] for e in kind_events]
            description = "\n".join(f"• {line}" for line in lines)
            if len(description) > 4000:
                description = description[:3990] + "\n… (truncated)"
            embeds.append({
                "title": titles[kind],
                "description": description,
                "color": colors[kind],
                "timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat(),
            })

    if not embeds:
        return

    # Discord allows 10 embeds and 6000 characters per message, all together.
    chunks: List[List[Dict[str, Any]]] = []
    size = 0
    for embed in embeds:
        length = len(embed["title"]) + len(embed.get("description", "")) + sum(
            len(f["name"]) + len(f["value"]) for f in embed.get("fields", []))
        if not chunks or len(chunks[-1]) == 10 or size + length > 5900:
            chunks.append([])
            size = 0
        chunks[-1].append(embed)
        size += length

    for chunk in chunks:
        try:
            res = requests.post(DISCORD_WEBHOOK_URL, json={"embeds": chunk}, timeout=10)
            if res.status_code >= 300:
                log(f"[Discord] Webhook returned status {res.status_code}: {res.text[:200]}")
        except Exception as e:
            log(f"[Discord] Failed to send batched notification: {e}")


# ─────────────────────────────────────────────────────────────────────────────
# State persistence
# ─────────────────────────────────────────────────────────────────────────────

def load_tracked_state() -> Dict[str, Any]:
    """Keys are namespaced as '<app_label>:<hash>' so two different *arr
    instances (potentially pointed at two different qBittorrent instances)
    never collide over the same torrent hash. Older state files predate
    this and used the bare hash as the key with no 'hash' field in the
    entry - those are migrated in-memory here and re-saved in the new
    format on the next save."""
    if not STATE_FILE.exists():
        return {}
    try:
        with open(STATE_FILE, "r") as f:
            raw = json.load(f)
    except Exception:
        return {}

    migrated = {}
    for key, meta in raw.items():
        if "hash" not in meta:
            meta = dict(meta)
            meta["hash"] = key
            service = meta.get("service", "")
            key = f"{service}:{key}" if service else key
        migrated[key] = meta
    return migrated


def save_tracked_state(state: Dict[str, Any]) -> None:
    try:
        with open(STATE_FILE, "w") as f:
            json.dump(state, f, indent=2)
    except Exception as e:
        log(f"Failed to save state file: {e}")


# ─────────────────────────────────────────────────────────────────────────────
# qui proxy client
# ─────────────────────────────────────────────────────────────────────────────

class QBitProxyClient:
    # qBit torrent states that mean "still paused" across qBit 4.5.x and 4.6+ naming
    PAUSED_STATES = {"pauseddl", "pausedup", "stoppeddl", "stoppedup"}

    def __init__(self, raw_proxy_url: str, qui_base_url: str):
        # Only the PATH from raw_proxy_url is used (it carries the
        # per-instance proxy token, e.g. "/proxy/<hash>") - the host/port
        # always come from qui_base_url (your configured qui URL), so the
        # proxy path can be pasted straight from qui's UI regardless of
        # what host it shows there.
        proxy_path = urlparse(raw_proxy_url).path.rstrip('/')
        qui_parsed = urlparse(qui_base_url)
        self.base_url = f"{qui_parsed.scheme}://{qui_parsed.netloc}{proxy_path}"
        self.session = requests.Session()

    def get_live_torrent(self, torrent_hash: str) -> Optional[Dict[str, Any]]:
        h_lower = torrent_hash.lower()
        h_upper = torrent_hash.upper()

        for h in [h_lower, h_upper]:
            try:
                res = self.session.get(
                    f"{self.base_url}/api/v2/torrents/info",
                    params={"hashes": h},
                    timeout=5
                )
                if res.status_code == 200:
                    data = res.json()
                    if isinstance(data, list) and len(data) > 0:
                        return data[0]
            except Exception:
                pass

        try:
            res = self.session.get(
                f"{self.base_url}/api/v2/torrents/properties",
                params={"hash": h_lower},
                timeout=5
            )
            if res.status_code == 200:
                data = res.json()
                if isinstance(data, dict) and "total_size" in data:
                    total = float(data.get("total_size", 1))
                    done = float(data.get("total_downloaded", 0))
                    data["progress"] = done / total if total > 0 else 0.0
                    return data
        except Exception:
            pass

        return None

    def get_all_torrents(self) -> List[Dict[str, Any]]:
        """Every torrent on this backend, unfiltered - used for the global
        'is anything actually downloading' resume gate. Deliberately not
        keyed off Arr's queue listing: a torrent that finished downloading
        but is stuck on an Arr-side import failure (bad naming, a matching
        error) stays in Arr's queue indefinitely even though nothing is
        downloading it anymore - this looks at qBit's own live state
        instead, so a stuck-on-import entry can't block an unrelated paused
        loser from resuming forever."""
        try:
            res = self.session.get(f"{self.base_url}/api/v2/torrents/info", timeout=10)
            if res.status_code == 200:
                data = res.json()
                if isinstance(data, list):
                    return data
        except Exception as e:
            log(f"[Proxy] Error fetching full torrent list: {e}")
        return []

    def get_files(self, torrent_hash: str) -> List[Dict[str, Any]]:
        """The torrent's file list. Empty while a magnet has no metadata yet."""
        res = self.session.get(f"{self.base_url}/api/v2/torrents/files", params={"hash": torrent_hash.lower()}, timeout=15)
        res.raise_for_status()
        data = res.json()
        return data if isinstance(data, list) else []

    def pause_only(self, torrent_hash: str, verify_attempts: int = 3, verify_delay: float = 1.0) -> bool:
        """Pause immediately, before any progress-threshold decision is made,
        and verify the state actually changed. qBittorrent can return 200 for
        these calls even when the pause silently didn't take effect, so the
        HTTP status alone isn't trusted - callers should treat a False return
        as 'not actually paused yet' and defer any decision.

        The state check is retried a few times with a short delay first,
        since qBit's reported state can lag a moment behind an accepted
        pause request - without this, a purely-cosmetic lag would get
        misread as a failure and needlessly deferred to the next run."""
        h = torrent_hash.lower()
        try:
            self.session.post(f"{self.base_url}/api/v2/torrents/stop", data={"hashes": h}, timeout=5)
            self.session.post(f"{self.base_url}/api/v2/torrents/pause", data={"hashes": h}, timeout=5)
        except Exception as e:
            log(f"[Proxy] Error pausing torrent {h}: {e}")
            return False

        found, state = False, None
        for attempt in range(verify_attempts):
            try:
                found, state = self._get_torrent_state(h)
            except Exception as e:
                log(f"[Proxy] Error verifying pause for torrent {h}: {e}")
                return False
            if found and state in self.PAUSED_STATES:
                return True
            if attempt < verify_attempts - 1:
                time.sleep(verify_delay)

        if not found:
            log(f"[Proxy] Torrent {h} not found in qBit when verifying pause.")
        else:
            log(f"[Proxy] Pause request for {h} did not take effect after {verify_attempts} checks (state is still '{state}').")
        return False

    def tag_and_deprioritize(self, torrent_hash: str) -> None:
        """Called once the torrent is confirmed paused and the decision is
        made to keep and track it rather than purge it: tags it and pushes
        it to the bottom of qBit's download queue. Category and Arr's queue
        entry are left alone so it can be picked back up cleanly later.

        Note: bottomQueue only has an effect if qBittorrent's "Torrent
        Queueing" option (Options > BitTorrent > Torrent Queueing) is
        enabled - if it's off, this call succeeds but does nothing, since
        there's no queue position concept to move. A logged priority of 0
        after this call is a sign queueing is disabled."""
        h = torrent_hash.lower()
        try:
            r_tag = self.session.post(f"{self.base_url}/api/v2/torrents/addTags", data={"hashes": h, "tags": PAUSE_TAG}, timeout=5)
            if r_tag.status_code >= 400:
                log(f"[Proxy] addTags for {h} returned status {r_tag.status_code}.")

            r_bottom = self.session.post(f"{self.base_url}/api/v2/torrents/bottomQueue", data={"hashes": h}, timeout=5)
            if r_bottom.status_code >= 400:
                log(f"[Proxy] bottomQueue for {h} returned status {r_bottom.status_code}.")
        except Exception as e:
            log(f"[Proxy] Error tagging/deprioritizing torrent {h}: {e}")
            return

        try:
            live = self.get_live_torrent(h)
            if live is not None:
                priority = live.get("priority")
                note = " (0 means qBit's 'Torrent Queueing' option is off, so queue position has no effect)" if priority == 0 else ""
                log(f"[Proxy] {h} queue priority after bottomQueue: {priority}{note}")
        except Exception:
            pass

    def bottom_queue(self, torrent_hash: str) -> None:
        """Re-pin a torrent to the bottom of the queue. Called periodically
        both for still-paused torrents and for resumed-but-not-yet-complete
        torrents, in case new/active downloads were added since we last
        checked and queueing didn't naturally keep it lowest-priority."""
        h = torrent_hash.lower()
        try:
            self.session.post(f"{self.base_url}/api/v2/torrents/bottomQueue", data={"hashes": h}, timeout=5)
        except Exception as e:
            log(f"[Proxy] Error re-pinning torrent {h} to bottom of queue: {e}")

    def ensure_category(self, torrent_hash: str, category: str, verify_attempts: int = 3, verify_delay: float = 1.0) -> bool:
        """Makes sure the torrent is in `category`, setting it directly if
        not, then verifying via a live read (same lag-tolerant retry as
        pause/resume). Returns True if confirmed in the right category."""
        h = torrent_hash.lower()
        live = self.get_live_torrent(h)
        if live is not None and live.get("category") == category:
            return True

        try:
            r = self.session.post(f"{self.base_url}/api/v2/torrents/setCategory",
                                  data={"hashes": h, "category": category}, timeout=5)
            if r.status_code == 409:
                log(f"[Proxy] setCategory for {h} rejected: category '{category}' doesn't exist in this qBittorrent instance.")
                return False
        except Exception as e:
            log(f"[Proxy] Error setting category '{category}' on {h}: {e}")
            return False

        for attempt in range(verify_attempts):
            live = self.get_live_torrent(h)
            if live is not None and live.get("category") == category:
                return True
            if attempt < verify_attempts - 1:
                time.sleep(verify_delay)

        current = live.get("category") if live else "unknown"
        log(f"[Proxy] Category on {h} is still '{current}' after trying to set '{category}'.")
        return False

    def _get_torrent_state(self, h: str) -> Tuple[bool, Optional[str]]:
        """Returns (found, state). Raises on connection failure so callers
        can tell 'qBit unreachable' apart from 'torrent genuinely gone'."""
        res = self.session.get(f"{self.base_url}/api/v2/torrents/info", params={"hashes": h}, timeout=5)
        res.raise_for_status()
        data = res.json()
        if isinstance(data, list) and len(data) > 0:
            return True, str(data[0].get("state", "")).lower()
        return False, None

    def resume(self, torrent_hash: str) -> str:
        """Start/resume a torrent, then verify with a live lookup that it
        actually left a paused state. Category is no longer handled here -
        Arr's own queue-removal call (changeCategory=True) takes care of
        that against its configured Post-Import Category before this runs.

        Returns one of:
          "resumed"     - confirmed no longer paused, tags cleared
          "stuck"       - qBit reachable, but torrent still reports paused
          "unreachable" - a request failed / qBit did not respond
          "missing"     - torrent no longer exists in qBit at all
        """
        h = torrent_hash.lower()
        try:
            r1 = self.session.post(f"{self.base_url}/api/v2/torrents/start", data={"hashes": h}, timeout=5)
            r2 = self.session.post(f"{self.base_url}/api/v2/torrents/resume", data={"hashes": h}, timeout=5)
        except Exception as e:
            log(f"[Proxy] Error requesting resume for torrent {h}: {e}")
            return "unreachable"

        if not ((r1.status_code < 400) or (r2.status_code < 400)):
            log(f"[Proxy] Resume request for {h} rejected (start={r1.status_code}, resume={r2.status_code}).")
            return "unreachable"

        found, state = False, None
        verify_attempts, verify_delay = 3, 1.0
        for attempt in range(verify_attempts):
            try:
                found, state = self._get_torrent_state(h)
            except Exception as e:
                log(f"[Proxy] Error verifying resume for torrent {h}: {e}")
                return "unreachable"
            if found and state not in self.PAUSED_STATES:
                break
            if attempt < verify_attempts - 1:
                time.sleep(verify_delay)

        if not found:
            log(f"[Proxy] Torrent {h} no longer found in qBit after resume request.")
            return "missing"

        if state in self.PAUSED_STATES:
            log(f"[Proxy] Torrent {h} still reports state '{state}' after {verify_attempts} checks.")
            return "stuck"

        try:
            self.session.post(f"{self.base_url}/api/v2/torrents/removeTags", data={"hashes": h, "tags": PAUSE_TAG}, timeout=5)
        except Exception as e:
            log(f"[Proxy] Resumed {h} but failed to remove pause tag: {e}")
        return "resumed"


def any_active_download(proxy_clients: List["QBitProxyClient"], ignore_hashes: Optional[set] = None) -> bool:
    """The global resume/re-pause gate: true if any torrent on any
    configured qBit backend is actually transferring bytes right now
    (dlspeed > 0), not counting the torrents in ignore_hashes.

    ignore_hashes is every loser this script is tracking. Without it, a
    resumed loser that's downloading would count as "something else is
    downloading" and re-pause itself on the next run, flipping back and
    forth forever. It also means several resumed losers can finish side
    by side instead of one holding the others back.

    Deliberately speed-based rather than state-string-based - a torrent
    sitting in a nominally 'downloading' lifecycle state (queuedDL,
    stalledDL, checkingDL) with zero throughput is, for this purpose,
    exactly the kind of 'stuck' thing a paused loser shouldn't wait on
    forever either. One stalled, dead torrent anywhere would otherwise
    block every paused resume indefinitely, the same class of bug this
    whole check exists to get away from.

    This is a point-in-time read: a torrent between pieces can
    legitimately show 0 speed for a moment. A false 'nothing's downloading'
    reading here could let a loser resume one run earlier than ideal,
    briefly contending for bandwidth with a winner that's about to pick
    back up - self-limited to that one window, not worth guarding against
    at the cost of resurrecting the stuck-forever problem."""
    ignore = {h.lower() for h in (ignore_hashes or set()) if h}
    for client in proxy_clients:
        for t in client.get_all_torrents():
            if str(t.get("hash", "")).lower() in ignore:
                continue
            try:
                if float(t.get("dlspeed", 0)) > 0:
                    return True
            except (TypeError, ValueError):
                continue
    return False


# ─────────────────────────────────────────────────────────────────────────────
# Arr API
# ─────────────────────────────────────────────────────────────────────────────

def get_arr_queue(base_url: str, api_key: str, app_type: str, page_size: int = 250) -> Tuple[List[Dict[str, Any]], bool]:
    """Returns (records, complete); complete is False if any page failed.

    Fetches the ENTIRE queue, page by page. Only reading the first page
    meant a paused loser (or its winner) could sit on page 2+ and be
    invisible - so at resume time its Arr record 'didn't exist', the Arr
    changeCategory call was skipped, and the category never changed.

    Also asks Arr to embed each record's series (Sonarr) / movie (Radarr),
    which carries its qualityProfileId - that's how ranking finds the
    profile a queue item belongs to without an extra API call per item."""
    include_param = "includeSeries" if app_type == "Sonarr" else "includeMovie"
    unknown_param = "includeUnknownSeriesItems" if app_type == "Sonarr" else "includeUnknownMovieItems"
    records: List[Dict[str, Any]] = []
    page = 1
    try:
        while True:
            res = requests.get(
                f"{base_url.rstrip('/')}/api/v3/queue",
                headers={"X-Api-Key": api_key},
                params={unknown_param: "true", include_param: "true",
                        "pageSize": page_size, "page": page},
                timeout=15
            )
            res.raise_for_status()
            data = res.json()
            batch = data.get("records", [])
            records.extend(batch)
            total = data.get("totalRecords", len(records))
            if not batch or len(records) >= total:
                break
            page += 1
        return records, True
    except Exception as e:
        log(f"[Arr API] Error fetching queue from {base_url} (page {page}): {e}")
        return records, False


def get_post_import_categories(base_url: str, api_key: str, app_type: str) -> Dict[str, str]:
    """Each download client's configured Post-Import Category, read straight
    from Arr (Settings > Download Clients), keyed by client name. Used to
    VERIFY the category actually changed after resume, and to set it
    directly if Arr's changeCategory didn't take. Clients with no
    post-import category are simply absent - nothing is enforced for them,
    so this is a no-op for setups that don't use one."""
    field_name = "tvImportedCategory" if app_type == "Sonarr" else "movieImportedCategory"
    try:
        res = requests.get(
            f"{base_url.rstrip('/')}/api/v3/downloadclient",
            headers={"X-Api-Key": api_key},
            timeout=10
        )
        res.raise_for_status()
        result: Dict[str, str] = {}
        for client in res.json():
            for f in client.get("fields", []):
                if f.get("name") == field_name and f.get("value"):
                    result[client.get("name", "")] = str(f["value"]).strip()
        return result
    except Exception as e:
        log(f"[Arr API] Could not read download client config from {base_url}: {e}")
        return {}


def resolve_expected_category(meta: Dict[str, Any], post_import_categories: Dict[str, str]) -> Optional[str]:
    """Which post-import category this torrent should end up in. Uses the
    download client name saved when it was paused; if that's missing (older
    state entries) and the Arr instance only has one client with a
    post-import category, that one is unambiguous."""
    client = meta.get("download_client")
    if client and client in post_import_categories:
        return post_import_categories[client]
    if not client and len(post_import_categories) == 1:
        return next(iter(post_import_categories.values()))
    return None


def delete_arr_queue_item(base_url: str, api_key: str, queue_id: Any, remove_from_client: bool = False,
                           blocklist: bool = False, skip_redownload: bool = False,
                           change_category: bool = False) -> bool:
    """change_category=True asks Arr to move the underlying download to
    whatever 'Post-Import Category' is configured on its Download Client
    (Settings > Download Clients). If nothing is configured there, this is
    expected to be a no-op - so it's safe to pass regardless of whether the
    user uses a post-import category at all."""
    try:
        res = requests.delete(
            f"{base_url.rstrip('/')}/api/v3/queue/{queue_id}",
            headers={"X-Api-Key": api_key},
            params={
                "removeFromClient": "true" if remove_from_client else "false",
                "blocklist": "true" if blocklist else "false",
                "skipRedownload": "true" if skip_redownload else "false",
                "changeCategory": "true" if change_category else "false",
            },
            timeout=10
        )
        return res.status_code < 400
    except Exception as e:
        log(f"[Arr API] Error removing/updating queue ID {queue_id}: {e}")
        return False


def get_quality_profile_rankings(base_url: str, api_key: str) -> Optional[Dict[int, Dict[int, int]]]:
    """Reads every quality profile from Arr once and turns each into
    {quality_id: position}, where a higher position means Arr prefers it
    more - the same order Arr's own upgrade logic uses. Returns None if the
    profiles can't be read (ranking then treats quality as equal and falls
    through to CF score, rather than guessing).

    Arr's API lists a profile's items lowest-to-highest (the UI shows them
    reversed), so the list index is the position. A grouped entry (e.g.
    "WEB 1080p" holding WEBDL-1080p and WEBRip-1080p) gives every member the
    group's single index, so qualities in the same group compare equal,
    exactly as Arr treats them. Disallowed qualities keep their position -
    Arr still orders them, and something may already be grabbed in one."""
    try:
        res = requests.get(
            f"{base_url.rstrip('/')}/api/v3/qualityprofile",
            headers={"X-Api-Key": api_key},
            timeout=10
        )
        res.raise_for_status()
        profiles = res.json()
    except Exception as e:
        log(f"[Arr API] Could not read quality profiles from {base_url}: {e}")
        return None

    rankings: Dict[int, Dict[int, int]] = {}
    for prof in profiles if isinstance(profiles, list) else []:
        positions: Dict[int, int] = {}
        for idx, entry in enumerate(prof.get("items") or []):
            q = entry.get("quality") or {}
            if q.get("id") is not None:
                positions[q["id"]] = idx
            for member in entry.get("items") or []:
                mq = member.get("quality") or {}
                if mq.get("id") is not None:
                    positions[mq["id"]] = idx
        if prof.get("id") is not None:
            rankings[prof["id"]] = positions
    return rankings


def queue_item_profile_id(item: Dict[str, Any]) -> Optional[int]:
    """qualityProfileId of the series/movie this queue item belongs to
    (embedded by get_arr_queue's includeSeries/includeMovie)."""
    for key in ("series", "movie"):
        pid = (item.get(key) or {}).get("qualityProfileId")
        if pid is not None:
            return pid
    return None


def resolve_quality_positions(items: List[Dict[str, Any]],
                              profile_rankings: Optional[Dict[int, Dict[int, int]]]) -> Tuple[Dict[str, int], List[str]]:
    """Each candidate's position in its own quality profile, keyed by
    lowercase downloadId. If ANY candidate's position can't be determined
    (profiles unreadable, no profile on its series/movie, profile id
    unknown, or its quality not in the profile), returns no positions at
    all plus the reasons - so quality counts as equal for the whole group
    and CF score decides. Equal-for-everyone is the only consistent way to
    'not guess': comparing some known positions against an unknown one
    would just invent an ordering."""
    if profile_rankings is None:
        return {}, ["quality profiles couldn't be read from this instance"]

    positions: Dict[str, int] = {}
    problems: List[str] = []
    for item in items:
        dl_id = (item.get("downloadId") or "").lower()
        title = item.get("title") or dl_id
        quality = (item.get("quality") or {}).get("quality") or {}
        qid, qname = quality.get("id"), quality.get("name") or "unknown"
        pid = queue_item_profile_id(item)
        if pid is None:
            problems.append(f"{title!r} has no quality profile on its series/movie")
        elif pid not in profile_rankings:
            problems.append(f"{title!r} uses profile id {pid}, which wasn't in the profiles Arr returned")
        elif qid is None or qid not in profile_rankings[pid]:
            problems.append(f"{title!r} has quality {qname!r}, which isn't in profile id {pid}")
        else:
            positions[dl_id] = profile_rankings[pid][qid]
    if problems:
        return {}, problems
    return positions, []


RANK_FACTORS = ("quality", "CF", "revision", "progress")


def calculate_rank(item: Dict[str, Any], quality_position: int = 0,
                   progress: float = 0.0) -> Tuple[int, int, Tuple[int, int], float]:
    """Same priority as Sonarr/Radarr's own upgrade logic:
      1. quality position in the item's own quality profile
      2. customFormatScore - only breaks a tie in quality
      3. revision (version, then real) - a PROPER/REPACK beats the original
      4. live qBit progress - only for true duplicates where everything
         above ties; otherwise Python's stable sort would fall back to
         whatever order Arr's queue API happened to return, which can pick
         a fresh duplicate over a release that's already mostly downloaded.
    Each element only matters when every element before it is equal."""
    score = item.get("customFormatScore") or 0
    revision = (item.get("quality") or {}).get("revision") or {}
    try:
        rev = (int(revision.get("version") or 1), int(revision.get("real") or 0))
    except (TypeError, ValueError):
        rev = (1, 0)
    return (quality_position, score, rev, progress)


def deciding_factor(winner_key: tuple, loser_key: tuple) -> str:
    """Which ranking element first separated the winner from this loser."""
    for name, w, l in zip(RANK_FACTORS, winner_key, loser_key):
        if w != l:
            return name
    return "nothing (full tie, picked by download ID)"


# At or above this, a download counts as finished.
FINISHED_PROGRESS = 0.999


def normalize_progress(raw_progress: float) -> float:
    """qBit normally reports progress as 0.0-1.0, but tolerate 0-100 too."""
    prog = float(raw_progress)
    return prog if prog <= 1.0 else prog / 100.0


def attempt_pause_and_read_progress(proxy_client: QBitProxyClient, torrent_hash: str):
    """Confirms the torrent is actually paused, then reads live progress and
    total bytes downloaded. Returns (progress, name, downloaded_bytes) on
    success, or None if either step couldn't be confirmed - callers should
    treat None as 'not decidable yet, retry later' rather than falling back
    to a guess."""
    if not proxy_client.pause_only(torrent_hash):
        return None

    live_data = proxy_client.get_live_torrent(torrent_hash)
    if not live_data or "progress" not in live_data:
        return None

    progress = normalize_progress(live_data["progress"])
    return progress, live_data.get("name"), live_data.get("downloaded")


def decide_purge(tracker_min_mb: Optional[float], downloaded_bytes: Optional[float], progress: float) -> Tuple[bool, bool, str]:
    """Shared by both the initial detection pass and the pending_check
    follow-up, which used to each carry their own copy of this - one
    tracker-minimum-MB check and one percentage-threshold check, previously
    duplicated verbatim (and already slightly drifted in wording) in two
    places. Returns (would_purge, should_purge, amount_label):
      - would_purge: true if progress is below whichever threshold applies
      - should_purge: would_purge AND ENABLE_PURGE - what the caller should
        actually act on
      - amount_label: the human-readable "12.3MB (tracker minimum 100MB)"
        or "8.4%" string used in both logs and Discord notifications"""
    if tracker_min_mb is not None:
        downloaded_mb = (downloaded_bytes or 0) / (1024 * 1024)
        would_purge = downloaded_mb < tracker_min_mb
        amount_label = f"{downloaded_mb:.1f}MB (tracker minimum {tracker_min_mb:.0f}MB)"
    else:
        would_purge = progress < PURGE_PROGRESS_THRESHOLD
        amount_label = f"{progress*100:.1f}%"
    should_purge = would_purge and ENABLE_PURGE
    return would_purge, should_purge, amount_label


def make_tracked_entry(h: str, name: str, target_id: Any, app_label: str, phase: str,
                        winner_name: str, winner_score: Any, loser_score: Any,
                        winner_indexer: str, loser_indexer: str, tracker_min_mb: Optional[float],
                        winner_progress: Optional[float] = None,
                        download_client: Optional[str] = None) -> Dict[str, Any]:
    """The tracked_state record shape - was built as an identical inline
    dict literal at both the point a loser is first paused and the point a
    pending_check resolves into one."""
    return {
        "hash": h,
        "name": name,
        "target_id": target_id,
        "service": app_label,
        "phase": phase,
        "resume_attempts": 0,
        "consecutive_unreachable": 0,
        "winner_name": winner_name,
        "winner_score": winner_score,
        "loser_score": loser_score,
        "winner_indexer": winner_indexer,
        "loser_indexer": loser_indexer,
        "tracker_min_mb": tracker_min_mb,
        "winner_progress": winner_progress,
        "download_client": download_client,
    }


def download_hash(item: Dict[str, Any]) -> str:
    return (item.get("downloadId") or "").lower()


def plan_supersedes(grouped: Dict[Any, List[Dict[str, Any]]], already_tracked_hashes: set,
                    profile_rankings: Optional[Dict[int, Dict[int, int]]],
                    get_progress) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """Decides which downloads are superseded, without touching anything.

    Arr's queue has one record per episode, so a season pack shows up once
    for every episode it contains. Each target (episode/movie) is ranked on
    its own, but the verdict is per DOWNLOAD: it's only superseded if it
    isn't the best candidate for any target it covers. A pack that loses one
    episode to a better single is still needed for the rest, so it's kept.
    This also guarantees every target's best candidate is left alone.

    get_progress(hash) returns live progress (0.0-1.0) or None. It must give
    the same answer for the whole run, otherwise two identical packs could
    each win some episodes as their progress moves between lookups.

    Returns (superseded, kept_partial):
      - superseded: one entry per losing download, with the winner that
        beat it on the most targets
      - kept_partial: downloads that lost some targets but not all"""
    covers: Dict[str, int] = {}                      # hash -> targets it's a candidate for
    losses: Dict[str, List[Dict[str, Any]]] = {}     # hash -> one record per target it lost

    for target_id, items in grouped.items():
        # One entry per download: the same download listed twice for a
        # target must not compete with itself. Sorted by hash so a full tie
        # resolves the same way for every episode of a pack.
        by_hash = {download_hash(i): i for i in items if download_hash(i) not in already_tracked_hashes}
        candidates = [by_hash[h] for h in sorted(by_hash)]
        for h in by_hash:
            covers[h] = covers.get(h, 0) + 1
        if len(candidates) <= 1:
            continue

        # Rank by (quality position, CF, revision) first - the common case
        # is a real upgrade, which this alone already decides, with no qBit
        # round trips needed. Only when multiple candidates tie on all
        # three does live progress matter (see calculate_rank's docstring)
        # - so only look it up for the ones actually tied for first place.
        quality_positions, quality_problems = resolve_quality_positions(candidates, profile_rankings)
        progress: Dict[str, float] = {}

        def key(i: Dict[str, Any]) -> tuple:
            h = download_hash(i)
            return calculate_rank(i, quality_positions.get(h, 0), progress.get(h, 0.0))

        candidates.sort(key=key, reverse=True)
        top_key = key(candidates[0])[:3]
        tied_at_top = [i for i in candidates if key(i)[:3] == top_key]

        notes = []
        if quality_problems:
            notes.append(f"Quality position unknown for target {target_id} - treating quality as equal "
                         f"and ranking by CF score: {'; '.join(quality_problems)}")
        if len(tied_at_top) > 1:
            for i in tied_at_top:
                progress[download_hash(i)] = get_progress(download_hash(i)) or 0.0
            candidates.sort(key=key, reverse=True)
            tie_summary = ", ".join(f"{(i.get('title') or i.get('downloadId'))!r}={progress[download_hash(i)] * 100:.1f}%"
                                    for i in tied_at_top)
            notes.append(f"Tied on quality/CF/revision for target {target_id}, deciding by live progress: {tie_summary}")

        winner = candidates[0]
        for loser in candidates[1:]:
            losses.setdefault(download_hash(loser), []).append({
                "item": loser, "winner": winner, "target_id": target_id,
                "factor": deciding_factor(key(winner), key(loser)), "notes": notes,
            })

    superseded, kept_partial = [], []
    for h, lost in losses.items():
        if len(lost) < covers[h]:
            kept_partial.append({"item": lost[0]["item"], "lost": len(lost), "covers": covers[h]})
            continue
        wins: Dict[str, int] = {}
        for l in lost:
            wh = download_hash(l["winner"])
            wins[wh] = wins.get(wh, 0) + 1
        main_winner = max(wins, key=lambda wh: wins[wh])
        verdict = dict(next(l for l in lost if download_hash(l["winner"]) == main_winner))
        verdict["covers"] = covers[h]
        verdict["other_winners"] = len(wins) - 1
        superseded.append(verdict)
    return superseded, kept_partial


def process_service(app_label: str, base_url: str, api_key: str, proxy_client: QBitProxyClient,
                     media_key: str, app_type: str, tracked_state: Dict[str, Any],
                     queue: List[Dict[str, Any]], safe_to_resume: bool,
                     post_import_categories: Optional[Dict[str, str]] = None,
                     profile_rankings: Optional[Dict[int, Dict[int, int]]] = None,
                     just_tracked: Optional[set] = None) -> None:
    post_import_categories = post_import_categories or {}
    log(f"[{app_label}] Found {len(queue)} items in queue.")
    if not queue and not tracked_state:
        return

    grouped: Dict[Any, List[Dict[str, Any]]] = {}
    for item in queue:
        download_id = item.get("downloadId")
        if not download_id:
            continue

        # Not matched to an episode/movie by Arr: there's no way to tell what
        # it competes with, so it's never ranked.
        target_id = item.get(media_key)
        if not target_id:
            continue

        grouped.setdefault(target_id, []).append(item)

    # From the whole queue, so an already-tracked download that Arr no longer
    # matches to anything can still have its queue entry cleared.
    hash_to_queue_item = {download_hash(i): i for i in queue if download_hash(i)}

    already_tracked_hashes = {meta.get("hash", k) for k, meta in tracked_state.items() if meta.get("service") == app_label}
    # Keys created by the detection loop below, during this very call -
    # the resume-management pass that follows skips these regardless of
    # safe_to_resume: a loser should never be allowed to resume in the
    # same run it was just paused in, however the global check happens to
    # read at that instant (see any_active_download's docstring on why
    # that's a point-in-time signal, not a guarantee).
    freshly_tracked_this_run: set = set(just_tracked or ())

    # ----- Detect new supersede events (skip hashes we're already tracking/managing) -----
    # Live progress is read once per download per run, so every episode of a
    # season pack is judged on the same number.
    progress_cache: Dict[str, Optional[float]] = {}

    def live_progress(h: str) -> Optional[float]:
        if h not in progress_cache:
            live = proxy_client.get_live_torrent(h) if h else None
            progress_cache[h] = normalize_progress(live["progress"]) if live and "progress" in live else None
        return progress_cache[h]

    superseded, kept_partial = plan_supersedes(grouped, already_tracked_hashes, profile_rankings, live_progress)

    for kept in kept_partial:
        log(f"[{app_label}] Keeping '{kept['item'].get('title', kept['item'].get('downloadId'))}' - a better release exists for "
            f"{kept['lost']} of its {kept['covers']} queued episodes, but it's still the best for the rest.")

    logged_notes: set = set()
    for verdict in superseded:
        loser, winner_item, target_id = verdict["item"], verdict["winner"], verdict["target_id"]
        for note in verdict["notes"]:
            if note not in logged_notes:
                logged_notes.add(note)
                log(f"[{app_label}] {note}")

        winner_name = winner_item.get("title") or winner_item.get("downloadId", "unknown release")
        if verdict["other_winners"]:
            winner_name += f" (+{verdict['other_winners']} other release(s))"
        winner_score = winner_item.get("customFormatScore", 0)
        winner_indexer = clean_indexer_label(winner_item.get("indexer", ""))

        # Looked up for every decision, not just tied ones - so a log or
        # Discord message always shows what the winner's own progress was,
        # not just the loser's. Without this, there's no way to tell after
        # the fact whether pausing/purging a partially-downloaded loser was
        # actually justified by a genuinely-further-along winner, or just by
        # a tie-break/ranking quirk.
        winner_progress = live_progress(download_hash(winner_item))
        winner_progress_label = f"{winner_progress * 100:.1f}%" if winner_progress is not None else "unknown"
        winner_quality = ((winner_item.get("quality") or {}).get("quality") or {}).get("name") or "unknown quality"

        h = download_hash(loser)
        loser_title = loser.get("title", h)
        loser_score = loser.get("customFormatScore", 0)
        raw_indexer = loser.get("indexer", "") or ""
        loser_indexer = clean_indexer_label(raw_indexer)
        loser_quality = ((loser.get("quality") or {}).get("quality") or {}).get("name") or "unknown quality"
        scope = f"all {verdict['covers']} of its queued episodes" if verdict["covers"] > 1 else f"target {target_id}"
        log(f"[{app_label}] Superseded: '{loser_title}' [{loser_quality}] [CF {loser_score}] [{loser_indexer}] loses {scope} to "
            f"'{winner_name}' [{winner_quality}] [CF {winner_score}] [{winner_indexer}] ({winner_progress_label} downloaded), "
            f"decided by {verdict['factor']}.")

        if any(tracker_matches(t, raw_indexer) for t in EXCLUDED_TRACKERS):
            log(f"[{app_label}] Skipping '{loser_title}' - tracker '{raw_indexer}' is on the excluded list, leaving it untouched.")
            continue

        tracker_min_mb = get_tracker_min_mb(raw_indexer, TRACKER_MB_THRESHOLDS)

        # Already finished: pausing would only stop it seeding. Track it so
        # its Arr queue entry is still cleaned up once downloads are done.
        if (live_progress(h) or 0.0) >= FINISHED_PROGRESS:
            log(f"[{app_label}] '{loser_title}' has already finished downloading; leaving it seeding.")
            entry = make_tracked_entry(
                h, loser_title, target_id, app_label, "paused",
                winner_name, winner_score, loser_score, winner_indexer, loser_indexer, tracker_min_mb,
                winner_progress, loser.get("downloadClient"),
            )
            entry["never_paused"] = True
            tracked_state[f"{app_label}:{h}"] = entry
            freshly_tracked_this_run.add(f"{app_label}:{h}")
            continue

        result = attempt_pause_and_read_progress(proxy_client, h)

        if result is None:
            name = loser_title
            log(f"[{app_label}] Could not confirm pause + live progress for '{name}'; leaving pending and deferring the purge/track decision.")
            tracked_state[f"{app_label}:{h}"] = make_tracked_entry(
                h, name, target_id, app_label, "pending_check",
                winner_name, winner_score, loser_score, winner_indexer, loser_indexer, tracker_min_mb,
                winner_progress, loser.get("downloadClient"),
            )
            freshly_tracked_this_run.add(f"{app_label}:{h}")
            continue

        progress, live_name, downloaded_bytes = result
        name = live_name or loser_title

        would_purge, should_purge, amount_label = decide_purge(tracker_min_mb, downloaded_bytes, progress)
        disabled_note = "deletion disabled" if (would_purge and not ENABLE_PURGE) else None

        if should_purge:
            log(f"[{app_label}] [Live qBit, post-pause] {amount_label}. Removing '{name}' via Arr (with file deletion)")
            ok = delete_arr_queue_item(base_url, api_key, loser.get("id"), remove_from_client=True)
            if not ok:
                log(f"[{app_label}] Arr queue removal for '{name}' failed; leaving it in place for a future run to retry.")
                record_event("error", text=f"**{app_label}**: failed to remove `{name}` via Arr (queue id {loser.get('id')}) - will retry next run")
            else:
                record_event("purge", app_name=app_type, app_label=app_label, name=name, score=loser_score,
                             amount_display=amount_label, winner_name=winner_name, winner_score=winner_score,
                             winner_indexer=winner_indexer, loser_indexer=loser_indexer, winner_progress=winner_progress)
        else:
            log(f"[{app_label}] [Live qBit, post-pause] {amount_label}. Tagging + deprioritizing '{name}' (already paused){' - would have purged, but ENABLE_PURGE is disabled' if disabled_note else ''}")
            proxy_client.tag_and_deprioritize(h)
            tracked_state[f"{app_label}:{h}"] = make_tracked_entry(
                h, name, target_id, app_label, "paused",
                winner_name, winner_score, loser_score, winner_indexer, loser_indexer, tracker_min_mb,
                winner_progress, loser.get("downloadClient"),
            )
            freshly_tracked_this_run.add(f"{app_label}:{h}")
            record_event("pause", app_name=app_type, app_label=app_label, name=name, score=loser_score,
                         amount_display=amount_label, winner_name=winner_name, winner_score=winner_score,
                         winner_indexer=winner_indexer, loser_indexer=loser_indexer, note=disabled_note,
                         winner_progress=winner_progress)

    # ----- Resume-management pass -----
    to_drop = []

    for thash, meta in list(tracked_state.items()):
        if meta.get("service") != app_label:
            continue
        if thash in freshly_tracked_this_run:
            continue

        raw_hash = meta.get("hash", thash)
        phase = meta.get("phase", "paused")

        if phase == "completing":
            live_data = proxy_client.get_live_torrent(raw_hash)
            if live_data is None:
                log(f"[{app_label}] '{meta.get('name')}' disappeared from qBit while completing; dropping from tracking.")
                record_event("error", text=f"**{app_label}**: `{meta.get('name')}` disappeared from qBit while completing - dropped from tracking")
                to_drop.append(thash)
                continue

            progress = normalize_progress(live_data.get("progress", 0.0))

            # Self-heal the category every run: covers a category change
            # that didn't take at resume time, and anything that flips it
            # back afterwards.
            expected_category = meta.get("expected_category") or resolve_expected_category(meta, post_import_categories)
            if expected_category and live_data.get("category") != expected_category:
                if proxy_client.ensure_category(raw_hash, expected_category):
                    log(f"[{app_label}] '{meta.get('name')}' category corrected to '{expected_category}'.")
                    meta["expected_category"] = expected_category
                elif progress >= FINISHED_PROGRESS:
                    # Don't drop it with the wrong category - keep tracking
                    # until the category sticks.
                    log(f"[{app_label}] '{meta.get('name')}' finished but category still isn't '{expected_category}'; keeping it tracked to retry.")
                    continue

            if progress >= FINISHED_PROGRESS:
                log(f"[{app_label}] '{meta.get('name')}' finished downloading; no longer tracking.")
                to_drop.append(thash)
                continue

            # Something else started downloading since this loser resumed:
            # pause it again and send it back to "paused", where the normal
            # gate resumes it once everything else is done. Same signal as
            # the resume gate (see any_active_download), so a stuck import
            # or a stalled torrent can't trigger this either.
            if not safe_to_resume:
                if proxy_client.pause_only(raw_hash):
                    proxy_client.tag_and_deprioritize(raw_hash)
                    meta["phase"] = "paused"
                    meta["resume_attempts"] = 0
                    meta["consecutive_unreachable"] = 0
                    meta["repause_count"] = meta.get("repause_count", 0) + 1
                    log(f"[{app_label}] '{meta.get('name')}' re-paused at {progress*100:.1f}% - something else "
                        f"started downloading; it'll resume again once that's done.")
                    record_event("repause", text=f"**{app_label}**: `{meta.get('name')}` paused again at "
                                                 f"{progress*100:.1f}% - something else started downloading")
                else:
                    proxy_client.bottom_queue(raw_hash)
                    log(f"[{app_label}] '{meta.get('name')}' should re-pause (something else is downloading) "
                        f"but the pause didn't take; kept at the bottom of the queue, will retry next run.")
                continue

            proxy_client.bottom_queue(raw_hash)
            log(f"[{app_label}] '{meta.get('name')}' still completing ({progress*100:.1f}%); re-pinned to bottom of queue.")
            continue

        if phase == "pending_check":
            # Finished while waiting for the pause to take: don't pause it now.
            live_data = proxy_client.get_live_torrent(raw_hash)
            if live_data and normalize_progress(live_data.get("progress", 0.0)) >= FINISHED_PROGRESS:
                log(f"[{app_label}] '{meta.get('name')}' has already finished downloading; leaving it seeding.")
                meta["phase"] = "paused"
                meta["never_paused"] = True
                continue

            result = attempt_pause_and_read_progress(proxy_client, raw_hash)
            if result is None:
                log(f"[{app_label}] Still can't confirm pause + live progress for '{meta.get('name')}'; remains pending.")
                continue

            progress, live_name, downloaded_bytes = result
            name = live_name or meta.get("name")
            meta["name"] = name
            winner_name = meta.get("winner_name", "an unknown release")
            winner_score = meta.get("winner_score")
            loser_score = meta.get("loser_score")
            winner_indexer = meta.get("winner_indexer", "")
            loser_indexer = meta.get("loser_indexer", "")
            tracker_min_mb = meta.get("tracker_min_mb")
            winner_progress = meta.get("winner_progress")

            would_purge, should_purge, amount_label = decide_purge(tracker_min_mb, downloaded_bytes, progress)
            note = "deletion disabled, confirmed on a follow-up check" if (would_purge and not ENABLE_PURGE) else "confirmed on a follow-up check"

            if should_purge:
                queue_item = hash_to_queue_item.get(raw_hash)
                if queue_item and queue_item.get("id") is not None:
                    ok = delete_arr_queue_item(base_url, api_key, queue_item["id"], remove_from_client=True)
                    if ok:
                        log(f"[{app_label}] '{name}' confirmed at {amount_label}; removed via Arr.")
                        record_event("purge", app_name=app_type, app_label=app_label, name=name, score=loser_score,
                                     amount_display=amount_label, winner_name=winner_name, winner_score=winner_score,
                                     winner_indexer=winner_indexer, loser_indexer=loser_indexer,
                                     note="confirmed on a follow-up check", winner_progress=winner_progress)
                        to_drop.append(thash)
                    else:
                        log(f"[{app_label}] Arr removal failed for '{name}'; will retry.")
                else:
                    log(f"[{app_label}] '{name}' is below threshold but no current Arr queue record was found; keeping it paused instead.")
                    proxy_client.tag_and_deprioritize(raw_hash)
                    meta["phase"] = "paused"
            else:
                log(f"[{app_label}] '{name}' confirmed at {amount_label}; now tracking normally.")
                proxy_client.tag_and_deprioritize(raw_hash)
                meta["phase"] = "paused"
                record_event("pause", app_name=app_type, app_label=app_label, name=name, score=loser_score,
                             amount_display=amount_label, winner_name=winner_name, winner_score=winner_score,
                             winner_indexer=winner_indexer, loser_indexer=loser_indexer,
                             note=note, winner_progress=winner_progress)

        elif phase == "paused":
            # The only resume gate: nothing actively downloading anywhere
            # (see any_active_download's docstring for why this replaced
            # the old per-target "is a competing item still in Arr's
            # queue" check - that check could never clear once a winner
            # finished downloading but got stuck on an Arr-side import
            # failure, since it stayed in Arr's queue forever even though
            # nothing was downloading it anymore).
            if not safe_to_resume:
                if meta.get("never_paused"):
                    continue
                proxy_client.bottom_queue(raw_hash)
                log(f"[{app_label}] '{meta.get('name')}' could resume, but something is still actively downloading elsewhere; holding.")
                continue

            attempts = meta.get("resume_attempts", 0) + 1
            meta["resume_attempts"] = attempts
            log(f"[{app_label}] Winner resolved. Attempting promote+resume (attempt {attempts}) for '{meta.get('name')}'.")

            queue_item = hash_to_queue_item.get(raw_hash)
            arr_ok = True
            if queue_item and queue_item.get("id") is not None:
                arr_ok = delete_arr_queue_item(
                    base_url, api_key, queue_item["id"],
                    remove_from_client=False,
                    # Without this, the next search grabs a looping release again.
                    blocklist=bool(meta.get("loop") and LOOP_BLOCKLIST),
                    skip_redownload=True, change_category=True
                )
                if not arr_ok:
                    log(f"[{app_label}] Failed to clear/update Arr queue entry for '{meta.get('name')}'.")
            else:
                log(f"[{app_label}] No current Arr queue record found for '{meta.get('name')}'; resuming in qBit only.")

            outcome = proxy_client.resume(raw_hash) if arr_ok else "unreachable"

            if outcome == "resumed":
                suffix = f" after {attempts} attempt(s)" if attempts > 1 else ""
                winner_name = meta.get("winner_name")
                winner_note = f" - was superseded by `{winner_name}`, which has now finished" if winner_name else ""
                if meta.get("loop"):
                    winner_note = " - was stuck in a loop, finishing it without importing"

                # Don't trust Arr's changeCategory blindly - verify it, and
                # set it directly if it didn't take (or if there was no Arr
                # record to ask in the first place).
                category_note = ""
                expected_category = resolve_expected_category(meta, post_import_categories)
                if expected_category:
                    meta["expected_category"] = expected_category
                    if proxy_client.ensure_category(raw_hash, expected_category):
                        category_note = f" - moved to `{expected_category}`"
                    else:
                        category_note = f" - category change to `{expected_category}` not confirmed yet, will keep retrying"
                        record_event("error", text=f"**{app_label}**: `{meta.get('name')}` resumed but couldn't be moved to `{expected_category}` yet - retrying every run")

                if meta.get("never_paused"):
                    log(f"[{app_label}] '{meta.get('name')}' had already finished; Arr queue entry cleared.{category_note}")
                else:
                    log(f"[{app_label}] '{meta.get('name')}' resumed{suffix}.{category_note}")
                    record_event("resume", text=f"**{app_label}**: `{meta.get('name')}`{suffix}{winner_note}{category_note}")
                meta["phase"] = "completing"
                meta["resume_attempts"] = 0
                meta["consecutive_unreachable"] = 0

            elif outcome == "missing":
                log(f"[{app_label}] '{meta.get('name')}' no longer exists in qBit; dropping from tracking.")
                record_event("error", text=f"**{app_label}**: `{meta.get('name')}` was expected to resume but no longer exists in qBit (removed manually?) - dropped from tracking")
                to_drop.append(thash)

            elif outcome == "stuck":
                if meta.get("consecutive_unreachable", 0) > 0:
                    log(f"[{app_label}] qBit reachable again for '{meta.get('name')}'; resetting outage counter.")
                meta["consecutive_unreachable"] = 0
                log(f"[{app_label}] '{meta.get('name')}' still reports paused despite reachable qBit; will retry.")

            else:  # "unreachable"
                streak = meta.get("consecutive_unreachable", 0) + 1
                meta["consecutive_unreachable"] = streak
                log(f"[{app_label}] Promote+resume attempt {attempts} could not reach qBit for '{meta.get('name')}' (outage streak: {streak}).")
                if streak >= RESUME_MAX_ATTEMPTS_BEFORE_ALERT and streak % RESUME_MAX_ATTEMPTS_BEFORE_ALERT == 0:
                    record_event(
                        "error",
                        text=f"**{app_label}**: `{meta.get('name')}` has failed to resume for {streak} consecutive unreachable attempts - qBit/qui may be down"
                    )

    for thash in to_drop:
        del tracked_state[thash]


# ─────────────────────────────────────────────────────────────────────────────
# Checks on new downloads
#
# Each download is checked once, as soon as qBittorrent knows its files:
#   - season packs: are all the episodes in there?
#   - loops: was this release imported before and then replaced?
#   - ID-only matches: will Arr need a manual import, and is it the right title?
# ─────────────────────────────────────────────────────────────────────────────

VIDEO_EXTENSIONS = (".mkv", ".mp4", ".avi", ".m4v", ".ts", ".m2ts", ".wmv", ".mpg")
EXTRAS_PATTERN = re.compile(r"(?:^|[\W_])(?:sample|extras?|featurettes?|bonus|behind[\W_]the[\W_]scenes|deleted[\W_]scenes?|"
                            r"interviews?|trailers?|nc(?:op|ed)\d*|menus?|specials?)(?:[\W_]|$)", re.IGNORECASE)
# How much bigger than a normal episode a file must be to count as a double.
DOUBLE_EPISODE_RATIO = 1.7
# Runs to wait for Arr to write its history record before going without it.
HISTORY_WAIT_RUNS = 5
CHECKED_KEEP_SECONDS = 30 * 86400
# Arr can keep listing a download for a moment after it was failed.
FAILED_SETTLE_SECONDS = 600
TRACKER_LINK_PARAMS = {"id", "torrentid"}


def arr_get(base_url: str, api_key: str, path: str, **params) -> Any:
    res = requests.get(f"{base_url.rstrip('/')}/api/v3/{path}", headers={"X-Api-Key": api_key}, params=params, timeout=20)
    res.raise_for_status()
    return res.json()


def same_download(record: Dict[str, Any], h: str) -> bool:
    return (record.get("downloadId") or "").lower() == h


def tracker_link(grab: Optional[Dict[str, Any]]) -> Optional[str]:
    """The release's page on its tracker. Rebuilt from known-harmless parts so
    a passkey in the URL can never end up in Discord."""
    data = (grab or {}).get("data") or {}
    for raw in (data.get("nzbInfoUrl"), data.get("guid")):
        url = urlparse(raw or "")
        if url.scheme not in ("http", "https") or not url.hostname or re.search(r"[0-9a-f]{24,}|/download", url.path, re.IGNORECASE):
            continue
        query = "&".join(f"{k}={v}" for k, v in parse_qsl(url.query) if k.lower() in TRACKER_LINK_PARAMS and v.isdigit())
        if url.path.strip("/") and (query or not url.query):
            port = f":{url.port}" if url.port else ""
            return f"{url.scheme}://{url.hostname}{port}{url.path}" + (f"?{query}" if query else "")
    return None


def notice(app_label: str, title: str, name: str, indexer: str, link: Optional[str], lines: List[str], color: int) -> None:
    where = f"[Open it on {indexer or 'the tracker'}]({link})" if link else f"{indexer or 'Unknown tracker'} (no link available)"
    record_event("notice", title=title, color=color, text="\n".join([f"**{app_label}** `{name}`", *lines, where]))


def number_ranges(numbers) -> str:
    """[3, 4, 5, 9] -> '3-5 and 9'"""
    runs: List[List[int]] = []
    for n in sorted(set(numbers)):
        if runs and n == runs[-1][1] + 1:
            runs[-1][1] = n
        else:
            runs.append([n, n])
    parts = [str(a) if a == b else f"{a}-{b}" for a, b in runs]
    return parts[0] if len(parts) == 1 else ", ".join(parts[:-1]) + " and " + parts[-1] if parts else ""


def describe_episodes(episodes) -> str:
    """{(1, 3), (1, 4)} -> 'S01 episodes 3-4'"""
    seasons: Dict[int, List[int]] = {}
    for season, number in episodes:
        seasons.setdefault(season, []).append(number)
    return "; ".join(f"S{s:02d} episode{'s' if len(n) > 1 else ''} {number_ranges(n)}" for s, n in sorted(seasons.items()))


def parse_utc(value: Optional[str]) -> Optional[datetime.datetime]:
    try:
        return datetime.datetime.strptime((value or "")[:19], "%Y-%m-%dT%H:%M:%S")
    except ValueError:
        return None


def episodes_in_file(base_url: str, api_key: str, series: Dict[str, Any], filename: str) -> set:
    """(season, episode) pairs in a file, read by Sonarr itself so shows with
    different scene numbering come out right."""
    for title in (filename, f"{series.get('title', '')} {filename}"):
        parsed = arr_get(base_url, api_key, "parse", title=title)
        if (parsed.get("series") or {}).get("id") == series.get("id") and parsed.get("episodes"):
            return {(e["seasonNumber"], e["episodeNumber"]) for e in parsed["episodes"]}
    m = re.search(r"S(\d{1,2})((?:[\W_]?E\d{1,3})+)", filename, re.IGNORECASE)
    return {(int(m.group(1)), int(n)) for n in re.findall(r"E(\d{1,3})", m.group(2), re.IGNORECASE)} if m else set()


def inspect_pack(base_url: str, api_key: str, records: List[Dict[str, Any]], grab: Optional[Dict[str, Any]],
                 files: List[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """Compares a season pack's files with Sonarr's episode list. Only counts
    episodes that had aired when the pack was uploaded. None if there's
    nothing to compare."""
    series = records[0].get("series") or {}
    seasons = {r.get("seasonNumber") for r in records if r.get("seasonNumber")}
    if not series.get("id") or not seasons:
        return None

    uploaded = parse_utc(((grab or {}).get("data") or {}).get("publishedDate")) or datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)
    expected = set()
    for season in seasons:
        for e in arr_get(base_url, api_key, "episode", seriesId=series["id"], seasonNumber=season):
            aired = parse_utc(e.get("airDateUtc"))
            if aired and aired < uploaded:
                expected.add((e["seasonNumber"], e["episodeNumber"]))

    found, sizes, unread = set(), {}, []
    for f in files:
        name = f.get("name") or ""
        # The first folder is the pack's own name, which may say "Extras" too.
        inner = name.split("/", 1)[-1]
        if not name.lower().endswith(VIDEO_EXTENSIONS) or EXTRAS_PATTERN.search(inner.rsplit("/", 1)[0] if "/" in inner else ""):
            continue
        episodes = episodes_in_file(base_url, api_key, series, inner.rsplit("/", 1)[-1])
        if episodes:
            found |= episodes
            if len(episodes) == 1:
                sizes[next(iter(episodes))] = max(sizes.get(next(iter(episodes)), 0), f.get("size") or 0)
        elif not EXTRAS_PATTERN.search(inner):
            unread.append(inner)
    if not expected or not (found or unread):
        return None

    # A missing episode next to a file about twice the normal size is
    # probably inside that file.
    missing = expected - found
    doubles: Dict[Tuple[int, int], Tuple[Tuple[int, int], float]] = {}
    if len(sizes) >= 3:
        typical = sorted(sizes.values())[len(sizes) // 2]
        for (season, number), size in sorted(sizes.items()):
            if typical and size >= DOUBLE_EPISODE_RATIO * typical:
                for neighbour in ((season, number + 1), (season, number - 1)):
                    if neighbour in missing and neighbour not in doubles:
                        doubles[neighbour] = ((season, number), size / typical)
                        break
    return {"expected": expected, "found": found & expected, "missing": missing, "doubles": doubles, "unread": unread}


def pack_message(info: Dict[str, Any]) -> List[str]:
    missing, doubles = info["missing"], info["doubles"]
    lines = [f"It has {len(info['found'])} of {len(info['expected'])} episodes."]
    for (_, number), ((season, big), ratio) in sorted(doubles.items()):
        lines.append(f"S{season:02d} episode {big} is {ratio:.1f}x the normal size and may also contain episode {number}.")
    absent = missing - set(doubles)
    if absent:
        lines.append(f"**Report for missing {describe_episodes(absent)}.**")
        last_found = max(info["found"], default=(0, 0))
        if len(absent) >= 5 and min(absent) > last_found:
            lines.append(f"Everything after S{last_found[0]:02d}E{last_found[1]:02d} is missing, so the streaming service may split this "
                         f"season differently than Sonarr does. Worth checking before you report it.")
    return lines


def release_key(title: Optional[str]) -> str:
    return re.sub(r"[\W_]+", ".", (title or "").lower()).strip(".")


def import_rank(record: Dict[str, Any], positions: Dict[int, int]) -> Tuple[int, int]:
    quality = ((record.get("quality") or {}).get("quality") or {}).get("id")
    return positions.get(quality, -1), record.get("customFormatScore") or 0


def find_loop(records: List[Dict[str, Any]], grab: Dict[str, Any], history: List[Dict[str, Any]], media_key: str,
              positions: Dict[int, int]) -> Optional[Dict[str, Any]]:
    """A release that was imported before, isn't better than the file that's
    there now, and got grabbed again anyway. That happens when the tracker's
    title scores higher than the file does. A release that really is better
    than the current file isn't a loop, even if it was here before: it's the
    way out of one. For a pack, it has to be true of every episode."""
    h = download_hash(records[0])
    # The movie inside a queue record has no hasFile, only the file's ID.
    has_file = {r.get(media_key): bool(r.get("episodeHasFile") if media_key == "episodeId" else (r.get("movie") or {}).get("movieFileId"))
                for r in records}
    earlier = [e for e in history if e.get("date", "") < grab["date"]]
    same_title = {(e.get("downloadId") or "").lower() for e in earlier
                  if e.get("eventType") == "grabbed" and release_key(e.get("sourceTitle")) == release_key(grab.get("sourceTitle"))}
    result = None
    for target, present in has_file.items():
        imports = sorted((e for e in earlier if e.get("eventType") == "downloadFolderImported" and e.get(media_key) == target),
                         key=lambda e: e["date"])
        before = [e for e in imports if same_download(e, h) or (e.get("downloadId") or "").lower() in same_title - {""}]
        if not present or not before:
            return None
        current = import_rank(imports[-1], positions)
        # If the title doesn't score higher either, Arr grabbed it for some
        # other reason, like the file having been deleted.
        if import_rank(before[-1], positions) > current or import_rank(grab, positions) <= current:
            return None
        result = result or {"file": before[-1], "current": imports[-1], "times": len(before)}
    return result


def formats_not_in_names(base_url: str, api_key: str) -> set:
    """Custom formats that only depend on things a file name can't show, like
    the tracker's internal flag or the release being a season pack. A file
    loses those once it's imported, which is nobody's mistake."""
    return {f["name"] for f in arr_get(base_url, api_key, "customformat") if f.get("specifications") and all(
        s.get("implementation") in ("IndexerFlagSpecification", "ReleaseTypeSpecification") for s in f["specifications"])}


def loop_message(grab: Dict[str, Any], loop: Dict[str, Any], nobodys_fault: set) -> List[str]:
    file, current = loop["file"], loop["current"]
    names = lambda r: {f["name"] for f in r.get("customFormats") or []}
    only_title, only_file = sorted(names(grab) - names(file)), sorted(names(file) - names(grab))
    title_score, file_score = grab.get("customFormatScore") or 0, file.get("customFormatScore") or 0
    times = "once" if loop["times"] == 1 else f"{loop['times']} times"
    lines = [f"This release was already imported {times} before."]
    if current is file or same_download(current, (file.get("downloadId") or "").lower()):
        lines.append("It's the file you have now.")
    else:
        lines.append(f"It was replaced by `{current.get('sourceTitle')}` (score {current.get('customFormatScore') or 0}).")
    title_quality, file_quality = (((r.get("quality") or {}).get("quality") or {}).get("name") for r in (grab, file))
    if title_quality != file_quality:
        lines.append(f"**Why it loops:** the tracker's title says {title_quality}, but the file is {file_quality}.")
    else:
        lines.append(f"**Why it loops:** the tracker's title scores {title_score}, but the file itself scores {file_score}.")
    if only_title:
        lines.append(f"Only the title matches: {', '.join(only_title)}")
    if only_file:
        lines.append(f"Only the file name matches: {', '.join(only_file)}")
    if title_quality == file_quality and set(only_title) | set(only_file) <= nobodys_fault | {"Season Pack"}:
        lines.append("**Nothing to report:** the difference comes from how scoring works, not from the tracker.")
    else:
        lines.append(f"**Probably report:** the title and the file name don't agree. The file is named `{file.get('sourceTitle')}`.")
    return lines


def plain_title(title: Optional[str]) -> str:
    text = unicodedata.normalize("NFKD", (title or "").lower().replace("&", " and "))
    text = "".join(c for c in text if not unicodedata.combining(c)).replace("'", "").replace("’", "")
    return " ".join(w for w in re.sub(r"[\W_]+", " ", text).split() if w not in ("the", "a", "an"))


def judge_id_match(media: Dict[str, Any], parsed: Dict[str, Any], lookup, id_key: str) -> Tuple[str, str]:
    """(likelihood, reason) that a release matched only by its ID really is
    this movie/series. lookup(title) returns search results for a title."""
    info = parsed.get("parsedMovieInfo") or parsed.get("parsedEpisodeInfo") or {}
    series_info = info.get("seriesTitleInfo") or {}
    title = info.get("primaryMovieTitle") or info.get("movieTitle") or series_info.get("titleWithoutYear") or info.get("seriesTitle")
    year = info.get("year") or series_info.get("year") or 0
    if not title:
        return "Can't tell", "the file name couldn't be read at all"

    named = f"'{title}'" + (f" ({year})" if year else "")
    own_year = media.get("year") or 0
    other = parsed.get("movie") or parsed.get("series")
    if other and other.get("id") != media.get("id"):
        return "Unlikely", f"the file is named {named}, which matches something else in your library: '{other.get('title')}' ({other.get('year')})"

    main = {plain_title(media.get("title")), plain_title(media.get("originalTitle"))} - {""}
    alternates = {plain_title(t.get("title")) for t in media.get("alternateTitles") or []} - {""}
    # "Burichi a.k.a. Bleach": either name will do.
    candidates = [plain_title(title)] + [plain_title(t) for t in re.split(r"\ba[\W_]*k[\W_]*a\b", title, flags=re.IGNORECASE)]
    ours = next((c for c in candidates if c in main | alternates), candidates[0])
    years = {y for y in (own_year, media.get("secondaryYear")) if y}
    gap = min((abs(year - y) for y in years), default=0) if year else 0
    if ours in main | alternates:
        kind = "the title" if ours in main else "an alternate title"
        if gap == 0:
            return "Very likely", f"the file name {named} matches {kind}" + ("" if year else ", but it has no year")
        if gap == 1:
            return "Very likely", f"the file name {named} matches {kind}, but the year is one off ({own_year}). That's common with festival releases"
        return "Unsure", f"the file name {named} matches {kind}, but the year is {gap} off ({own_year}). It could be a remake or another version"

    try:
        results = lookup(f"{title} {year}" if year else title)
    except Exception:
        results = []
    for r in results:
        if plain_title(r.get("title")) == ours and r.get(id_key) != media.get(id_key) and (not year or abs((r.get("year") or 0) - year) <= 1):
            return "Unlikely", f"the file is named {named}, and a different one with exactly that name exists: '{r.get('title')}' ({r.get('year')})"
    if gap > 1:
        return "Unlikely", f"the file is named {named}, so neither the title nor the year ({own_year}) matches"
    words = set(ours.split())
    if any(m and (ours.startswith(m + " ") or m.startswith(ours + " ")) for m in main | alternates):
        return "Likely", f"the file name {named} is a longer or shorter version of the title, for example with a subtitle"
    if results and results[0].get(id_key) == media.get(id_key):
        return "Likely", f"the file name {named} isn't a known title, but searching for it finds this one first"
    if any(len(words & set(m.split())) >= 0.6 * len(words | set(m.split())) for m in main):
        return "Likely", f"the file name {named} is close to the title"
    return "Unsure", f"the file name {named} doesn't match the title or any alternate title. It could be a translation, or the wrong ID on the tracker"


def fail_pack(app_label: str, base_url: str, api_key: str, proxy_client: "QBitProxyClient", records: List[Dict[str, Any]],
              finished: bool) -> Optional[str]:
    """Blocklists the pack and lets Sonarr look for another. The torrent is
    only deleted below the same threshold that applies to superseded
    downloads, so this can't cause a hit and run. Returns what happened to
    the torrent, or None to try again next run."""
    h, record = download_hash(records[0]), records[0]
    delete, amount = False, "finished"
    if not finished:
        paused = attempt_pause_and_read_progress(proxy_client, h)
        if paused is None:
            return None
        _, delete, amount = decide_purge(get_tracker_min_mb(record.get("indexer") or "", TRACKER_MB_THRESHOLDS), paused[2], paused[0])
    ok = delete_arr_queue_item(base_url, api_key, record.get("id"), remove_from_client=delete, blocklist=True,
                               change_category=not delete)
    resumed = finished or delete or proxy_client.resume(h) == "resumed"
    if not ok:
        return None
    if not resumed:
        return f"it's at {amount}, too far to delete, but **it couldn't be resumed: start it in qBittorrent** so it finishes and seeds"
    return f"torrent deleted at {amount}" if delete else "left seeding" if finished else f"left to finish and seed, it was already at {amount}"


def check_new_downloads(app_label: str, app_type: str, base_url: str, api_key: str, proxy_client: "QBitProxyClient",
                        queue: List[Dict[str, Any]], tracked_state: Dict[str, Any], checked: Dict[str, Any],
                        settings: Dict[str, Any], profile_rankings: Optional[Dict[int, Dict[int, int]]], now: float) -> Tuple[set, set]:
    """Returns (hashes failed, tracked_state keys added)."""
    sonarr = app_type == "Sonarr"
    media_key = "episodeId" if sonarr else "movieId"
    downloads: Dict[str, List[Dict[str, Any]]] = {}
    for item in queue:
        if download_hash(item) and item.get(media_key) and item.get("protocol", "torrent") == "torrent":
            downloads.setdefault(download_hash(item), []).append(item)

    failed, added = set(), set()
    for h, records in downloads.items():
        key = f"{app_label}:{h}"
        entry = checked.setdefault(key, {})
        entry["seen"] = now
        if entry.get("done") or key in tracked_state or now - entry.get("failed_at", 0) < FAILED_SETTLE_SECONDS:
            continue
        try:
            outcome = check_download(app_label, base_url, api_key, proxy_client, records, sonarr, entry, checked,
                                     tracked_state, settings, profile_rankings)
        except Exception as e:
            log(f"[{app_label}] Couldn't check '{records[0].get('title', h)}' yet, will retry: {type(e).__name__}")
            continue
        if outcome == "failed":
            # Not "done": the same torrent can be grabbed again once it's off
            # the blocklist, and has to be failed again then.
            failed.add(h)
            entry.update(failed_at=now, blocklisted=True)
            continue
        elif outcome == "tracked":
            added.add(key)
        entry["done"] = outcome != "retry"

    retry_days = int(settings["pack_retry_days"])
    due = [v for k, v in checked.items() if k.startswith(f"{app_label}:") and v.get("blocklisted")
           and retry_days > 0 and now - v["failed_at"] >= retry_days * 86400]
    if due:
        unblock_packs(app_label, base_url, api_key, due)

    for key in [k for k, v in checked.items() if now - v.get("seen", 0) > CHECKED_KEEP_SECONDS
                and not (retry_days > 0 and v.get("blocklisted"))]:
        del checked[key]
    return failed, added


def unblock_packs(app_label: str, base_url: str, api_key: str, entries: List[Dict[str, Any]]) -> None:
    """Takes failed packs off Sonarr's blocklist. Most trackers don't give a
    torrent's hash in search results, so Sonarr goes by its name and would
    also refuse a fixed upload with the same name."""
    try:
        blocklist = arr_get(base_url, api_key, "blocklist", page=1, pageSize=1000, sortKey="date", sortDirection="descending").get("records", [])
        for entry in entries:
            for item in blocklist:
                added = parse_utc(item.get("date"))
                if item.get("seriesId") == entry["series_id"] and item.get("sourceTitle") == entry["release"] and added \
                        and added.replace(tzinfo=datetime.timezone.utc).timestamp() >= entry["failed_at"] - 300:
                    requests.delete(f"{base_url.rstrip('/')}/api/v3/blocklist/{item['id']}", headers={"X-Api-Key": api_key}, timeout=10).raise_for_status()
            entry["blocklisted"] = False
            log(f"[{app_label}] '{entry['release']}' is off the blocklist again, in case it's been fixed.")
    except Exception as e:
        log(f"[{app_label}] Couldn't take failed packs off the blocklist yet, will retry: {type(e).__name__}")


def check_download(app_label: str, base_url: str, api_key: str, proxy_client: "QBitProxyClient", records: List[Dict[str, Any]],
                   sonarr: bool, entry: Dict[str, Any], checked: Dict[str, Any], tracked_state: Dict[str, Any], settings: Dict[str, Any],
                   profile_rankings: Optional[Dict[int, Dict[int, int]]]) -> str:
    """Returns 'ok', 'retry', 'failed' or 'tracked'."""
    first = records[0]
    h, name = download_hash(first), first.get("title") or download_hash(first)
    media_key, media = ("episodeId", first.get("series") or {}) if sonarr else ("movieId", first.get("movie") or {})
    raw_indexer = first.get("indexer") or ""
    indexer = clean_indexer_label(raw_indexer)

    live = proxy_client.get_live_torrent(h)
    if not live or "progress" not in live:
        return "retry"
    finished = normalize_progress(live["progress"]) >= FINISHED_PROGRESS

    if sonarr:
        seasons = {r.get("seasonNumber") for r in records}
        history = [e for s in seasons for e in arr_get(base_url, api_key, "history/series", seriesId=first["seriesId"], seasonNumber=s)]
    else:
        history = arr_get(base_url, api_key, "history/movie", movieId=first["movieId"])
    grab = max((e for e in history if e.get("eventType") == "grabbed" and same_download(e, h)), key=lambda e: e.get("date", ""), default=None)
    if grab is None:
        entry["waited"] = entry.get("waited", 0) + 1
        if entry["waited"] < HISTORY_WAIT_RUNS:
            return "retry"
    data = (grab or {}).get("data") or {}
    link = tracker_link(grab)
    picked_by_hand = data.get("releaseSource") == "InteractiveSearch"

    if settings["id_match_check"] and not entry.get("id_checked") and not picked_by_hand \
            and data.get("seriesMatchType" if sonarr else "movieMatchType") == "Id":
        parsed = arr_get(base_url, api_key, "parse", title=name)
        if ((parsed.get("series") if sonarr else parsed.get("movie")) or {}).get("id") != media.get("id"):
            # The queue's copy leaves out details like alternate titles.
            media = arr_get(base_url, api_key, f"{'series' if sonarr else 'movie'}/{media['id']}")
            chance, reason = judge_id_match(media, parsed, lambda t: arr_get(base_url, api_key, f"{'series' if sonarr else 'movie'}/lookup", term=t),
                                            "tvdbId" if sonarr else "tmdbId")
            app = "Sonarr" if sonarr else "Radarr"
            # Every episode of a show tends to have the same problem.
            told = checked.setdefault(f"{app_label}:id:{media.get('id')}:{reason}", {})
            told["seen"] = time.time()
            log(f"[{app_label}] '{name}' is only matched to '{media.get('title')}' by ID. Right one: {chance.lower()} - {reason}.")
            lines = [f"The tracker's ID says it's **{media.get('title')} ({media.get('year')})**, but {app} can't match the file name.",
                     f"**The right one? {chance}:** {reason}.", f"It keeps downloading, but you'll have to import it by hand in {app}."]
            if chance == "Unlikely":
                lines.append("**Probably report:** wrong ID on the torrent.")
            if not told.get("done"):
                if sonarr:
                    lines.append("You won't be told again for other episodes with the same problem.")
                notice(app_label, "🔎 Only matched by ID", name, indexer, link, lines, COLOR_ERROR if chance == "Unlikely" else COLOR_PAUSE)
            told["done"] = True
        entry["id_checked"] = True

    if any(tracker_matches(t, raw_indexer) for t in EXCLUDED_TRACKERS):
        return "ok"

    # Loops before packs: a looping pack was complete enough to import before.
    if settings["loop_check"] and grab is not None and not picked_by_hand:
        positions = (profile_rankings or {}).get(queue_item_profile_id(first), {})
        loop = find_loop(records, grab, history, media_key, positions)
        if loop:
            if not finished and attempt_pause_and_read_progress(proxy_client, h) is None:
                return "retry"
            if not finished:
                proxy_client.tag_and_deprioritize(h)
            state = make_tracked_entry(h, name, first.get(media_key), app_label, "paused", loop["current"].get("sourceTitle"),
                                       loop["current"].get("customFormatScore"), first.get("customFormatScore"), "", indexer,
                                       get_tracker_min_mb(raw_indexer, TRACKER_MB_THRESHOLDS), None, first.get("downloadClient"))
            state["loop"] = True
            state["never_paused"] = finished
            tracked_state[f"{app_label}:{h}"] = state
            lines = loop_message(grab, loop, formats_not_in_names(base_url, api_key))
            lines.append("It already finished, so it keeps seeding and is cleared from the queue." if finished else
                         "Paused for now. It finishes once nothing else is downloading, without being imported.")
            log(f"[{app_label}] Loop: '{name}' " + " ".join(lines).replace("**", "").replace("`", "'"))
            notice(app_label, "🔁 Stuck in a loop", name, indexer, link, lines, COLOR_PAUSE)
            return "tracked"

    if not (sonarr and settings["pack_check"]):
        return "ok"
    release_type = str(data.get("releaseType") or "").lower()
    if release_type and release_type != "seasonpack":
        return "ok"
    if not release_type and not (arr_get(base_url, api_key, "parse", title=name).get("parsedEpisodeInfo") or {}).get("fullSeason"):
        return "ok"
    files = proxy_client.get_files(h)
    if not files:
        return "retry"  # a magnet link that hasn't fetched its metadata yet
    info = inspect_pack(base_url, api_key, records, grab, files)
    if info is None or not info["missing"]:
        log(f"[{app_label}] Pack check: '{name}' " + ("couldn't be compared." if info is None else f"has all {len(info['expected'])} episodes."))
        return "ok"

    missing, absent = info["missing"], info["missing"] - set(info["doubles"])
    lines = pack_message(info)
    summary = f"[{app_label}] Pack check: '{name}' has {len(info['found'])} of {len(info['expected'])} episodes, missing {describe_episodes(missing)}."
    if info["unread"]:
        log(f"{summary} {len(info['unread'])} file name(s) couldn't be read, so it's left alone.")
        notice(app_label, "❔ Pack may be missing episodes", name, indexer, link,
               [lines[0], f"I couldn't read {len(info['unread'])} file name(s), like `{info['unread'][0]}`, so I left it alone. "
                          f"Not found: {describe_episodes(missing)}."], COLOR_PAUSE)
        return "ok"

    if len(absent) > int(settings["pack_fail_over"]):
        # Finished before it could be checked: let Sonarr import what's there
        # first, and fail it once Sonarr has given up on the rest.
        if finished and first.get("trackedDownloadState") not in ("importBlocked", "importFailed"):
            return "retry"
        result = fail_pack(app_label, base_url, api_key, proxy_client, records, finished)
        if result is None:
            log(f"{summary} Failing it didn't work yet, will retry.")
            return "retry"
        log(f"{summary} Failed and blocklisted; {result}.")
        entry.update(series_id=first["seriesId"], release=(grab or {}).get("sourceTitle") or name)
        days = int(settings["pack_retry_days"])
        if not entry.get("told"):
            notice(app_label, "❌ Incomplete season pack failed", name, indexer, link,
                   [*lines, f"Blocklisted{f' for {days} days' if days else ''}, so Sonarr looks for another one. {result[0].upper()}{result[1:]}."], COLOR_PURGE)
        entry["told"] = True
        return "failed"

    if len(missing) >= int(settings["pack_pause_from"]) > 0:
        if finished:
            log(f"{summary} It already finished, so it's left alone.")
            lines.append("It finished before I could pause it, so I left it alone.")
        else:
            if not proxy_client.pause_only(h):
                return "retry"
            log(f"{summary} Paused.")
            lines.append("Paused. Resume it in qBittorrent if you want it anyway, or remove it in Sonarr.")
        notice(app_label, "⏸️ Incomplete season pack" + ("" if finished else " paused"), name, indexer, link, lines, COLOR_PAUSE)
    else:
        log(f"{summary} Below the pause threshold, left alone.")
    return "ok"


def load_checked_state() -> Dict[str, Any]:
    try:
        return json.loads(CHECKED_STATE_FILE.read_text())
    except FileNotFoundError:
        return {}
    except Exception as e:
        log(f"Couldn't read {CHECKED_STATE_FILE.name}, starting it over: {e}")
        return {}


def save_checked_state(checked: Dict[str, Any]) -> None:
    tmp = CHECKED_STATE_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(checked, indent=2))
    tmp.replace(CHECKED_STATE_FILE)


# ─────────────────────────────────────────────────────────────────────────────
# Stuck imports (log only)
# ─────────────────────────────────────────────────────────────────────────────

STUCK_STATES = {"importPending", "importBlocked", "importing", "importFailed"}
# How long an item must be gone before it counts as resolved. Arr's queue is
# briefly empty after a restart, which would otherwise look like a resolution.
STUCK_GONE_SECONDS = 600
STUCK_MAX_REASONS = 5


def log_stuck(msg: str) -> None:
    """To the main log and to a small one of its own, which isn't rotated
    away by the main log's per-run lines."""
    log(msg)
    with open(STUCK_LOG_FILE, "a") as f:
        f.write(f"[{datetime.datetime.now():%Y-%m-%d %H:%M:%S}] {msg}\n")


def stuck_reason(records: List[Dict[str, Any]]) -> str:
    """Arr's own explanation. A pack repeats the same message for every file,
    so each distinct message is given once."""
    messages = set()
    for record in records:
        if record.get("errorMessage"):
            messages.add(record["errorMessage"].strip())
        for status in record.get("statusMessages") or []:
            # Without messages, the title itself is the explanation.
            messages.update(m.strip() for m in status.get("messages") or [status.get("title") or ""])
    messages.discard("")
    return "; ".join(sorted(messages)) or "no reason given"


def format_age(seconds: float) -> str:
    minutes = int(seconds // 60)
    if minutes < 60:
        return f"{minutes}m"
    hours, minutes = divmod(minutes, 60)
    return f"{hours}h {minutes}m" if hours < 48 else f"{hours // 24}d {hours % 24}h"


def stuck_outcome(base_url: str, api_key: str, download_id: str, since: float) -> str:
    """What Arr's history says happened to a download after it got stuck."""
    try:
        res = requests.get(f"{base_url.rstrip('/')}/api/v3/history", headers={"X-Api-Key": api_key},
                           params={"downloadId": download_id, "page": 1, "pageSize": 250,
                                   "sortKey": "date", "sortDirection": "descending"}, timeout=15)
        res.raise_for_status()
        events = {
            r.get("eventType") for r in res.json().get("records", [])
            if r.get("downloadId", "").lower() == download_id.lower()
            and datetime.datetime.strptime(r["date"][:19], "%Y-%m-%dT%H:%M:%S")
                .replace(tzinfo=datetime.timezone.utc).timestamp() >= since
        }
    except Exception as e:
        return f"left the queue, outcome unknown ({type(e).__name__})"
    if "downloadFolderImported" in events:
        return "imported"
    if "downloadFailed" in events:
        return "marked as failed"
    if "downloadIgnored" in events:
        return "ignored"
    return "removed from the queue without importing"


def watch_stuck_imports(app_label: str, base_url: str, api_key: str, queue: List[Dict[str, Any]],
                        managed_hashes: set, stuck: Dict[str, Any], threshold_seconds: float, now: float) -> None:
    """Logs finished downloads that Arr hasn't imported, why, and what became
    of them. Never changes anything in Arr or qBittorrent. Only call this with
    a complete queue: a missing item is taken to have been dealt with."""
    waiting: Dict[str, List[Dict[str, Any]]] = {}
    for item in queue:
        if download_hash(item) and item.get("trackedDownloadState") in STUCK_STATES:
            waiting.setdefault(download_hash(item), []).append(item)

    for h, records in waiting.items():
        if h in managed_hashes:
            continue
        entry = stuck.setdefault(f"{app_label}:{h}", {
            "service": app_label, "download_id": records[0]["downloadId"],
            "title": records[0].get("title") or h, "first_seen": now, "reasons": [],
        })
        entry.pop("gone_since", None)
        if now - entry["first_seen"] < threshold_seconds:
            continue
        reason = stuck_reason(records)
        if reason not in entry["reasons"] and len(entry["reasons"]) < STUCK_MAX_REASONS:
            verb = "Still stuck, new reason" if entry["reasons"] else "Stuck import"
            entry["reasons"].append(reason)
            log_stuck(f"[{app_label}] {verb}: '{entry['title']}' finished but not imported after "
                      f"{format_age(now - entry['first_seen'])} ({records[0]['trackedDownloadState']}): {reason}")

    for key, entry in list(stuck.items()):
        h = entry["download_id"].lower()
        if entry["service"] != app_label or (h in waiting and h not in managed_hashes):
            continue
        if h in managed_hashes:
            outcome = "now handled as superseded"
        elif now - entry.setdefault("gone_since", now) < STUCK_GONE_SECONDS:
            continue
        else:
            outcome = stuck_outcome(base_url, api_key, entry["download_id"], entry["first_seen"]) if entry["reasons"] else ""
        if entry["reasons"]:
            log_stuck(f"[{app_label}] No longer stuck: '{entry['title']}' after "
                      f"{format_age(entry.get('gone_since', now) - entry['first_seen'])}: {outcome}")
        del stuck[key]


def load_stuck_state() -> Dict[str, Any]:
    try:
        return json.loads(STUCK_STATE_FILE.read_text())
    except FileNotFoundError:
        return {}
    except Exception as e:
        log(f"Couldn't read {STUCK_STATE_FILE.name}, starting it over: {e}")
        return {}


def save_stuck_state(stuck: Dict[str, Any]) -> None:
    tmp = STUCK_STATE_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(stuck, indent=2))
    tmp.replace(STUCK_STATE_FILE)


# ─────────────────────────────────────────────────────────────────────────────
# Update check (notify-only)
#
# Checked once at the start of every run (when settings.update.check_for_
# updates is true). Compares this script's VERSION against the VERSION in
# queue_manager.py on the configured GitHub branch, and if newer, sends a
# Discord notification with the changelog since the current version and
# instructions to delete queue_manager.py yourself to update - same
# posture as TRaSH-Guides' own mover-tuning script ("Delete mover.py and
# re-run script to update"). queue_manager.sh already re-fetches
# queue_manager.py from GitHub whenever it's missing, so deleting it by
# hand is all updating ever takes - nothing here deletes it for you.
# Needs only requests + pyyaml, no extra dependency.
# ─────────────────────────────────────────────────────────────────────────────

def parse_version(v: str) -> Tuple[int, int, int]:
    m = re.match(r'^\s*(\d+)\.(\d+)\.(\d+)', v or "")
    if not m:
        raise ValueError(f"Unparseable version string: {v!r}")
    return (int(m.group(1)), int(m.group(2)), int(m.group(3)))


def fetch_raw(repo: str, branch: str, path_prefix: str, filename: str) -> Optional[str]:
    url = f"https://raw.githubusercontent.com/{repo}/{branch}/{path_prefix}/{filename}"
    try:
        res = requests.get(url, timeout=15)
        if res.status_code != 200:
            log(f"[Update] Fetching {filename} returned status {res.status_code}.")
            return None
        return res.text
    except Exception as e:
        log(f"[Update] Failed to fetch {filename}: {e}")
        return None


def extract_version(py_text: str) -> Optional[str]:
    m = re.search(r'^VERSION\s*=\s*["\']([\d.]+)["\']', py_text, re.MULTILINE)
    return m.group(1) if m else None


def extract_changelog_since(changelog_text: str, since_version: str) -> str:
    """Every '## [X.Y.Z] ...' section strictly newer than since_version,
    newest first - so a run that skipped several versions still reports the
    full cumulative changelog, not just the latest entry."""
    try:
        since = parse_version(since_version)
    except ValueError:
        since = (0, 0, 0)

    sections = re.split(r'(?m)^##\s*\[(\d+\.\d+\.\d+)\][^\n]*\n', changelog_text)
    parts = []
    for i in range(1, len(sections), 2):
        ver, body = sections[i], sections[i + 1]
        try:
            if parse_version(ver) > since:
                parts.append(f"**[{ver}]**\n{body.strip()}")
        except ValueError:
            continue
    return "\n\n".join(parts).strip()


def send_update_available_notification(current_version: str, new_version: str, changelog: str) -> None:
    if not DISCORD_WEBHOOK_URL:
        return

    description = changelog if changelog else "No changelog available."
    if len(description) > 3900:
        description = description[:3890] + "\n… (truncated)"

    action_note = (
        "\n\n🗑️ To update: delete `queue_manager.py`. `queue_manager.sh` re-fetches it "
        "fresh from GitHub automatically on the next run - `queue_manager.yml` is untouched."
    )

    embed = {
        "title": f"🔔 queue_manager update available: {current_version} → {new_version}",
        "description": f"{description}{action_note}",
        "color": 0x3498DB,  # blue
        "timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat(),
    }
    try:
        res = requests.post(DISCORD_WEBHOOK_URL, json={"embeds": [embed]}, timeout=10)
        if res.status_code >= 300:
            log(f"[Discord] Update notification webhook returned status {res.status_code}: {res.text[:200]}")
    except Exception as e:
        log(f"[Discord] Failed to send update notification: {e}")


def check_for_updates(update_cfg: Dict[str, Any], notify_state_path: Path) -> None:
    """Notify-only: never downloads or writes anything except the tiny
    marker file at notify_state_path, which just remembers the last version
    we already sent a Discord notification for - without it, a script that
    runs every few minutes would re-notify on every single run for however
    long you take to update. The notification tells you to delete
    queue_manager.py yourself; queue_manager.sh re-fetches it automatically
    once it's gone - same pattern TRaSH-Guides' own mover-tuning script
    uses for mover.py, just done by hand instead of by this script."""
    if not update_cfg.get("check_for_updates", True):
        return

    repo = (update_cfg.get("repo") or "").strip()
    branch = (update_cfg.get("branch") or "main").strip()
    path_prefix = (update_cfg.get("path_prefix") or "queue_manager").strip()
    if not repo:
        log("[Update] No update.repo configured; skipping update check.")
        return

    remote_py = fetch_raw(repo, branch, path_prefix, "queue_manager.py")
    if remote_py is None:
        return

    remote_version = extract_version(remote_py)
    if not remote_version:
        log("[Update] Could not find a VERSION string in the remote queue_manager.py; skipping.")
        return

    try:
        if parse_version(remote_version) <= parse_version(VERSION):
            return
    except ValueError as e:
        log(f"[Update] {e}; skipping.")
        return

    last_notified = ""
    try:
        if notify_state_path.exists():
            last_notified = notify_state_path.read_text().strip()
    except Exception:
        pass

    if last_notified == remote_version:
        log(f"[Update] Version {remote_version} is available (current: {VERSION}) - already notified, not repeating.")
        return

    log(f"[Update] New version available: {VERSION} -> {remote_version}.")
    remote_changelog = fetch_raw(repo, branch, path_prefix, "CHANGELOG.md") or ""
    changelog_excerpt = extract_changelog_since(remote_changelog, VERSION) if remote_changelog else ""
    send_update_available_notification(VERSION, remote_version, changelog_excerpt)

    try:
        notify_state_path.write_text(remote_version)
    except Exception as e:
        log(f"[Update] Could not persist notified-version marker: {e}")


# ─────────────────────────────────────────────────────────────────────────────
# Entry point
# ─────────────────────────────────────────────────────────────────────────────

def main() -> None:
    global SCRIPT_DIR, LOG_FILE, STATE_FILE, LOCK_FILE, STUCK_STATE_FILE, STUCK_LOG_FILE, CHECKED_STATE_FILE
    global PAUSE_TAG, PURGE_PROGRESS_THRESHOLD, ENABLE_PURGE
    global EXCLUDED_TRACKERS, TRACKER_MB_THRESHOLDS, DISCORD_WEBHOOK_URL, RESUME_MAX_ATTEMPTS_BEFORE_ALERT, LOOP_BLOCKLIST

    parser = argparse.ArgumentParser(description="Arr + qui queue watcher")
    parser.add_argument(
        "--config",
        type=Path,
        default=Path(__file__).with_suffix(".yml"),
        help="Path to YAML config file (default: same name as this script, .yml extension, in the same directory)",
    )
    args = parser.parse_args()

    config = load_config(args.config)

    state_dir_cfg = config.get("state_dir")
    SCRIPT_DIR = Path(state_dir_cfg) if state_dir_cfg else Path(__file__).parent
    SCRIPT_DIR.mkdir(parents=True, exist_ok=True)
    LOG_FILE = SCRIPT_DIR / "arr_qui_watcher.log"
    STATE_FILE = SCRIPT_DIR / "paused_superseded.json"
    LOCK_FILE = SCRIPT_DIR / "watcher.lock"
    STUCK_STATE_FILE = SCRIPT_DIR / "stuck_imports.json"
    STUCK_LOG_FILE = SCRIPT_DIR / "stuck_imports.log"
    CHECKED_STATE_FILE = SCRIPT_DIR / "checked_downloads.json"

    # DISCORD_WEBHOOK_URL is needed by check_for_updates() (for the update
    # notification), so it's pulled out ahead of the rest of the settings.
    DISCORD_WEBHOOK_URL = (config.get("discord") or {}).get("webhook_url", "").strip()

    setup_logging(LOG_FILE, int(config["logging"].get("max_bytes", 10 * 1024 * 1024)),
                  int(config["logging"].get("backup_count", 5)))

    # Single-instance lock: prevents two overlapping cron/user-script runs
    # from touching paused_superseded.json at the same time.
    lock_fp = open(LOCK_FILE, "a+")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        log("Another instance of the watcher is already running - skipping this run.")
        sys.exit(0)

    DISCORD_EVENTS.clear()
    log(f"=== Running Arr Queue Watcher (v{VERSION}) ===")

    # Notify-only: never blocks or modifies anything, so this just runs and
    # falls through into the normal watch below regardless of outcome.
    check_for_updates(config.get("update") or {}, SCRIPT_DIR / "last_update_notified.txt")

    # load_config() already merged DEFAULT_CONFIG into these dicts, so every
    # key below is guaranteed present - no fallback defaults needed here.
    settings = config["settings"]
    PAUSE_TAG = settings["pause_tag"]
    PURGE_PROGRESS_THRESHOLD = float(settings["purge_progress_threshold"])
    ENABLE_PURGE = bool(settings["enable_purge"])
    EXCLUDED_TRACKERS = [t.strip() for t in settings["excluded_trackers"] if str(t).strip()]
    TRACKER_MB_THRESHOLDS = [
        (t.get("name", "").strip(), float(t.get("min_mb", 0)))
        for t in settings["tracker_overrides"]
        if t.get("name", "").strip()
    ]
    RESUME_MAX_ATTEMPTS_BEFORE_ALERT = int(settings["resume_max_attempts_before_alert"])
    LOOP_BLOCKLIST = bool(settings["loop_blocklist"])

    qui_url = (config.get("qui") or {}).get("url", "").strip()
    if not qui_url:
        log("[Error] No qui url configured.")
        record_event("error", text="No qui url configured - the watcher did not run")
        send_discord_batch(DISCORD_EVENTS)
        sys.exit(1)

    instances_cfg = config.get("instances", [])
    if not instances_cfg:
        log("[Error] No *arr instances configured.")
        record_event("error", text="No *arr instances configured - the watcher did not run")
        send_discord_batch(DISCORD_EVENTS)
        sys.exit(1)

    tracked_state = load_tracked_state()

    valid_instances = []
    for inst in instances_cfg:
        label = inst.get("name", "Unknown")
        inst_type = {"radarr": "Radarr", "sonarr": "Sonarr"}.get((inst.get("type") or "").strip().lower())
        url = (inst.get("url") or "").strip()
        api_key = (inst.get("api_key") or "").strip()
        qui_proxy = (inst.get("qui_proxy") or "").strip()

        if inst_type not in ("Radarr", "Sonarr"):
            log(f"[{label}] Invalid or missing 'type' (must be 'radarr' or 'sonarr'); skipping this run.")
            record_event("error", text=f"**{label}**: invalid or missing type - skipped this run")
            continue

        if not url:
            log(f"[{label}] No url configured; skipping this run.")
            record_event("error", text=f"**{label}**: no url configured - skipped this run")
            continue

        if not qui_proxy:
            log(f"[{label}] No qui_proxy configured; skipping this run.")
            record_event("error", text=f"**{label}**: no qui_proxy configured - skipped this run")
            continue

        valid_instances.append({
            "label": label,
            "type": inst_type,
            "base_url": url.rstrip("/"),
            "api_key": api_key,
            "qui_proxy": qui_proxy,
        })

    if not valid_instances:
        save_tracked_state(tracked_state)
        send_discord_batch(DISCORD_EVENTS)
        log("=== Run Completed (no valid instances) ===")
        sys.exit(1)

    # Pre-fetch each instance's current queue once, build one proxy client
    # per instance (reused below so this doesn't open a second session per
    # instance), and use those to compute the one global resume gate: is
    # anything actually downloading right now, on any configured qBit
    # backend. See any_active_download's docstring for why this is based
    # on live qBit state (dlspeed) rather than Arr's queue listing.
    fetched = {inst["label"]: get_arr_queue(inst["base_url"], inst["api_key"], inst["type"]) for inst in valid_instances}
    instance_queues = {label: records for label, (records, _) in fetched.items()}
    proxy_clients = {inst["label"]: QBitProxyClient(inst["qui_proxy"], qui_url) for inst in valid_instances}
    managed_hashes = {meta.get("hash") for meta in tracked_state.values() if meta.get("hash")}
    safe_to_resume = not any_active_download(list(proxy_clients.values()), managed_hashes)

    checked = load_checked_state()
    for inst in valid_instances:
        label = inst["label"]
        media_key = "episodeId" if inst["type"] == "Sonarr" else "movieId"
        post_import_categories = get_post_import_categories(inst["base_url"], inst["api_key"], inst["type"])
        # Fetched once per instance per run; every queue item reuses it.
        profile_rankings = get_quality_profile_rankings(inst["base_url"], inst["api_key"])
        if profile_rankings is None:
            log(f"[{label}] Quality profiles unavailable this run - quality will count as equal and CF score will decide.")
        # Before ranking, so a pack that gets failed can't win against anything.
        just_tracked: set = set()
        if settings["pack_check"] or settings["loop_check"] or settings["id_match_check"]:
            try:
                failed, just_tracked = check_new_downloads(label, inst["type"], inst["base_url"], inst["api_key"], proxy_clients[label],
                                                           instance_queues[label], tracked_state, checked, settings, profile_rankings, time.time())
                instance_queues[label] = [i for i in instance_queues[label] if download_hash(i) not in failed]
                save_checked_state(checked)
            except Exception as e:
                log(f"[{label}] Checking new downloads failed: {type(e).__name__}: {e}")
        process_service(label, inst["base_url"], inst["api_key"], proxy_clients[label], media_key, inst["type"],
                         tracked_state, instance_queues[label], safe_to_resume, post_import_categories,
                         profile_rankings, just_tracked)

    save_tracked_state(tracked_state)

    # After the real work and its state are done, and unable to interrupt it.
    try:
        stuck_minutes = float(settings["stuck_import_minutes"])
        if stuck_minutes > 0:
            stuck = load_stuck_state()
            for inst in valid_instances:
                records, complete = fetched[inst["label"]]
                if complete:
                    managed = {m.get("hash") for m in tracked_state.values() if m.get("service") == inst["label"]}
                    watch_stuck_imports(inst["label"], inst["base_url"], inst["api_key"], records, managed,
                                        stuck, stuck_minutes * 60, time.time())
            save_stuck_state(stuck)
    except Exception as e:
        log(f"Stuck import check failed: {type(e).__name__}: {e}")

    send_discord_batch(DISCORD_EVENTS)
    log("=== Run Completed ===")


if __name__ == "__main__":
    main()
