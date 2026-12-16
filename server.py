#!/usr/bin/env python3
"""
DGX Spark Monitor - Lightweight NAS/Linux-hosted monitor, experiment history, and schedule server.
Zero external dependencies (Python 3.8+ standard library + SQLite3).
Polls NVIDIA DGX Spark nodes over multiplexed SSH (LAN with automatic Tailscale failover).
"""

import base64
import collections
import datetime
import gzip
import hashlib
import json
import os
import re
import signal
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Deque, Dict, List, Optional, Tuple

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
STATIC_DIR = os.path.join(BASE_DIR, "static")
DATA_DIR = os.path.join(BASE_DIR, "data")
DB_PATH = os.path.join(DATA_DIR, "monitor.db")
CONFIG_PATH = os.environ.get("SPARK_MON_CONFIG", os.path.join(BASE_DIR, "config.json"))
SSH_MUX_DIR = os.environ.get("SPARK_MON_SSH_MUX_DIR", tempfile.gettempdir())


def load_config() -> Dict[str, Any]:
    path = CONFIG_PATH
    if not os.path.isfile(path):
        example_path = os.path.join(BASE_DIR, "config.example.json")
        if os.path.isfile(example_path):
            sys.stderr.write(f"[config] {path} not found, falling back to {example_path}\n")
            sys.stderr.flush()
            path = example_path
        else:
            return {}
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception as exc:
        sys.stderr.write(f"[config] failed to load {path}: {exc}\n")
        sys.stderr.flush()
        return {}


CFG = load_config()

HOST = os.environ.get("SPARK_MON_HOST", str(CFG.get("host", "0.0.0.0")))
PORT = int(os.environ.get("SPARK_MON_PORT", str(CFG.get("port", 8765))))
POLL_INTERVAL = int(os.environ.get("SPARK_MON_INTERVAL", str(CFG.get("poll_interval", 15))))
SSH_KEY = os.path.expanduser(
    os.environ.get("SPARK_MON_SSH_KEY", str(CFG.get("ssh_key", "~/.ssh/id_ed25519")))
)
RETENTION_DAYS = int(os.environ.get("SPARK_MON_RETENTION_DAYS", str(CFG.get("retention_days", 7))))
BRAND_SUBTITLE = str(CFG.get("brand_subtitle", "NVIDIA DGX Spark Cluster Monitor"))
NODES: List[Dict[str, Any]] = CFG.get("nodes") or [
    {
        "id": "sp1",
        "name": "Spark Node 1",
        "hostname": "spark-01",
        "ip": "192.168.1.101",
        "ts_ip": "",
        "user": "ubuntu",
        "role": "Standalone GB10",
    },
    {
        "id": "sp2",
        "name": "Spark Node 2",
        "hostname": "spark-02",
        "ip": "192.168.1.102",
        "ts_ip": "",
        "user": "ubuntu",
        "role": "Standalone GB10",
    },
]

VLLM_METRIC_REGEX = (
    "^vllm:("
    "num_requests_running|"
    "num_requests_waiting|"
    "kv_cache_usage_perc|"
    "prefix_cache_queries_total|"
    "prefix_cache_hits_total|"
    "prompt_tokens_total|"
    "generation_tokens_total|"
    "spec_decode_num_drafts_total|"
    "spec_decode_num_draft_tokens_total|"
    "spec_decode_num_accepted_tokens_total|"
    "time_to_first_token_seconds_sum|"
    "time_to_first_token_seconds_count|"
    "inter_token_latency_seconds_sum|"
    "inter_token_latency_seconds_count|"
    "request_prefill_kv_computed_tokens_sum|"
    "request_prefill_kv_computed_tokens_count|"
    "e2e_request_latency_seconds_count"
    ")\\{"
)

COMFY_PROBE_PY = r'''
import json, os, re, subprocess, urllib.request

ANSI_RE = re.compile(r"\x1b\[[0-9;]*[a-zA-Z]")

def fetch_json(url, timeout=1.5):
    try:
        with urllib.request.urlopen(url, timeout=timeout) as r:
            return json.loads(r.read().decode("utf-8", "replace"))
    except Exception:
        return None

def discover_comfy_procs():
    port_info = {}
    try:
        out = subprocess.check_output(["ps", "-eo", "pid,args"], text=True, timeout=2)
    except Exception:
        return port_info
    for line in out.splitlines()[1:]:
        parts = line.strip().split(None, 1)
        if len(parts) < 2:
            continue
        pid_s, args = parts
        low = args.lower()
        if "main.py" not in low and "comfyui" not in low:
            continue
        if not ("comfyui" in low or "--port" in low or "--listen" in low or "--use-ck-attention" in low):
            continue
        if "spark-monitor" in low or "memory_guard" in low:
            continue
        m = re.search(r"--port(?:=|\s+)(\d+)", args)
        port = int(m.group(1)) if m else 8188
        cwd = ""
        try:
            cwd = os.readlink(f"/proc/{pid_s}/cwd")
        except Exception:
            pass
        port_info[port] = {"pid": int(pid_s), "cwd": cwd, "args": args}
    return port_info

def summarize_graph(graph):
    if not isinstance(graph, dict):
        return {"models": [], "node_count": 0, "node_types": [], "res_desc": "", "prompt_preview": "", "workflow_name": "", "output_prefix": ""}
    models, seen_m, node_types, seen_t, prompt_texts = [], set(), [], set(), []
    w = h = frames = steps = fps = None
    output_prefix = ""
    def add_model(val):
        if not isinstance(val, str):
            return
        s = val.strip()
        if not s or len(s) > 180:
            return
        low = s.lower()
        if any(low.endswith(ext) for ext in (".safetensors", ".ckpt", ".pt", ".pth", ".gguf", ".bin", ".onnx", ".sft")):
            base = os.path.basename(s)
            if base not in seen_m:
                seen_m.add(base)
                models.append(base)
    for _nid, node in graph.items():
        if not isinstance(node, dict):
            continue
        ct = str(node.get("class_type") or "")
        if ct and ct not in seen_t:
            seen_t.add(ct)
            node_types.append(ct)
        inp = node.get("inputs") or {}
        if not isinstance(inp, dict):
            continue
        for k, v in inp.items():
            kl = k.lower()
            if isinstance(v, str):
                add_model(v)
                if kl in ("prompt", "text", "positive") and len(v.strip()) > 12 and not v.strip().startswith("Replace this"):
                    prompt_texts.append(v.strip())
                if kl == "filename_prefix" and v.strip():
                    output_prefix = v.strip()
            elif isinstance(v, (int, float)) and not isinstance(v, bool):
                if kl in ("width", "target_width") and 128 <= v <= 8192 and w is None:
                    w = int(v)
                elif kl in ("height", "target_height") and 128 <= v <= 8192 and h is None:
                    h = int(v)
                elif kl in ("frames", "num_frames", "frame_count", "length") and 4 <= v <= 2000 and frames is None:
                    frames = int(v)
                elif kl in ("steps", "num_steps") and 1 <= v <= 200 and steps is None:
                    steps = int(v)
                elif kl in ("fps", "frame_rate") and 1 <= v <= 120 and fps is None:
                    fps = round(float(v), 1)
    joined = (" ".join(models) + " " + " ".join(node_types)).lower()
    if "ltx-2.5" in joined or "ltx_2_5" in joined or "ltx25" in joined or "ltxidentityrefiner" in joined:
        wf_name = "LTX-2.5 + MiniMax H3 Refiner" if ("minimax" in joined or "h3" in joined) else "LTX-2.5 Video"
    elif "ltx" in joined:
        wf_name = "LTX Video"
    elif "fasth3" in joined or "minimaxh3" in joined or "minimax_h3" in joined:
        wf_name = "MiniMax H3 Video"
    elif "wan2" in joined or "wan_" in joined or "wanvideo" in joined:
        wf_name = "Wan Video"
    elif "hunyuan" in joined:
        wf_name = "HunyuanVideo"
    elif "cosmos" in joined:
        wf_name = "Cosmos Video"
    elif "qwenimage" in joined or "qwen_image" in joined:
        wf_name = "Qwen-Image"
    elif "flux" in joined:
        wf_name = "Flux Image"
    elif models:
        wf_name = re.sub(r"\.(safetensors|ckpt|pth|pt|gguf|bin)$", "", models[0], flags=re.I)[:40]
    else:
        wf_name = "ComfyUI Workflow"
    res_parts = []
    if w and h:
        res_parts.append(f"{w}x{h}")
    if frames:
        res_parts.append(f"{frames}f")
    if fps:
        res_parts.append(f"{fps:g}fps")
    if steps:
        res_parts.append(f"{steps} steps")
    return {
        "workflow_name": wf_name,
        "models": models[:8],
        "node_count": len(graph),
        "node_types": [t for t in node_types if any(k in t.lower() for k in ("sampler", "video", "ltx", "h3", "minimax", "wan", "flux", "taehv", "upscal", "refiner", "encode", "decode", "save"))][:10],
        "res_desc": ", ".join(res_parts),
        "prompt_preview": re.sub(r"\s+", " ", prompt_texts[0])[:140] if prompt_texts else "",
        "output_prefix": output_prefix,
    }

def parse_logs(entries):
    clean_lines, last_tqdm, last_loading, last_exec = [], None, "", ""
    for e in (entries or [])[-90:]:
        msg = ANSI_RE.sub("", str(e.get("m") or ""))
        for s in [x.strip() for x in re.split(r"[\r\n]+", msg) if x.strip()]:
            m_tq = re.search(r"(\d+)%\|[^|]*\|\s*(\d+)/(\d+)\s*\[([^\]<]+)(?:<([^,\]]+))?(?:,\s*([^\]]+))?\]", s)
            if m_tq:
                raw_spd = (m_tq.group(6) or "").strip()
                spd = raw_spd.split(",")[0].strip() if raw_spd else ""
                last_tqdm = {
                    "pct": int(m_tq.group(1)),
                    "step_at": int(m_tq.group(2)),
                    "step_of": int(m_tq.group(3)),
                    "elapsed_str": (m_tq.group(4) or "").strip(),
                    "eta_str": (m_tq.group(5) or "").strip(),
                    "speed": spd,
                    "raw": s,
                }
                if clean_lines and re.search(r"\d+%\|", clean_lines[-1]):
                    clean_lines[-1] = s
                else:
                    clean_lines.append(s)
                continue
            if "Requested to load " in s:
                last_loading = s.split("Requested to load ", 1)[1].strip()
            elif "Prompt executed in " in s:
                last_exec = s
            clean_lines.append(s)
    return {"tail": clean_lines[-8:], "tqdm": last_tqdm, "last_loading": last_loading, "last_exec": last_exec}

def parse_history_item(pid_key, item):
    prompt_arr = item.get("prompt") or []
    graph = prompt_arr[2] if len(prompt_arr) > 2 and isinstance(prompt_arr[2], dict) else {}
    summary = summarize_graph(graph)
    st = item.get("status") or {}
    status_str = str(st.get("status_str") or ("success" if st.get("completed") else "unknown")).lower()
    if status_str == "success":
        status_str = "done"
    started_ts = finished_ts = None
    for m in (st.get("messages") or []):
        if isinstance(m, list) and len(m) >= 2 and isinstance(m[1], dict):
            ev, payload = m[0], m[1]
            ts_ms = payload.get("timestamp")
            if isinstance(ts_ms, (int, float)):
                ts_s = int(ts_ms / 1000) if ts_ms > 1e11 else int(ts_ms)
                if ev == "execution_start":
                    started_ts = ts_s
                elif ev in ("execution_success", "execution_error", "execution_interrupted"):
                    finished_ts = ts_s
    elapsed_s = (finished_ts - started_ts) if (started_ts and finished_ts and finished_ts >= started_ts) else None
    outputs, out_meta_res = [], ""
    for _nid, odict in (item.get("outputs") or {}).items():
        if not isinstance(odict, dict):
            continue
        for k in ("images", "videos", "gifs", "audio"):
            for f in (odict.get(k) or []):
                if isinstance(f, dict) and f.get("filename"):
                    outputs.append(f["filename"])
                    md = f.get("metadata") or {}
                    if isinstance(md, dict) and md.get("width") and md.get("height") and not out_meta_res:
                        parts = [f"{md['width']}x{md['height']}"]
                        if md.get("frame_count"):
                            parts.append(f"{md['frame_count']}f")
                        if md.get("duration"):
                            parts.append(f"{md['duration']:.1f}s")
                        out_meta_res = ", ".join(parts)
    if out_meta_res:
        summary["res_desc"] = out_meta_res
    return {
        "prompt_id": pid_key,
        "status": status_str,
        "started": started_ts,
        "finished": finished_ts,
        "elapsed_s": elapsed_s,
        "outputs": outputs[:4],
        **summary,
    }

procs = discover_comfy_procs()
instances = []
for port in sorted(set(list(procs.keys()) + [8188, 8189, 8190])):
    q = fetch_json(f"http://127.0.0.1:{port}/queue", timeout=1.2)
    if q is None:
        continue
    stats = fetch_json(f"http://127.0.0.1:{port}/system_stats", timeout=1.2) or {}
    hist = fetch_json(f"http://127.0.0.1:{port}/history?max_items=5", timeout=1.5) or {}
    logs_raw = fetch_json(f"http://127.0.0.1:{port}/internal/logs/raw", timeout=1.5) or {}
    wfs = fetch_json(f"http://127.0.0.1:{port}/api/userdata?dir=workflows", timeout=1.2)
    if not isinstance(wfs, list):
        wfs = []
    pinfo = procs.get(port) or {}
    cwd = pinfo.get("cwd") or ""
    parts = [x for x in cwd.rstrip("/").split("/") if x]
    label = "/".join(parts[-2:]) if len(parts) >= 2 else (parts[-1] if parts else f"comfy:{port}")
    running_items = []
    for item in (q.get("queue_running") or []):
        if isinstance(item, list) and len(item) >= 3:
            s = summarize_graph(item[2])
            extra = item[3] if len(item) > 3 and isinstance(item[3], dict) else {}
            ct_ms = extra.get("create_time")
            started_s = int(ct_ms / 1000) if isinstance(ct_ms, (int, float)) and ct_ms > 1e11 else None
            running_items.append({"prompt_id": str(item[1]), "status": "running", "started": started_s, **s})
    pending_items = [
        {"prompt_id": str(item[1]), "status": "pending", **summarize_graph(item[2])}
        for item in (q.get("queue_pending") or [])[:5]
        if isinstance(item, list) and len(item) >= 3
    ]
    history_items = [
        parse_history_item(str(k), v)
        for k, v in (hist.items() if isinstance(hist, dict) else [])
        if isinstance(v, dict)
    ]
    history_items.sort(key=lambda x: x.get("finished") or x.get("started") or 0, reverse=True)
    instances.append({
        "port": port,
        "pid": pinfo.get("pid"),
        "cwd": cwd,
        "label": label,
        "version": (stats.get("system") or {}).get("comfyui_version") or "",
        "running_count": len(q.get("queue_running") or []),
        "pending_count": len(q.get("queue_pending") or []),
        "running": running_items,
        "pending": pending_items,
        "history": history_items[:5],
        "workflows": [str(x) for x in wfs[:10]],
        "logs": parse_logs(logs_raw.get("entries") or []),
    })
print(json.dumps(instances, ensure_ascii=False))
'''
COMFY_PROBE_B64 = base64.b64encode(COMFY_PROBE_PY.encode("utf-8")).decode("ascii")

REMOTE_PROBE_CMD = (
    "echo '===HOST==='; hostname; uptime -p 2>/dev/null || uptime; cat /proc/loadavg; "
    "echo '===GPU==='; nvidia-smi --query-gpu=name,temperature.gpu,utilization.gpu,power.draw,clocks.gr --format=csv,noheader,nounits 2>/dev/null || true; "
    "echo '===GPU_APPS==='; nvidia-smi --query-compute-apps=pid,process_name,used_memory --format=csv,noheader,nounits 2>/dev/null || true; "
    "echo '===MEM==='; free -m; "
    "echo '===DISK==='; df -BG / | tail -n 1; "
    "echo '===THERMAL==='; for z in /sys/class/thermal/thermal_zone*/temp; do [ -r \"$z\" ] && cat \"$z\"; done 2>/dev/null || true; "
    "echo '===DOCKER==='; docker ps --format '{{.Names}}\t{{.Image}}\t{{.Status}}\t{{.RunningFor}}' 2>/dev/null || true; "
    "echo '===PROCS==='; ps -eo pid,pcpu,pmem,rss,etime,args --sort=-rss | head -n 45; "
    "echo '===VLLM_METRICS==='; "
    "vports=$(ps -eo args 2>/dev/null | awk '/[v]llm serve|[v]llm\\.entrypoints/ {for(i=1;i<=NF;i++){if($i==\"--port\" && (i+1)<=NF && $(i+1) ~ /^[0-9]+$/) print $(i+1); else if($i ~ /^--port=[0-9]+$/) {sub(/^--port=/,\"\",$i); print $i}}}'); "
    "seen=''; "
    "for p in $vports 18401 18301 8000 8001 30000; do "
    "  case \" $seen \" in *\" $p \"*) continue ;; esac; "
    "  seen=\"$seen $p\"; "
    "  out=$(curl -sS -m 2 http://127.0.0.1:$p/metrics 2>/dev/null); "
    "  if printf '%s\\n' \"$out\" | grep -q '^vllm:'; then echo \"PORT:$p\"; printf '%s\\n' \"$out\" | grep -E '" + VLLM_METRIC_REGEX + "'; break; fi; "
    "done; "
    "echo '===STUDIO_JOBS==='; "
    "curl -sS -m 2 http://127.0.0.1:7870/api/jobs 2>/dev/null | python3 -c 'import sys,json; d=json.load(sys.stdin); print(json.dumps(d[:6]))' 2>/dev/null || true; "
    "echo '===COMFY_INSTANCES==='; "
    f"python3 -c 'import base64; exec(base64.b64decode(\"{COMFY_PROBE_B64}\"))' 2>/dev/null || true"
)

SERVER_START_TS = time.time()
STATE_LOCK = threading.Lock()
LIVE_STATE: Dict[str, Dict[str, Any]] = {}
PREV_LLM_RAW: Dict[str, Dict[str, Any]] = {}
LLM_HISTORY: Dict[str, Deque[Dict[str, Any]]] = {
    n["id"]: collections.deque(maxlen=60) for n in NODES
}
NODE_PATH_STATE: Dict[str, Dict[str, Any]] = {}
LAST_POLL_TS: float = 0.0
LAST_POLL_DURATION_MS: int = 0
POLL_IN_PROGRESS = False

# Pre-serialized response caches
OVERVIEW_CACHE: Dict[str, Any] = {"raw": b"", "gz": b"", "etag": ""}
METRICS_CACHE: Dict[float, Dict[str, Any]] = {}
STATIC_CACHE: Dict[str, Any] = {"sig": None, "raw": b"", "gz": b"", "etag": ""}


def get_db() -> sqlite3.Connection:
    os.makedirs(DATA_DIR, exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=15)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=15000;")
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    return conn


def init_db() -> None:
    conn = get_db()
    with conn:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS samples (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts INTEGER NOT NULL,
                node_id TEXT NOT NULL,
                online INTEGER NOT NULL,
                gpu_temp REAL,
                gpu_util REAL,
                gpu_power REAL,
                gpu_clock REAL,
                gpu_mem_mib REAL,
                cpu_temp REAL,
                load_1m REAL,
                mem_total_mib REAL,
                mem_used_mib REAL,
                mem_avail_mib REAL,
                swap_used_mib REAL,
                disk_used_pct REAL
            );
            CREATE INDEX IF NOT EXISTS idx_samples_node_ts ON samples(node_id, ts);

            CREATE TABLE IF NOT EXISTS sessions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                fingerprint TEXT,
                node_id TEXT NOT NULL,
                category TEXT NOT NULL DEFAULT 'other',
                title TEXT NOT NULL,
                engine TEXT DEFAULT '',
                detail TEXT DEFAULT '',
                started_at INTEGER NOT NULL,
                last_seen_at INTEGER NOT NULL,
                ended_at INTEGER,
                status TEXT NOT NULL DEFAULT 'running',
                peak_gpu_mem_mib REAL DEFAULT 0,
                peak_ram_mib REAL DEFAULT 0,
                peak_gpu_temp REAL DEFAULT 0,
                tags TEXT DEFAULT '',
                notes TEXT DEFAULT '',
                source TEXT NOT NULL DEFAULT 'auto'
            );
            CREATE INDEX IF NOT EXISTS idx_sessions_status ON sessions(status, node_id);
            CREATE INDEX IF NOT EXISTS idx_sessions_started ON sessions(started_at DESC);

            CREATE TABLE IF NOT EXISTS schedules (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                title TEXT NOT NULL,
                node_id TEXT NOT NULL DEFAULT 'any',
                category TEXT NOT NULL DEFAULT 'llm',
                scheduled_start TEXT NOT NULL,
                estimated_hours REAL DEFAULT 2.0,
                est_mem_gb REAL DEFAULT 0,
                status TEXT NOT NULL DEFAULT 'planned',
                notes TEXT DEFAULT '',
                created_at INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_schedules_start ON schedules(scheduled_start ASC);
            """
        )
    conn.close()


def safe_float(val: str) -> Optional[float]:
    val = (val or "").strip()
    if not val or val.upper() in ("N/A", "[N/A]", "NONE", "-"):
        return None
    try:
        return float(val)
    except ValueError:
        return None


def parse_sections(raw: str) -> Dict[str, List[str]]:
    sections: Dict[str, List[str]] = {}
    current = None
    for line in raw.splitlines():
        if line.startswith("===") and line.endswith("==="):
            current = line.strip("=")
            sections[current] = []
        elif current is not None:
            sections[current].append(line)
    return sections


def shorten_text(text: str, limit: int = 120) -> str:
    text = re.sub(r"\s+", " ", (text or "").strip())
    if len(text) <= limit:
        return text
    return text[: limit - 1] + "…"


def extract_flag_value(cmd: str, flag: str) -> Optional[str]:
    m = re.search(r"(?:^|\s)" + re.escape(flag) + r"(?:=|\s+)([^\s]+)", cmd)
    return m.group(1).strip("'\"") if m else None


def parse_vllm_metrics(node_id: str, lines: List[str], now_ts: float) -> Optional[Dict[str, Any]]:
    if not lines:
        return None
    port = ""
    raw_vals: Dict[str, float] = {}
    model_name = ""
    for line in lines:
        line = line.strip()
        if not line:
            continue
        if line.startswith("PORT:"):
            port = line.split(":", 1)[1].strip()
            continue
        m = re.match(r"^vllm:([a-zA-Z0-9_]+)\{([^}]*)\}\s+([0-9eE.+\-]+)$", line)
        if not m:
            continue
        metric, labels, val_s = m.group(1), m.group(2), m.group(3)
        val = safe_float(val_s)
        if val is None:
            continue
        raw_vals[metric] = raw_vals.get(metric, 0.0) + val
        if not model_name:
            mm = re.search(r'model_name="([^"]+)"', labels)
            if mm:
                model_name = mm.group(1)

    if not raw_vals:
        return None

    prev = PREV_LLM_RAW.get(node_id)
    dt = (now_ts - prev["ts"]) if prev and (now_ts > prev["ts"]) else 0.0

    def delta(key: str) -> float:
        if not prev:
            return 0.0
        cur = raw_vals.get(key, 0.0)
        old = prev["vals"].get(key, 0.0)
        return max(0.0, cur - old) if cur >= old else 0.0

    decode_tok_s = round(delta("generation_tokens_total") / dt, 1) if dt >= 1.0 else 0.0
    prefill_tok_s = round(delta("prompt_tokens_total") / dt, 1) if dt >= 1.0 else 0.0
    prefill_new_kv_tok_s = round(delta("request_prefill_kv_computed_tokens_sum") / dt, 1) if dt >= 1.0 else 0.0

    q_total = raw_vals.get("prefix_cache_queries_total", 0.0)
    h_total = raw_vals.get("prefix_cache_hits_total", 0.0)
    cache_hit_total = round((h_total / q_total) * 100.0, 1) if q_total > 0 else None

    dq = delta("prefix_cache_queries_total")
    dh = delta("prefix_cache_hits_total")
    cache_hit_live = round((dh / dq) * 100.0, 1) if dq > 0 else cache_hit_total

    d_ttft_s = delta("time_to_first_token_seconds_sum")
    d_ttft_c = delta("time_to_first_token_seconds_count")
    if d_ttft_c > 0:
        ttft_ms = round((d_ttft_s / d_ttft_c) * 1000.0, 1)
    elif raw_vals.get("time_to_first_token_seconds_count", 0.0) > 0:
        ttft_ms = round((raw_vals.get("time_to_first_token_seconds_sum", 0.0) / raw_vals["time_to_first_token_seconds_count"]) * 1000.0, 1)
    else:
        ttft_ms = None

    d_itl_s = delta("inter_token_latency_seconds_sum")
    d_itl_c = delta("inter_token_latency_seconds_count")
    if d_itl_c > 0:
        itl_ms = round((d_itl_s / d_itl_c) * 1000.0, 1)
    elif raw_vals.get("inter_token_latency_seconds_count", 0.0) > 0:
        itl_ms = round((raw_vals.get("inter_token_latency_seconds_sum", 0.0) / raw_vals["inter_token_latency_seconds_count"]) * 1000.0, 1)
    else:
        itl_ms = None

    drafts = raw_vals.get("spec_decode_num_drafts_total", 0.0)
    draft_toks = raw_vals.get("spec_decode_num_draft_tokens_total", 0.0)
    acc_toks = raw_vals.get("spec_decode_num_accepted_tokens_total", 0.0)
    spec_accept_pct = round((acc_toks / draft_toks) * 100.0, 1) if draft_toks > 0 else None
    spec_tok_per_draft = round(acc_toks / drafts, 2) if drafts > 0 else None

    PREV_LLM_RAW[node_id] = {"ts": now_ts, "vals": raw_vals}

    out = {
        "port": port,
        "model_alias": model_name,
        "running": int(raw_vals.get("num_requests_running", 0)),
        "waiting": int(raw_vals.get("num_requests_waiting", 0)),
        "kv_cache_pct": round(raw_vals.get("kv_cache_usage_perc", 0.0) * 100.0, 1),
        "decode_tok_s": decode_tok_s,
        "prefill_tok_s": prefill_tok_s,
        "prefill_new_kv_tok_s": prefill_new_kv_tok_s,
        "cache_hit_live_pct": cache_hit_live,
        "cache_hit_total_pct": cache_hit_total,
        "ttft_ms": ttft_ms,
        "itl_ms": itl_ms,
        "spec_accept_pct": spec_accept_pct,
        "spec_tok_per_draft": spec_tok_per_draft,
        "total_requests": int(raw_vals.get("e2e_request_latency_seconds_count", 0)),
        "total_prompt_tokens": int(raw_vals.get("prompt_tokens_total", 0)),
        "total_gen_tokens": int(raw_vals.get("generation_tokens_total", 0)),
    }

    LLM_HISTORY[node_id].append(
        {
            "ts": int(now_ts),
            "decode_tok_s": decode_tok_s,
            "prefill_tok_s": prefill_tok_s,
            "kv_cache_pct": out["kv_cache_pct"],
            "running": out["running"],
        }
    )
    out["history"] = list(LLM_HISTORY[node_id])
    return out


def parse_hms_to_sec(s: str) -> Optional[int]:
    s = (s or "").strip()
    if not s or "?" in s:
        return None
    parts = s.split(":")
    try:
        nums = [int(p) for p in parts]
    except ValueError:
        return None
    if len(nums) == 2:
        return nums[0] * 60 + nums[1]
    if len(nums) == 3:
        return nums[0] * 3600 + nums[1] * 60 + nums[2]
    return None


def parse_video_workflow(
    studio_lines: List[str],
    comfy_lines: List[str],
    gpu_apps: Optional[Dict[int, float]] = None,
) -> Optional[Dict[str, Any]]:
    gpu_apps = gpu_apps or {}
    studio_raw = "\n".join(studio_lines).strip()
    comfy_raw = "\n".join(comfy_lines).strip()

    raw_instances: List[Dict[str, Any]] = []
    if comfy_raw:
        try:
            parsed_c = json.loads(comfy_raw)
            if isinstance(parsed_c, list):
                raw_instances = parsed_c
        except Exception:
            pass

    studio_jobs: List[Dict[str, Any]] = []
    if studio_raw:
        try:
            parsed_s = json.loads(studio_raw)
            if isinstance(parsed_s, list):
                studio_jobs = parsed_s
        except Exception:
            pass

    if not studio_jobs and not raw_instances:
        return None

    def summarize_studio_job(j: Dict[str, Any]) -> Dict[str, Any]:
        log_text = j.get("log") or ""
        log_lines = [l.strip() for l in log_text.splitlines() if l.strip()]
        engine_desc = j.get("engine") or ""
        res_desc = ""
        step_at = None
        step_of = None
        for l in log_lines:
            m_eng = re.search(r"engine:\s*(.+?)(?:,\s*generating\s*(.+))?$", l)
            if m_eng:
                engine_desc = m_eng.group(1).strip()
                if m_eng.group(2):
                    res_desc = m_eng.group(2).strip()
            m_step = re.search(r"step\s+(\d+)\s*/\s*(\d+)", l, re.I)
            if m_step:
                step_at = int(m_step.group(1))
                step_of = int(m_step.group(2))

        prog = j.get("progress") or {}
        stage_raw = (prog.get("stage") or "").strip()
        status = (j.get("status") or "unknown").lower()

        # 5-stage pipeline: 0=INIT, 1=DIFFUSION, 2=AUDIO/MUX, 3=SHOT QA, 4=DONE
        if status == "done":
            stage_idx = 4
            now_doing = "Completed"
        elif status in ("failed", "error", "cancelled", "canceled"):
            stage_idx = 4
            now_doing = f"Stopped ({status})"
        else:
            last_l = log_lines[-1].lower() if log_lines else ""
            if "shot check" in stage_raw.lower() or "qa" in stage_raw.lower():
                stage_idx = 3
                now_doing = f"Shot QA check ({prog.get('at', 1)}/{prog.get('of', 1)})"
            elif "sound:" in last_l or "encode" in last_l or "mux" in last_l or "audio" in stage_raw.lower():
                stage_idx = 2
                now_doing = "Decoding audio & encoding output"
            elif step_at is not None and step_of:
                stage_idx = 1
                now_doing = f"Diffusion sampling · step {step_at}/{step_of}"
            elif stage_raw:
                stage_idx = 1 if ("gen" in stage_raw.lower() or "pass" in stage_raw.lower() or "render" in stage_raw.lower()) else 0
                now_doing = f"{stage_raw} ({prog.get('at')}/{prog.get('of')})" if prog.get("of") else stage_raw
            else:
                stage_idx = 0
                now_doing = "Initializing workflow & loading weights"

        elapsed = j.get("elapsed")
        if elapsed is None and j.get("started") and status not in ("done", "failed", "error"):
            elapsed = max(0.0, time.time() - float(j["started"]))
        estimate = j.get("estimate")
        eta_s = None
        if status not in ("done", "failed", "error") and estimate and elapsed is not None:
            eta_s = max(0, int(float(estimate) - float(elapsed)))

        shot = j.get("shot") or {}
        qa_passed = shot.get("passed") if isinstance(shot, dict) else None
        pct = 100 if status == "done" else (
            int(round((step_at / float(step_of)) * 100)) if (step_at and step_of) else (
                min(95, int(round((float(elapsed) / float(estimate)) * 100))) if (elapsed and estimate and float(estimate) > 0) else 0
            )
        )

        clean_tail = [l for l in log_lines if not l.startswith("[tensorfold] {\"output\"")][-6:]

        return {
            "source": "studio",
            "source_label": "Studio (:7870)",
            "port": 7870,
            "id": j.get("id", ""),
            "kind": j.get("kind", "video"),
            "status": status,
            "title": j.get("title") or j.get("kind") or "job",
            "workflow_name": j.get("title") or j.get("kind") or "Studio Job",
            "engine_desc": engine_desc,
            "res_desc": res_desc,
            "models": [],
            "node_count": 0,
            "pipeline_mode": "studio",
            "stage_idx": stage_idx,
            "stage_raw": stage_raw,
            "now_doing": now_doing,
            "step_at": step_at,
            "step_of": step_of,
            "it_speed": "",
            "pct": pct,
            "elapsed_s": int(elapsed) if elapsed is not None else None,
            "estimate_s": int(estimate) if estimate is not None else None,
            "eta_s": eta_s,
            "qa_passed": qa_passed,
            "spark": j.get("spark") or "",
            "finished": int(j["finished"]) if j.get("finished") else None,
            "started": int(j["started"]) if j.get("started") else None,
            "prompt_preview": "",
            "outputs": [],
            "log_tail": clean_tail,
        }

    def summarize_comfy_job(inst: Dict[str, Any], job: Dict[str, Any], is_running: bool) -> Dict[str, Any]:
        port = inst["port"]
        label = inst.get("label") or f"comfy:{port}"
        logs = inst.get("logs") or {}
        tail = logs.get("tail") or []
        tqdm = logs.get("tqdm") if is_running else None
        last_loading = logs.get("last_loading") or ""

        status = "running" if is_running else (job.get("status") or "done").lower()
        step_at = tqdm.get("step_at") if tqdm else None
        step_of = tqdm.get("step_of") if tqdm else None
        it_speed = (tqdm.get("speed") or "") if tqdm else ""
        eta_s = parse_hms_to_sec(tqdm.get("eta_str") or "") if tqdm else None

        # 5-stage ComfyUI pipeline: 0=Load, 1=Encode, 2=Sample, 3=Decode, 4=Save/Done
        if status == "done":
            stage_idx = 4
            now_doing = "Completed"
            pct = 100
        elif status in ("error", "failed", "interrupted"):
            stage_idx = 4
            now_doing = f"Stopped ({status})"
            pct = 0
        else:
            last_line_l = (tail[-1] if tail else "").lower()
            load_l = last_loading.lower()
            if tqdm and step_of:
                if step_at and step_at >= step_of and any(k in last_line_l for k in ("vae", "taehv", "decode", "save", "mux", "audio")):
                    stage_idx = 3
                    now_doing = f"Decoding & saving output ({last_loading or 'VAE/TAEHV'})"
                    pct = 92
                else:
                    stage_idx = 2
                    spd_str = f" · {it_speed}" if it_speed else ""
                    now_doing = f"Sampling · step {step_at}/{step_of}{spd_str}"
                    pct = int(tqdm.get("pct") or round((step_at / float(step_of)) * 100))
            elif any(k in load_l for k in ("vae", "taehv", "audiovae")) and "encode" not in last_line_l:
                stage_idx = 3
                now_doing = f"Decoding with {last_loading}"
                pct = 82
            elif any(k in load_l for k in ("clip", "te", "gemma", "qwen", "t5", "text")):
                stage_idx = 1
                now_doing = f"Encoding conditioning ({last_loading})"
                pct = 20
            elif last_loading:
                stage_idx = 0
                now_doing = f"Loading model ({last_loading})"
                pct = 12
            else:
                stage_idx = 0
                now_doing = "Initializing ComfyUI graph"
                pct = 5

        started = job.get("started")
        finished = job.get("finished")
        elapsed_s = job.get("elapsed_s")
        if is_running:
            if started:
                elapsed_s = max(0, int(time.time() - started))
            elif tqdm:
                elapsed_s = parse_hms_to_sec(tqdm.get("elapsed_str") or "")

        models = job.get("models") or []
        wf_name = job.get("workflow_name") or "ComfyUI Workflow"
        out_prefix = job.get("output_prefix") or ""
        title = out_prefix if out_prefix else wf_name
        node_types = job.get("node_types") or []
        kind = "image" if ("image" in wf_name.lower() or "flux" in wf_name.lower()) and "video" not in wf_name.lower() else "video"
        engine_desc = f"ComfyUI :{port} ({label})"
        if job.get("node_count"):
            engine_desc += f" · {job['node_count']} nodes"
        if models:
            engine_desc += f" · {len(models)} models"

        return {
            "source": f"comfy:{port}",
            "source_label": f"ComfyUI :{port} ({label})",
            "port": port,
            "id": (job.get("prompt_id") or "")[:8],
            "kind": kind,
            "status": status,
            "title": title,
            "workflow_name": wf_name,
            "engine_desc": engine_desc,
            "res_desc": job.get("res_desc") or "",
            "models": models,
            "node_count": job.get("node_count") or 0,
            "node_types": node_types,
            "pipeline_mode": "comfyui",
            "stage_idx": stage_idx,
            "stage_raw": now_doing,
            "now_doing": now_doing,
            "step_at": step_at,
            "step_of": step_of,
            "it_speed": it_speed,
            "pct": pct,
            "elapsed_s": elapsed_s,
            "estimate_s": None,
            "eta_s": eta_s,
            "qa_passed": None,
            "spark": "",
            "finished": finished,
            "started": started,
            "prompt_preview": job.get("prompt_preview") or "",
            "outputs": job.get("outputs") or [],
            "log_tail": tail[-6:] if is_running else [],
        }

    # Summarize all discovered ComfyUI instances
    instances_out: List[Dict[str, Any]] = []
    total_comfy_running = 0
    total_comfy_pending = 0
    all_recent: List[Dict[str, Any]] = []

    for inst in raw_instances:
        port = inst["port"]
        pid = inst.get("pid")
        r_cnt = int(inst.get("running_count") or 0)
        p_cnt = int(inst.get("pending_count") or 0)
        total_comfy_running += r_cnt
        total_comfy_pending += p_cnt

        cur_job = None
        if inst.get("running"):
            cur_job = summarize_comfy_job(inst, inst["running"][0], is_running=True)
        elif inst.get("history"):
            cur_job = summarize_comfy_job(inst, inst["history"][0], is_running=False)

        inst_recent = []
        for h in (inst.get("history") or [])[:5]:
            s = summarize_comfy_job(inst, h, is_running=False)
            rec = {
                "source": f":{port}",
                "id": s["title"] or s["id"],
                "kind": s["kind"],
                "status": s["status"],
                "title": s["workflow_name"],
                "res_desc": s["res_desc"],
                "elapsed_s": s["elapsed_s"],
                "qa_passed": None,
                "finished": s["finished"],
            }
            inst_recent.append(rec)
            all_recent.append(rec)

        instances_out.append(
            {
                "port": port,
                "pid": pid,
                "label": inst.get("label") or f"comfy:{port}",
                "cwd": inst.get("cwd") or "",
                "version": inst.get("version") or "",
                "gpu_mem_mib": round(gpu_apps.get(pid, 0.0), 1) if pid else 0.0,
                "active": r_cnt > 0,
                "running_count": r_cnt,
                "pending_count": p_cnt,
                "workflows": inst.get("workflows") or [],
                "current": cur_job,
                "recent": inst_recent,
                "log_tail": ((inst.get("logs") or {}).get("tail") or [])[-6:],
            }
        )

    # Summarize Studio jobs
    active_studio_job = None
    for j in studio_jobs:
        if (j.get("status") or "").lower() not in ("done", "failed", "error", "cancelled", "canceled"):
            active_studio_job = j
            break
    studio_focus = summarize_studio_job(active_studio_job or studio_jobs[0]) if studio_jobs else None
    studio_recent = []
    for j in studio_jobs[:5]:
        s = summarize_studio_job(j)
        rec = {
            "source": "studio",
            "id": s["id"],
            "kind": s["kind"],
            "status": s["status"],
            "title": s["title"],
            "res_desc": s["res_desc"],
            "elapsed_s": s["elapsed_s"],
            "qa_passed": s["qa_passed"],
            "finished": s["finished"],
        }
        studio_recent.append(rec)
        all_recent.append(rec)

    # Deduplicate / sort unified recent list (prefer Studio entry if same finish window as :8190)
    studio_finishes = [r["finished"] for r in studio_recent if r.get("finished")]
    dedup_recent = []
    for r in all_recent:
        if r["source"] == ":8190" and r.get("finished"):
            if any(abs(r["finished"] - sf) <= 25 for sf in studio_finishes):
                continue
        dedup_recent.append(r)
    dedup_recent.sort(key=lambda x: x.get("finished") or 0, reverse=True)

    # Choose highest-priority focus job across standalone ComfyUI, Studio, and other ComfyUI
    focus = None
    # 1. Actively running standalone ComfyUI (non-8190 or any ComfyUI when Studio isn't running)
    running_insts = [i for i in instances_out if i["active"] and i["current"]]
    standalone_running = [i for i in running_insts if i["port"] != 8190 or active_studio_job is None]
    if standalone_running:
        focus = standalone_running[0]["current"]
    elif active_studio_job and studio_focus:
        focus = studio_focus
    elif running_insts:
        focus = running_insts[0]["current"]
    else:
        # Pick most recently finished across ComfyUI instances and Studio
        candidates = [i["current"] for i in instances_out if i["current"]]
        if studio_focus:
            candidates.append(studio_focus)
        if candidates:
            candidates.sort(key=lambda c: c.get("finished") or c.get("started") or 0, reverse=True)
            focus = candidates[0]

    return {
        "active": active_studio_job is not None or total_comfy_running > 0,
        "comfy_running": total_comfy_running,
        "comfy_pending": total_comfy_pending,
        "instances": instances_out,
        "studio_current": studio_focus,
        "current": focus,
        "recent": dedup_recent[:6],
    }


def detect_workloads(
    node_id: str,
    procs: List[Dict[str, Any]],
    containers: List[Dict[str, Any]],
    gpu_apps: Dict[int, float],
) -> List[Dict[str, Any]]:
    workloads: List[Dict[str, Any]] = []
    seen_fingerprints = set()
    matched_pids = set()
    matched_containers = set()

    def add_workload(item: Dict[str, Any]) -> None:
        fp = item["fingerprint"]
        if fp in seen_fingerprints:
            for existing in workloads:
                if existing["fingerprint"] == fp:
                    existing["gpu_mem_mib"] = max(existing["gpu_mem_mib"], item["gpu_mem_mib"])
                    existing["ram_mib"] = max(existing["ram_mib"], item["ram_mib"])
            return
        seen_fingerprints.add(fp)
        workloads.append(item)

    vllm_gpu_mib = 0.0
    for p in procs:
        if "vllm" in p["args"].lower():
            vllm_gpu_mib += gpu_apps.get(p["pid"], 0.0)

    # 1. Detect vLLM
    for p in procs:
        args = p["args"]
        cmd_l = args.lower()
        if "===vllm_metrics===" in cmd_l or "===host===" in cmd_l:
            matched_pids.add(p["pid"])
            continue
        if "vllm serve" in cmd_l or "vllm.entrypoints" in cmd_l:
            matched_pids.add(p["pid"])
            model_name = None
            served_names: List[str] = []
            m_served = re.search(r"--served-model-name\s+(.+?)(?:\s+--|$)", args)
            if m_served:
                served_names = [
                    n.strip("'\"")
                    for n in m_served.group(1).strip().split()
                    if n and not n.startswith("-")
                ]
                if served_names:
                    def _served_name_rank(name: str) -> Tuple[int, int, int, int]:
                        nl = name.lower()
                        has_slash = 1 if "/" in name else 0
                        has_family = 1 if any(
                            k in nl
                            for k in ("deepseek", "qwen", "llama", "glm", "mistral", "gemma", "kimi", "phi", "gpt", "claude")
                        ) else 0
                        has_upper = 1 if any(c.isupper() for c in name) else 0
                        return (has_slash, has_family, has_upper, len(name))

                    model_name = max(served_names, key=_served_name_rank)
            if not model_name:
                m_pos = re.search(r"vllm\s+serve\s+([^\s]+)", args)
                if m_pos:
                    model_name = os.path.basename(m_pos.group(1).rstrip("/"))
            model_name = model_name or "vLLM Model"
            port = extract_flag_value(args, "--port") or ""
            max_len = extract_flag_value(args, "--max-model-len") or ""
            tp_size = extract_flag_value(args, "--tensor-parallel-size") or extract_flag_value(args, "-tp") or ""
            node_rank = extract_flag_value(args, "--node-rank") or ""
            is_headless = "--headless" in cmd_l
            container_match = None
            name_hints = ("vllm", "qwen", "llama", "deepseek", "dsv41", "glm", "mistral", "surgical")
            served_l = [n.lower() for n in served_names if len(n) >= 3]
            for c in containers:
                cn_l = c["name"].lower()
                ci_l = c["image"].lower()
                if any(k in cn_l or k in ci_l for k in name_hints) or any(s in cn_l or s in ci_l for s in served_l):
                    container_match = c["name"]
                    matched_containers.add(c["name"])
                    break
            detail_parts = []
            if port:
                detail_parts.append(f"port :{port}")
            elif is_headless:
                detail_parts.append(f"rank {node_rank} worker" if node_rank else "TP worker")
            if tp_size and tp_size != "1":
                detail_parts.append(f"TP{tp_size}")
            if max_len:
                detail_parts.append(f"ctx {max_len}")
            if container_match:
                detail_parts.append(f"docker:{container_match}")
            add_workload(
                {
                    "fingerprint": f"{node_id}:llm:vllm:{model_name}",
                    "category": "llm",
                    "engine": "vLLM",
                    "title": model_name,
                    "detail": " · ".join(detail_parts) or "OpenAI-compatible LLM server",
                    "gpu_mem_mib": round(max(vllm_gpu_mib, gpu_apps.get(p["pid"], 0.0)), 1),
                    "ram_mib": round(p["rss_mib"], 1),
                    "elapsed": p["etime"],
                    "pid": p["pid"],
                }
            )
        elif "vllm::" in cmd_l or "vllm-rs" in cmd_l:
            matched_pids.add(p["pid"])

    # 2. Detect TensorFold / SGLang / TensorRT-LLM / llama.cpp / Ollama
    for p in procs:
        if p["pid"] in matched_pids:
            continue
        args = p["args"]
        cmd_l = args.lower()
        if any(k in cmd_l for k in ("tensorfold", "sglang", "trtllm", "llama-server", "ollama serve")):
            matched_pids.add(p["pid"])
            if "tensorfold" in cmd_l:
                engine = "TensorFold"
            elif "sglang" in cmd_l:
                engine = "SGLang"
            elif "trtllm" in cmd_l:
                engine = "TensorRT-LLM"
            elif "llama-server" in cmd_l:
                engine = "llama.cpp"
            else:
                engine = "Ollama"
            model = (
                extract_flag_value(args, "--model")
                or extract_flag_value(args, "--model-path")
                or extract_flag_value(args, "-m")
                or engine
            )
            model_short = os.path.basename(model.rstrip("/")) if "/" in model else model
            add_workload(
                {
                    "fingerprint": f"{node_id}:llm:{engine.lower()}:{model_short}",
                    "category": "llm",
                    "engine": engine,
                    "title": model_short,
                    "detail": shorten_text(args, 110),
                    "gpu_mem_mib": round(gpu_apps.get(p["pid"], 0.0), 1),
                    "ram_mib": round(p["rss_mib"], 1),
                    "elapsed": p["etime"],
                    "pid": p["pid"],
                }
            )

    # 3. Detect ImaginationStudio video/image generation jobs & ComfyUI
    for p in procs:
        args = p["args"]
        cmd_l = args.lower()
        if "spark_generate.py" in cmd_l:
            matched_pids.add(p["pid"])
            mode = "video" if " video " in f" {cmd_l} " else "image"
            width = extract_flag_value(args, "--width")
            height = extract_flag_value(args, "--height")
            frames = extract_flag_value(args, "--frames")
            steps = extract_flag_value(args, "--steps")
            prompt_m = re.search(r"--prompt\s+(.+)$", args)
            prompt_txt = shorten_text(prompt_m.group(1), 85) if prompt_m else ""
            meta = []
            if width and height:
                meta.append(f"{width}x{height}")
            if frames:
                meta.append(f"{frames}f")
            if steps:
                meta.append(f"{steps} steps")
            detail = " · ".join(meta)
            if prompt_txt:
                detail = f"{detail} — {prompt_txt}" if detail else prompt_txt
            out_path = extract_flag_value(args, "-o") or ""
            job_id = os.path.basename(out_path) if out_path else f"{mode}-job"
            add_workload(
                {
                    "fingerprint": f"{node_id}:{mode}:imagination:{job_id}",
                    "category": mode,
                    "engine": "ComfyUI / Studio",
                    "title": f"{mode.capitalize()} Gen ({job_id})" if out_path else f"{mode.capitalize()} Generation",
                    "detail": detail or "Active media generation",
                    "gpu_mem_mib": round(gpu_apps.get(p["pid"], 0.0), 1),
                    "ram_mib": round(p["rss_mib"], 1),
                    "elapsed": p["etime"],
                    "pid": p["pid"],
                }
            )
        elif (
            "comfyui" in cmd_l
            or ("main.py" in cmd_l and ("--listen" in cmd_l or "--port 8188" in cmd_l or "--port 8190" in cmd_l or "--use-ck-attention" in cmd_l))
        ):
            matched_pids.add(p["pid"])
            port = extract_flag_value(args, "--port") or "8188"
            add_workload(
                {
                    "fingerprint": f"{node_id}:video:comfyui:port-{port}",
                    "category": "video",
                    "engine": "ComfyUI",
                    "title": f"ComfyUI Server (:{port})",
                    "detail": "Image & Video Generation Engine",
                    "gpu_mem_mib": round(gpu_apps.get(p["pid"], 0.0), 1),
                    "ram_mib": round(p["rss_mib"], 1),
                    "elapsed": p["etime"],
                    "pid": p["pid"],
                }
            )

    # 4. Detect RL training: Isaac Lab / Sim / Gym, MuJoCo / MJX / Brax, general RL
    rl_patterns = [
        ("Isaac Lab / Sim", ("isaaclab", "isaacsim", "isaacgym", "omni.isaac", "rsl_rl", "rl_games", "skrl")),
        ("MuJoCo", ("mujoco", "mjx", "brax", "dm_control", "mujoco_playground")),
        ("RL Training", ("verl", "openrlhf", "trl ", "ppo.py", "grpo", "train_rl")),
    ]
    for p in procs:
        if p["pid"] in matched_pids:
            continue
        args = p["args"]
        cmd_l = args.lower()
        if "memory_guard" in cmd_l or "server.py" in cmd_l or "spark-monitor" in cmd_l:
            continue
        for engine, keywords in rl_patterns:
            if any(k in cmd_l for k in keywords):
                matched_pids.add(p["pid"])
                task = (
                    extract_flag_value(args, "--task")
                    or extract_flag_value(args, "--env")
                    or extract_flag_value(args, "task=")
                )
                script_m = re.search(r"([^\s/]+\.py)", args)
                title = task or (script_m.group(1) if script_m else engine)
                add_workload(
                    {
                        "fingerprint": f"{node_id}:rl:{engine.lower().replace(' ', '_')}:{title}",
                        "category": "rl",
                        "engine": engine,
                        "title": title,
                        "detail": shorten_text(args, 110),
                        "gpu_mem_mib": round(gpu_apps.get(p["pid"], 0.0), 1),
                        "ram_mib": round(p["rss_mib"], 1),
                        "elapsed": p["etime"],
                        "pid": p["pid"],
                    }
                )
                break

    # 5. Detect other image/video diffusion scripts
    media_keywords = ("diffusers", "wan2", "hunyuan", "flux", "ltx", "cogvideo", "sdxl", "stable-diffusion")
    for p in procs:
        if p["pid"] in matched_pids:
            continue
        args = p["args"]
        cmd_l = args.lower()
        if any(k in cmd_l for k in media_keywords):
            matched_pids.add(p["pid"])
            cat = "video" if any(k in cmd_l for k in ("video", "wan", "hunyuan", "ltx", "cogvideo")) else "image"
            script_m = re.search(r"([^\s/]+\.py)", args)
            title = script_m.group(1) if script_m else f"{cat.capitalize()} Model"
            add_workload(
                {
                    "fingerprint": f"{node_id}:{cat}:diffusion:{title}",
                    "category": cat,
                    "engine": "Diffusion",
                    "title": title,
                    "detail": shorten_text(args, 110),
                    "gpu_mem_mib": round(gpu_apps.get(p["pid"], 0.0), 1),
                    "ram_mib": round(p["rss_mib"], 1),
                    "elapsed": p["etime"],
                    "pid": p["pid"],
                }
            )

    # 6. Fallback: any unmatched GPU compute app >= 500 MiB
    proc_by_pid = {p["pid"]: p for p in procs}
    for pid, gmib in gpu_apps.items():
        if pid in matched_pids or gmib < 500:
            continue
        p = proc_by_pid.get(pid)
        if not p or "vllm" in p["args"].lower():
            continue
        args = p["args"]
        script_m = re.search(r"([^\s/]+\.py)", args)
        title = script_m.group(1) if script_m else os.path.basename(args.split()[0])
        add_workload(
            {
                "fingerprint": f"{node_id}:other:gpu:{title}",
                "category": "other",
                "engine": "GPU Compute",
                "title": title,
                "detail": shorten_text(args, 110),
                "gpu_mem_mib": round(gmib, 1),
                "ram_mib": round(p["rss_mib"], 1),
                "elapsed": p["etime"],
                "pid": pid,
            }
        )

    # 7. Fallback: unmatched Docker containers
    for c in containers:
        if c["name"] in matched_containers:
            continue
        cname_l = (c["name"] + " " + c["image"]).lower()
        cat = "other"
        engine = "Docker"
        if any(k in cname_l for k in ("tensorfold", "vllm", "sglang", "ollama", "llama", "qwen", "glm", "deepseek", "dsv41", "surgical")):
            cat = "llm"
            engine = "TensorFold" if "tensorfold" in cname_l else "LLM Container"
        elif any(k in cname_l for k in ("comfy", "wan", "flux", "video", "diffusion")):
            cat = "video"
            engine = "Media Container"
        elif any(k in cname_l for k in ("isaac", "mujoco", "rl")):
            cat = "rl"
            engine = "RL Container"
        add_workload(
            {
                "fingerprint": f"{node_id}:{cat}:docker:{c['name']}",
                "category": cat,
                "engine": engine,
                "title": c["name"],
                "detail": f"{c['image']} · {c['status']}",
                "gpu_mem_mib": 0.0,
                "ram_mib": 0.0,
                "elapsed": c["running_for"],
                "pid": None,
            }
        )

    return workloads


def _ssh_mux_path(node_id: str, via: str) -> str:
    safe_id = re.sub(r"[^a-zA-Z0-9_-]", "_", node_id)
    return os.path.join(SSH_MUX_DIR, f"sm-{safe_id}-{via}.sock")


def _run_ssh_probe(node: Dict[str, Any], target_ip: str, via: str) -> Tuple[int, str, str]:
    sock = _ssh_mux_path(node["id"], via)
    base_cmd = [
        "ssh",
        "-o", "BatchMode=yes",
        "-o", "ConnectTimeout=5",
        "-o", "StrictHostKeyChecking=accept-new",
        "-o", "LogLevel=ERROR",
        "-o", "ControlMaster=auto",
        "-o", f"ControlPath={sock}",
        "-o", "ControlPersist=300",
        "-o", "ServerAliveInterval=15",
        "-o", "ServerAliveCountMax=2",
        "-i", SSH_KEY,
        f"{node['user']}@{target_ip}",
        REMOTE_PROBE_CMD,
    ]
    for attempt in range(2):
        try:
            proc = subprocess.run(
                base_cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                universal_newlines=True,
                timeout=14,
            )
            if proc.returncode == 0:
                return 0, proc.stdout, ""
            err = (proc.stderr or "SSH connection failed").strip()
            # If mux socket went stale (e.g. node rebooted), clear it and retry once
            if attempt == 0 and os.path.exists(sock):
                try:
                    os.unlink(sock)
                except OSError:
                    pass
                continue
            return proc.returncode, "", err[:200]
        except Exception as exc:
            if attempt == 0 and os.path.exists(sock):
                try:
                    os.unlink(sock)
                except OSError:
                    pass
                continue
            return 255, "", str(exc)[:200]
    return 255, "", "SSH probe failed"


def poll_node(node: Dict[str, Any]) -> Dict[str, Any]:
    now_f = time.time()
    now_ts = int(now_f)
    nid = node["id"]
    lan_ip = (node.get("ip") or "").strip()
    ts_ip = (node.get("ts_ip") or "").strip()

    # Decide path order: prefer LAN, failover to Tailscale, periodically probe back to LAN
    pstate = NODE_PATH_STATE.get(nid) or {"via": "lan", "ts_since": 0.0}
    candidates: List[Tuple[str, str]] = []
    if pstate["via"] == "ts" and ts_ip and lan_ip and (now_f - pstate.get("ts_since", 0.0)) < 300:
        candidates = [("ts", ts_ip), ("lan", lan_ip)]
    else:
        if lan_ip:
            candidates.append(("lan", lan_ip))
        if ts_ip and ts_ip != lan_ip:
            candidates.append(("ts", ts_ip))

    result: Dict[str, Any] = {
        "id": nid,
        "name": node["name"],
        "hostname": node["hostname"],
        "ip": lan_ip or ts_ip,
        "ts_ip": ts_ip,
        "via": pstate["via"],
        "role": node["role"],
        "online": False,
        "ts": now_ts,
        "error": None,
        "uptime": "",
        "load": [None, None, None],
        "gpu": {
            "name": "NVIDIA GB10",
            "temp": None,
            "util": None,
            "power": None,
            "clock": None,
            "mem_mib": 0.0,
        },
        "cpu_temp": None,
        "memory": {
            "total_mib": None,
            "used_mib": None,
            "avail_mib": None,
            "swap_total_mib": None,
            "swap_used_mib": None,
        },
        "disk": {"used_gb": None, "total_gb": None, "used_pct": None},
        "containers": [],
        "workloads": [],
        "llm_metrics": None,
        "video_workflow": None,
    }

    stdout = ""
    last_err = "No node IP configured"
    connected_via = None
    for via, target_ip in candidates:
        rc, out, err = _run_ssh_probe(node, target_ip, via)
        if rc == 0 and out:
            stdout = out
            connected_via = via
            break
        last_err = f"[{via}] {err}"

    if not connected_via:
        result["error"] = last_err
        return result

    if connected_via == "ts":
        if pstate.get("via") != "ts":
            NODE_PATH_STATE[nid] = {"via": "ts", "ts_since": now_f}
    else:
        NODE_PATH_STATE[nid] = {"via": "lan", "ts_since": 0.0}
    result["via"] = connected_via

    sec = parse_sections(stdout)
    result["online"] = True

    host_lines = [l.strip() for l in sec.get("HOST", []) if l.strip()]
    if len(host_lines) >= 1:
        result["hostname"] = host_lines[0]
    if len(host_lines) >= 2:
        result["uptime"] = host_lines[1].replace("up ", "")
    if len(host_lines) >= 3:
        parts = host_lines[2].split()
        if len(parts) >= 3:
            result["load"] = [safe_float(parts[0]), safe_float(parts[1]), safe_float(parts[2])]

    gpu_lines = [l.strip() for l in sec.get("GPU", []) if l.strip()]
    if gpu_lines:
        cols = [c.strip() for c in gpu_lines[0].split(",")]
        if len(cols) >= 5:
            result["gpu"]["name"] = cols[0] or "NVIDIA GB10"
            result["gpu"]["temp"] = safe_float(cols[1])
            result["gpu"]["util"] = safe_float(cols[2])
            result["gpu"]["power"] = safe_float(cols[3])
            result["gpu"]["clock"] = safe_float(cols[4])

    gpu_apps: Dict[int, float] = {}
    for line in sec.get("GPU_APPS", []):
        line = line.strip()
        if not line:
            continue
        cols = [c.strip() for c in line.split(",")]
        if len(cols) >= 3:
            try:
                pid = int(cols[0])
                mib = safe_float(cols[2]) or 0.0
                gpu_apps[pid] = gpu_apps.get(pid, 0.0) + mib
            except ValueError:
                pass
    result["gpu"]["mem_mib"] = round(sum(gpu_apps.values()), 1)

    for line in sec.get("MEM", []):
        parts = line.split()
        if not parts:
            continue
        if parts[0].startswith("Mem:") and len(parts) >= 7:
            result["memory"]["total_mib"] = safe_float(parts[1])
            result["memory"]["used_mib"] = safe_float(parts[2])
            result["memory"]["avail_mib"] = safe_float(parts[6])
        elif parts[0].startswith("Swap:") and len(parts) >= 4:
            result["memory"]["swap_total_mib"] = safe_float(parts[1])
            result["memory"]["swap_used_mib"] = safe_float(parts[2])

    disk_lines = [l.strip() for l in sec.get("DISK", []) if l.strip()]
    if disk_lines:
        parts = disk_lines[0].split()
        if len(parts) >= 5:
            result["disk"]["total_gb"] = safe_float(parts[1].rstrip("G"))
            result["disk"]["used_gb"] = safe_float(parts[2].rstrip("G"))
            result["disk"]["used_pct"] = safe_float(parts[4].rstrip("%"))

    temps = []
    for line in sec.get("THERMAL", []):
        v = safe_float(line)
        if v is not None and v > 0:
            c = v / 1000.0 if v > 200 else v
            if 10.0 <= c <= 120.0:
                temps.append(c)
    if temps:
        result["cpu_temp"] = round(max(temps), 1)

    containers: List[Dict[str, Any]] = []
    for line in sec.get("DOCKER", []):
        if not line.strip():
            continue
        parts = line.split("\t")
        if len(parts) >= 4:
            containers.append(
                {
                    "name": parts[0].strip(),
                    "image": parts[1].strip(),
                    "status": parts[2].strip(),
                    "running_for": parts[3].strip(),
                }
            )
    result["containers"] = containers

    procs: List[Dict[str, Any]] = []
    for line in sec.get("PROCS", [])[1:]:
        line = line.strip()
        if not line:
            continue
        parts = line.split(None, 5)
        if len(parts) < 6:
            continue
        try:
            procs.append(
                {
                    "pid": int(parts[0]),
                    "pcpu": float(parts[1]),
                    "pmem": float(parts[2]),
                    "rss_mib": float(parts[3]) / 1024.0,
                    "etime": parts[4],
                    "args": parts[5],
                }
            )
        except ValueError:
            continue

    result["workloads"] = detect_workloads(node["id"], procs, containers, gpu_apps)
    has_local_llm = any(w["category"] == "llm" for w in result["workloads"])
    result["llm_metrics"] = parse_vllm_metrics(node["id"], sec.get("VLLM_METRICS", []), now_f) if has_local_llm else None
    vw = parse_video_workflow(sec.get("STUDIO_JOBS", []), sec.get("COMFY_INSTANCES", []), gpu_apps)
    result["video_workflow"] = vw

    # Enrich ComfyUI workload entries with live workflow/model details
    if vw and vw.get("instances"):
        inst_by_port = {str(i["port"]): i for i in vw["instances"]}
        for w in result["workloads"]:
            if w.get("engine") == "ComfyUI":
                m_p = re.search(r":(\d+)", w.get("title") or "")
                inst = inst_by_port.get(m_p.group(1)) if m_p else None
                if inst:
                    w["title"] = f"ComfyUI (:{inst['port']} · {inst['label']})"
                    cur = inst.get("current")
                    if inst["active"] and cur:
                        parts = [f"RUNNING · {cur['workflow_name']}"]
                        if cur.get("res_desc"):
                            parts.append(cur["res_desc"])
                        if cur.get("step_at") is not None and cur.get("step_of"):
                            parts.append(f"step {cur['step_at']}/{cur['step_of']}")
                        w["detail"] = " · ".join(parts)
                    elif cur:
                        parts = [f"Idle · last: {cur['workflow_name']}"]
                        if cur.get("res_desc"):
                            parts.append(cur["res_desc"])
                        w["detail"] = " · ".join(parts)
                    elif inst.get("workflows"):
                        w["detail"] = "Idle · workflows: " + ", ".join(inst["workflows"][:3])
                    else:
                        w["detail"] = f"Idle · ComfyUI v{inst['version']}" if inst.get("version") else "Idle"
    return result


def persist_poll_results(results: List[Dict[str, Any]]) -> None:
    now_ts = int(time.time())
    cutoff_ts = now_ts - RETENTION_DAYS * 86400
    conn = get_db()
    with conn:
        for r in results:
            conn.execute(
                """
                INSERT INTO samples (
                    ts, node_id, online, gpu_temp, gpu_util, gpu_power, gpu_clock,
                    gpu_mem_mib, cpu_temp, load_1m, mem_total_mib, mem_used_mib,
                    mem_avail_mib, swap_used_mib, disk_used_pct
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    r["ts"],
                    r["id"],
                    1 if r["online"] else 0,
                    r["gpu"]["temp"],
                    r["gpu"]["util"],
                    r["gpu"]["power"],
                    r["gpu"]["clock"],
                    r["gpu"]["mem_mib"],
                    r["cpu_temp"],
                    r["load"][0],
                    r["memory"]["total_mib"],
                    r["memory"]["used_mib"],
                    r["memory"]["avail_mib"],
                    r["memory"]["swap_used_mib"],
                    r["disk"]["used_pct"],
                ),
            )

            if not r["online"]:
                continue

            node_id = r["id"]
            gpu_temp = r["gpu"]["temp"] or 0.0
            active_fps = set()

            for w in r["workloads"]:
                fp = w["fingerprint"]
                active_fps.add(fp)
                row = conn.execute(
                    """
                    SELECT id, peak_gpu_mem_mib, peak_ram_mib, peak_gpu_temp
                    FROM sessions
                    WHERE fingerprint = ? AND status = 'running' AND source = 'auto'
                    ORDER BY id DESC LIMIT 1
                    """,
                    (fp,),
                ).fetchone()

                if row:
                    conn.execute(
                        """
                        UPDATE sessions
                        SET last_seen_at = ?,
                            detail = ?,
                            peak_gpu_mem_mib = ?,
                            peak_ram_mib = ?,
                            peak_gpu_temp = ?
                        WHERE id = ?
                        """,
                        (
                            now_ts,
                            w["detail"],
                            max(row["peak_gpu_mem_mib"] or 0.0, w["gpu_mem_mib"] or 0.0),
                            max(row["peak_ram_mib"] or 0.0, w["ram_mib"] or 0.0),
                            max(row["peak_gpu_temp"] or 0.0, gpu_temp),
                            row["id"],
                        ),
                    )
                else:
                    conn.execute(
                        """
                        INSERT INTO sessions (
                            fingerprint, node_id, category, title, engine, detail,
                            started_at, last_seen_at, status,
                            peak_gpu_mem_mib, peak_ram_mib, peak_gpu_temp, source
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'running', ?, ?, ?, 'auto')
                        """,
                        (
                            fp,
                            node_id,
                            w["category"],
                            w["title"],
                            w["engine"],
                            w["detail"],
                            now_ts,
                            now_ts,
                            w["gpu_mem_mib"] or 0.0,
                            w["ram_mib"] or 0.0,
                            gpu_temp,
                        ),
                    )

            running_rows = conn.execute(
                """
                SELECT id, fingerprint, last_seen_at
                FROM sessions
                WHERE node_id = ? AND status = 'running' AND source = 'auto'
                """,
                (node_id,),
            ).fetchall()
            for row in running_rows:
                if row["fingerprint"] not in active_fps and (now_ts - row["last_seen_at"]) >= 35:
                    conn.execute(
                        """
                        UPDATE sessions
                        SET status = 'completed', ended_at = ?
                        WHERE id = ?
                        """,
                        (row["last_seen_at"], row["id"]),
                    )

        if now_ts % 300 < POLL_INTERVAL:
            conn.execute("DELETE FROM samples WHERE ts < ?", (cutoff_ts,))
        if now_ts % 600 < POLL_INTERVAL:
            conn.execute("PRAGMA wal_checkpoint(PASSIVE);")
    conn.close()


def rebuild_overview_cache() -> None:
    nodes_out = []
    for n in NODES:
        d = LIVE_STATE.get(n["id"])
        if d:
            nodes_out.append(d)
        else:
            nodes_out.append(
                {
                    "id": n["id"],
                    "name": n["name"],
                    "hostname": n["hostname"],
                    "ip": n.get("ip", ""),
                    "ts_ip": n.get("ts_ip", ""),
                    "via": "lan",
                    "role": n.get("role", "Standalone GB10"),
                    "online": False,
                    "ts": 0,
                    "error": "Initializing...",
                    "uptime": "",
                    "load": [None, None, None],
                    "gpu": {"name": "NVIDIA GB10", "temp": None, "util": None, "power": None, "clock": None, "mem_mib": 0},
                    "cpu_temp": None,
                    "memory": {"total_mib": None, "used_mib": None, "avail_mib": None, "swap_total_mib": None, "swap_used_mib": None},
                    "disk": {"used_gb": None, "total_gb": None, "used_pct": None},
                    "containers": [],
                    "workloads": [],
                    "llm_metrics": None,
                    "video_workflow": None,
                }
            )
    payload = {
        "server_ts": int(time.time()),
        "last_poll_ts": int(LAST_POLL_TS),
        "poll_interval": POLL_INTERVAL,
        "poll_ms": LAST_POLL_DURATION_MS,
        "brand_subtitle": BRAND_SUBTITLE,
        "nodes": nodes_out,
    }
    raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    gz = gzip.compress(raw, compresslevel=5)
    etag = f'"{hashlib.md5(raw).hexdigest()[:16]}"'
    OVERVIEW_CACHE["raw"] = raw
    OVERVIEW_CACHE["gz"] = gz
    OVERVIEW_CACHE["etag"] = etag


def run_poll_once() -> List[Dict[str, Any]]:
    global LAST_POLL_TS, LAST_POLL_DURATION_MS, POLL_IN_PROGRESS
    with STATE_LOCK:
        if POLL_IN_PROGRESS:
            return list(LIVE_STATE.values())
        POLL_IN_PROGRESS = True

    t0 = time.time()
    try:
        results: List[Optional[Dict[str, Any]]] = [None] * len(NODES)
        threads = []

        def worker(idx: int, n: Dict[str, Any]) -> None:
            results[idx] = poll_node(n)

        for i, node in enumerate(NODES):
            t = threading.Thread(target=worker, args=(i, node), daemon=True)
            t.start()
            threads.append(t)
        for t in threads:
            t.join(timeout=20)

        valid_results = [r for r in results if r is not None]
        if valid_results:
            persist_poll_results(valid_results)
            with STATE_LOCK:
                for r in valid_results:
                    LIVE_STATE[r["id"]] = r
                LAST_POLL_TS = time.time()
                LAST_POLL_DURATION_MS = int(round((LAST_POLL_TS - t0) * 1000))
                rebuild_overview_cache()
                METRICS_CACHE.clear()
        return valid_results
    finally:
        with STATE_LOCK:
            POLL_IN_PROGRESS = False


def poller_loop(stop_event: threading.Event) -> None:
    while not stop_event.is_set():
        try:
            run_poll_once()
        except Exception as exc:
            sys.stderr.write(f"[poller] error: {exc}\n")
            sys.stderr.flush()
        stop_event.wait(POLL_INTERVAL)


def downsample_rows(rows: List[Dict[str, Any]], max_points: int = 180) -> List[Dict[str, Any]]:
    if len(rows) <= max_points:
        return rows
    step = len(rows) / float(max_points)
    out = []
    idx = 0.0
    while int(idx) < len(rows):
        out.append(rows[int(idx)])
        idx += step
    if out[-1] != rows[-1]:
        out.append(rows[-1])
    return out


class SparkMonitorHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def setup(self) -> None:
        super().setup()
        try:
            self.connection.settimeout(15.0)
        except Exception:
            pass

    def log_message(self, format: str, *args: Any) -> None:
        pass

    def _accepts_gzip(self) -> bool:
        ae = self.headers.get("Accept-Encoding", "")
        return "gzip" in ae.lower()

    def _send_bytes(
        self,
        raw: bytes,
        gz: Optional[bytes],
        content_type: str,
        status: int = 200,
        cache_control: str = "no-store",
        etag: str = "",
    ) -> None:
        if etag and self.headers.get("If-None-Match") == etag:
            self.send_response(HTTPStatus.NOT_MODIFIED)
            self.send_header("ETag", etag)
            self.send_header("Cache-Control", cache_control)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        use_gz = gz is not None and self._accepts_gzip() and len(raw) >= 512
        body = gz if use_gz else raw
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        if use_gz:
            self.send_header("Content-Encoding", "gzip")
            self.send_header("Vary", "Accept-Encoding")
        if etag:
            self.send_header("ETag", etag)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", cache_control)
        self.end_headers()
        self.wfile.write(body)

    def _send_json(self, payload: Any, status: int = 200) -> None:
        raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        gz = gzip.compress(raw, compresslevel=5) if len(raw) >= 512 else None
        self._send_bytes(raw, gz, "application/json; charset=utf-8", status=status)

    def _read_json_body(self) -> Dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0") or "0")
        if length <= 0 or length > 1024 * 1024:
            return {}
        raw = self.rfile.read(length)
        return json.loads(raw.decode("utf-8"))

    def do_GET(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        qs = urllib.parse.parse_qs(parsed.query)

        if path == "/healthz":
            with STATE_LOCK:
                online_cnt = sum(1 for n in NODES if (LIVE_STATE.get(n["id"]) or {}).get("online"))
                last_p = int(LAST_POLL_TS)
                poll_ms = LAST_POLL_DURATION_MS
            self._send_json(
                {
                    "ok": True,
                    "uptime_s": int(time.time() - SERVER_START_TS),
                    "last_poll_ts": last_p,
                    "poll_ms": poll_ms,
                    "nodes_online": online_cnt,
                    "nodes_total": len(NODES),
                }
            )
            return

        if path == "/" or path == "/index.html":
            index_path = os.path.join(STATIC_DIR, "index.html")
            if not os.path.isfile(index_path):
                self._send_json({"error": "index.html missing"}, 404)
                return
            st = os.stat(index_path)
            sig = (st.st_mtime_ns, st.st_size)
            with STATE_LOCK:
                if STATIC_CACHE["sig"] != sig:
                    with open(index_path, "rb") as f:
                        raw = f.read()
                    STATIC_CACHE["raw"] = raw
                    STATIC_CACHE["gz"] = gzip.compress(raw, compresslevel=6)
                    STATIC_CACHE["etag"] = f'"{hashlib.md5(raw).hexdigest()[:16]}"'
                    STATIC_CACHE["sig"] = sig
                raw = STATIC_CACHE["raw"]
                gz = STATIC_CACHE["gz"]
                etag = STATIC_CACHE["etag"]
            self._send_bytes(raw, gz, "text/html; charset=utf-8", cache_control="no-cache", etag=etag)
            return

        if path == "/api/overview":
            with STATE_LOCK:
                if not OVERVIEW_CACHE["raw"]:
                    rebuild_overview_cache()
                raw = OVERVIEW_CACHE["raw"]
                gz = OVERVIEW_CACHE["gz"]
                etag = OVERVIEW_CACHE["etag"]
            self._send_bytes(raw, gz, "application/json; charset=utf-8", cache_control="no-cache", etag=etag)
            return

        if path == "/api/metrics":
            hours = round(max(0.25, min(168.0, float(qs.get("hours", ["6"])[0]))), 2)
            now_f = time.time()
            with STATE_LOCK:
                cached = METRICS_CACHE.get(hours)
                if cached and (now_f - cached["ts"]) < 30.0:
                    raw, gz, etag = cached["raw"], cached["gz"], cached["etag"]
                    self._send_bytes(raw, gz, "application/json; charset=utf-8", cache_control="no-cache", etag=etag)
                    return

            since_ts = int(now_f - hours * 3600)
            conn = get_db()
            out: Dict[str, List[Dict[str, Any]]] = {}
            for n in NODES:
                rows = conn.execute(
                    """
                    SELECT ts, online, gpu_temp, gpu_util, gpu_power, gpu_mem_mib,
                           cpu_temp, load_1m, mem_total_mib, mem_used_mib
                    FROM samples
                    WHERE node_id = ? AND ts >= ?
                    ORDER BY ts ASC
                    """,
                    (n["id"], since_ts),
                ).fetchall()
                out[n["id"]] = downsample_rows([dict(r) for r in rows], 160)
            conn.close()
            raw = json.dumps({"hours": hours, "series": out}, ensure_ascii=False).encode("utf-8")
            gz = gzip.compress(raw, compresslevel=5)
            etag = f'"{hashlib.md5(raw).hexdigest()[:16]}"'
            with STATE_LOCK:
                METRICS_CACHE[hours] = {"ts": now_f, "raw": raw, "gz": gz, "etag": etag}
            self._send_bytes(raw, gz, "application/json; charset=utf-8", cache_control="no-cache", etag=etag)
            return

        if path == "/api/sessions":
            node = (qs.get("node", [""])[0] or "").strip()
            category = (qs.get("category", [""])[0] or "").strip()
            q = (qs.get("q", [""])[0] or "").strip().lower()
            limit = min(300, max(1, int(qs.get("limit", ["120"])[0])))

            clauses = []
            params: List[Any] = []
            if node:
                clauses.append("node_id = ?")
                params.append(node)
            if category:
                clauses.append("category = ?")
                params.append(category)
            if q:
                clauses.append("(lower(title) LIKE ? OR lower(engine) LIKE ? OR lower(detail) LIKE ? OR lower(notes) LIKE ? OR lower(tags) LIKE ?)")
                like = f"%{q}%"
                params.extend([like, like, like, like, like])

            where_sql = ("WHERE " + " AND ".join(clauses)) if clauses else ""
            conn = get_db()
            rows = conn.execute(
                f"""
                SELECT * FROM sessions
                {where_sql}
                ORDER BY CASE WHEN status = 'running' THEN 0 ELSE 1 END, started_at DESC
                LIMIT ?
                """,
                params + [limit],
            ).fetchall()
            conn.close()
            self._send_json({"sessions": [dict(r) for r in rows]})
            return

        if path == "/api/schedules":
            conn = get_db()
            rows = conn.execute(
                """
                SELECT * FROM schedules
                ORDER BY
                    CASE status
                        WHEN 'in_progress' THEN 0
                        WHEN 'planned' THEN 1
                        WHEN 'done' THEN 2
                        ELSE 3
                    END,
                    scheduled_start ASC
                """
            ).fetchall()
            conn.close()
            self._send_json({"schedules": [dict(r) for r in rows]})
            return

        self._send_json({"error": "Not found"}, 404)

    def do_POST(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path

        if path == "/api/poll":
            run_poll_once()
            self._send_json({"ok": True, "ts": int(time.time())})
            return

        if path == "/api/sessions":
            try:
                body = self._read_json_body()
            except Exception:
                self._send_json({"error": "Invalid JSON"}, 400)
                return
            title = (body.get("title") or "").strip()
            if not title:
                self._send_json({"error": "title is required"}, 400)
                return
            node_id = (body.get("node_id") or "sp1").strip()
            category = (body.get("category") or "other").strip()
            engine = (body.get("engine") or "").strip()
            detail = (body.get("detail") or "").strip()
            tags = (body.get("tags") or "").strip()
            notes = (body.get("notes") or "").strip()
            status = (body.get("status") or "completed").strip()
            now_ts = int(time.time())
            started_at = int(body.get("started_at") or now_ts)
            ended_at = body.get("ended_at")
            if status == "completed" and not ended_at:
                ended_at = now_ts

            conn = get_db()
            with conn:
                cur = conn.execute(
                    """
                    INSERT INTO sessions (
                        fingerprint, node_id, category, title, engine, detail,
                        started_at, last_seen_at, ended_at, status,
                        tags, notes, source
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'manual')
                    """,
                    (
                        f"manual:{now_ts}",
                        node_id,
                        category,
                        title,
                        engine,
                        detail,
                        started_at,
                        now_ts,
                        ended_at,
                        status,
                        tags,
                        notes,
                    ),
                )
                row = conn.execute("SELECT * FROM sessions WHERE id = ?", (cur.lastrowid,)).fetchone()
            conn.close()
            self._send_json({"session": dict(row)}, 201)
            return

        if path == "/api/schedules":
            try:
                body = self._read_json_body()
            except Exception:
                self._send_json({"error": "Invalid JSON"}, 400)
                return
            title = (body.get("title") or "").strip()
            scheduled_start = (body.get("scheduled_start") or "").strip()
            if not title or not scheduled_start:
                self._send_json({"error": "title and scheduled_start are required"}, 400)
                return
            node_id = (body.get("node_id") or "any").strip()
            category = (body.get("category") or "llm").strip()
            estimated_hours = float(body.get("estimated_hours") or 2.0)
            est_mem_gb = float(body.get("est_mem_gb") or 0.0)
            status = (body.get("status") or "planned").strip()
            notes = (body.get("notes") or "").strip()
            now_ts = int(time.time())

            conn = get_db()
            with conn:
                cur = conn.execute(
                    """
                    INSERT INTO schedules (
                        title, node_id, category, scheduled_start,
                        estimated_hours, est_mem_gb, status, notes, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (title, node_id, category, scheduled_start, estimated_hours, est_mem_gb, status, notes, now_ts),
                )
                row = conn.execute("SELECT * FROM schedules WHERE id = ?", (cur.lastrowid,)).fetchone()
            conn.close()
            self._send_json({"schedule": dict(row)}, 201)
            return

        self._send_json({"error": "Not found"}, 404)

    def do_PATCH(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path

        m_sess = re.match(r"^/api/sessions/(\d+)$", path)
        if m_sess:
            sid = int(m_sess.group(1))
            try:
                body = self._read_json_body()
            except Exception:
                self._send_json({"error": "Invalid JSON"}, 400)
                return
            allowed = ("title", "category", "engine", "detail", "tags", "notes", "status")
            sets = []
            params: List[Any] = []
            for k in allowed:
                if k in body:
                    sets.append(f"{k} = ?")
                    params.append(body[k])
            if body.get("status") == "completed":
                sets.append("ended_at = COALESCE(ended_at, ?)")
                params.append(int(time.time()))
            if not sets:
                self._send_json({"error": "No fields to update"}, 400)
                return
            conn = get_db()
            with conn:
                conn.execute(f"UPDATE sessions SET {', '.join(sets)} WHERE id = ?", params + [sid])
                row = conn.execute("SELECT * FROM sessions WHERE id = ?", (sid,)).fetchone()
            conn.close()
            if not row:
                self._send_json({"error": "Not found"}, 404)
                return
            self._send_json({"session": dict(row)})
            return

        m_sched = re.match(r"^/api/schedules/(\d+)$", path)
        if m_sched:
            sid = int(m_sched.group(1))
            try:
                body = self._read_json_body()
            except Exception:
                self._send_json({"error": "Invalid JSON"}, 400)
                return
            allowed = ("title", "node_id", "category", "scheduled_start", "estimated_hours", "est_mem_gb", "status", "notes")
            sets = []
            params = []
            for k in allowed:
                if k in body:
                    sets.append(f"{k} = ?")
                    params.append(body[k])
            if not sets:
                self._send_json({"error": "No fields to update"}, 400)
                return
            conn = get_db()
            with conn:
                conn.execute(f"UPDATE schedules SET {', '.join(sets)} WHERE id = ?", params + [sid])
                row = conn.execute("SELECT * FROM schedules WHERE id = ?", (sid,)).fetchone()
            conn.close()
            if not row:
                self._send_json({"error": "Not found"}, 404)
                return
            self._send_json({"schedule": dict(row)})
            return

        self._send_json({"error": "Not found"}, 404)

    def do_DELETE(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path

        m_sess = re.match(r"^/api/sessions/(\d+)$", path)
        if m_sess:
            sid = int(m_sess.group(1))
            conn = get_db()
            with conn:
                conn.execute("DELETE FROM sessions WHERE id = ?", (sid,))
            conn.close()
            self._send_json({"ok": True})
            return

        m_sched = re.match(r"^/api/schedules/(\d+)$", path)
        if m_sched:
            sid = int(m_sched.group(1))
            conn = get_db()
            with conn:
                conn.execute("DELETE FROM schedules WHERE id = ?", (sid,))
            conn.close()
            self._send_json({"ok": True})
            return

        self._send_json({"error": "Not found"}, 404)


def main() -> None:
    init_db()
    stop_event = threading.Event()

    poller_thread = threading.Thread(target=poller_loop, args=(stop_event,), daemon=True)
    poller_thread.start()

    server = ThreadingHTTPServer((HOST, PORT), SparkMonitorHandler)
    server.daemon_threads = True

    def handle_sig(signum: int, _frame: Any) -> None:
        stop_event.set()
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, handle_sig)
    signal.signal(signal.SIGINT, handle_sig)

    sys.stdout.write(f"[spark-monitor] listening on http://{HOST}:{PORT} (poll={POLL_INTERVAL}s)\n")
    sys.stdout.flush()
    try:
        server.serve_forever()
    finally:
        stop_event.set()
        server.server_close()


if __name__ == "__main__":
    main()
