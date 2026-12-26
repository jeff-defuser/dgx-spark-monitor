#!/usr/bin/env python3
"""
Monitor All (formerly DGX Spark Monitor) - Lightweight NAS/Linux-hosted monitor, experiment history, and schedule server.
Zero external dependencies (Python 3.8+ standard library + SQLite3).
Polls NVIDIA DGX Spark nodes, a VPS, and an ASUS router over SSH (LAN with automatic Tailscale failover for Sparks).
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

VPS_CFG: Dict[str, Any] = CFG.get("vps") if isinstance(CFG.get("vps"), dict) else {}
ROUTER_CFG: Dict[str, Any] = VPS_CFG.get("router") if isinstance(VPS_CFG.get("router"), dict) else {}
VPS_PROBE_CMD = str(VPS_CFG.get("probe_cmd", "/usr/local/lib/vps-monitor-probe.sh"))
ROUTER_PROBE_CMD = "router-monitor-probe"

VLLM_METRIC_REGEX = (
    "^(vllm|tensorfold):("
    "num_requests_running|"
    "num_requests_waiting|"
    "kv_cache_usage_perc|"
    "prefix_cache_queries_total|"
    "prefix_cache_hits_total|"
    "prompt_tokens_total|"
    "generation_tokens_total|"
    "generation_tokens_running|"
    "filling_prompt_tokens_left|"
    "spec_decode_num_drafts_total|"
    "spec_decode_num_draft_tokens_total|"
    "spec_decode_num_accepted_tokens_total|"
    "time_to_first_token_seconds_sum|"
    "time_to_first_token_seconds_count|"
    "inter_token_latency_seconds_sum|"
    "inter_token_latency_seconds_count|"
    "request_prefill_kv_computed_tokens_sum|"
    "request_prefill_kv_computed_tokens_count|"
    "e2e_request_latency_seconds_count|"
    "decode_rounds_total|"
    "scheduler_tokens_total|"
    "request_decode_seconds_sum|"
    "request_latency_seconds_sum|"
    "request_latency_seconds_count|"
    "device_memory_bytes|"
    "device_memory_peak_bytes|"
    "pinned_memory_bytes|"
    "lanes|"
    "engine_parked|"
    "preemptions_total|"
    "requests_requeued_total|"
    "background_yields_total|"
    "restore_fallbacks_total|"
    "prompt_cache_lost_tokens_total|"
    "request_refusals_total|"
    "request_failures_total|"
    "client_disconnections_total|"
    "waiting_prompt_tokens|"
    "request_time_per_output_token_seconds_sum|"
    "request_time_per_output_token_seconds_count|"
    "prompt_tokens_cached_total|"
    "server_info"
    ")(\\s|$|\\{)"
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
    "echo '===CPU==='; head -n 1 /proc/stat; "
    "echo '===GPU==='; nvidia-smi --query-gpu=name,temperature.gpu,utilization.gpu,power.draw,clocks.gr --format=csv,noheader,nounits 2>/dev/null || true; "
    "echo '===GPU_APPS==='; nvidia-smi --query-compute-apps=pid,process_name,used_memory --format=csv,noheader,nounits 2>/dev/null || true; "
    "echo '===MEM==='; free -m; "
    "echo '===DISK==='; df -BG / | tail -n 1; "
    "echo '===THERMAL==='; for z in /sys/class/thermal/thermal_zone*/temp; do [ -r \"$z\" ] && cat \"$z\"; done 2>/dev/null || true; "
    "echo '===DOCKER==='; docker ps --format '{{.Names}}\t{{.Image}}\t{{.Status}}\t{{.RunningFor}}' 2>/dev/null || true; "
    "echo '===LLM_KV==='; docker inspect --format '{{range .Config.Env}}{{println .}}{{end}}' $(docker ps -q 2>/dev/null) 2>/dev/null | grep -E '^TF_DSV41_(CONTEXT|POOL_TOKENS)=' | sort -u; "
    "echo '===PROCS==='; ps -eo pid,pcpu,pmem,rss,etime,args --sort=-rss | head -n 45; "
    "echo '===VLLM_METRICS==='; "
    "mkey=''; for kf in \"$HOME/.local/state/dsv41-tf-surgical/api-key\" \"$HOME/.local/state/dsv41-surgical-v3/api-key\" \"$HOME/.config/dsv41-tf/api-key\"; do if [ -r \"$kf\" ]; then mkey=$(tr -d '\\r\\n' < \"$kf\" 2>/dev/null); break; fi; done; "
    "vports=$(ps -eo args 2>/dev/null | awk '/[v]llm serve|[v]llm\\.entrypoints|[t]ensorfold[^ ]* serve/ {for(i=1;i<=NF;i++){if($i==\"--port\" && (i+1)<=NF && $(i+1) ~ /^[0-9]+$/) print $(i+1); else if($i ~ /^--port=[0-9]+$/) {sub(/^--port=/,\"\",$i); print $i}}}'); "
    "seen=''; "
    "for p in $vports 18402 18401 18400 18301 8000 8001 30000; do "
    "  case \" $seen \" in *\" $p \"*) continue ;; esac; "
    "  seen=\"$seen $p\"; "
    "  if [ -n \"$mkey\" ]; then out=$(curl -sS -m 2 -H \"Authorization: Bearer $mkey\" http://127.0.0.1:$p/metrics 2>/dev/null); else out=$(curl -sS -m 2 http://127.0.0.1:$p/metrics 2>/dev/null); fi; "
    "  if printf '%s\\n' \"$out\" | grep -Eq '^(vllm|tensorfold):'; then echo \"PORT:$p\"; printf '%s\\n' \"$out\" | grep -E '" + VLLM_METRIC_REGEX + "'; if [ -n \"$mkey\" ]; then out2=$(curl -sS -m 2 -H \"Authorization: Bearer $mkey\" http://127.0.0.1:$p/ 2>/dev/null); else out2=$(curl -sS -m 2 http://127.0.0.1:$p/ 2>/dev/null); fi; echo \"LIVE:$out2\"; break; fi; "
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
NODE_CPU_PREV: Dict[str, Dict[str, Any]] = {}
LAST_POLL_TS: float = 0.0
LAST_POLL_DURATION_MS: int = 0
POLL_IN_PROGRESS = False

# Pre-serialized response caches
OVERVIEW_CACHE: Dict[str, Any] = {"raw": b"", "gz": b"", "etag": ""}
METRICS_CACHE: Dict[float, Dict[str, Any]] = {}
STATIC_CACHE: Dict[str, Any] = {"sig": None, "raw": b"", "gz": b"", "etag": ""}

# --- VPS + ASUS router probe state ---
VPS_LIVE: Dict[str, Any] = {}
ROUTER_LIVE: Dict[str, Any] = {}
VPS_PREV_RAW: Dict[str, Any] = {}
VPS_LAST_POLL_TS: float = 0.0
VPS_LAST_DURATION_MS: int = 0
VPS_POLL_IN_PROGRESS = False
VPS_METRICS_CACHE: Dict[float, Dict[str, Any]] = {}

# --- Cluster mode switching (systemd user services on the Sparks) ---
CLUSTER_MODE_HEAD_NODE = "sp2"    # ASUS Spark: rank 0 / API host (dsv41 :18402, qwen4 :18301)
CLUSTER_MODE_WORKER_NODE = "sp1"  # MSI Spark: rank 1 + vision sidecar
CLUSTER_MODES: Dict[str, Dict[str, Any]] = {
    "dsv41-tf": {
        "label": "Two Sparks · DeepSeek V4.1 Flash (TensorFold TP=2)",
        "head": "dsv41-tf-rank0.service",
        "worker": "dsv41-tf-rank1.service",
    },
    "qwen4": {
        "label": "One Spark · Qwen4-35B-A3B (solo on ASUS :18301)",
        "head": "qwen4-35b-fp8.service",
        "worker": "",
    },
}
CLUSTER_MODE_STOP_UNITS: Dict[str, List[str]] = {
    "sp1": ["dsv41-tf-rank1.service", "dsv41-surgical-v3-rank1.service"],
    "sp2": ["dsv41-tf-rank0.service", "dsv41-surgical-v3-rank0.service", "qwen4-35b-fp8.service"],
}
CLUSTER_MODE_ACTIVE_UNITS: Dict[str, List[str]] = {
    "sp1": ["dsv41-tf-rank1.service", "dsv41-surgical-v3-rank1.service"],
    "sp2": ["dsv41-tf-rank0.service", "dsv41-surgical-v3-rank0.service", "qwen4-35b-fp8.service"],
}
MODE_SWITCH: Dict[str, Any] = {
    "running": False, "done": True, "mode": None, "started_ts": 0.0,
    "steps": [], "error": None, "result": None,
}
ABLIT_UNITS: Dict[str, str] = {
    "sp1": "dsv41-tf-rank1.service",
    "sp2": "dsv41-tf-rank0.service",
}
ABLIT_SWITCH: Dict[str, Any] = {
    "running": False, "done": True, "enabled": None, "started_ts": 0.0,
    "steps": [], "error": None, "result": None,
}
MODE_LOCK = threading.Lock()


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
                cpu_pct REAL,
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

            CREATE TABLE IF NOT EXISTS vps_samples (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts INTEGER NOT NULL,
                online INTEGER NOT NULL,
                cpu_pct REAL,
                load_1m REAL,
                mem_used_kb REAL,
                mem_total_kb REAL,
                mem_avail_kb REAL,
                swap_used_kb REAL,
                swap_total_kb REAL,
                disk_used_b REAL,
                disk_size_b REAL,
                disk_used_pct REAL,
                disk_read_bps REAL,
                disk_write_bps REAL,
                net_rx_bps REAL,
                net_tx_bps REAL,
                net_rx_bytes REAL,
                net_tx_bytes REAL,
                xray_running INTEGER,
                xray_restarts INTEGER,
                xray_conns INTEGER,
                xray_conns_v6 INTEGER,
                xray_cpu_pct REAL,
                xray_rss_kb REAL,
                xray_uptime_s REAL,
                xray_dns_errs INTEGER,
                router_online INTEGER,
                router_uptime_s REAL,
                router_load_1m REAL,
                router_mem_used_kb REAL,
                router_mem_total_kb REAL,
                ping4_ms REAL,
                ping6_ms REAL,
                fancyss_enabled INTEGER,
                fancyss_node_id TEXT,
                fancyss_node_name TEXT,
                fancyss_failover INTEGER,
                fancyss_backup_id TEXT,
                fancyss_backup_name TEXT,
                fancyss_health_age_s REAL,
                health_foreign4_ok INTEGER,
                health_foreign4_ms REAL,
                health_foreign6_ok INTEGER,
                health_foreign6_ms REAL,
                health_china_ok INTEGER,
                health_china_ms REAL,
                ssh_events_1h INTEGER,
                ssh_events_24h INTEGER,
                ssh_ips_1h INTEGER,
                ssh_ips_24h INTEGER,
                ssh_users_24h INTEGER,
                f2b_active INTEGER,
                f2b_currently_failed INTEGER,
                f2b_total_failed INTEGER,
                f2b_currently_banned INTEGER,
                f2b_total_banned INTEGER
            );
            CREATE INDEX IF NOT EXISTS idx_vps_samples_ts ON vps_samples(ts);
            """
        )
        # Migration for databases created before the SSH scanner / Fail2ban columns existed
        cols = {row["name"] for row in conn.execute("PRAGMA table_info(vps_samples)").fetchall()}
        for col_name, col_decl in (
            ("ssh_events_1h", "INTEGER"),
            ("ssh_events_24h", "INTEGER"),
            ("ssh_ips_1h", "INTEGER"),
            ("ssh_ips_24h", "INTEGER"),
            ("ssh_users_24h", "INTEGER"),
            ("f2b_active", "INTEGER"),
            ("f2b_currently_failed", "INTEGER"),
            ("f2b_total_failed", "INTEGER"),
            ("f2b_currently_banned", "INTEGER"),
            ("f2b_total_banned", "INTEGER"),
        ):
            if col_name not in cols:
                conn.execute(f"ALTER TABLE vps_samples ADD COLUMN {col_name} {col_decl}")
        # Migration for databases created before Spark CPU usage sampling existed
        sample_cols = {row["name"] for row in conn.execute("PRAGMA table_info(samples)").fetchall()}
        if "cpu_pct" not in sample_cols:
            conn.execute("ALTER TABLE samples ADD COLUMN cpu_pct REAL")
    conn.close()


def safe_float(val: str) -> Optional[float]:
    val = (val or "").strip()
    if not val or val.upper() in ("N/A", "[N/A]", "NONE", "-"):
        return None
    try:
        return float(val)
    except ValueError:
        return None


def parse_proc_stat_cpu(line: str) -> List[int]:
    """Parse the aggregate 'cpu' line from /proc/stat into tick counters."""
    parts = (line or "").split()
    if not parts or parts[0] != "cpu":
        return []
    ticks: List[int] = []
    for raw in parts[1:]:
        try:
            ticks.append(int(float(raw)))
        except ValueError:
            return []
    return ticks if len(ticks) >= 5 else []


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


def parse_vllm_metrics(
    node_id: str,
    lines: List[str],
    now_ts: float,
    kv_cfg: Optional[Dict[str, Any]] = None,
) -> Optional[Dict[str, Any]]:
    if not lines:
        return None
    port = ""
    raw_vals: Dict[str, float] = {}
    kv_stream_vals: List[float] = []
    model_name = ""
    live_status: Optional[Dict[str, Any]] = None
    for line in lines:
        line = line.strip()
        if not line:
            continue
        if line.startswith("PORT:"):
            port = line.split(":", 1)[1].strip()
            continue
        if line.startswith("LIVE:"):
            blob = line[5:].strip()
            if blob.startswith("{"):
                try:
                    live_status = json.loads(blob)
                except Exception:
                    live_status = None
            continue
        m = re.match(r"^(?:vllm|tensorfold):([a-zA-Z0-9_]+)(?:\{([^}]*)\})?\s+([0-9eE.+\-]+)$", line)
        if not m:
            continue
        metric, labels, val_s = m.group(1), m.group(2) or "", m.group(3)
        val = safe_float(val_s)
        if val is None:
            continue
        if not model_name:
            mm = re.search(r'(?:model_name|model)="([^"]+)"', labels)
            if mm:
                model_name = mm.group(1)
        # TensorFold exposes one kv_cache_usage_perc series per live stream. Each
        # series is stream tokens / stream context window, so summing the series
        # is wrong: it can exceed 100% even while the shared KV pool has room.
        if metric == "kv_cache_usage_perc":
            kv_stream_vals.append(val)
            continue
        # scheduler_tokens_total: keep per-mode buckets (prefill_compute / prefill_cache / decode)
        if metric == "scheduler_tokens_total":
            mm2 = re.search(r'mode="([^"]+)"', labels)
            key = "sched_mode_" + (mm2.group(1) if mm2 else "all")
            raw_vals[key] = raw_vals.get(key, 0.0) + val
            continue
        raw_vals[metric] = raw_vals.get(metric, 0.0) + val

    if not raw_vals and not kv_stream_vals:
        return None

    kv_pool_tokens = int(kv_cfg.get("pool_tokens") or 0) if kv_cfg else 0
    kv_context_tokens = int(kv_cfg.get("context") or 0) if kv_cfg else 0
    kv_used_tokens: Optional[int] = None
    kv_max_stream_pct: Optional[float] = None
    if kv_stream_vals:
        kv_max_stream_pct = round(max(kv_stream_vals) * 100.0, 1)
        if kv_pool_tokens > 0 and kv_context_tokens > 0:
            # Convert per-stream ratios to actual occupancy of the shared KV pool.
            kv_used_tokens = int(round(sum(kv_stream_vals) * kv_context_tokens))
            kv_cache_pct = round((kv_used_tokens / kv_pool_tokens) * 100.0, 1)
        else:
            # Without pool/context config, report the fullest stream rather than
            # adding occupancy across independent context windows.
            kv_cache_pct = round(max(kv_stream_vals) * 100.0, 1)
    else:
        kv_cache_pct = 0.0

    prev = PREV_LLM_RAW.get(node_id)
    dt = (now_ts - prev["ts"]) if prev and (now_ts > prev["ts"]) else 0.0

    def delta(key: str) -> float:
        if not prev:
            return 0.0
        cur = raw_vals.get(key, 0.0)
        old = prev["vals"].get(key, 0.0)
        return max(0.0, cur - old) if cur >= old else 0.0

    live_llm = (live_status or {}).get("live") or {}

    decode_tok_s = round(delta("generation_tokens_total") / dt, 1) if dt >= 1.0 else 0.0
    # Live decode work: tokens produced this window = finished counter growth + change in live-held tokens
    if dt >= 1.0 and prev and "generation_tokens_running" in raw_vals:
        g_cur = raw_vals.get("generation_tokens_running", 0.0)
        g_old = prev["vals"].get("generation_tokens_running", g_cur)
        work = delta("generation_tokens_total") + (g_cur - g_old)
        if work >= 0.0:
            decode_tok_s = round(work / dt, 1)
    live_decode = live_llm.get("decode_tokens_per_second")
    if isinstance(live_decode, (int, float)):
        decode_tok_s = round(float(live_decode), 1)  # engine's own live rate, as-work-happened

    prefill_tok_s = round(delta("prompt_tokens_total") / dt, 1) if dt >= 1.0 else 0.0
    live_prefill = live_llm.get("prefill_tokens_per_second")
    if isinstance(live_prefill, (int, float)):
        prefill_tok_s = round(float(live_prefill), 1)  # finished-request counters lag; engine reports live prefill

    # New-KV prefill work as it happens: scheduler tokens counted at prefill time, not at request finish
    d_new_kv = delta("sched_mode_prefill_compute")
    if d_new_kv <= 0.0:
        d_new_kv = delta("request_prefill_kv_computed_tokens_sum")
    if d_new_kv <= 0.0 and dt >= 1.0:
        d_new_kv = max(0.0, delta("prompt_tokens_total") - delta("prompt_tokens_cached_total"))
    prefill_new_kv_tok_s = round(d_new_kv / dt, 1) if dt >= 1.0 else 0.0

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

    # ITL: engine's own recommendation — decode seconds summed over generated tokens
    d_dec_s = delta("request_decode_seconds_sum")
    d_gen = delta("generation_tokens_total")
    if d_gen > 0:
        itl_ms = round((d_dec_s / d_gen) * 1000.0, 1)
    else:
        d_itl_s = delta("inter_token_latency_seconds_sum")
        d_itl_c = delta("inter_token_latency_seconds_count")
        if d_itl_c <= 0:
            d_itl_s = delta("request_time_per_output_token_seconds_sum")
            d_itl_c = delta("request_time_per_output_token_seconds_count")
        if d_itl_c > 0:
            itl_ms = round((d_itl_s / d_itl_c) * 1000.0, 1)
        elif raw_vals.get("inter_token_latency_seconds_count", 0.0) > 0:
            itl_ms = round((raw_vals.get("inter_token_latency_seconds_sum", 0.0) / raw_vals["inter_token_latency_seconds_count"]) * 1000.0, 1)
        elif raw_vals.get("request_time_per_output_token_seconds_count", 0.0) > 0:
            itl_ms = round((raw_vals.get("request_time_per_output_token_seconds_sum", 0.0) / raw_vals["request_time_per_output_token_seconds_count"]) * 1000.0, 1)
        else:
            itl_ms = None

    drafts = raw_vals.get("spec_decode_num_drafts_total", 0.0) or raw_vals.get("decode_rounds_total", 0.0)
    draft_toks = raw_vals.get("spec_decode_num_draft_tokens_total", 0.0)
    acc_toks = raw_vals.get("spec_decode_num_accepted_tokens_total", 0.0)
    spec_accept_pct = round((acc_toks / draft_toks) * 100.0, 1) if draft_toks > 0 else None
    spec_tok_per_draft = round(acc_toks / drafts, 2) if drafts > 0 else None

    # E2E latency per finished request (delta window, cumulative fallback)
    d_e2e_s = delta("request_latency_seconds_sum")
    d_e2e_c = delta("request_latency_seconds_count")
    if d_e2e_c > 0:
        e2e_avg_ms = round((d_e2e_s / d_e2e_c) * 1000.0, 1)
    elif raw_vals.get("request_latency_seconds_count", 0.0) > 0:
        e2e_avg_ms = round((raw_vals.get("request_latency_seconds_sum", 0.0) / raw_vals["request_latency_seconds_count"]) * 1000.0, 1)
    else:
        e2e_avg_ms = None

    GIB = 1024.0 ** 3
    PREV_LLM_RAW[node_id] = {"ts": now_ts, "vals": raw_vals}

    out = {
        "port": port,
        "model_alias": model_name,
        "running": int(raw_vals.get("num_requests_running", 0)),
        "waiting": int(live_llm.get("waiting", raw_vals.get("num_requests_waiting", 0))),
        "kv_cache_pct": kv_cache_pct,
        "kv_cache_used_tokens": kv_used_tokens,
        "kv_cache_pool_tokens": kv_pool_tokens or None,
        "kv_cache_context_tokens": kv_context_tokens or None,
        "kv_cache_max_stream_pct": kv_max_stream_pct,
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
        # memory / capacity
        "device_mem_gib": round(raw_vals.get("device_memory_bytes", 0.0) / GIB, 1),
        "device_mem_peak_gib": round(raw_vals.get("device_memory_peak_bytes", 0.0) / GIB, 1),
        "pinned_mem_gib": round(raw_vals.get("pinned_memory_bytes", 0.0) / GIB, 2),
        "lanes": int(raw_vals.get("lanes", 0)),
        "parked": int(raw_vals.get("engine_parked", 0)),
        "waiting_prompt_tokens": int(raw_vals.get("waiting_prompt_tokens", 0)),
        # engine health counters
        "preemptions": int(raw_vals.get("preemptions_total", 0)),
        "requeued": int(raw_vals.get("requests_requeued_total", 0)),
        "background_yields": int(raw_vals.get("background_yields_total", 0)),
        "restore_fallbacks": int(raw_vals.get("restore_fallbacks_total", 0)),
        "lost_cache_tokens": int(raw_vals.get("prompt_cache_lost_tokens_total", 0)),
        "refusals": int(raw_vals.get("request_refusals_total", 0)),
        "failures": int(raw_vals.get("request_failures_total", 0)),
        "disconnections": int(raw_vals.get("client_disconnections_total", 0)),
        "e2e_avg_ms": e2e_avg_ms,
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


def _run_ssh_cmd(node: Dict[str, Any], cmd: str, timeout: float = 30.0) -> Tuple[int, str, str]:
    """Run one command on a node via SSH (muxed), LAN first, Tailscale failover."""
    targets = []
    for ip in ((node.get("ip") or "").strip(), (node.get("ts_ip") or "").strip()):
        if ip and ip not in targets:
            targets.append(ip)
    last = (255, "", "no target")
    for idx, ip in enumerate(targets):
        sock = _ssh_mux_path(f"{node['id']}-ctl", f"c{idx}")
        base_cmd = [
            "ssh",
            "-o", "BatchMode=yes",
            "-o", "ConnectTimeout=6",
            "-o", "StrictHostKeyChecking=accept-new",
            "-o", "LogLevel=ERROR",
            "-o", "ControlMaster=auto",
            "-o", f"ControlPath={sock}",
            "-o", "ControlPersist=600",
            "-o", "ServerAliveInterval=15",
            "-o", "ServerAliveCountMax=2",
            "-i", SSH_KEY,
            f"{node['user']}@{ip}",
            cmd,
        ]
        try:
            proc = subprocess.run(
                base_cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                universal_newlines=True,
                timeout=timeout,
            )
            if proc.returncode == 0:
                return 0, proc.stdout, ""
            last = (proc.returncode, proc.stdout, (proc.stderr or "").strip()[:200])
        except Exception as exc:
            try:
                if os.path.exists(sock):
                    os.unlink(sock)
            except OSError:
                pass
            last = (255, "", str(exc)[:200])
        # Connection-level failure -> try next path; command-level failure -> stop
        if last[0] != 255:
            break
    return last


def _switch_status() -> Dict[str, Any]:
    with MODE_LOCK:
        s = dict(MODE_SWITCH)
    s["steps"] = list(MODE_SWITCH.get("steps") or [])[-30:]
    return s


def _log_step(text: str) -> None:
    with MODE_LOCK:
        MODE_SWITCH["steps"].append({"ts": int(time.time()), "text": text})


def _cluster_role_map(current: str) -> Dict[str, Dict[str, str]]:
    if current == "dsv41-tf":
        return {
            "sp2": {"role": "head", "badge": "HEAD · RANK 0", "detail": "API :18402"},
            "sp1": {"role": "worker", "badge": "WORKER · RANK 1", "detail": "vision sidecar"},
        }
    if current == "qwen4":
        return {
            "sp2": {"role": "head", "badge": "HEAD · SOLO", "detail": "API :18301"},
            "sp1": {"role": "idle", "badge": "IDLE", "detail": "not in use"},
        }
    if current == "mixed":
        return {
            "sp2": {"role": "head", "badge": "HEAD", "detail": "check unit states"},
            "sp1": {"role": "worker", "badge": "WORKER", "detail": "check unit states"},
        }
    return {}


def get_cluster_state() -> Dict[str, Any]:
    nodes = {n["id"]: n for n in NODES}
    states: Dict[str, Dict[str, str]] = {}
    for nid in (CLUSTER_MODE_WORKER_NODE, CLUSTER_MODE_HEAD_NODE):
        node = nodes.get(nid)
        units = CLUSTER_MODE_ACTIVE_UNITS.get(nid) or []
        st: Dict[str, str] = {u: "unreachable" for u in units}
        if node and units:
            cmd = "systemctl --user is-active " + " ".join(units) + " || true"
            _rc, out, _err = _run_ssh_cmd(node, cmd, timeout=10.0)
            lines = [l.strip() for l in (out or "").splitlines() if l.strip()]
            for i, u in enumerate(units):
                if i < len(lines):
                    st[u] = lines[i]
        states[nid] = st
    head_st = states.get(CLUSTER_MODE_HEAD_NODE, {})
    active_modes = [mid for mid, m in CLUSTER_MODES.items() if head_st.get(m["head"]) == "active"]
    if len(active_modes) == 1:
        current = active_modes[0]
    elif len(active_modes) > 1:
        current = "mixed"
    else:
        current = "idle"
    return {
        "current": current,
        "states": states,
        "switching": _switch_status(),
        "roles": _cluster_role_map(current),
        "head_node": CLUSTER_MODE_HEAD_NODE,
        "worker_node": CLUSTER_MODE_WORKER_NODE,
    }


def _mode_switch_worker(mode: str) -> None:
    nodes = {n["id"]: n for n in NODES}
    spec = CLUSTER_MODES[mode]
    try:
        _log_step(f"target mode: {mode} ({spec['label']})")
        for nid, units in CLUSTER_MODE_STOP_UNITS.items():
            node = nodes.get(nid)
            if not node:
                raise RuntimeError(f"node {nid} missing from config")
            _log_step(f"stopping on {nid}: " + ", ".join(u.replace(".service", "") for u in units))
            cmd = "systemctl --user stop " + " ".join(units) + " || true"
            rc, _out, err = _run_ssh_cmd(node, cmd, timeout=240.0)
            _log_step(f"stop on {nid} {'done' if rc == 0 else f'returned rc={rc}: {err[:120]}'}")
        if spec["worker"]:
            node = nodes.get(CLUSTER_MODE_WORKER_NODE)
            if not node:
                raise RuntimeError(f"node {CLUSTER_MODE_WORKER_NODE} missing from config")
            _log_step(f"starting worker on {CLUSTER_MODE_WORKER_NODE}: {spec['worker']}")
            rc, _out, err = _run_ssh_cmd(node, f"systemctl --user start {spec['worker']}", timeout=300.0)
            if rc != 0:
                raise RuntimeError(f"worker start failed rc={rc}: {err[:200]}")
            _log_step("worker unit started")
        node = nodes.get(CLUSTER_MODE_HEAD_NODE)
        if not node:
            raise RuntimeError(f"node {CLUSTER_MODE_HEAD_NODE} missing from config")
        _log_step(f"starting head on {CLUSTER_MODE_HEAD_NODE}: {spec['head']}")
        rc, _out, err = _run_ssh_cmd(node, f"systemctl --user start {spec['head']}", timeout=300.0)
        if rc != 0:
            raise RuntimeError(f"head start failed rc={rc}: {err[:200]}")
        _log_step("head unit started")
        time.sleep(3)
        st = get_cluster_state()
        with MODE_LOCK:
            MODE_SWITCH["done"] = True
            MODE_SWITCH["result"] = st["current"]
            MODE_SWITCH["error"] = None if st["current"] == mode else "verify mismatch; check node states"
        _log_step(f"switch finished: current={st['current']}")
    except Exception as exc:
        with MODE_LOCK:
            MODE_SWITCH["done"] = True
            MODE_SWITCH["error"] = str(exc)[:300]
        _log_step(f"error: {exc}")
    finally:
        with MODE_LOCK:
            MODE_SWITCH["running"] = False


# --- DeepSeek V4.1 Flash runtime abliteration toggle (TF_DSV41_ABLIT_SCALE) ---
def _ablog_step(text: str) -> None:
    with MODE_LOCK:
        ABLIT_SWITCH["steps"].append({"ts": int(time.time()), "text": text})


def _ablit_status() -> Dict[str, Any]:
    with MODE_LOCK:
        s = dict(ABLIT_SWITCH)
    s["steps"] = list(ABLIT_SWITCH.get("steps") or [])[-40:]
    return s


def _parse_float(value: Any) -> Optional[float]:
    if value is None:
        return None
    try:
        return float(str(value).strip())
    except Exception:
        return None


def _ablit_probe_cmd(unit: str) -> str:
    return (
        f'f="$HOME/.config/systemd/user/{unit}"; '
        'printf "UNIT="; sed -n "s/.*TF_DSV41_ABLIT_SCALE=\\([^ ]*\\).*/\\1/p" "$f" 2>/dev/null | tail -n1; echo; '
        'printf "RUN="; docker inspect -f "{{range .Config.Env}}{{println .}}{{end}}" dsv41-tf 2>/dev/null | sed -n "s/^TF_DSV41_ABLIT_SCALE=//p" | head -n1; echo; '
        'printf "PATH="; sed -n "s/.*TF_DSV41_ABLIT_PATH=\\([^ ]*\\).*/\\1/p" "$f" 2>/dev/null | tail -n1; echo'
    )


def _ablit_probe_node(node: Dict[str, Any], unit: str) -> Dict[str, Any]:
    rc, out, err = _run_ssh_cmd(node, _ablit_probe_cmd(unit), timeout=10.0)
    parsed: Dict[str, str] = {}
    for line in (out or "").splitlines():
        if "=" in line:
            k, v = line.split("=", 1)
            parsed[k.strip()] = v.strip()
    return {
        "rc": rc,
        "unit": _parse_float(parsed.get("UNIT")),
        "run": _parse_float(parsed.get("RUN")),
        "path": parsed.get("PATH") or "",
        "err": err or "",
    }


def _ablit_update_cmd(unit: str, value: str) -> str:
    return (
        f'f="$HOME/.config/systemd/user/{unit}"; '
        'set -e; '
        'test -f "$f"; '
        'n=$(grep -c "TF_DSV41_ABLIT_SCALE=" "$f" || true); '
        'test "$n" = "1"; '
        'grep -q "TF_DSV41_ABLIT_PATH=" "$f"; '
        '[ -f "$f.bak-ablit" ] || cp -p "$f" "$f.bak-ablit"; '
        f'sed -i "s/TF_DSV41_ABLIT_SCALE=[^ ]*/TF_DSV41_ABLIT_SCALE={value}/" "$f"; '
        'systemctl --user daemon-reload; '
        'printf "UNIT="; sed -n "s/.*TF_DSV41_ABLIT_SCALE=\\([^ ]*\\).*/\\1/p" "$f" | tail -n1; echo'
    )


def get_abliteration_state() -> Dict[str, Any]:
    nodes = {n["id"]: n for n in NODES}
    probes: Dict[str, Dict[str, Any]] = {}
    for nid, unit in ABLIT_UNITS.items():
        node = nodes.get(nid)
        if node:
            probes[nid] = _ablit_probe_node(node, unit)
        else:
            probes[nid] = {"rc": 255, "unit": None, "run": None, "path": "", "err": "missing node"}
    unit_vals = {nid: p["unit"] for nid, p in probes.items()}
    run_vals = {nid: p["run"] for nid, p in probes.items()}
    unit_on = [v is not None and v > 0.0 for v in unit_vals.values()]
    unit_off = [v is not None and v <= 0.0 for v in unit_vals.values()]
    path_ok = all(bool(probes[nid]["path"]) for nid in unit_vals)
    configured_on = all(unit_on) if unit_vals else False
    configured_off = all(unit_off) if unit_vals else False
    consistent = configured_on or configured_off
    active_mode = None
    try:
        active_mode = get_cluster_state().get("current")
    except Exception:
        pass
    pending_restart = False
    if active_mode == "dsv41-tf":
        for nid, uv in unit_vals.items():
            rv = run_vals.get(nid)
            if rv is None or uv is None or abs(rv - uv) > 1e-6:
                pending_restart = True
                break
    return {
        "enabled": configured_on,
        "configured_off": configured_off,
        "consistent": consistent,
        "mixed": not consistent,
        "unit_values": unit_vals,
        "run_values": run_vals,
        "path_ok": path_ok,
        "pending_restart": pending_restart,
        "mode": active_mode,
        "supported": path_ok and any(v is not None for v in unit_vals.values()),
        "switching": _ablit_status(),
    }


def _wait_dsv41_tf_ready(nodes: Dict[str, Dict[str, Any]], enabled: bool) -> None:
    deadline = time.time() + 420.0
    t0 = time.time()
    last_log = -20
    while time.time() < deadline:
        rc1, out1, _err1 = _run_ssh_cmd(
            nodes["sp1"], "systemctl --user is-active dsv41-tf-rank1.service || true", timeout=8.0
        )
        rc2, out2, _err2 = _run_ssh_cmd(
            nodes["sp2"],
            "systemctl --user is-active dsv41-tf-rank0.service || true; "
            "curl -s -m 3 -o /dev/null -w '%{http_code}' http://127.0.0.1:18402/health || true",
            timeout=10.0,
        )
        worker_lines = [l.strip() for l in (out1 or "").splitlines() if l.strip()]
        head_lines = [l.strip() for l in (out2 or "").splitlines() if l.strip()]
        worker_state = worker_lines[0] if worker_lines else "unknown"
        head_state = head_lines[0] if head_lines else "unknown"
        health = head_lines[1] if len(head_lines) > 1 else "000"
        if worker_state == "failed" or head_state == "failed":
            raise RuntimeError("TensorFold service failed during restart; check journalctl --user")
        if worker_state == "active" and head_state == "active" and health == "200":
            _ablog_step(f"DeepSeek ready · abliteration {'ON' if enabled else 'OFF'}")
            return
        elapsed = int(time.time() - t0)
        if elapsed - last_log >= 20:
            last_log = elapsed
            _ablog_step(
                f"waiting for model reload... {elapsed}s "
                f"(worker={worker_state}, head={head_state}, health={health})"
            )
        time.sleep(4)
    raise RuntimeError("timed out waiting for DeepSeek health after 420s")


def _abliteration_worker(enabled: bool) -> None:
    nodes = {n["id"]: n for n in NODES}
    value = "1.0" if enabled else "0"
    ok = False
    try:
        _ablog_step(f"target: abliteration {'ON' if enabled else 'OFF'} (TF_DSV41_ABLIT_SCALE={value})")
        st = get_cluster_state()
        active_mode = st.get("current")
        for nid, unit in ABLIT_UNITS.items():
            node = nodes.get(nid)
            if not node:
                raise RuntimeError(f"node {nid} missing from config")
            _ablog_step(f"updating {unit} on {nid} -> TF_DSV41_ABLIT_SCALE={value}")
            rc, out, err = _run_ssh_cmd(node, _ablit_update_cmd(unit, value), timeout=30.0)
            parsed = None
            for line in (out or "").splitlines():
                if line.startswith("UNIT="):
                    parsed = _parse_float(line.split("=", 1)[1])
            if rc != 0 or parsed is None or abs(parsed - float(value)) > 1e-6:
                raise RuntimeError(
                    f"updating {unit} on {nid} failed rc={rc}: {(err or out or '')[:200]}"
                )
            _ablog_step(f"updated {unit} on {nid}")
        if active_mode == "dsv41-tf":
            for nid in ("sp1", "sp2"):
                unit = ABLIT_UNITS[nid]
                _ablog_step(f"stopping {unit.replace('.service', '')} on {nid}...")
                rc, _out, err = _run_ssh_cmd(
                    nodes[nid], f"systemctl --user stop {unit} || true", timeout=150.0
                )
                if rc != 0:
                    raise RuntimeError(f"stop {unit} on {nid} failed: {err[:200]}")
            _ablog_step("starting worker on sp1 (MSI Spark)...")
            rc, _out, err = _run_ssh_cmd(
                nodes["sp1"],
                "systemctl --user reset-failed dsv41-tf-rank1.service 2>/dev/null || true; "
                "systemctl --user start --no-block dsv41-tf-rank1.service",
                timeout=60.0,
            )
            if rc != 0:
                raise RuntimeError(f"worker start failed rc={rc}: {err[:200]}")
            _ablog_step("starting head on sp2 (ASUS Spark)...")
            rc, _out, err = _run_ssh_cmd(
                nodes["sp2"],
                "systemctl --user reset-failed dsv41-tf-rank0.service 2>/dev/null || true; "
                "systemctl --user start --no-block dsv41-tf-rank0.service",
                timeout=60.0,
            )
            if rc != 0:
                raise RuntimeError(f"head start failed rc={rc}: {err[:200]}")
            _wait_dsv41_tf_ready(nodes, enabled)
        else:
            _ablog_step(f"mode is {active_mode}; unit files updated, restart not needed")
        ok = True
        try:
            run_poll_once()
        except Exception:
            pass
        with MODE_LOCK:
            ABLIT_SWITCH["done"] = True
            ABLIT_SWITCH["result"] = enabled
            ABLIT_SWITCH["error"] = None
    except Exception as exc:
        with MODE_LOCK:
            ABLIT_SWITCH["done"] = True
            ABLIT_SWITCH["error"] = str(exc)[:300]
        _ablog_step(f"error: {exc}")
    finally:
        with MODE_LOCK:
            ABLIT_SWITCH["running"] = False
            if not ok and ABLIT_SWITCH.get("error") is None:
                ABLIT_SWITCH["error"] = "operation failed"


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
        "cpu_pct": None,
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

    cpu_lines = [l.strip() for l in sec.get("CPU", []) if l.strip()]
    cpu_ticks = parse_proc_stat_cpu(cpu_lines[0]) if cpu_lines else []
    if cpu_ticks:
        prev_cpu = NODE_CPU_PREV.get(nid)
        if prev_cpu and 0.0 < (now_f - prev_cpu.get("ts", 0.0)) <= 900.0:
            prev_ticks = prev_cpu.get("ticks") or []
            width = min(8, len(cpu_ticks), len(prev_ticks))
            if width >= 5:
                deltas = [cpu_ticks[i] - prev_ticks[i] for i in range(width)]
                if all(v >= 0 for v in deltas):
                    total = sum(deltas)
                    idle = deltas[3] + (deltas[4] if width > 4 else 0)
                    if total > 0:
                        result["cpu_pct"] = round(max(0.0, min(100.0, 100.0 * (total - idle) / total)), 1)
        NODE_CPU_PREV[nid] = {"ts": now_f, "ticks": cpu_ticks}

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
    kv_cfg: Dict[str, int] = {}
    for line in sec.get("LLM_KV", []):
        line = line.strip()
        if line.startswith("TF_DSV41_CONTEXT="):
            v = safe_float(line.split("=", 1)[1])
            if v is not None and v > 0:
                kv_cfg["context"] = int(v)
        elif line.startswith("TF_DSV41_POOL_TOKENS="):
            v = safe_float(line.split("=", 1)[1])
            if v is not None and v > 0:
                kv_cfg["pool_tokens"] = int(v)
    has_local_llm = any(w["category"] == "llm" for w in result["workloads"])
    result["llm_metrics"] = parse_vllm_metrics(node["id"], sec.get("VLLM_METRICS", []), now_f, kv_cfg) if has_local_llm else None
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


# --- VPS + ASUS router probes ---

def _run_ssh_probe_plain(host: str, user: str, cmd: str, timeout: float = 14.0, mux_key: str = "") -> Tuple[int, str, str]:
    """Run a read-only SSH probe. Forced-command keys; muxing is optional (VPS)."""
    base_cmd = [
        "ssh", "-T",
        "-o", "BatchMode=yes",
        "-o", "PreferredAuthentications=publickey",
        "-o", "ConnectTimeout=5",
        "-o", "StrictHostKeyChecking=accept-new",
        "-o", "LogLevel=ERROR",
        "-o", "IdentitiesOnly=yes",
        "-o", "ServerAliveInterval=10",
        "-o", "ServerAliveCountMax=2",
        "-i", SSH_KEY,
    ]
    sock = ""
    if mux_key:
        sock = os.path.join(SSH_MUX_DIR, f"sm-{re.sub(r'[^a-zA-Z0-9_-]', '_', mux_key)}.sock")
        base_cmd += ["-o", "ControlMaster=auto", "-o", f"ControlPath={sock}", "-o", "ControlPersist=300"]
    else:
        base_cmd += ["-o", "ControlMaster=no", "-o", "ControlPath=none"]
    base_cmd += [f"{user}@{host}", cmd]

    attempts = 2 if mux_key else 1
    last = (255, "", "SSH probe failed")
    for attempt in range(attempts):
        try:
            proc = subprocess.run(
                base_cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                universal_newlines=True,
                timeout=timeout,
            )
            if proc.returncode == 0:
                return 0, proc.stdout, ""
            err = (proc.stderr or "SSH connection failed").strip()
            last = (proc.returncode, proc.stdout or "", err[:200])
        except subprocess.TimeoutExpired:
            last = (255, "", "SSH probe timed out")
        except Exception as exc:
            last = (255, "", str(exc)[:200])
        if mux_key and attempt == 0:
            try:
                if sock and os.path.exists(sock):
                    os.unlink(sock)
            except OSError:
                pass
            continue
    return last


def _opt_int(d: Dict[str, Any], key: str) -> Optional[int]:
    raw = str(d.get(key, "") or "").strip()
    if not raw:
        return None
    try:
        return int(float(raw))
    except Exception:
        return None


def _parse_kv_sections(raw: str) -> Dict[str, Dict[str, str]]:
    sections: Dict[str, Dict[str, str]] = {}
    current: Optional[str] = None
    for line in (raw or "").splitlines():
        s = line.strip()
        if s.startswith("===") and s.endswith("===") and len(s) > 6:
            current = s.strip("=").strip()
            sections.setdefault(current, {})
            continue
        if current is None or "=" not in s:
            continue
        key, val = s.split("=", 1)
        sections[current][key.strip()] = val.strip()
    return sections


def _counter_delta(prev: Optional[int], cur: Optional[int]) -> Optional[int]:
    if prev is None or cur is None:
        return None
    d = cur - prev
    return d if d >= 0 else None


def poll_vps() -> Dict[str, Any]:
    now = time.time()
    ts = int(now)
    result: Dict[str, Any] = {
        "id": "vps",
        "ts": ts,
        "online": False,
        "error": None,
        "hostname": "",
        "os": str(VPS_CFG.get("os") or ""),
        "kernel": "",
        "uptime_s": None,
        "load": [None, None, None],
        "nproc": None,
        "cpu_pct": None,
        "memory": {
            "total_kb": None, "used_kb": None, "avail_kb": None, "free_kb": None,
            "swap_total_kb": None, "swap_used_kb": None,
        },
        "disk": {
            "size_b": None, "used_b": None, "avail_b": None, "used_pct": None,
            "inodes_used": None, "inodes_total": None, "inodes_pct": None,
            "read_bps": None, "write_bps": None,
        },
        "net": {
            "iface": str(VPS_CFG.get("iface") or ""),
            "rx_bps": None, "tx_bps": None, "rx_bytes": None, "tx_bytes": None,
            "rx_packets": None, "tx_packets": None, "rx_errs": None, "tx_errs": None,
            "rx_drops": None, "tx_drops": None,
        },
        "xray": {
            "state": "unknown", "sub": "", "running": False, "restarts": None,
            "pid": None, "started_ts": None, "uptime_s": None, "rss_kb": None,
            "cpu_pct": None, "conns": None, "conns_v6": None, "listen": None,
            "dns_errs_1h": None,
        },
        "security": _empty_security(),
    }
    host = str(VPS_CFG.get("ssh_host") or VPS_CFG.get("ip") or "").strip()
    user = str(VPS_CFG.get("ssh_user") or "monitor").strip()
    if not host:
        result["error"] = "VPS probe host not configured"
        return result

    rc, out, err = _run_ssh_probe_plain(host, user, VPS_PROBE_CMD, timeout=14.0, mux_key="vps-monitor")
    if rc != 0 or not out.strip():
        result["error"] = err or "VPS SSH probe failed"
        return result

    kv = _parse_kv_sections(out)
    h = kv.get("HOST", {})
    m = kv.get("MEM", {})
    d = kv.get("DISK", {})
    n = kv.get("NET", {})
    x = kv.get("XRAY", {})

    now_ts = _opt_int(h, "NOW_S") or ts
    result["online"] = True
    result["hostname"] = h.get("HOSTNAME") or str(VPS_CFG.get("hostname") or "")
    result["os"] = h.get("OS") or result["os"]
    result["kernel"] = h.get("KERNEL") or ""
    result["uptime_s"] = _opt_int(h, "UPTIME_S")
    result["nproc"] = _opt_int(h, "NPROC") or 1
    load_parts = (h.get("LOAD") or "").split()
    result["load"] = [safe_float(v) for v in (load_parts + ["", "", ""])[:3]]

    mem_total = _opt_int(m, "TOTAL_KB") or 0
    mem_avail = _opt_int(m, "AVAIL_KB")
    if mem_avail is None:
        mem_avail = _opt_int(m, "FREE_KB")
    mem_used = max(0, mem_total - mem_avail) if (mem_total and mem_avail is not None) else None
    swap_total = _opt_int(m, "SWAP_TOTAL_KB") or 0
    swap_free = _opt_int(m, "SWAP_FREE_KB")
    swap_used = max(0, swap_total - swap_free) if (swap_total and swap_free is not None) else None
    result["memory"] = {
        "total_kb": mem_total or None,
        "used_kb": mem_used,
        "avail_kb": mem_avail,
        "free_kb": _opt_int(m, "FREE_KB"),
        "swap_total_kb": swap_total or None,
        "swap_used_kb": swap_used,
    }

    size_b = _opt_int(d, "SIZE_B")
    used_b = _opt_int(d, "USED_B")
    result["disk"].update({
        "size_b": size_b,
        "used_b": used_b,
        "avail_b": _opt_int(d, "AVAIL_B"),
        "used_pct": safe_float(d.get("USED_PCT", "")),
        "inodes_used": _opt_int(d, "INODES_USED"),
        "inodes_total": _opt_int(d, "INODES_TOTAL"),
        "inodes_pct": safe_float(d.get("INODES_PCT", "")),
    })

    iface = n.get("IFACE") or result["net"]["iface"] or "eth0"
    rx_bytes = _opt_int(n, "RX_BYTES")
    tx_bytes = _opt_int(n, "TX_BYTES")
    result["net"].update({
        "iface": iface,
        "rx_bytes": rx_bytes,
        "tx_bytes": tx_bytes,
        "rx_packets": _opt_int(n, "RX_PACKETS"),
        "tx_packets": _opt_int(n, "TX_PACKETS"),
        "rx_errs": _opt_int(n, "RX_ERRS"),
        "tx_errs": _opt_int(n, "TX_ERRS"),
        "rx_drops": _opt_int(n, "RX_DROPS"),
        "tx_drops": _opt_int(n, "TX_DROPS"),
    })

    active_since = _opt_int(x, "ACTIVE_SINCE")
    pid = _opt_int(x, "PID") or 0
    listen_443 = _opt_int(x, "LISTEN_443") or 0
    rss_kb = _opt_int(x, "RSS_KB")
    if rss_kb is None:
        unit_mem = _opt_int(x, "UNIT_MEM_BYTES")
        if unit_mem and unit_mem > 0:
            rss_kb = unit_mem // 1024
    state = x.get("ACTIVE_STATE") or "unknown"
    result["xray"] = {
        "state": state,
        "sub": x.get("SUB_STATE") or "",
        "running": state == "active" and pid > 0 and listen_443 > 0,
        "restarts": _opt_int(x, "NRESTARTS"),
        "pid": pid or None,
        "started_ts": active_since,
        "uptime_s": max(0, now_ts - active_since) if active_since else None,
        "rss_kb": rss_kb,
        "cpu_pct": None,
        "conns": _opt_int(x, "CONNS_443"),
        "conns_v6": _opt_int(x, "CONNS_443_V6"),
        "listen": listen_443,
        "dns_errs_1h": _opt_int(x, "DNS_ERRS_1H"),
    }

    # --- SSH scanner + Fail2ban section (from the probe's SECURITY block) ---
    sec = kv.get("SECURITY", {})
    if sec:
        sec_out = _empty_security()
        sec_out["available"] = True
        ssh_out = sec_out["ssh"]
        f2b_out = sec_out["fail2ban"]
        ssh_out["events_1h"] = _opt_int(sec, "SSH_EVENTS_1H") or 0
        ssh_out["events_24h"] = _opt_int(sec, "SSH_EVENTS_24H") or 0
        ssh_out["ips_1h"] = _opt_int(sec, "SSH_IPS_1H") or 0
        ssh_out["ips_24h"] = _opt_int(sec, "SSH_IPS_24H") or 0
        ssh_out["users_24h"] = _opt_int(sec, "SSH_USERS_24H") or 0

        def _json_val(key: str, fallback: Any) -> Any:
            try:
                v = json.loads(sec.get(key) or "")
            except Exception:
                return fallback
            return v if isinstance(v, type(fallback)) else fallback

        for item in _json_val("SSH_TOP_IPS", []):
            if isinstance(item, list) and len(item) >= 3:
                try:
                    ssh_out["top_ips"].append({
                        "ip": str(item[0]),
                        "events": int(item[1] or 0),
                        "last_ts": int(item[2] or 0),
                        "users": [u for u in str(item[3] if len(item) > 3 else "").split(",") if u],
                        "kinds": [k for k in str(item[4] if len(item) > 4 else "").split(",") if k],
                    })
                except Exception:
                    pass
        for item in _json_val("SSH_TOP_USERS", []):
            if isinstance(item, list) and len(item) >= 2:
                try:
                    ssh_out["top_users"].append({"user": str(item[0]), "count": int(item[1] or 0)})
                except Exception:
                    pass
        kinds = _json_val("SSH_KINDS", {})
        if isinstance(kinds, dict):
            ssh_out["kinds"] = {str(k): int(v or 0) for k, v in kinds.items()}

        f2b_out["active"] = (sec.get("F2B_ACTIVE") == "1")
        f2b_out["currently_failed"] = _opt_int(sec, "F2B_CURRENTLY_FAILED") or 0
        f2b_out["total_failed"] = _opt_int(sec, "F2B_TOTAL_FAILED") or 0
        f2b_out["currently_banned"] = _opt_int(sec, "F2B_CURRENTLY_BANNED") or 0
        f2b_out["total_banned"] = _opt_int(sec, "F2B_TOTAL_BANNED") or 0
        f2b_out["banned_ips"] = [str(x) for x in _json_val("F2B_BANNED", [])]
        f2b_out["maxretry"] = _opt_int(sec, "F2B_MAXRETRY")
        f2b_out["findtime_s"] = _opt_int(sec, "F2B_FINDTIME")
        f2b_out["bantime_s"] = _opt_int(sec, "F2B_BANTIME")
        f2b_out["bantime_max_s"] = _opt_int(sec, "F2B_BANTIME_MAX")
        recent = []
        for item in _json_val("F2B_RECENT", []):
            if isinstance(item, list) and len(item) >= 3:
                try:
                    recent.append({"ts": int(item[0] or 0), "action": str(item[1]), "ip": str(item[2])})
                except Exception:
                    pass
        f2b_out["recent"] = recent
        f2b_out["log_bans"] = _opt_int(sec, "F2B_LOG_BAN_COUNT") or 0
        f2b_out["log_unbans"] = _opt_int(sec, "F2B_LOG_UNBAN_COUNT") or 0
        result["security"] = sec_out

    # Rates from counter deltas
    prev = VPS_PREV_RAW
    dt = (now - prev.get("ts", 0.0)) if prev else 0.0
    if 0.0 < dt <= 900.0:
        cpu_raw = [int(float(v)) for v in (h.get("CPU_TICKS") or "").split() if re.match(r"^\d+(\.\d+)?$", v)]
        cpu_prev = prev.get("cpu_ticks") or []
        if len(cpu_raw) >= 5 and len(cpu_prev) >= 5:
            width = min(8, len(cpu_raw), len(cpu_prev))
            deltas = [cpu_raw[i] - cpu_prev[i] for i in range(width)]
            if all(v >= 0 for v in deltas):
                total = sum(deltas)
                idle = deltas[3] + (deltas[4] if width > 4 else 0)
                if total > 0:
                    result["cpu_pct"] = round(max(0.0, min(100.0, 100.0 * (total - idle) / total)), 1)

        read_s = _opt_int(d, "READ_SECTORS")
        write_s = _opt_int(d, "WRITE_SECTORS")
        dr = _counter_delta(prev.get("read_sectors"), read_s)
        dw = _counter_delta(prev.get("write_sectors"), write_s)
        if dr is not None and dw is not None:
            result["disk"]["read_bps"] = round(dr * 512.0 / dt, 1)
            result["disk"]["write_bps"] = round(dw * 512.0 / dt, 1)

        drx = _counter_delta(prev.get("rx_bytes"), rx_bytes)
        dtx = _counter_delta(prev.get("tx_bytes"), tx_bytes)
        if drx is not None and dtx is not None:
            result["net"]["rx_bps"] = round(drx / dt, 1)
            result["net"]["tx_bps"] = round(dtx / dt, 1)

        proc_ticks = _opt_int(x, "PROC_TICKS")
        clk = _opt_int(h, "CLK_TCK") or 100
        pticks_prev = prev.get("proc_ticks")
        if proc_ticks is not None and pticks_prev is not None and proc_ticks >= pticks_prev:
            pct = 100.0 * (proc_ticks - pticks_prev) / float(clk) / dt
            result["xray"]["cpu_pct"] = round(max(0.0, min(100.0 * (result["nproc"] or 1), pct)), 1)

    VPS_PREV_RAW.clear()
    VPS_PREV_RAW.update({
        "ts": now,
        "cpu_ticks": [int(float(v)) for v in (h.get("CPU_TICKS") or "").split() if re.match(r"^\d+(\.\d+)?$", v)],
        "read_sectors": _opt_int(d, "READ_SECTORS"),
        "write_sectors": _opt_int(d, "WRITE_SECTORS"),
        "rx_bytes": rx_bytes,
        "tx_bytes": tx_bytes,
        "proc_ticks": _opt_int(x, "PROC_TICKS"),
    })
    return result


def _empty_security() -> Dict[str, Any]:
    return {
        "available": False,
        "ssh": {
            "events_1h": 0, "events_24h": 0, "ips_1h": 0, "ips_24h": 0, "users_24h": 0,
            "top_ips": [], "top_users": [], "kinds": {},
        },
        "fail2ban": {
            "active": False, "currently_failed": 0, "total_failed": 0,
            "currently_banned": 0, "total_banned": 0, "banned_ips": [],
            "maxretry": None, "findtime_s": None, "bantime_s": None, "bantime_max_s": None,
            "recent": [], "log_bans": 0, "log_unbans": 0,
        },
    }


def _parse_health_value(raw: Optional[str]) -> Optional[Dict[str, Any]]:
    if not raw:
        return None
    parts = str(raw).split()
    if not parts:
        return None
    ok = parts[0] == "1"
    code = None
    if len(parts) > 1:
        try:
            code = int(float(parts[1]))
        except Exception:
            code = None
    ms = safe_float(parts[2]) if len(parts) > 2 else None
    return {"ok": ok, "code": code, "ms": ms}


def poll_router() -> Dict[str, Any]:
    now = time.time()
    ts = int(now)
    result: Dict[str, Any] = {
        "id": "router",
        "ts": ts,
        "online": False,
        "error": None,
        "model": str(ROUTER_CFG.get("model") or ROUTER_CFG.get("name") or "ASUS Router"),
        "firmware": "",
        "uptime_s": None,
        "load": [None, None, None],
        "memory": {"total_kb": None, "used_kb": None, "avail_kb": None},
        "ping4_ms": None,
        "ping6_ms": None,
        "fancyss": {
            "enabled": False, "mode": "", "node_id": "", "node_name": "", "node_server": "",
            "failover_enable": False, "failover_strategy": "", "backup_id": "", "backup_name": "",
            "xray_running": False, "xray_pid": None,
            "health_age_s": None,
            "health": {"foreign4": None, "foreign6": None, "china": None},
        },
    }
    host = str(ROUTER_CFG.get("host") or "").strip()
    user = str(ROUTER_CFG.get("user") or "").strip()
    if not host or not user:
        result["error"] = "Router probe not configured"
        return result

    rc, out, err = _run_ssh_probe_plain(host, user, ROUTER_PROBE_CMD, timeout=14.0)
    if rc != 0 or not out.strip():
        result["error"] = err or "Router SSH probe failed"
        return result

    kv = _parse_kv_sections(out)
    r = kv.get("ROUTER", {})
    f = kv.get("FANCYSS", {})
    hl = kv.get("HEALTH", {})
    pg = kv.get("PING", {})

    mem_total = _opt_int(r, "MEM_TOTAL_KB") or 0
    mem_avail = _opt_int(r, "MEM_AVAIL_KB")
    mem_used = max(0, mem_total - mem_avail) if (mem_total and mem_avail is not None) else None
    load_parts = (r.get("LOAD") or "").split()
    result.update({
        "online": True,
        "model": r.get("MODEL") or result["model"],
        "firmware": r.get("FIRMWARE") or "",
        "uptime_s": _opt_int(r, "UPTIME_S"),
        "load": [safe_float(v) for v in (load_parts + ["", "", ""])[:3]],
        "memory": {"total_kb": mem_total or None, "used_kb": mem_used, "avail_kb": mem_avail},
        "ping4_ms": safe_float(pg.get("PING4_MS", "")),
        "ping6_ms": safe_float(pg.get("PING6_MS", "")),
        "fancyss": {
            "enabled": (f.get("ENABLE") or "") == "1",
            "mode": f.get("MODE") or "",
            "node_id": f.get("NODE_ID") or "",
            "node_name": f.get("NODE_NAME") or "",
            "node_server": f.get("NODE_SERVER") or "",
            "failover_enable": (f.get("FAILOVER_ENABLE") or "") == "1",
            "failover_strategy": f.get("FAILOVER_STRATEGY") or "",
            "backup_id": f.get("BACKUP_ID") or "",
            "backup_name": f.get("BACKUP_NAME") or "",
            "xray_running": (f.get("XRAY_RUNNING") or "") == "1",
            "xray_pid": _opt_int(f, "XRAY_PID"),
            "health_age_s": safe_float(hl.get("HEALTH_AGE_S", "")),
            "health": {
                "foreign4": _parse_health_value(hl.get("HEALTH_FOREIGN4")),
                "foreign6": _parse_health_value(hl.get("HEALTH_FOREIGN6")),
                "china": _parse_health_value(hl.get("HEALTH_CHINA")),
            },
        },
    })
    return result


def persist_vps_sample() -> None:
    with STATE_LOCK:
        v = VPS_LIVE
        r = ROUTER_LIVE
    if not v:
        return
    ts = int(v.get("ts") or time.time())
    mem = v.get("memory") or {}
    disk = v.get("disk") or {}
    net = v.get("net") or {}
    xray = v.get("xray") or {}
    router_ok = bool(r and r.get("online"))
    f = (r or {}).get("fancyss") or {}
    health = f.get("health") or {}
    h4 = health.get("foreign4") or {}
    h6 = health.get("foreign6") or {}
    hc = health.get("china") or {}
    rmem = (r or {}).get("memory") or {}
    rload = (r or {}).get("load") or [None, None, None]
    sec = v.get("security") or {}
    ssh = sec.get("ssh") or {}
    f2b = sec.get("fail2ban") or {}

    row: Dict[str, Any] = {
        "ts": ts,
        "online": 1 if v.get("online") else 0,
        "cpu_pct": v.get("cpu_pct"),
        "load_1m": (v.get("load") or [None])[0],
        "mem_used_kb": mem.get("used_kb"),
        "mem_total_kb": mem.get("total_kb"),
        "mem_avail_kb": mem.get("avail_kb"),
        "swap_used_kb": mem.get("swap_used_kb"),
        "swap_total_kb": mem.get("swap_total_kb"),
        "disk_used_b": disk.get("used_b"),
        "disk_size_b": disk.get("size_b"),
        "disk_used_pct": disk.get("used_pct"),
        "disk_read_bps": disk.get("read_bps"),
        "disk_write_bps": disk.get("write_bps"),
        "net_rx_bps": net.get("rx_bps"),
        "net_tx_bps": net.get("tx_bps"),
        "net_rx_bytes": net.get("rx_bytes"),
        "net_tx_bytes": net.get("tx_bytes"),
        "xray_running": 1 if xray.get("running") else 0,
        "xray_restarts": xray.get("restarts"),
        "xray_conns": xray.get("conns"),
        "xray_conns_v6": xray.get("conns_v6"),
        "xray_cpu_pct": xray.get("cpu_pct"),
        "xray_rss_kb": xray.get("rss_kb"),
        "xray_uptime_s": xray.get("uptime_s"),
        "xray_dns_errs": xray.get("dns_errs_1h"),
        "router_online": 1 if router_ok else 0,
        "router_uptime_s": (r or {}).get("uptime_s"),
        "router_load_1m": rload[0] if rload else None,
        "router_mem_used_kb": rmem.get("used_kb"),
        "router_mem_total_kb": rmem.get("total_kb"),
        "ping4_ms": (r or {}).get("ping4_ms"),
        "ping6_ms": (r or {}).get("ping6_ms"),
        "fancyss_enabled": 1 if f.get("enabled") else 0,
        "fancyss_node_id": f.get("node_id") or "",
        "fancyss_node_name": f.get("node_name") or "",
        "fancyss_failover": 1 if f.get("failover_enable") else 0,
        "fancyss_backup_id": f.get("backup_id") or "",
        "fancyss_backup_name": f.get("backup_name") or "",
        "fancyss_health_age_s": f.get("health_age_s"),
        "health_foreign4_ok": 1 if h4.get("ok") else (0 if h4 else None),
        "health_foreign4_ms": h4.get("ms"),
        "health_foreign6_ok": 1 if h6.get("ok") else (0 if h6 else None),
        "health_foreign6_ms": h6.get("ms"),
        "health_china_ok": 1 if hc.get("ok") else (0 if hc else None),
        "health_china_ms": hc.get("ms"),
        "ssh_events_1h": ssh.get("events_1h"),
        "ssh_events_24h": ssh.get("events_24h"),
        "ssh_ips_1h": ssh.get("ips_1h"),
        "ssh_ips_24h": ssh.get("ips_24h"),
        "ssh_users_24h": ssh.get("users_24h"),
        "f2b_active": 1 if f2b.get("active") else 0,
        "f2b_currently_failed": f2b.get("currently_failed"),
        "f2b_total_failed": f2b.get("total_failed"),
        "f2b_currently_banned": f2b.get("currently_banned"),
        "f2b_total_banned": f2b.get("total_banned"),
    }
    cols = ", ".join(row.keys())
    marks = ", ".join(["?"] * len(row))
    conn = get_db()
    with conn:
        conn.execute(f"INSERT INTO vps_samples ({cols}) VALUES ({marks})", list(row.values()))
        if ts % 300 < POLL_INTERVAL:
            conn.execute("DELETE FROM vps_samples WHERE ts < ?", (ts - RETENTION_DAYS * 86400,))
    conn.close()


def run_vps_poll_once() -> None:
    global VPS_LAST_POLL_TS, VPS_LAST_DURATION_MS, VPS_POLL_IN_PROGRESS
    if not VPS_CFG:
        return
    with STATE_LOCK:
        if VPS_POLL_IN_PROGRESS:
            return
        VPS_POLL_IN_PROGRESS = True
    t0 = time.time()
    try:
        results: Dict[str, Dict[str, Any]] = {}

        def worker(key: str, fn: Any) -> None:
            try:
                results[key] = fn()
            except Exception as exc:
                results[key] = {
                    "id": key, "ts": int(time.time()), "online": False,
                    "error": str(exc)[:200],
                }

        threads = [threading.Thread(target=worker, args=("vps", poll_vps), daemon=True)]
        if ROUTER_CFG:
            threads.append(threading.Thread(target=worker, args=("router", poll_router), daemon=True))
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=16)
        with STATE_LOCK:
            if "vps" in results:
                VPS_LIVE.clear()
                VPS_LIVE.update(results["vps"])
            if "router" in results:
                ROUTER_LIVE.clear()
                ROUTER_LIVE.update(results["router"])
            VPS_LAST_POLL_TS = time.time()
            VPS_LAST_DURATION_MS = int(round((VPS_LAST_POLL_TS - t0) * 1000))
            VPS_METRICS_CACHE.clear()
        persist_vps_sample()
    finally:
        with STATE_LOCK:
            VPS_POLL_IN_PROGRESS = False


def build_vps_summary() -> Dict[str, Any]:
    now = time.time()
    with STATE_LOCK:
        vps = dict(VPS_LIVE) if VPS_LIVE else None
        router = dict(ROUTER_LIVE) if ROUTER_LIVE else None
        last_ts = int(VPS_LAST_POLL_TS)
        poll_ms = VPS_LAST_DURATION_MS
    if not vps:
        vps = {
            "id": "vps", "ts": 0, "online": False,
            "error": "Waiting for first VPS poll..." if VPS_CFG else "VPS probe not configured",
            "load": [None, None, None],
            "memory": {}, "disk": {}, "net": {},
            "xray": {"state": "unknown", "running": False},
            "security": _empty_security(),
        }
    if router is None and ROUTER_CFG:
        router = {"id": "router", "ts": 0, "online": False, "error": "Waiting for first router poll..."}

    monthly = float(VPS_CFG.get("monthly_usd") or 0.0)
    cap_hours = float(VPS_CFG.get("month_hours_cap") or 672.0)
    created_ts = int(VPS_CFG.get("created_ts") or 0)
    hourly = (monthly / cap_hours) if (monthly and cap_hours) else 0.0
    elapsed_h = max(0.0, (now - created_ts) / 3600.0) if created_ts else None
    accrued = (elapsed_h * hourly) if (elapsed_h is not None and hourly) else None
    cost = {
        "monthly_usd": monthly,
        "hourly_usd": round(hourly, 6) if hourly else None,
        "month_hours_cap": cap_hours,
        "created_ts": created_ts or None,
        "elapsed_hours": round(elapsed_h, 3) if elapsed_h is not None else None,
        "accrued_usd": round(accrued, 4) if accrued is not None else None,
        "estimated": True,
    }
    meta = {
        "name": str(VPS_CFG.get("name") or "Seoul VPS"),
        "provider": str(VPS_CFG.get("provider") or "Vultr"),
        "region": str(VPS_CFG.get("region") or ""),
        "plan": str(VPS_CFG.get("plan") or ""),
        "os": str(VPS_CFG.get("os") or ""),
        "ip": str(VPS_CFG.get("ip") or ""),
        "ipv6": str(VPS_CFG.get("ipv6") or ""),
        "iface": str(VPS_CFG.get("iface") or ""),
        "router_name": str(ROUTER_CFG.get("name") or "ASUS Router"),
    }
    bandwidth = {
        "plan_gb": VPS_CFG.get("bandwidth_plan_gb"),
        "pool_gb": VPS_CFG.get("bandwidth_pool_gb"),
        "overage_usd_per_gb": VPS_CFG.get("bandwidth_overage_usd_per_gb"),
    }
    return {
        "server_ts": int(now),
        "ts": last_ts,
        "poll_interval": POLL_INTERVAL,
        "poll_ms": poll_ms,
        "meta": meta,
        "vps": vps,
        "router": router,
        "cost": cost,
        "bandwidth": bandwidth,
    }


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
                    gpu_mem_mib, cpu_temp, cpu_pct, load_1m, mem_total_mib, mem_used_mib,
                    mem_avail_mib, swap_used_mib, disk_used_pct
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
                    r.get("cpu_pct"),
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
        try:
            conn.execute("PRAGMA wal_checkpoint(PASSIVE);")
        except Exception:
            pass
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
                    "cpu_pct": None,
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
            threads = [threading.Thread(target=run_poll_once, daemon=True)]
            if VPS_CFG:
                threads.append(threading.Thread(target=run_vps_poll_once, daemon=True))
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=20)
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
                vps_online = bool(VPS_LIVE.get("online"))
                router_online = bool(ROUTER_LIVE.get("online"))
                vps_last_p = int(VPS_LAST_POLL_TS)
            self._send_json(
                {
                    "ok": True,
                    "uptime_s": int(time.time() - SERVER_START_TS),
                    "last_poll_ts": last_p,
                    "poll_ms": poll_ms,
                    "nodes_online": online_cnt,
                    "nodes_total": len(NODES),
                    "vps_online": vps_online,
                    "router_online": router_online,
                    "last_vps_poll_ts": vps_last_p,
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

        if path == "/api/mode":
            self._send_json(get_cluster_state())
            return

        if path == "/api/abliteration":
            self._send_json(get_abliteration_state())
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
                           cpu_temp, cpu_pct, load_1m, mem_total_mib, mem_used_mib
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

        if path == "/api/vps/summary":
            self._send_json(build_vps_summary())
            return

        if path == "/api/vps/metrics":
            try:
                hours = round(max(0.25, min(168.0, float(qs.get("hours", ["6"])[0]))), 2)
            except Exception:
                hours = 6.0
            now_f = time.time()
            with STATE_LOCK:
                cached = VPS_METRICS_CACHE.get(hours)
                if cached and (now_f - cached["ts"]) < 30.0:
                    self._send_bytes(cached["raw"], cached["gz"], "application/json; charset=utf-8",
                                     cache_control="no-cache", etag=cached["etag"])
                    return
            since_ts = int(now_f - hours * 3600)
            conn = get_db()
            rows = conn.execute(
                """
                SELECT ts, online, cpu_pct, load_1m, mem_used_kb, mem_total_kb, disk_used_pct,
                       disk_read_bps, disk_write_bps, net_rx_bps, net_tx_bps, ping4_ms, ping6_ms,
                       health_foreign4_ok, health_foreign4_ms, health_foreign6_ok, health_foreign6_ms,
                       xray_conns, xray_conns_v6, xray_running, router_online,
                       ssh_events_1h, ssh_events_24h, ssh_ips_1h, ssh_ips_24h, ssh_users_24h,
                       f2b_active, f2b_currently_failed, f2b_total_failed,
                       f2b_currently_banned, f2b_total_banned
                FROM vps_samples
                WHERE ts >= ?
                ORDER BY ts ASC
                """,
                (since_ts,),
            ).fetchall()
            conn.close()
            rows_out = downsample_rows([dict(r) for r in rows], 180)
            raw = json.dumps({"hours": hours, "rows": rows_out}, ensure_ascii=False).encode("utf-8")
            gz = gzip.compress(raw, compresslevel=5)
            etag = f'"{hashlib.md5(raw).hexdigest()[:16]}"'
            with STATE_LOCK:
                VPS_METRICS_CACHE[hours] = {"ts": now_f, "raw": raw, "gz": gz, "etag": etag}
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
            run_vps_poll_once()
            self._send_json({"ok": True, "ts": int(time.time())})
            return

        if path == "/api/mode/set":
            try:
                body = self._read_json_body()
            except Exception:
                self._send_json({"error": "Invalid JSON"}, 400)
                return
            mode = (body.get("mode") or "").strip()
            if mode not in CLUSTER_MODES:
                self._send_json({"error": f"unknown mode, expected one of {sorted(CLUSTER_MODES)}"}, 400)
                return
            with MODE_LOCK:
                if MODE_SWITCH.get("running") or ABLIT_SWITCH.get("running"):
                    self._send_json(
                        {"error": "another cluster operation is already in progress", "switching": _switch_status()},
                        409,
                    )
                    return
                MODE_SWITCH.update(
                    {
                        "running": True, "done": False, "mode": mode,
                        "started_ts": time.time(), "steps": [],
                        "error": None, "result": None,
                    }
                )
            threading.Thread(target=_mode_switch_worker, args=(mode,), daemon=True).start()
            self._send_json({"ok": True, "switching": _switch_status()})
            return

        if path == "/api/abliteration/set":
            try:
                body = self._read_json_body()
            except Exception:
                self._send_json({"error": "Invalid JSON"}, 400)
                return
            if not isinstance(body.get("enabled"), bool):
                self._send_json({"error": "enabled must be true or false"}, 400)
                return
            enabled = body["enabled"]
            with MODE_LOCK:
                if MODE_SWITCH.get("running") or ABLIT_SWITCH.get("running"):
                    self._send_json(
                        {"error": "another cluster operation is already in progress", "switching": _ablit_status()},
                        409,
                    )
                    return
                ABLIT_SWITCH.update(
                    {
                        "running": True, "done": False, "enabled": enabled,
                        "started_ts": time.time(), "steps": [],
                        "error": None, "result": None,
                    }
                )
            threading.Thread(target=_abliteration_worker, args=(enabled,), daemon=True).start()
            self._send_json({"ok": True, "switching": _ablit_status()})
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
