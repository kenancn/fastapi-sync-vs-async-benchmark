#!/usr/bin/env python3
from __future__ import annotations

import argparse
import csv
import json
import os
import re
import subprocess
import sys
import threading
import time
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from statistics import mean, stdev
from typing import Any, Dict, List
from urllib.request import urlopen

import matplotlib
import psutil

matplotlib.use("Agg")
import matplotlib.pyplot as plt


SCRIPT_DIR = Path(__file__).resolve().parent
DEFAULT_OUTPUT_ROOT = SCRIPT_DIR / "out"

BASE_SCENARIOS = {
    "db_user": {
        "endpoints": {
            "sync": "/sync/db-user/12345",
            "async": "/async/db-user/12345",
        },
        "note": "Real DB point lookup (PostgreSQL)",
    },
    "db_search": {
        "endpoints": {
            "sync": "/sync/db-search?q=user_1&limit=20",
            "async": "/async/db-search?q=user_1&limit=20",
        },
        "note": "Real DB search query (ILIKE + ORDER + LIMIT)",
    },
    "mixed_db_cpu": {
        "endpoints": {
            "sync": "/sync/mixed?user_id=12345&iterations=12000",
            "async": "/async/mixed?user_id=12345&iterations=12000",
            "async_offload": "/async/mixed-offload?user_id=12345&iterations=12000",
        },
        "note": "Real DB + CPU hash workload",
    },
}


def get_scenarios(include_offload: bool) -> Dict[str, Dict[str, Any]]:
    out = {
        k: {"endpoints": dict(v["endpoints"]), "note": v["note"]}
        for k, v in BASE_SCENARIOS.items()
    }
    if not include_offload:
        out["mixed_db_cpu"]["endpoints"].pop("async_offload", None)
    return out


class ResourceSampler:
    def __init__(self, pid: int, interval: float = 0.2):
        self.root_proc = psutil.Process(pid)
        self.interval = interval
        self._stop = threading.Event()
        self._thread = None
        self.cpu_samples: List[float] = []
        self.mem_samples_mb: List[float] = []
        self._tracked: Dict[int, psutil.Process] = {}

    def _refresh_tracked(self) -> List[psutil.Process]:
        discovered: Dict[int, psutil.Process] = {}
        try:
            if self.root_proc.is_running():
                discovered[self.root_proc.pid] = self.root_proc
                for ch in self.root_proc.children(recursive=True):
                    discovered[ch.pid] = ch
        except psutil.Error:
            pass

        for pid, proc in discovered.items():
            if pid not in self._tracked:
                self._tracked[pid] = proc
                try:
                    proc.cpu_percent(None)
                except psutil.Error:
                    pass

        dead = []
        for pid, proc in self._tracked.items():
            try:
                if not proc.is_running():
                    dead.append(pid)
            except psutil.Error:
                dead.append(pid)
        for pid in dead:
            self._tracked.pop(pid, None)

        return list(self._tracked.values())

    def start(self):
        self._refresh_tracked()

        def _run():
            while not self._stop.is_set():
                procs = self._refresh_tracked()
                if not procs:
                    break
                cpu_total = 0.0
                mem_total = 0.0
                for p in procs:
                    try:
                        cpu_total += p.cpu_percent(None)
                        mem_total += p.memory_info().rss / (1024 * 1024)
                    except psutil.Error:
                        continue
                self.cpu_samples.append(cpu_total)
                self.mem_samples_mb.append(mem_total)
                time.sleep(self.interval)

        self._thread = threading.Thread(target=_run, daemon=True)
        self._thread.start()

    def stop(self):
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=2)

    def summary(self) -> Dict[str, float]:
        def avg(xs: List[float]) -> float:
            return mean(xs) if xs else 0.0

        return {
            "cpu_avg_pct": round(avg(self.cpu_samples), 3),
            "cpu_peak_pct": round(max(self.cpu_samples) if self.cpu_samples else 0.0, 3),
            "mem_avg_mb": round(avg(self.mem_samples_mb), 3),
            "mem_peak_mb": round(max(self.mem_samples_mb) if self.mem_samples_mb else 0.0, 3),
        }


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Real-world FastAPI sync/async benchmark runner")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8016)
    p.add_argument("--workers", type=int, default=1)
    p.add_argument("--duration", type=int, default=15)
    p.add_argument("--repeats", type=int, default=3)
    p.add_argument("--concurrency", default="10,50,100,200")
    p.add_argument("--timeout", type=int, default=30)
    p.add_argument("--hey-bin", default=str(Path.home() / "go" / "bin" / "hey"))
    p.add_argument("--python-bin", default=sys.executable)
    p.add_argument("--output-dir", default="")
    p.add_argument("--include-offload", action="store_true")
    p.add_argument("--sync-pool-min", type=int, default=1)
    p.add_argument("--sync-pool-max", type=int, default=16)
    p.add_argument("--async-pool-min", type=int, default=1)
    p.add_argument("--async-pool-max", type=int, default=16)
    return p.parse_args()


def wait_for_server(base_url: str, timeout: int = 45):
    deadline = time.time() + timeout
    last_err = None
    while time.time() < deadline:
        try:
            with urlopen(base_url + "/health", timeout=2) as r:
                if r.status == 200:
                    return
        except Exception as e:
            last_err = e
            time.sleep(0.5)
    raise RuntimeError(f"Server not ready: {last_err}")


def run_cmd_text(cmd: List[str]) -> str:
    p = subprocess.run(cmd, capture_output=True, text=True)
    return p.stdout.strip() if p.returncode == 0 else ""


def get_env_info() -> Dict[str, str]:
    info = {
        "cpu_model": run_cmd_text(["bash", "-lc", "lscpu | awk -F: '/Model name/{print $2}' | sed 's/^ *//' "] ),
        "cpu_cores": run_cmd_text(["bash", "-lc", "nproc"]),
        "ram_total": run_cmd_text(["bash", "-lc", "free -h | awk '/Mem:/{print $2}'"]),
        "os_pretty": run_cmd_text(["bash", "-lc", "grep PRETTY_NAME= /etc/os-release | cut -d= -f2- | tr -d '\"'"]),
        "kernel": run_cmd_text(["bash", "-lc", "uname -r"]),
        "python": run_cmd_text(["bash", "-lc", f"{sys.executable} --version"]),
    }
    return info


def parse_hey_output(text: str) -> Dict[str, Any]:
    def find_float(pattern: str, default: float = 0.0) -> float:
        m = re.search(pattern, text, re.I | re.M)
        return float(m.group(1)) if m else default

    total_sec = find_float(r"Total:\s*([0-9.]+)\s*secs")
    req_per_sec = find_float(r"Requests/sec:\s*([0-9.]+)")
    avg_sec = find_float(r"Average:\s*([0-9.]+)\s*secs")
    pct = r"%{1,2}"
    p50_sec = find_float(rf"50{pct}\s*in\s*([0-9.]+)\s*secs")
    p95_sec = find_float(rf"95{pct}\s*in\s*([0-9.]+)\s*secs")
    p99_sec = find_float(rf"99{pct}\s*in\s*([0-9.]+)\s*secs")

    status_counts: Dict[int, int] = {}
    error_count = 0
    section = None
    for raw in text.splitlines():
        line = raw.strip()
        if not line:
            continue
        if line.lower().startswith("status code distribution"):
            section = "status"
            continue
        if line.lower().startswith("error distribution"):
            section = "error"
            continue
        if section == "status":
            m = re.match(r"\[(\d{3})\]\s*(\d+)\s*responses", line)
            if m:
                status_counts[int(m.group(1))] = int(m.group(2))
        elif section == "error":
            m = re.match(r"\[(\d+)\]\s+", line)
            if m:
                error_count += int(m.group(1))

    total_responses = sum(status_counts.values())
    non2xx = sum(v for k, v in status_counts.items() if not (200 <= k < 300))
    attempts = total_responses + error_count
    error_rate = ((non2xx + error_count) / attempts * 100.0) if attempts else 0.0

    return {
        "total_sec": total_sec,
        "requests_per_sec": req_per_sec,
        "lat_avg_ms": avg_sec * 1000,
        "lat_p50_ms": p50_sec * 1000,
        "lat_p95_ms": p95_sec * 1000,
        "lat_p99_ms": p99_sec * 1000,
        "total_responses": total_responses,
        "non2xx": non2xx,
        "transport_errors": error_count,
        "error_rate_pct": error_rate,
        "status_counts": status_counts,
    }


def run_hey(hey_bin: str, url: str, c: int, duration: int, timeout: int) -> str:
    cmd = [hey_bin, "-z", f"{duration}s", "-c", str(c), "-t", str(timeout), url]
    p = subprocess.run(cmd, capture_output=True, text=True)
    if p.returncode != 0:
        raise RuntimeError(f"hey failed: {' '.join(cmd)}\nSTDOUT:\n{p.stdout}\nSTDERR:\n{p.stderr}")
    return p.stdout


def aggregate(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    g: Dict[tuple, List[Dict[str, Any]]] = defaultdict(list)
    for r in rows:
        g[(r["scenario"], r["mode"], r["concurrency"])].append(r)

    metrics = [
        "requests_per_sec",
        "lat_p50_ms",
        "lat_p95_ms",
        "lat_p99_ms",
        "error_rate_pct",
        "cpu_avg_pct",
        "cpu_peak_pct",
        "mem_avg_mb",
        "mem_peak_mb",
    ]

    out: List[Dict[str, Any]] = []
    for (scenario, mode, concurrency), items in g.items():
        row = {
            "scenario": scenario,
            "mode": mode,
            "concurrency": concurrency,
            "runs": len(items),
        }
        for m in metrics:
            vals = [float(x[m]) for x in items]
            row[f"{m}_mean"] = mean(vals)
            row[f"{m}_std"] = stdev(vals) if len(vals) > 1 else 0.0
        out.append(row)

    out.sort(key=lambda x: (x["scenario"], x["concurrency"], x["mode"]))
    return out


def write_csv(path: Path, rows: List[Dict[str, Any]]):
    if not rows:
        return
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)


def plot_metric(
    summary_rows: List[Dict[str, Any]],
    metric_prefix: str,
    ylabel: str,
    out_path: Path,
    scenarios: Dict[str, Dict[str, Any]],
):
    scenario_names = ["db_user", "db_search", "mixed_db_cpu"]
    fig, axes = plt.subplots(1, 3, figsize=(18, 5), constrained_layout=True)
    mode_style = {
        "sync": ("#1f77b4", "sync"),
        "async": ("#ff7f0e", "async_inline"),
        "async_offload": ("#2ca02c", "async_offload"),
    }

    for i, sc in enumerate(scenario_names):
        ax = axes[i]
        rows = [r for r in summary_rows if r["scenario"] == sc]
        present_modes = sorted(set(r["mode"] for r in rows))

        for mode in present_modes:
            color, label = mode_style.get(mode, ("#7f7f7f", mode))
            rs = sorted([r for r in rows if r["mode"] == mode], key=lambda x: x["concurrency"])
            xs = [r["concurrency"] for r in rs]
            ys = [r[f"{metric_prefix}_mean"] for r in rs]
            yerr = [r[f"{metric_prefix}_std"] for r in rs]
            ax.errorbar(xs, ys, yerr=yerr, marker="o", label=label, color=color, capsize=3)

        ax.set_title(f"{sc} ({scenarios[sc]['note']})")
        ax.set_xlabel("Concurrency")
        ax.set_ylabel(ylabel)
        ax.grid(alpha=0.25)
        ax.legend()

    fig.suptitle(f"FastAPI Real-world Sync vs Async — {ylabel}", fontsize=14)
    fig.savefig(out_path, dpi=150)
    plt.close(fig)


def build_report(
    out_dir: Path,
    summary_rows: List[Dict[str, Any]],
    env_info: Dict[str, str],
    cfg: Dict[str, Any],
):
    lines = []
    lines.append("# FastAPI Real-world Sync vs Async Benchmark Report")
    lines.append("")
    lines.append(f"Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    lines.append("")
    lines.append("## Environment")
    lines.append(f"- CPU: {env_info.get('cpu_model','')} ({env_info.get('cpu_cores','')} cores)")
    lines.append(f"- RAM: {env_info.get('ram_total','')}")
    lines.append(f"- OS: {env_info.get('os_pretty','')}")
    lines.append(f"- Kernel: {env_info.get('kernel','')}")
    lines.append(f"- Python: {env_info.get('python','')}")
    lines.append("")
    lines.append("## Benchmark Config")
    lines.append(f"- Duration per run: {cfg['duration']}s")
    lines.append(f"- Repeats: {cfg['repeats']}")
    lines.append(f"- Concurrency levels: {', '.join(map(str, cfg['concurrency']))}")
    lines.append(f"- Uvicorn workers: {cfg['workers']}")
    lines.append(f"- Include async_offload: {cfg['include_offload']}")
    lines.append(
        f"- App pool config: sync={cfg['sync_pool_min']}-{cfg['sync_pool_max']}, async={cfg['async_pool_min']}-{cfg['async_pool_max']}"
    )
    lines.append(f"- Uvicorn cmd: {cfg['uvicorn_cmd']}")
    lines.append(f"- hey template: {cfg['hey_template']}")
    lines.append("")

    lines.append("## Headline comparisons (mean across concurrencies)")
    for sc in ["db_user", "db_search", "mixed_db_cpu"]:
        rows = [r for r in summary_rows if r["scenario"] == sc]
        sync = [r for r in rows if r["mode"] == "sync"]
        async_inline = [r for r in rows if r["mode"] == "async"]
        off = [r for r in rows if r["mode"] == "async_offload"]

        if sync and async_inline:
            sr = mean([r["requests_per_sec_mean"] for r in sync])
            ar = mean([r["requests_per_sec_mean"] for r in async_inline])
            sp = mean([r["lat_p95_ms_mean"] for r in sync])
            ap = mean([r["lat_p95_ms_mean"] for r in async_inline])
            lines.append(
                f"- **{sc} async_inline vs sync**: req/s {(ar-sr)/sr*100:+.2f}%, p95 {(ap-sp)/sp*100:+.2f}%"
            )

        if sync and off:
            sr = mean([r["requests_per_sec_mean"] for r in sync])
            orr = mean([r["requests_per_sec_mean"] for r in off])
            sp = mean([r["lat_p95_ms_mean"] for r in sync])
            op = mean([r["lat_p95_ms_mean"] for r in off])
            lines.append(
                f"- **{sc} async_offload vs sync**: req/s {(orr-sr)/sr*100:+.2f}%, p95 {(op-sp)/sp*100:+.2f}%"
            )

    lines.append("")
    lines.append("## Full metrics (mean ± std)")
    lines.append("")
    lines.append("| Scenario | Mode | C | Req/s | P95 (ms) | Error (%) | CPU avg (%) | Mem peak (MB) |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|---:|")
    for r in summary_rows:
        lines.append(
            "| {scenario} | {mode} | {concurrency} | {rps:.2f} ± {rps_std:.2f} | {p95:.2f} ± {p95_std:.2f} | {err:.3f} ± {err_std:.3f} | {cpu:.2f} | {mem:.2f} |".format(
                scenario=r["scenario"],
                mode=r["mode"],
                concurrency=r["concurrency"],
                rps=r["requests_per_sec_mean"],
                rps_std=r["requests_per_sec_std"],
                p95=r["lat_p95_ms_mean"],
                p95_std=r["lat_p95_ms_std"],
                err=r["error_rate_pct_mean"],
                err_std=r["error_rate_pct_std"],
                cpu=r["cpu_avg_pct_mean"],
                mem=r["mem_peak_mb_mean"],
            )
        )

    (out_dir / "report.md").write_text("\n".join(lines), encoding="utf-8")


def main() -> int:
    args = parse_args()
    if args.sync_pool_min < 1 or args.async_pool_min < 1:
        raise ValueError("pool min values must be >= 1")
    if args.sync_pool_max < args.sync_pool_min:
        raise ValueError("sync_pool_max must be >= sync_pool_min")
    if args.async_pool_max < args.async_pool_min:
        raise ValueError("async_pool_max must be >= async_pool_min")

    concurrencies = [int(x.strip()) for x in args.concurrency.split(",") if x.strip()]
    scenarios = get_scenarios(args.include_offload)

    ts = datetime.now().strftime("%Y%m%d-%H%M%S")
    out_dir = Path(args.output_dir) if args.output_dir else DEFAULT_OUTPUT_ROOT / f"fastapi-realworld-sync-async-{ts}"
    out_dir.mkdir(parents=True, exist_ok=True)

    base_url = f"http://{args.host}:{args.port}"
    uvicorn_cmd = [
        args.python_bin,
        "-m",
        "uvicorn",
        "app:app",
        "--host",
        args.host,
        "--port",
        str(args.port),
        "--workers",
        str(args.workers),
        "--log-level",
        "warning",
    ]

    server_env = os.environ.copy()
    server_env["SYNC_POOL_MIN"] = str(args.sync_pool_min)
    server_env["SYNC_POOL_MAX"] = str(args.sync_pool_max)
    server_env["ASYNC_POOL_MIN"] = str(args.async_pool_min)
    server_env["ASYNC_POOL_MAX"] = str(args.async_pool_max)

    print("[INFO] Starting server:", " ".join(uvicorn_cmd))
    print(
        "[INFO] Pool config:",
        f"sync={args.sync_pool_min}-{args.sync_pool_max}",
        f"async={args.async_pool_min}-{args.async_pool_max}",
    )
    server = subprocess.Popen(
        uvicorn_cmd,
        cwd=str(SCRIPT_DIR),
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        env=server_env,
    )

    try:
        wait_for_server(base_url)
        print("[INFO] Server is up.")

        rows: List[Dict[str, Any]] = []
        total_runs = sum(len(cfg["endpoints"]) * len(concurrencies) * args.repeats for cfg in scenarios.values())
        idx = 0

        for scenario, cfg in scenarios.items():
            for mode, path in cfg["endpoints"].items():
                url = base_url + path

                try:
                    for _ in range(3):
                        with urlopen(url, timeout=3) as r:
                            _ = r.read()
                except Exception:
                    pass

                for c in concurrencies:
                    for rep in range(1, args.repeats + 1):
                        idx += 1
                        print(f"[RUN {idx}/{total_runs}] scenario={scenario} mode={mode} c={c} rep={rep}")

                        sampler = ResourceSampler(server.pid)
                        sampler.start()
                        t0 = time.time()
                        try:
                            hey_out = run_hey(args.hey_bin, url, c, args.duration, args.timeout)
                        finally:
                            sampler.stop()
                        t1 = time.time()

                        m = parse_hey_output(hey_out)
                        rs = sampler.summary()
                        rows.append(
                            {
                                "scenario": scenario,
                                "mode": mode,
                                "concurrency": c,
                                "repeat": rep,
                                "duration_target_sec": args.duration,
                                "duration_actual_sec": round(t1 - t0, 3),
                                **m,
                                **rs,
                                "url": url,
                            }
                        )

        write_csv(out_dir / "raw_runs.csv", rows)
        summary = aggregate(rows)
        write_csv(out_dir / "summary.csv", summary)

        plot_metric(summary, "requests_per_sec", "Throughput (req/s)", out_dir / "throughput_req_s.png", scenarios)
        plot_metric(summary, "lat_p95_ms", "P95 latency (ms)", out_dir / "latency_p95_ms.png", scenarios)
        plot_metric(summary, "error_rate_pct", "Error rate (%)", out_dir / "error_rate_pct.png", scenarios)
        plot_metric(summary, "cpu_avg_pct", "CPU avg (%)", out_dir / "cpu_avg_pct.png", scenarios)

        env_info = get_env_info()
        build_report(
            out_dir,
            summary,
            env_info,
            {
                "duration": args.duration,
                "repeats": args.repeats,
                "concurrency": concurrencies,
                "workers": args.workers,
                "include_offload": args.include_offload,
                "sync_pool_min": args.sync_pool_min,
                "sync_pool_max": args.sync_pool_max,
                "async_pool_min": args.async_pool_min,
                "async_pool_max": args.async_pool_max,
                "uvicorn_cmd": " ".join(uvicorn_cmd),
                "hey_template": "hey -z <duration>s -c <concurrency> -t <timeout> <url>",
            },
        )

        (out_dir / "env-info.json").write_text(json.dumps(env_info, indent=2), encoding="utf-8")
        print(f"[DONE] Benchmark completed. Output: {out_dir}")
        return 0

    finally:
        if server.poll() is None:
            server.terminate()
            try:
                server.wait(timeout=8)
            except subprocess.TimeoutExpired:
                server.kill()


if __name__ == "__main__":
    sys.exit(main())
