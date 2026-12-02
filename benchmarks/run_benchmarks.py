import argparse
import asyncio
import csv
import json
import os
import platform
import statistics
import subprocess
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx

BENCH_DIR = Path(__file__).resolve().parent
ROOT_DIR = BENCH_DIR.parent
RESULTS_DIR = BENCH_DIR / "results"
BENCH_COMPOSE_FILE = str(BENCH_DIR / "docker-compose.bench.yml")
BENCH_PROJECT = "taskflow_bench"
BENCH_API_URL = os.getenv("BENCH_API_URL", "http://127.0.0.1:18000")
LOCUST_BIN = str(ROOT_DIR / ".venv-bench" / "bin" / "locust")


def _compose(args: list[str], env_extra: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    if env_extra:
        env.update(env_extra)
    cmd = ["docker", "compose", "-p", BENCH_PROJECT, "-f", BENCH_COMPOSE_FILE, *args]
    return subprocess.run(cmd, env=env, check=True, capture_output=True, text=True)


def capture_environment() -> dict[str, Any]:
    def _cmd(args: list[str]) -> str:
        try:
            return subprocess.run(args, capture_output=True, text=True, check=True).stdout.strip()
        except Exception:
            return "unavailable"

    cpu_model = _cmd(["sysctl", "-n", "machdep.cpu.brand_string"])
    cpu_cores = _cmd(["sysctl", "-n", "hw.ncpu"])
    mem_bytes_raw = _cmd(["sysctl", "-n", "hw.memsize"])
    mem_gb = round(int(mem_bytes_raw) / (1024**3), 2) if mem_bytes_raw.isdigit() else None
    docker_cpus = _cmd(["docker", "info", "--format", "{{.NCPU}}"])
    docker_mem_raw = _cmd(["docker", "info", "--format", "{{.MemTotal}}"])
    docker_mem_gb = round(int(docker_mem_raw) / (1024**3), 2) if docker_mem_raw.isdigit() else None
    pg_ver = _cmd(["docker", "compose", "-p", BENCH_PROJECT, "-f", BENCH_COMPOSE_FILE, "exec", "-T", "db", "postgres", "--version"])
    redis_ver = _cmd(["docker", "compose", "-p", BENCH_PROJECT, "-f", BENCH_COMPOSE_FILE, "exec", "-T", "redis", "redis-server", "--version"])
    git_sha = _cmd(["git", "rev-parse", "--short", "HEAD"])

    return {
        "os": f"{platform.system()} {platform.release()} ({platform.machine()})",
        "cpu_model": cpu_model,
        "host_cpu_cores": cpu_cores,
        "host_memory_gb": mem_gb,
        "docker_cpus": docker_cpus,
        "docker_memory_gb": docker_mem_gb,
        "python_version": platform.python_version(),
        "postgres_version": pg_ver,
        "redis_version": redis_ver,
        "git_revision": git_sha,
    }


def sample_docker_stats() -> list[dict[str, str]]:
    out = subprocess.run(
        [
            "docker",
            "stats",
            "--no-stream",
            "--format",
            "{{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}",
        ],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip().splitlines()
    rows = []
    for line in out:
        parts = line.split("\t")
        if len(parts) == 4 and BENCH_PROJECT in parts[0]:
            rows.append(
                {
                    "container": parts[0],
                    "cpu": parts[1],
                    "mem_usage": parts[2],
                    "mem_pct": parts[3],
                }
            )
    return rows


def seed_valid_jobs(count: int = 10) -> list[str]:
    job_ids: list[str] = []
    with httpx.Client(base_url=BENCH_API_URL, timeout=10.0) as client:
        for i in range(count):
            r = client.post(
                "/api/v1/jobs",
                json={"task_type": "echo", "payload": {"seed": i}},
            )
            r.raise_for_status()
            job_ids.append(str(r.json()["id"]))
    time.sleep(2.0)
    return job_ids


def parse_locust_csv(stats_csv: Path) -> dict[str, Any]:
    with stats_csv.open("r", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    agg = next((r for r in rows if r.get("Name") == "Aggregated"), rows[-1] if rows else {})
    return {
        "request_count": int(float(agg.get("Request Count", 0) or 0)),
        "failure_count": int(float(agg.get("Failure Count", 0) or 0)),
        "rps": round(float(agg.get("Requests/s", 0) or 0), 2),
        "mean_ms": round(float(agg.get("Average Response Time", 0) or 0), 2),
        "p50_ms": round(float(agg.get("50%", 0) or 0), 2),
        "p95_ms": round(float(agg.get("95%", 0) or 0), 2),
        "p99_ms": round(float(agg.get("99%", 0) or 0), 2),
    }


def run_locust_once(
    *,
    tag: str,
    workload: str,
    users: int,
    spawn_rate: int,
    run_time_s: int,
    job_ids: list[str],
    api_key: str = "",
    allow_expected_rejections: bool = False,
    wait_min: float = 0.02,
    wait_max: float = 0.08,
) -> dict[str, Any]:
    csv_prefix = RESULTS_DIR / f"locust_{tag}"
    stats_json = RESULTS_DIR / f"locust_{tag}_meta.json"
    env = os.environ.copy()
    env.update(
        {
            "BENCH_WORKLOAD": workload,
            "BENCH_API_KEY": api_key,
            "BENCH_JOB_IDS": ",".join(job_ids),
            "BENCH_WAIT_MIN": str(wait_min),
            "BENCH_WAIT_MAX": str(wait_max),
            "BENCH_ALLOW_EXPECTED_REJECTIONS": "1" if allow_expected_rejections else "0",
            "BENCH_STATS_JSON": str(stats_json),
            "BENCH_RUN_ID": uuid.uuid4().hex[:8],
        }
    )
    cmd = [
        LOCUST_BIN,
        "-f",
        str(BENCH_DIR / "locustfile.py"),
        "--headless",
        "--host",
        BENCH_API_URL,
        "-u",
        str(users),
        "-r",
        str(spawn_rate),
        "-t",
        f"{run_time_s}s",
        "--csv",
        str(csv_prefix),
        "--only-summary",
    ]
    proc = subprocess.run(cmd, env=env, check=False, capture_output=True, text=True)
    stats_csv = Path(f"{csv_prefix}_stats.csv")
    if not stats_csv.exists():
        raise RuntimeError(f"Locust failed to produce CSV (rc={proc.returncode}): {proc.stderr[-500:]}")

    summary = parse_locust_csv(stats_csv)
    meta = json.loads(stats_json.read_text(encoding="utf-8")) if stats_json.exists() else {}
    outcomes = meta.get("outcomes", {})
    accepted = int(outcomes.get("accepted", 0))
    rate_limited = int(outcomes.get("rate_limited", 0))
    queue_full = int(outcomes.get("queue_full", 0))
    unexpected = int(outcomes.get("unexpected_error", 0))
    return {
        "tag": tag,
        "workload": workload,
        "users": users,
        "run_time_s": run_time_s,
        **summary,
        "accepted_requests": accepted,
        "accepted_rps": round(accepted / run_time_s, 2) if run_time_s > 0 else 0.0,
        "rate_limited_429": rate_limited,
        "queue_full_503": queue_full,
        "unexpected_errors": unexpected,
        "status_codes": meta.get("status_codes", {}),
        "instance_counts": meta.get("instance_counts", {}),
    }


def run_api_scaling_suite(job_ids: list[str]) -> dict[str, Any]:
    results: list[dict[str, Any]] = []
    for replicas in (1, 2, 3):
        _compose(["up", "-d", "--no-build", "--scale", f"api={replicas}", "--scale", "worker=1", "api", "nginx", "scheduler", "worker"])
        # Wait until Nginx sees all `replicas` unique healthy API instances
        seen_ids: set[str] = set()
        deadline = time.monotonic() + 30.0
        with httpx.Client(base_url=BENCH_API_URL, timeout=5.0) as hc:
            while time.monotonic() < deadline and len(seen_ids) < replicas:
                for _ in range(replicas * 2):
                    r = hc.get("/health")
                    if r.status_code == 200 and r.headers.get("X-Instance-ID"):
                        seen_ids.add(r.headers["X-Instance-ID"])
                if len(seen_ids) < replicas:
                    time.sleep(1.0)
        time.sleep(2.0)

        # 5s warm-up (excluded from recorded metrics)
        run_locust_once(
            tag=f"warmup_api{replicas}",
            workload="read_job",
            users=20,
            spawn_rate=20,
            run_time_s=5,
            job_ids=job_ids,
        )

        # Moderate load: 20 users, 20s
        res_20 = run_locust_once(
            tag=f"api{replicas}_read_u20",
            workload="read_job",
            users=20,
            spawn_rate=20,
            run_time_s=20,
            job_ids=job_ids,
        )
        res_20["api_replicas"] = replicas
        results.append(res_20)
        print("API u20:", json.dumps(res_20))

        # Higher load: 60 users, 20s x 3 repetitions (median + range)
        reps = []
        for rep_idx in range(1, 4):
            r = run_locust_once(
                tag=f"api{replicas}_read_u60_r{rep_idx}",
                workload="read_job",
                users=60,
                spawn_rate=30,
                run_time_s=20,
                job_ids=job_ids,
            )
            r["api_replicas"] = replicas
            reps.append(r)
        docker_snap = sample_docker_stats()
        rps_vals = sorted(r["accepted_rps"] for r in reps)
        p95_vals = sorted(r["p95_ms"] for r in reps)
        results.append(
            {
                "tag": f"api{replicas}_read_u60_summary",
                "api_replicas": replicas,
                "workload": "read_job",
                "users": 60,
                "repetitions": 3,
                "median_accepted_rps": round(statistics.median(rps_vals), 2),
                "min_accepted_rps": rps_vals[0],
                "max_accepted_rps": rps_vals[-1],
                "median_p95_ms": round(statistics.median(p95_vals), 2),
                "runs": reps,
                "docker_stats": docker_snap,
            }
        )
        print("API u60 median:", replicas, statistics.median(rps_vals), "p95:", statistics.median(p95_vals))

        # Bounded mixed workload (70% read, 30% write): 30 users, 20s
        res_mix = run_locust_once(
            tag=f"api{replicas}_mixed_u30",
            workload="mixed",
            users=30,
            spawn_rate=15,
            run_time_s=20,
            job_ids=job_ids,
        )
        res_mix["api_replicas"] = replicas
        results.append(res_mix)
        print("API mixed u30:", json.dumps(res_mix))

    payload = {"recorded_at": datetime.now(timezone.utc).isoformat(), "results": results}
    (RESULTS_DIR / "api_scaling.json").write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return payload


def run_stress_and_spike(job_ids: list[str]) -> dict[str, Any]:
    """Run gradual ramp + sudden spike with active rate-limit and queue-capacity limits."""
    _compose(
        ["up", "-d", "--no-build", "--scale", "api=3", "--scale", "worker=1", "api", "nginx", "scheduler", "worker"],
        env_extra={
            "BENCH_RATE_LIMIT_BUCKET_CAPACITY": "150",
            "BENCH_RATE_LIMIT_REFILL_PER_SECOND": "40",
            "BENCH_MAX_OUTSTANDING_JOBS": "80",
        },
    )
    time.sleep(8.0)

    spike_res = run_locust_once(
        tag="stress_spike_u80",
        workload="mixed",
        users=80,
        spawn_rate=40,
        run_time_s=20,
        job_ids=job_ids,
        allow_expected_rejections=True,
        wait_min=0.01,
        wait_max=0.03,
    )
    stats_snap = sample_docker_stats()
    time.sleep(5.0)
    # Post-spike responsiveness check
    with httpx.Client(base_url=BENCH_API_URL, timeout=10.0) as c:
        post_spike_health = c.get("/health").status_code
        post_spike_metrics = c.get("/api/v1/metrics").json()

    # Restore high limits on bench
    _compose(
        ["up", "-d", "--no-build", "--scale", "api=2", "--scale", "worker=2", "api", "nginx", "scheduler", "worker"],
        env_extra={
            "BENCH_RATE_LIMIT_BUCKET_CAPACITY": "100000",
            "BENCH_RATE_LIMIT_REFILL_PER_SECOND": "100000",
            "BENCH_MAX_OUTSTANDING_JOBS": "5000",
        },
    )
    time.sleep(8.0)

    payload = {
        "recorded_at": datetime.now(timezone.utc).isoformat(),
        "spike_result": spike_res,
        "docker_stats": stats_snap,
        "post_spike_health_status": post_spike_health,
        "post_spike_outstanding_jobs": (post_spike_metrics.get("capacity") or {}).get("outstanding_jobs"),
    }
    (RESULTS_DIR / "stress_spike.json").write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return payload


def run_short_endurance(job_ids: list[str], duration_s: int = 300) -> dict[str, Any]:
    """Run a bounded 5-minute sustained mixed workload and sample metrics/Docker stats."""
    _compose(["up", "-d", "--no-build", "--scale", "api=2", "--scale", "worker=2", "api", "nginx", "scheduler", "worker"])
    time.sleep(8.0)

    csv_prefix = RESULTS_DIR / "locust_endurance"
    stats_json = RESULTS_DIR / "locust_endurance_meta.json"
    env = os.environ.copy()
    env.update(
        {
            "BENCH_WORKLOAD": "mixed",
            "BENCH_JOB_IDS": ",".join(job_ids),
            "BENCH_WAIT_MIN": "0.10",
            "BENCH_WAIT_MAX": "0.25",
            "BENCH_ALLOW_EXPECTED_REJECTIONS": "0",
            "BENCH_STATS_JSON": str(stats_json),
            "BENCH_RUN_ID": uuid.uuid4().hex[:8],
        }
    )
    cmd = [
        LOCUST_BIN,
        "-f",
        str(BENCH_DIR / "locustfile.py"),
        "--headless",
        "--host",
        BENCH_API_URL,
        "-u",
        "15",
        "-r",
        "5",
        "-t",
        f"{duration_s}s",
        "--csv",
        str(csv_prefix),
        "--only-summary",
    ]
    proc = subprocess.Popen(cmd, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)

    samples: list[dict[str, Any]] = []
    start_ts = time.monotonic()
    while proc.poll() is None:
        elapsed = round(time.monotonic() - start_ts, 1)
        try:
            with httpx.Client(base_url=BENCH_API_URL, timeout=5.0) as c:
                m = c.get("/api/v1/metrics").json()
            samples.append(
                {
                    "elapsed_s": elapsed,
                    "outstanding": (m.get("capacity") or {}).get("outstanding_jobs"),
                    "completed": (m.get("jobs") or {}).get("completed"),
                    "failed": (m.get("jobs") or {}).get("failed"),
                    "live_apis": len((m.get("services") or {}).get("api_instances") or []),
                    "live_workers": len((m.get("services") or {}).get("workers") or []),
                    "p95_ms": (m.get("api_traffic") or {}).get("p95_latency_ms"),
                    "docker_stats": sample_docker_stats(),
                }
            )
        except Exception as exc:
            samples.append({"elapsed_s": elapsed, "error": str(exc)})
        time.sleep(60.0)

    proc.wait(timeout=30)
    summary = parse_locust_csv(Path(f"{csv_prefix}_stats.csv"))
    meta = json.loads(stats_json.read_text(encoding="utf-8")) if stats_json.exists() else {}
    payload = {
        "recorded_at": datetime.now(timezone.utc).isoformat(),
        "duration_seconds": duration_s,
        "summary": summary,
        "outcomes": meta.get("outcomes", {}),
        "status_codes": meta.get("status_codes", {}),
        "periodic_samples": samples,
    }
    (RESULTS_DIR / "endurance.json").write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return payload


def main() -> None:
    parser = argparse.ArgumentParser(description="TaskFlow Phase 8 isolated benchmark runner")
    parser.add_argument(
        "--only",
        choices=["all", "api", "worker", "rl", "fault", "stress", "endurance"],
        default="all",
    )
    parser.add_argument("--endurance-seconds", type=int, default=300)
    args = parser.parse_args()

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    rl_keys_json = json.dumps(
        {
            "bench-tb": {"algorithm": "token_bucket", "capacity": 10, "refill_per_second": 2},
            "bench-sw": {"algorithm": "sliding_window", "window_limit": 8, "window_seconds": 4},
        }
    )

    _compose(
        ["up", "-d", "--build", "--scale", "api=1", "--scale", "worker=1"],
        env_extra={"BENCH_RATE_LIMIT_API_KEYS_JSON": rl_keys_json},
    )
    time.sleep(8.0)

    env_info = capture_environment()
    (RESULTS_DIR / "environment.json").write_text(json.dumps(env_info, indent=2), encoding="utf-8")
    job_ids = seed_valid_jobs(10)

    if args.only in ("all", "api"):
        run_api_scaling_suite(job_ids)
    if args.only in ("all", "worker"):
        from benchmarks.worker_scaling import run_all_worker_benchmarks
        asyncio.run(run_all_worker_benchmarks())
    if args.only in ("all", "rl"):
        _compose(
            ["up", "-d", "--no-build", "--scale", "api=3", "--scale", "worker=1", "api", "nginx", "scheduler", "worker"],
            env_extra={"BENCH_RATE_LIMIT_API_KEYS_JSON": rl_keys_json},
        )
        time.sleep(8.0)
        from benchmarks.rate_limiter_benchmark import run_rate_limiter_benchmarks
        asyncio.run(run_rate_limiter_benchmarks())
    if args.only in ("all", "fault"):
        from benchmarks.fault_recovery import main as fault_main
        asyncio.run(fault_main())
    if args.only in ("all", "stress"):
        run_stress_and_spike(job_ids)
    if args.only in ("all", "endurance"):
        run_short_endurance(job_ids, duration_s=args.endurance_seconds)


if __name__ == "__main__":
    main()

