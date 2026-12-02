import json
import os
import time
from datetime import datetime, timedelta, timezone
from typing import Any

import altair as alt
import pandas as pd
import streamlit as st

try:
    from monitoring.api_client import (
        MAX_PLAYGROUND_CONCURRENCY,
        MAX_PLAYGROUND_REQUESTS,
        ApiResult,
        TaskFlowApiClient,
        run_rate_limit_burst,
    )
except ImportError:
    from api_client import (
        MAX_PLAYGROUND_CONCURRENCY,
        MAX_PLAYGROUND_REQUESTS,
        ApiResult,
        TaskFlowApiClient,
        run_rate_limit_burst,
    )

# ---------------------------------------------------------------------------
# Configuration & Constants
# ---------------------------------------------------------------------------

API_BASE_URL = os.getenv("TASKFLOW_API_URL", "http://localhost:8000")
PUBLIC_API_URL = os.getenv("TASKFLOW_PUBLIC_API_URL", "http://localhost:8000")
DASHBOARD_API_KEY = os.getenv("TASKFLOW_DASHBOARD_API_KEY", "").strip() or None
DEMO_TB_API_KEY = os.getenv("TASKFLOW_DEMO_TB_API_KEY", "").strip() or None
DEMO_SW_API_KEY = os.getenv("TASKFLOW_DEMO_SW_API_KEY", "").strip() or None
DEFAULT_REFRESH_SECONDS = int(os.getenv("DASHBOARD_REFRESH_SECONDS", "5"))
if DEFAULT_REFRESH_SECONDS not in (5, 10, 30):
    DEFAULT_REFRESH_SECONDS = 5

SECTIONS = [
    "System Overview",
    "Task Processing",
    "Fault Tolerance & Reliability",
    "Rate Limiting & API Traffic",
    "Playground & Engineering",
]

PALETTE = {
    "bg": "#181818",
    "panel": "#222222",
    "surface": "#2C2C2C",
    "border": "#383838",
    "text": "#E5E3DF",
    "muted": "#9B9B96",
    "accent": "#B5A48B",
    "warn": "#B49A68",
    "error": "#B87872",
}

TASK_PRESETS: dict[str, dict[str, Any]] = {
    "echo (Success)": {
        "task_type": "echo",
        "payload": {"message": "hello-taskflow", "source": "playground"},
        "priority": 5,
        "delay_seconds": 0,
        "max_attempts": 3,
        "execution_timeout_seconds": 30.0,
        "note": "Returns the submitted payload immediately.",
    },
    "generate_report (Async I/O)": {
        "task_type": "generate_report",
        "payload": {"report_id": 101, "duration": 0.5},
        "priority": 5,
        "delay_seconds": 0,
        "max_attempts": 3,
        "execution_timeout_seconds": 30.0,
        "note": "Simulates async report generation for `duration` seconds.",
    },
    "flaky_task (Transient Retry -> Success)": {
        "task_type": "flaky_task",
        "payload": {"fail_until_attempt": 1, "message": "recovered-on-attempt-2"},
        "priority": 5,
        "delay_seconds": 0,
        "max_attempts": 3,
        "execution_timeout_seconds": 30.0,
        "note": "Raises TransientTaskError while attempt_count <= fail_until_attempt, then succeeds.",
    },
    "fail_task (Permanent Failure -> DLQ)": {
        "task_type": "fail_task",
        "payload": {"message": "permanent-failure-demo"},
        "priority": 5,
        "delay_seconds": 0,
        "max_attempts": 3,
        "execution_timeout_seconds": 30.0,
        "note": "Raises PermanentTaskError immediately without retrying and publishes to the DLQ.",
    },
    "slow_task (Cooperative Timeout)": {
        "task_type": "slow_task",
        "payload": {"duration": 5.0},
        "priority": 5,
        "delay_seconds": 0,
        "max_attempts": 1,
        "execution_timeout_seconds": 1.0,
        "note": "Sleeps longer than execution_timeout_seconds (1.0s) to trigger ExecutionTimeoutError.",
    },
}


# ---------------------------------------------------------------------------
# Styling & Helpers
# ---------------------------------------------------------------------------

def apply_console_styles() -> None:
    st.markdown(
        f"""
        <style>
        .stApp {{
            background-color: {PALETTE["bg"]};
            color: {PALETTE["text"]};
        }}
        section[data-testid="stSidebar"] {{
            background-color: {PALETTE["panel"]};
            border-right: 1px solid {PALETTE["border"]};
        }}
        .block-container {{
            padding-top: 1.5rem;
            padding-bottom: 2rem;
            max-width: 1400px;
        }}
        h1, h2, h3, h4 {{
            color: {PALETTE["text"]};
            font-weight: 600;
            letter-spacing: -0.01em;
        }}
        .tf-wordmark {{
            font-size: 1.15rem;
            font-weight: 600;
            color: {PALETTE["text"]};
            letter-spacing: 0.01em;
            margin-bottom: 0.1rem;
        }}
        .tf-subtitle {{
            font-size: 0.78rem;
            color: {PALETTE["muted"]};
            margin-bottom: 0.75rem;
        }}
        .tf-card {{
            background-color: {PALETTE["panel"]};
            border: 1px solid {PALETTE["border"]};
            border-radius: 4px;
            padding: 0.7rem 0.85rem;
            margin-bottom: 0.5rem;
        }}
        .tf-card-label {{
            font-size: 0.75rem;
            color: {PALETTE["muted"]};
            text-transform: uppercase;
            letter-spacing: 0.04em;
            margin-bottom: 0.25rem;
        }}
        .tf-card-value {{
            font-size: 1.35rem;
            font-weight: 600;
            color: {PALETTE["text"]};
            font-variant-numeric: tabular-nums;
            line-height: 1.2;
        }}
        .tf-card-sub {{
            font-size: 0.75rem;
            color: {PALETTE["muted"]};
            margin-top: 0.2rem;
            font-variant-numeric: tabular-nums;
        }}
        .tf-mono {{
            font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
            font-size: 0.85em;
        }}
        .tf-divider {{
            border-top: 1px solid {PALETTE["border"]};
            margin: 0.9rem 0;
        }}
        .tf-status-ok {{ color: {PALETTE["text"]}; }}
        .tf-status-warn {{ color: {PALETTE["warn"]}; }}
        .tf-status-err {{ color: {PALETTE["error"]}; }}
        div[data-testid="stMetricValue"] {{
            font-variant-numeric: tabular-nums;
        }}
        </style>
        """,
        unsafe_allow_html=True,
    )


def metric_card(
    label: str,
    value: str,
    sub: str = "",
    tone: str = "normal",
    help_text: str | None = None,
) -> None:
    tone_class = {
        "normal": "tf-status-ok",
        "warn": "tf-status-warn",
        "error": "tf-status-err",
    }.get(tone, "tf-status-ok")
    title_attr = f' title="{help_text}"' if help_text else ""
    sub_html = f'<div class="tf-card-sub">{sub}</div>' if sub else ""
    st.markdown(
        f"""
        <div class="tf-card"{title_attr}>
            <div class="tf-card-label">{label}</div>
            <div class="tf-card-value {tone_class}">{value}</div>
            {sub_html}
        </div>
        """,
        unsafe_allow_html=True,
    )


def fmt_int(val: Any) -> str:
    if val is None:
        return "Unavailable"
    return f"{int(val):,}"


def fmt_float(val: Any, suffix: str = "", decimals: int = 2) -> str:
    if val is None:
        return "Unavailable"
    return f"{float(val):.{decimals}f}{suffix}"


def fmt_ts(iso_str: str | None) -> str:
    if not iso_str:
        return "-"
    return iso_str.replace("T", " ").replace("+00:00", "Z")[:20]


def get_client() -> TaskFlowApiClient:
    return TaskFlowApiClient(base_url=API_BASE_URL, api_key=DASHBOARD_API_KEY, timeout_seconds=5.0)


def init_session_state() -> None:
    defaults: dict[str, Any] = {
        "active_section": SECTIONS[0],
        "auto_refresh": True,
        "refresh_seconds": DEFAULT_REFRESH_SECONDS,
        "last_refresh_utc": None,
        "last_metrics": None,
        "last_metrics_error": None,
        "rate_limit_until": 0.0,
        "jobs_status_filter": "all",
        "jobs_offset": 0,
        "dlq_offset": 0,
        "selected_job_id": "",
        "tracked_jobs": [],
        "last_submit_result": None,
        "last_idem_replay_result": None,
        "last_idem_conflict_result": None,
        "rl_burst_results": None,
        "rl_last_tb_obs": None,
        "rl_last_sw_obs": None,
        "pg_preset": list(TASK_PRESETS.keys())[0],
    }
    for key, val in defaults.items():
        if key not in st.session_state:
            st.session_state[key] = val


def fetch_metrics_guarded(client: TaskFlowApiClient) -> tuple[dict[str, Any] | None, str | None]:
    now = time.time()
    rl_until = float(st.session_state.get("rate_limit_until", 0.0))
    if now < rl_until:
        rem = int(rl_until - now) + 1
        return st.session_state.get("last_metrics"), f"Polling paused due to HTTP 429 (Retry-After {rem}s)."

    res = client.get_metrics()
    if res.ok and isinstance(res.data, dict):
        st.session_state["last_metrics"] = res.data
        st.session_state["last_metrics_error"] = None
        st.session_state["last_refresh_utc"] = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        return res.data, None

    if res.status_code == 429:
        wait_s = res.retry_after or 5
        st.session_state["rate_limit_until"] = now + wait_s
        err = f"Metrics API rate-limited (HTTP 429). Respecting Retry-After={wait_s}s."
    else:
        err = f"Metrics request failed ({res.status_code or res.error_code}): {res.error}"
    st.session_state["last_metrics_error"] = err
    return st.session_state.get("last_metrics"), err


def render_connectivity_banners(metrics: dict[str, Any] | None, error_msg: str | None) -> None:
    if error_msg:
        st.warning(f"Telemetry status: {error_msg}")
    if metrics is None:
        return
    avail = metrics.get("availability", {})
    issues = []
    if avail.get("database") != "connected":
        issues.append("PostgreSQL disconnected")
    if avail.get("redis") != "connected":
        issues.append("Redis disconnected")
    if avail.get("scheduler") != "available":
        issues.append("Scheduler heartbeat unavailable")
    if issues:
        st.warning("Degraded dependencies: " + " | ".join(issues))


# ---------------------------------------------------------------------------
# Charts (Restrained Matte Theme)
# ---------------------------------------------------------------------------

def render_throughput_chart(series: list[dict[str, Any]]) -> None:
    if not series:
        st.caption("Throughput time series unavailable.")
        return
    df = pd.DataFrame(series)
    df["minute"] = pd.to_datetime(df["bucket_start"]).dt.strftime("%H:%M")
    melted = df.melt(
        id_vars=["minute"],
        value_vars=["completed", "failed"],
        var_name="outcome",
        value_name="jobs",
    )
    chart = (
        alt.Chart(melted)
        .mark_bar(cornerRadiusTopLeft=2, cornerRadiusTopRight=2)
        .encode(
            x=alt.X("minute:N", title="UTC Minute (Last 15m)", axis=alt.Axis(labelColor=PALETTE["muted"], titleColor=PALETTE["muted"], grid=False)),
            y=alt.Y("jobs:Q", title="Terminal Jobs", axis=alt.Axis(labelColor=PALETTE["muted"], titleColor=PALETTE["muted"], gridColor=PALETTE["border"], tickMinStep=1)),
            color=alt.Color(
                "outcome:N",
                scale=alt.Scale(domain=["completed", "failed"], range=[PALETTE["accent"], PALETTE["error"]]),
                legend=alt.Legend(title=None, labelColor=PALETTE["text"], orient="top"),
            ),
            tooltip=["minute:N", "outcome:N", "jobs:Q"],
        )
        .properties(height=230, background=PALETTE["panel"])
        .configure_view(stroke=PALETTE["border"], strokeWidth=1)
    )
    st.altair_chart(chart, use_container_width=True)


def render_replica_distribution_chart(per_instance: dict[str, int]) -> None:
    if not per_instance:
        st.caption("No tracked API request observations recorded yet.")
        return
    rows = [{"instance_id": k, "requests": v} for k, v in sorted(per_instance.items())]
    df = pd.DataFrame(rows)
    chart = (
        alt.Chart(df)
        .mark_bar(color=PALETTE["accent"], cornerRadiusTopLeft=2, cornerRadiusTopRight=2)
        .encode(
            x=alt.X("instance_id:N", title="API Instance ID", axis=alt.Axis(labelColor=PALETTE["muted"], titleColor=PALETTE["muted"], labelAngle=-15)),
            y=alt.Y("requests:Q", title="Observed Requests", axis=alt.Axis(labelColor=PALETTE["muted"], titleColor=PALETTE["muted"], gridColor=PALETTE["border"], tickMinStep=1)),
            tooltip=["instance_id:N", "requests:Q"],
        )
        .properties(height=220, background=PALETTE["panel"])
        .configure_view(stroke=PALETTE["border"], strokeWidth=1)
    )
    st.altair_chart(chart, use_container_width=True)


def render_status_distribution_chart(status_codes: dict[str, int]) -> None:
    if not status_codes:
        st.caption("No HTTP status observations recorded yet.")
        return
    rows = [{"status": k, "count": v} for k, v in sorted(status_codes.items())]
    df = pd.DataFrame(rows)
    chart = (
        alt.Chart(df)
        .mark_bar(cornerRadiusTopLeft=2, cornerRadiusTopRight=2)
        .encode(
            x=alt.X("status:N", title="HTTP Status Code", axis=alt.Axis(labelColor=PALETTE["muted"], titleColor=PALETTE["muted"])),
            y=alt.Y("count:Q", title="Requests", axis=alt.Axis(labelColor=PALETTE["muted"], titleColor=PALETTE["muted"], gridColor=PALETTE["border"], tickMinStep=1)),
            color=alt.condition(
                alt.FieldOneOfPredicate(field="status", oneOf=["429", "503", "500", "409"]),
                alt.value(PALETTE["error"]),
                alt.value(PALETTE["accent"]),
            ),
            tooltip=["status:N", "count:Q"],
        )
        .properties(height=220, background=PALETTE["panel"])
        .configure_view(stroke=PALETTE["border"], strokeWidth=1)
    )
    st.altair_chart(chart, use_container_width=True)


# ---------------------------------------------------------------------------
# Architecture Diagrams (Graphviz)
# ---------------------------------------------------------------------------

def render_overview_architecture_diagram() -> None:
    dot = f"""
    digraph TaskFlowOverview {{
        rankdir=LR;
        bgcolor="{PALETTE['panel']}";
        node [shape=box, style="filled,rounded", fontname="Helvetica", fontsize=10,
              fillcolor="{PALETTE['surface']}", color="{PALETTE['border']}", fontcolor="{PALETTE['text']}"];
        edge [color="{PALETTE['accent']}", fontname="Helvetica", fontsize=9, fontcolor="{PALETTE['muted']}"];

        client [label="Clients / Dashboard"];
        nginx [label="Nginx\\nRound Robin + DNS"];
        api [label="FastAPI Replicas\\nRate Limit + Admission"];
        rl [label="Redis\\nRate-Limit Lua State"];
        pg [label="PostgreSQL\\nJobs + Admission Lock"];
        sched_q [label="Redis ZSETs\\nReady & Delayed"];
        sched [label="Scheduler\\n& Reconciler"];
        stream [label="Redis Streams\\nConsumer Group"];
        workers [label="AsyncIO Workers\\nLeases & Retries"];

        client -> nginx;
        nginx -> api;
        api -> rl [label="check quota"];
        api -> pg [label="admit / persist"];
        api -> sched_q [label="enqueue"];
        sched_q -> sched [label="Lua promote"];
        sched -> stream [label="dispatch"];
        sched -> pg [label="reconcile"];
        stream -> workers [label="XREADGROUP"];
        workers -> pg [label="lease / result"];
    }}
    """
    st.graphviz_chart(dot, use_container_width=True)


def render_detailed_architecture_diagram() -> None:
    dot = f"""
    digraph TaskFlowDetailed {{
        rankdir=LR;
        bgcolor="{PALETTE['panel']}";
        node [shape=box, style="filled,rounded", fontname="Helvetica", fontsize=10,
              fillcolor="{PALETTE['surface']}", color="{PALETTE['border']}", fontcolor="{PALETTE['text']}"];
        edge [color="{PALETTE['accent']}", fontname="Helvetica", fontsize=9, fontcolor="{PALETTE['muted']}"];

        dash [label="Streamlit Dashboard\\n(:8501)"];
        client [label="API Clients"];
        nginx [label="Nginx (:8000)\\nRound Robin + resolve"];
        api [label="FastAPI Replicas\\nRateLimit + Latency + Idempotency"];
        rl [label="Redis Rate Limiter\\nToken Bucket / Sliding Window Lua"];
        pg [label="PostgreSQL\\nJobs, Leases, Fencing, Admission"];
        zsets [label="Redis Sorted Sets\\nReady & Delayed"];
        sched [label="Scheduler & Reconciler\\nBacklog Gate + Recovery"];
        streams [label="Redis Streams\\nConsumer Group + XAUTOCLAIM"];
        workers [label="AsyncIO Workers\\nHeartbeats, Timeouts, Full Jitter"];
        dlq [label="Dead Letter Queue\\nStream + Published Marker"];

        dash -> nginx [label="HTTP"];
        client -> nginx [label="HTTP"];
        nginx -> api [label="Round Robin"];
        api -> rl [label="atomic Lua"];
        api -> pg [label="FOR UPDATE + insert"];
        api -> zsets [label="Lua enqueue"];
        zsets -> sched [label="promote & dispatch"];
        sched -> streams [label="XADD"];
        sched -> pg [label="reconcile / recover"];
        streams -> workers [label="XREADGROUP / XAUTOCLAIM"];
        workers -> pg [label="fenced updates"];
        workers -> zsets [label="retry schedule"];
        workers -> dlq [label="terminal failure"];
        sched -> dlq [label="DLQ repair"];
    }}
    """
    st.graphviz_chart(dot, use_container_width=True)


# ---------------------------------------------------------------------------
# Section 1: System Overview
# ---------------------------------------------------------------------------

def render_system_overview(client: TaskFlowApiClient) -> None:
    st.markdown("### TaskFlow")
    st.markdown(
        "**Distributed Task Processing Engine & Advanced API Rate Limiter** — "
        "Reliably schedules and processes background jobs across distributed workers with "
        "automatic failure recovery, priority scheduling, distributed rate limiting, and "
        "concurrency-safe admission control."
    )

    metrics, err = fetch_metrics_guarded(client)
    render_connectivity_banners(metrics, err)
    if metrics is None:
        st.error("Unable to reach TaskFlow metrics endpoint.")
        return

    jobs = metrics.get("jobs") or {}
    cap = metrics.get("capacity") or {}
    tp = metrics.get("throughput") or {}
    services = metrics.get("services") or {}
    traffic = metrics.get("api_traffic") or {}
    rl = traffic.get("rate_limiter") or {}
    avail = metrics.get("availability") or {}

    # Primary Metrics (2 rows x 4 cards)
    c1, c2, c3, c4 = st.columns(4)
    with c1:
        metric_card("Pending Jobs", fmt_int(jobs.get("pending")), tone="warn" if (jobs.get("pending") or 0) > 0 else "normal")
    with c2:
        metric_card("Running Jobs", fmt_int(jobs.get("running")))
    with c3:
        metric_card("Completed Jobs", fmt_int(jobs.get("completed")))
    with c4:
        metric_card("Failed Jobs", fmt_int(jobs.get("failed")), tone="error" if (jobs.get("failed") or 0) > 0 else "normal")

    c5, c6, c7, c8 = st.columns(4)
    with c5:
        workers = services.get("workers") or []
        metric_card("Live Workers", fmt_int(len(workers)) if services else "Unavailable", sub=f"TTL {services.get('heartbeat_ttl_seconds', '-')}s")
    with c6:
        apis = services.get("api_instances") or []
        metric_card("Live API Instances", fmt_int(len(apis)) if services else "Unavailable")
    with c7:
        metric_card(
            "Successful Throughput",
            fmt_float(tp.get("successful_jobs_per_sec"), " /s", 3) if tp else "Unavailable",
            sub=f"{fmt_int(tp.get('completed_last_60s'))} completed / 60s" if tp else "",
            help_text="Completed jobs over the last 60 seconds divided by 60.",
        )
    with c8:
        if traffic.get("p95_overflow"):
            p95_str = "> 5000 ms"
        elif traffic.get("p95_latency_ms") is not None:
            p95_str = f"{traffic['p95_latency_ms']:.1f} ms"
        else:
            p95_str = "Unavailable"
        metric_card(
            "Approx. API p95 Latency",
            p95_str,
            sub=f"Mean: {fmt_float(traffic.get('mean_latency_ms'), ' ms', 1)}" if traffic else "",
            help_text="Estimated from combined FastAPI application histogram buckets (excludes Nginx/network).",
        )

    # Supporting Metrics
    s1, s2, s3, s4 = st.columns(4)
    with s1:
        util = cap.get("utilization_pct")
        util_str = f"{util:.1f}%" if util is not None else "Unavailable"
        metric_card(
            "Capacity Utilization",
            util_str,
            sub=f"{fmt_int(cap.get('outstanding_jobs'))} / {fmt_int(cap.get('max_outstanding_jobs'))} outstanding",
            tone="warn" if (util or 0) >= 85 else "normal",
        )
    with s2:
        metric_card("Dead Letter Queue", fmt_int(jobs.get("dlq_confirmed")), sub="Confirmed DLQ publications")
    with s3:
        metric_card("Rate-Limited Requests", fmt_int(rl.get("rejected")), sub=f"Total checked: {fmt_int(rl.get('total'))}")
    with s4:
        dep_summary = f"PG: {avail.get('database', '?')} | Redis: {avail.get('redis', '?')}"
        metric_card(
            "Dependencies",
            f"Sched: {avail.get('scheduler', '?')}",
            sub=dep_summary,
            tone="normal" if avail.get("database") == "connected" and avail.get("redis") == "connected" else "error",
        )

    st.markdown('<div class="tf-divider"></div>', unsafe_allow_html=True)

    left, right = st.columns([1.2, 1.0])
    with left:
        st.markdown("#### Job Completion Time Series (Last 15 Minutes)")
        render_throughput_chart(tp.get("series") or [])
    with right:
        st.markdown("#### Recent Job Activity")
        recent_res = client.list_jobs(limit=8, offset=0)
        if recent_res.ok and isinstance(recent_res.data, dict):
            items = recent_res.data.get("items") or []
            if items:
                df_recent = pd.DataFrame(
                    [
                        {
                            "ID": str(j["id"])[:8],
                            "Task": j["task_type"],
                            "Status": j["status"],
                            "Pri": j["priority"],
                            "Attempts": f"{j['attempt_count']}/{j['max_attempts']}",
                            "Updated": fmt_ts(j["updated_at"]),
                        }
                        for j in items
                    ]
                )
                st.dataframe(df_recent, use_container_width=True, hide_index=True, height=230)
            else:
                st.info("No jobs recorded yet. Use Playground & Engineering to submit a job.")
        else:
            st.caption(f"Recent jobs unavailable: {recent_res.error}")

    st.markdown("#### Architecture Overview")
    render_overview_architecture_diagram()

    st.markdown("#### Implemented Engineering Capabilities")
    st.caption("Distinguishes implemented system mechanisms from live operational telemetry above.")
    caps_df = pd.DataFrame(
        [
            {"Capability": "Distributed Task Execution", "Mechanism": "Redis Streams consumer groups + AsyncIO workers + PostgreSQL persistence"},
            {"Capability": "Priority & Delayed Scheduling", "Mechanism": "Redis Sorted Sets + atomic Lua dispatch + bounded stream backlog"},
            {"Capability": "Automatic Fault Recovery", "Mechanism": "Leases, fencing tokens, delivery generations, Full Jitter retries, XAUTOCLAIM, reconciliation, DLQ"},
            {"Capability": "API Idempotency", "Mechanism": "Idempotency-Key + canonical SHA-256 fingerprint + PostgreSQL unique constraint"},
            {"Capability": "Distributed Rate Limiting", "Mechanism": "Atomic Redis Lua Token Bucket and Exact Sliding Window Log across replicas"},
            {"Capability": "Horizontal Scaling & Admission", "Mechanism": "Nginx Round Robin + dynamic DNS + PostgreSQL transactional max-capacity lock"},
        ]
    )
    st.dataframe(caps_df, use_container_width=True, hide_index=True)


# ---------------------------------------------------------------------------
# Section 2: Task Processing
# ---------------------------------------------------------------------------

def render_task_processing(client: TaskFlowApiClient) -> None:
    st.markdown("### Task Processing")
    tab_jobs, tab_sched, tab_workers = st.tabs(
        ["Job Management & Inspector", "Scheduling & Queues", "Workers & Capacity"]
    )

    with tab_jobs:
        f1, f2, f3, f4 = st.columns([1.2, 0.8, 0.8, 1.2])
        with f1:
            status_choice = st.selectbox(
                "Filter by status",
                ["all", "pending", "running", "completed", "failed"],
                index=["all", "pending", "running", "completed", "failed"].index(
                    st.session_state["jobs_status_filter"]
                ),
            )
            if status_choice != st.session_state["jobs_status_filter"]:
                st.session_state["jobs_status_filter"] = status_choice
                st.session_state["jobs_offset"] = 0
        with f2:
            if st.button("Prev page", disabled=st.session_state["jobs_offset"] <= 0):
                st.session_state["jobs_offset"] = max(0, st.session_state["jobs_offset"] - 15)
        with f3:
            if st.button("Next page"):
                st.session_state["jobs_offset"] += 15
        with f4:
            manual_id = st.text_input(
                "Inspect Job ID",
                value=st.session_state["selected_job_id"],
                placeholder="Paste UUID...",
            )
            if manual_id.strip() != st.session_state["selected_job_id"]:
                st.session_state["selected_job_id"] = manual_id.strip()

        list_res = client.list_jobs(
            status=st.session_state["jobs_status_filter"],
            limit=15,
            offset=st.session_state["jobs_offset"],
        )
        if list_res.ok and isinstance(list_res.data, dict):
            items = list_res.data.get("items") or []
            total = int(list_res.data.get("total", 0))
            st.caption(
                f"Showing {len(items)} of {total} jobs (offset {st.session_state['jobs_offset']})"
            )
            if items:
                df_jobs = pd.DataFrame(
                    [
                        {
                            "Job ID": str(j["id"]),
                            "Task Type": j["task_type"],
                            "Status": j["status"],
                            "Priority": j["priority"],
                            "Attempts": f"{j['attempt_count']}/{j['max_attempts']}",
                            "Created": fmt_ts(j["created_at"]),
                            "Scheduled": fmt_ts(j.get("scheduled_at")),
                            "Started": fmt_ts(j.get("started_at")),
                            "Completed": fmt_ts(j.get("completed_at")),
                        }
                        for j in items
                    ]
                )
                st.dataframe(df_jobs, use_container_width=True, hide_index=True)

                job_ids = [str(j["id"]) for j in items]
                picked = st.selectbox(
                    "Select a job from this page to inspect",
                    [""] + job_ids,
                    index=(job_ids.index(st.session_state["selected_job_id"]) + 1)
                    if st.session_state["selected_job_id"] in job_ids
                    else 0,
                )
                if picked and picked != st.session_state["selected_job_id"]:
                    st.session_state["selected_job_id"] = picked
            else:
                st.info("No jobs match the current filter.")
        else:
            st.error(f"Failed to load jobs: {list_res.error}")

        target_id = st.session_state.get("selected_job_id", "").strip()
        if target_id:
            st.markdown('<div class="tf-divider"></div>', unsafe_allow_html=True)
            st.markdown(f"#### Job Inspector — `{target_id}`")
            job_res = client.get_job(target_id)
            diag_res = client.get_job_diagnostics(target_id)
            if job_res.ok and isinstance(job_res.data, dict):
                j = job_res.data
                d = diag_res.data if (diag_res.ok and isinstance(diag_res.data, dict)) else {}
                i1, i2, i3, i4 = st.columns(4)
                with i1:
                    metric_card("Status", str(j["status"]))
                with i2:
                    metric_card("Attempts", f"{j['attempt_count']} / {j['max_attempts']}")
                with i3:
                    metric_card("Priority / Timeout", f"P{j['priority']} / {j['execution_timeout_seconds']}s")
                with i4:
                    metric_card(
                        "Delivery / Fencing",
                        f"gen {d.get('delivery_generation', '-')} / tok {d.get('fencing_token', '-')}",
                        sub=f"DLQ: {d.get('dlq_status', '-')}",
                    )

                st.markdown("**Lifecycle Timestamps (Persisted)**")
                timeline_rows = [
                    {"Event": "Created", "Timestamp": fmt_ts(j.get("created_at"))},
                    {"Event": "Scheduled For", "Timestamp": fmt_ts(j.get("scheduled_at"))},
                    {"Event": "Execution Started", "Timestamp": fmt_ts(j.get("started_at"))},
                    {"Event": "Next Retry Eligible", "Timestamp": fmt_ts(j.get("next_attempt_at"))},
                    {"Event": "Completed / Terminal", "Timestamp": fmt_ts(j.get("completed_at"))},
                    {"Event": "Dead-Lettered", "Timestamp": fmt_ts(d.get("dead_lettered_at") or j.get("dead_lettered_at"))},
                ]
                st.dataframe(pd.DataFrame(timeline_rows), use_container_width=True, hide_index=True)

                meta_col1, meta_col2 = st.columns(2)
                with meta_col1:
                    st.markdown("**Payload**")
                    st.json(j.get("payload") or {})
                    st.markdown("**Lease Ownership**")
                    st.code(
                        f"lease_owner: {d.get('lease_owner') or 'None'}\n"
                        f"lease_expires_at: {fmt_ts(d.get('lease_expires_at'))}",
                        language="text",
                    )
                with meta_col2:
                    st.markdown("**Result / Error**")
                    if j.get("result") is not None:
                        st.json(j["result"])
                    elif j.get("last_error") or j.get("error"):
                        st.code(j.get("last_error") or j.get("error"), language="text")
                    else:
                        st.caption("No result or error recorded yet.")
            else:
                st.warning(f"Job `{target_id}` could not be loaded: {job_res.error}")

    with tab_sched:
        metrics, _ = fetch_metrics_guarded(client)
        queues = (metrics or {}).get("queues") or {}
        cfg = (metrics or {}).get("config") or {}
        q1, q2, q3 = st.columns(3)
        with q1:
            metric_card("Ready Sorted Set", fmt_int(queues.get("ready_size")))
        with q2:
            metric_card("Delayed Sorted Set", fmt_int(queues.get("delayed_size")))
        with q3:
            metric_card("Max Stream Backlog", fmt_int(cfg.get("scheduler_max_stream_backlog")))

        st.caption(
            "Priority dispatch: lower priority score dispatches first with FIFO sequence tie-breaking; "
            "delayed jobs wait in the Delayed Sorted Set until Redis server time >= scheduled_at. "
            "Dispatch order does not guarantee completion order, and already-dispatched tasks cannot be preempted."
        )

        prev_res = client.get_queues_preview(limit=20)
        if prev_res.ok and isinstance(prev_res.data, dict):
            pdata = prev_res.data
            p1, p2 = st.columns(2)
            with p1:
                st.markdown("**Ready Queue Ordering (Bounded Top 20)**")
                ready_items = pdata.get("ready_items") or []
                if ready_items:
                    st.dataframe(pd.DataFrame(ready_items), use_container_width=True, hide_index=True)
                else:
                    st.caption("Ready Sorted Set is empty.")
            with p2:
                st.markdown("**Delayed Queue (Bounded Top 20)**")
                delayed_items = pdata.get("delayed_items") or []
                if delayed_items:
                    st.dataframe(pd.DataFrame(delayed_items), use_container_width=True, hide_index=True)
                else:
                    st.caption("Delayed Sorted Set is empty.")

            st.markdown("**Pending Retries (Next Eligible Execution)**")
            retries = pdata.get("pending_retries") or []
            if retries:
                st.dataframe(pd.DataFrame(retries), use_container_width=True, hide_index=True)
            else:
                st.caption("No pending retry jobs.")
        else:
            st.warning(f"Queue preview unavailable: {prev_res.error}")

    with tab_workers:
        metrics, err = fetch_metrics_guarded(client)
        render_connectivity_banners(metrics, err)
        if metrics:
            services = metrics.get("services") or {}
            queues = metrics.get("queues") or {}
            cap = metrics.get("capacity") or {}
            workers = services.get("workers") or []

            st.markdown("#### Live Workers (Heartbeat-Based Liveness)")
            if workers:
                df_w = pd.DataFrame(
                    [
                        {
                            "Worker ID": w["worker_id"],
                            "Configured Concurrency": w["concurrency"],
                            "Reported In-Flight": w["in_flight"],
                            "Available Slots": w["available_slots"],
                            "Last Heartbeat Age (s)": w["age_seconds"],
                        }
                        for w in workers
                    ]
                )
                st.dataframe(df_w, use_container_width=True, hide_index=True)
            else:
                st.info("No live worker heartbeats detected within TTL.")

            st.caption(
                "Workers consume from Redis Streams via consumer groups using AsyncIO semaphores for "
                "bounded concurrency, horizontal scaling, and graceful SIGTERM shutdown. "
                "Configured concurrency is distinct from reported in-flight tasks."
            )

            st.markdown("#### Redis Transport Queues (Separate from Logical DB Counts)")
            t1, t2, t3, t4 = st.columns(4)
            with t1:
                metric_card("Ready Sorted Set", fmt_int(queues.get("ready_size")))
            with t2:
                metric_card("Delayed Sorted Set", fmt_int(queues.get("delayed_size")))
            with t3:
                lag = queues.get("unread_lag")
                metric_card("Unread Stream Lag", fmt_int(lag) if lag is not None else "Unavailable")
            with t4:
                unacked = queues.get("unacked_messages")
                metric_card("Unacked Stream Messages", fmt_int(unacked) if unacked is not None else "Unavailable")

            st.markdown("#### Outstanding-Job Capacity (PostgreSQL Admission Control)")
            c1, c2, c3, c4 = st.columns(4)
            with c1:
                metric_card("Max Capacity", fmt_int(cap.get("max_outstanding_jobs")))
            with c2:
                metric_card("Outstanding (P + R)", fmt_int(cap.get("outstanding_jobs")))
            with c3:
                metric_card("Available Capacity", fmt_int(cap.get("available_capacity")))
            with c4:
                util = cap.get("utilization_pct")
                metric_card(
                    "Utilization",
                    f"{util:.1f}%" if util is not None else "Unavailable",
                    tone="warn" if (util or 0) >= 85 else "normal",
                )
            st.caption(
                "PostgreSQL transactional admission control (`SELECT ... FOR UPDATE` on `admission_control`) "
                "prevents concurrent API replicas from exceeding MAX_OUTSTANDING_JOBS."
            )


# ---------------------------------------------------------------------------
# Section 3: Fault Tolerance & Reliability
# ---------------------------------------------------------------------------

def render_fault_tolerance(client: TaskFlowApiClient) -> None:
    st.markdown("### Fault Tolerance & Reliability")
    metrics, err = fetch_metrics_guarded(client)
    render_connectivity_banners(metrics, err)

    if metrics:
        jobs = metrics.get("jobs") or {}
        rel = metrics.get("reliability") or {}
        r1, r2, r3, r4 = st.columns(4)
        with r1:
            metric_card("Multi-Attempt Jobs", fmt_int(jobs.get("multiple_attempt_jobs")))
        with r2:
            metric_card("Additional Attempts", fmt_int(jobs.get("total_additional_attempts")))
        with r3:
            metric_card("Pending Retries", fmt_int(jobs.get("pending_retries")), tone="warn" if (jobs.get("pending_retries") or 0) > 0 else "normal")
        with r4:
            metric_card("Terminal Failed / DLQ", f"{fmt_int(jobs.get('failed'))} / {fmt_int(jobs.get('dlq_confirmed'))}")

        obs_since = rel.get("observation_started_at")
        obs_label = f"Observed since {fmt_ts(obs_since)}" if obs_since else "Pre-instrumentation history unavailable"
        r5, r6 = st.columns(2)
        with r5:
            metric_card("Observed Expired-Lease Recoveries", fmt_int(rel.get("expired_lease_recoveries")), sub=obs_label)
        with r6:
            metric_card("Observed Reconciliation Repairs", fmt_int(rel.get("reconciliation_repairs")), sub=obs_label)

    st.markdown("#### Retry, Recovery & Idempotency Mechanisms")
    with st.expander("Retry Policy, Timeouts & Leases", expanded=False):
        st.markdown(
            "- **Capped Exponential Backoff with Full Jitter**: `random(0, min(max_delay, base * 2^attempt))` prevents retry storms.\n"
            "- **Transient vs Permanent Failures**: `TransientTaskError` and `ExecutionTimeoutError` retry up to `max_attempts`; `PermanentTaskError` and `InvalidPayloadError` fail immediately.\n"
            "- **Cooperative Execution Timeouts**: `asyncio.timeout()` bounds async handler execution.\n"
            "- **Leases, Fencing & Generations**: Workers hold renewable PostgreSQL leases, increment monotonic `fencing_token`s to block stale writes, and isolate deliveries via `delivery_generation`."
        )
    with st.expander("Crash Recovery, Reconciliation & DLQ", expanded=False):
        st.markdown(
            "- **Redis `XAUTOCLAIM` Recovery**: Workers reclaim idle pending stream messages after `WORKER_RECOVERY_MIN_IDLE_MS`.\n"
            "- **PostgreSQL–Redis Reconciliation**: Scheduler periodically repairs unqueued pending jobs, expired running leases, and unpublished failed DLQ entries.\n"
            "- **Idempotent DLQ Publication**: Failed terminal jobs publish once using `taskflow:jobs:dlq:published` markers and `dead_lettered_at`."
        )
    with st.expander("API Idempotency & Reliability Guarantees", expanded=False):
        st.markdown(
            "- **API Idempotency**: `Idempotency-Key` + canonical SHA-256 request fingerprint enforced atomically in PostgreSQL (`200` + `Idempotency-Replayed: true` on match; `409` on conflict). Try it in **Playground & Engineering -> Job Playground**.\n"
            "- **Guarantees**: At-least-once delivery (not exactly-once execution); fencing protects PostgreSQL state, not arbitrary external side effects; PG–Redis repairs are eventually consistent."
        )

    st.markdown("#### Dead Letter Queue (Read-Only)")
    d1, d2 = st.columns([1, 5])
    with d1:
        if st.button("Prev DLQ", disabled=st.session_state["dlq_offset"] <= 0):
            st.session_state["dlq_offset"] = max(0, st.session_state["dlq_offset"] - 15)
    with d2:
        if st.button("Next DLQ"):
            st.session_state["dlq_offset"] += 15

    dlq_res = client.list_dlq_jobs(limit=15, offset=st.session_state["dlq_offset"])
    if dlq_res.ok and isinstance(dlq_res.data, dict):
        items = dlq_res.data.get("items") or []
        total = int(dlq_res.data.get("total", 0))
        st.caption(f"DLQ jobs: {total} total (showing {len(items)} from offset {st.session_state['dlq_offset']})")
        if items:
            df_dlq = pd.DataFrame(
                [
                    {
                        "Job ID": str(d["id"]),
                        "Task Type": d["task_type"],
                        "Attempts": f"{d['attempt_count']}/{d['max_attempts']}",
                        "Failure Reason": (d.get("last_error") or d.get("error") or "-")[:100],
                        "Terminal At": fmt_ts(d.get("completed_at")),
                        "DLQ Status": d.get("dlq_status", "-"),
                        "DLQ Published At": fmt_ts(d.get("dead_lettered_at")),
                    }
                    for d in items
                ]
            )
            st.dataframe(df_dlq, use_container_width=True, hide_index=True)
        else:
            st.info("No terminally failed or dead-lettered jobs.")
    else:
        st.warning(f"DLQ endpoint unavailable: {dlq_res.error}")


# ---------------------------------------------------------------------------
# Section 4: Rate Limiting & API Traffic
# ---------------------------------------------------------------------------

def render_rate_limiting(client: TaskFlowApiClient) -> None:
    st.markdown("### Rate Limiting & API Traffic")
    metrics, err = fetch_metrics_guarded(client)
    render_connectivity_banners(metrics, err)
    if not metrics:
        return

    traffic = metrics.get("api_traffic") or {}
    rl = traffic.get("rate_limiter") or {}
    cfg = metrics.get("config") or {}
    services = metrics.get("services") or {}

    obs_since = traffic.get("observation_started_at")
    st.caption(
        f"Application-level latency & status observations since {fmt_ts(obs_since) if obs_since else 'startup'} "
        "(excludes `/health`, `/docs`, and `/api/v1/metrics`; excludes external network/Nginx transport)."
    )

    m1, m2, m3, m4 = st.columns(4)
    with m1:
        metric_card("Observed API Requests", fmt_int(traffic.get("observed_requests")))
    with m2:
        metric_card("Rate-Limiter Allowed", fmt_int(rl.get("allowed")))
    with m3:
        metric_card(
            "Rate-Limited (429)",
            fmt_int(rl.get("rejected")),
            sub=f"Rejection: {fmt_float(rl.get('rejection_pct'), '%', 2)}",
            tone="error" if (rl.get("rejected") or 0) > 0 else "normal",
        )
    with m4:
        p50 = "Overflow (>5000ms)" if traffic.get("p50_overflow") else fmt_float(traffic.get("p50_latency_ms"), " ms", 1)
        p95 = "Overflow (>5000ms)" if traffic.get("p95_overflow") else fmt_float(traffic.get("p95_latency_ms"), " ms", 1)
        metric_card("Mean / p50 / p95", fmt_float(traffic.get("mean_latency_ms"), " ms", 1), sub=f"p50: {p50} | p95: {p95}")

    m5, m6, m7, m8 = st.columns(4)
    with m5:
        metric_card("Queue-Full Rejections (503)", fmt_int(traffic.get("queue_full_rejections")), tone="warn" if (traffic.get("queue_full_rejections") or 0) > 0 else "normal")
    with m6:
        metric_card("Admission Unavailable (503)", fmt_int(traffic.get("admission_unavailable_responses")))
    with m7:
        metric_card("Rate-Limiter Redis Errors", fmt_int(rl.get("redis_errors")), tone="error" if (rl.get("redis_errors") or 0) > 0 else "normal")
    with m8:
        metric_card("Configured API-Key Policies", fmt_int(cfg.get("configured_api_key_count")), sub=f"Default: {cfg.get('rate_limit_default_algorithm')}")

    c_left, c_right = st.columns(2)
    with c_left:
        st.markdown("#### Token Bucket")
        tb_obs = st.session_state.get("rl_last_tb_obs")
        tb_sub = (
            f"Last burst obs — Remaining: {tb_obs['remaining']}, Retry-After: {tb_obs['retry_after']}"
            if tb_obs
            else "No burst observed in this session"
        )
        metric_card(
            f"Capacity {cfg.get('rate_limit_bucket_capacity')} | Refill {cfg.get('rate_limit_refill_per_second')}/s",
            f"Allowed: {fmt_int(rl.get('token_bucket_allowed'))} | Rejected: {fmt_int(rl.get('token_bucket_rejected'))}",
            sub=tb_sub,
        )
        st.caption(
            "Supports controlled bursts up to capacity with continuous fixed-point integer refill "
            "using Redis server time in an atomic Lua script."
        )
    with c_right:
        st.markdown("#### Exact Sliding Window Log")
        sw_obs = st.session_state.get("rl_last_sw_obs")
        sw_sub = (
            f"Last burst obs — Remaining: {sw_obs['remaining']}, Retry-After: {sw_obs['retry_after']}"
            if sw_obs
            else "No burst observed in this session"
        )
        metric_card(
            f"Limit {cfg.get('rate_limit_window_limit')} / {cfg.get('rate_limit_window_seconds')}s",
            f"Allowed: {fmt_int(rl.get('sliding_window_allowed'))} | Rejected: {fmt_int(rl.get('sliding_window_rejected'))}",
            sub=sw_sub,
        )
        st.caption(
            "Exact rolling-window enforcement via Redis Sorted Sets with ZREMRANGEBYSCORE, "
            "per-key TTL expiration, and fail-closed `503` on Redis unavailability."
        )

    st.markdown("#### HTTP Status Distribution & Distributed API Replicas")
    ch1, ch2 = st.columns(2)
    with ch1:
        render_status_distribution_chart(traffic.get("status_codes") or {})
    with ch2:
        render_replica_distribution_chart(traffic.get("per_instance_requests") or {})

    apis = services.get("api_instances") or []
    if apis:
        st.dataframe(
            pd.DataFrame(
                [
                    {
                        "API Instance ID": a["instance_id"],
                        "Observed Requests": a["request_count"],
                        "Last Heartbeat Age (s)": a["age_seconds"],
                    }
                    for a in apis
                ]
            ),
            use_container_width=True,
            hide_index=True,
        )
    st.caption(
        "Nginx Round Robin distributes requests across dynamically resolved `api:8000` replicas (`valid=5s`). "
        "Because rate-limit state lives in shared Redis Lua keys, scaling API replicas does not multiply client quota."
    )

    st.markdown("#### Admission & HTTP Response Semantics")
    sem_df = pd.DataFrame(
        [
            {"Status": "HTTP 429", "Condition": "API request quota exceeded", "Headers / Behavior": "Retry-After, Cache-Control: no-store, X-RateLimit-*"},
            {"Status": "HTTP 503 (queue_full)", "Condition": "Outstanding jobs >= MAX_OUTSTANDING_JOBS", "Headers / Behavior": "Retry-After, Cache-Control: no-store"},
            {"Status": "HTTP 503 (infrastructure)", "Condition": "Redis / PostgreSQL / admission lock unavailable", "Headers / Behavior": "Fail-closed protection"},
            {"Status": "HTTP 409", "Condition": "Conflicting Idempotency-Key payload reuse", "Headers / Behavior": "Preserves original job without new execution"},
        ]
    )
    st.dataframe(sem_df, use_container_width=True, hide_index=True)


# ---------------------------------------------------------------------------
# Section 5: Playground & Engineering
# ---------------------------------------------------------------------------

def render_playground(client: TaskFlowApiClient) -> None:
    st.markdown("### Playground & Engineering")
    tab_job, tab_rl, tab_arch = st.tabs(
        ["Job Playground", "Rate-Limiter Playground", "Architecture & Verified Results"]
    )

    with tab_job:
        preset_name = st.selectbox("Task Preset", list(TASK_PRESETS.keys()), key="pg_preset")
        preset = TASK_PRESETS[preset_name]
        st.caption(preset["note"])

        with st.form("job_submit_form", clear_on_submit=False):
            c1, c2, c3, c4 = st.columns(4)
            with c1:
                task_type = st.text_input("task_type", value=preset["task_type"])
            with c2:
                priority = st.number_input("priority (1=highest)", min_value=1, max_value=10, value=int(preset["priority"]))
            with c3:
                delay_seconds = st.number_input("delay_seconds", min_value=0, max_value=3600, value=int(preset["delay_seconds"]))
            with c4:
                max_attempts = st.number_input("max_attempts", min_value=1, max_value=20, value=int(preset["max_attempts"]))

            c5, c6 = st.columns(2)
            with c5:
                exec_timeout = st.number_input("execution_timeout_seconds", min_value=0.1, max_value=3600.0, value=float(preset["execution_timeout_seconds"]))
            with c6:
                idem_key = st.text_input("Idempotency-Key (optional)", value="")

            payload_text = st.text_area("JSON payload", value=json.dumps(preset["payload"], indent=2), height=110)
            submitted = st.form_submit_button("Submit Job")

        if submitted:
            try:
                parsed_payload = json.loads(payload_text or "{}")
                if not isinstance(parsed_payload, dict):
                    raise ValueError("Payload must be a JSON object")
                req_body: dict[str, Any] = {
                    "task_type": task_type.strip(),
                    "payload": parsed_payload,
                    "priority": int(priority),
                    "max_attempts": int(max_attempts),
                    "execution_timeout_seconds": float(exec_timeout),
                }
                if int(delay_seconds) > 0:
                    req_body["scheduled_at"] = (
                        datetime.now(timezone.utc) + timedelta(seconds=int(delay_seconds))
                    ).isoformat()

                clean_idem = idem_key.strip() or None
                res = client.submit_job(req_body, idempotency_key=clean_idem)
                st.session_state["last_submit_result"] = {
                    "request_body": req_body,
                    "idempotency_key": clean_idem,
                    "status_code": res.status_code,
                    "data": res.data,
                    "error": res.error,
                    "instance_id": res.instance_id,
                    "replayed": (res.headers or {}).get("idempotency-replayed") or (res.headers or {}).get("Idempotency-Replayed"),
                }
                if res.ok and isinstance(res.data, dict) and res.data.get("id"):
                    jid = str(res.data["id"])
                    tracked = st.session_state["tracked_jobs"]
                    if jid not in tracked:
                        st.session_state["tracked_jobs"] = [jid] + tracked[:9]
            except Exception as exc:
                st.error(f"Invalid submission input: {exc}")

        last_sub = st.session_state.get("last_submit_result")
        if last_sub:
            st.markdown("**Last Submission Response**")
            st.code(
                json.dumps(
                    {
                        "status_code": last_sub["status_code"],
                        "instance_id": last_sub["instance_id"],
                        "idempotency_replayed": last_sub["replayed"],
                        "body": last_sub["data"] or last_sub["error"],
                    },
                    indent=2,
                ),
                language="json",
            )

            if last_sub.get("idempotency_key"):
                ic1, ic2 = st.columns(2)
                with ic1:
                    if st.button("Replay Equivalent Request (Idempotency)"):
                        rep = client.submit_job(
                            last_sub["request_body"],
                            idempotency_key=last_sub["idempotency_key"],
                        )
                        st.session_state["last_idem_replay_result"] = {
                            "original_job_id": (last_sub.get("data") or {}).get("id"),
                            "replayed_job_id": (rep.data or {}).get("id") if isinstance(rep.data, dict) else None,
                            "status_code": rep.status_code,
                            "idempotency_replayed": (rep.headers or {}).get("idempotency-replayed") or (rep.headers or {}).get("Idempotency-Replayed"),
                            "body": rep.data or rep.error,
                        }
                with ic2:
                    if st.button("Send Conflicting Payload (Expect 409)"):
                        conflict_body = dict(last_sub["request_body"])
                        conflict_body["payload"] = {"conflict_probe": True, "ts": time.time()}
                        conf = client.submit_job(
                            conflict_body,
                            idempotency_key=last_sub["idempotency_key"],
                        )
                        st.session_state["last_idem_conflict_result"] = {
                            "status_code": conf.status_code,
                            "body": conf.data or conf.error,
                        }

        if st.session_state.get("last_idem_replay_result"):
            st.markdown("**Idempotency Replay Verification**")
            rep_info = st.session_state["last_idem_replay_result"]
            same_id = (
                rep_info["original_job_id"] is not None
                and rep_info["original_job_id"] == rep_info["replayed_job_id"]
            )
            st.code(json.dumps({**rep_info, "same_logical_job": same_id}, indent=2), language="json")

        if st.session_state.get("last_idem_conflict_result"):
            st.markdown("**Idempotency Conflict Verification**")
            st.code(json.dumps(st.session_state["last_idem_conflict_result"], indent=2), language="json")

        tracked_ids = st.session_state.get("tracked_jobs") or []
        if tracked_ids:
            st.markdown('<div class="tf-divider"></div>', unsafe_allow_html=True)
            st.markdown("#### Tracked Playground Jobs")
            if st.button("Refresh Tracked Jobs"):
                pass
            rows = []
            for jid in tracked_ids:
                jr = client.get_job(jid)
                if jr.ok and isinstance(jr.data, dict):
                    jd = jr.data
                    rows.append(
                        {
                            "Job ID": jd["id"],
                            "Task": jd["task_type"],
                            "Status": jd["status"],
                            "Attempts": f"{jd['attempt_count']}/{jd['max_attempts']}",
                            "Next Retry": fmt_ts(jd.get("next_attempt_at")),
                            "Error": (jd.get("last_error") or jd.get("error") or "-")[:80],
                            "Result": json.dumps(jd.get("result"))[:80] if jd.get("result") is not None else "-",
                        }
                    )
            if rows:
                st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)

    with tab_rl:
        st.markdown("#### Rate-Limiter Controlled Burst Demonstration")
        st.caption(
            f"Sends a bounded read-only burst (`GET /api/v1/jobs?limit=1`, max {MAX_PLAYGROUND_REQUESTS} requests, "
            f"max {MAX_PLAYGROUND_CONCURRENCY} concurrent) through Nginx using separate demonstration API-key identities."
        )
        algo_choice = st.radio(
            "Algorithm",
            ["Token Bucket", "Sliding Window Log"],
            horizontal=True,
        )
        b1, b2 = st.columns(2)
        with b1:
            total_reqs = st.slider("Requests per burst", min_value=1, max_value=MAX_PLAYGROUND_REQUESTS, value=10)
        with b2:
            conc = st.slider("Concurrency", min_value=1, max_value=MAX_PLAYGROUND_CONCURRENCY, value=5)

        demo_key = DEMO_TB_API_KEY if algo_choice == "Token Bucket" else DEMO_SW_API_KEY
        if demo_key is None:
            st.info(
                "Demonstration API keys (`TASKFLOW_DEMO_TB_API_KEY` / `TASKFLOW_DEMO_SW_API_KEY`) are not configured "
                "for this environment. Configure matching entries in `RATE_LIMIT_API_KEYS_JSON` to enable isolated bursts."
            )
        else:
            if st.button("Run Bounded Burst"):
                results = run_rate_limit_burst(
                    base_url=API_BASE_URL,
                    api_key=demo_key,
                    total_requests=total_reqs,
                    concurrency=conc,
                )
                st.session_state["rl_burst_results"] = {
                    "algorithm": algo_choice,
                    "results": results,
                }
                last_rem = next((r["remaining"] for r in reversed(results) if r["remaining"] is not None), "-")
                last_ra = next((r["retry_after"] for r in reversed(results) if r["retry_after"] is not None), "-")
                obs_key = "rl_last_tb_obs" if algo_choice == "Token Bucket" else "rl_last_sw_obs"
                st.session_state[obs_key] = {"remaining": last_rem, "retry_after": last_ra}

        burst = st.session_state.get("rl_burst_results")
        if burst:
            rows = burst["results"]
            accepted = sum(1 for r in rows if r["status_code"] and 200 <= r["status_code"] < 300)
            rejected_429 = sum(1 for r in rows if r["status_code"] == 429)
            instances = sorted({r["instance_id"] for r in rows if r["instance_id"]})
            s1, s2, s3, s4 = st.columns(4)
            with s1:
                metric_card("Requests Sent", str(len(rows)))
            with s2:
                metric_card("Accepted", str(accepted))
            with s3:
                metric_card("HTTP 429", str(rejected_429), tone="error" if rejected_429 > 0 else "normal")
            with s4:
                metric_card("Serving Replicas", str(len(instances)))
            st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)

    with tab_arch:
        st.markdown("#### Complete System Architecture")
        render_detailed_architecture_diagram()

        st.markdown("#### Engineering Matrix")
        matrix_df = pd.DataFrame(
            [
                {"Component": "FastAPI + SQLAlchemy", "Implemented Mechanism": "REST APIs, Pydantic validation, persistent job lifecycle", "Problem Solved": "Authoritative durable job state & contracts"},
                {"Component": "Redis Streams + AsyncIO Workers", "Implemented Mechanism": "Consumer groups + semaphore-bounded concurrent execution", "Problem Solved": "Horizontal worker scaling & non-blocking throughput"},
                {"Component": "Priority & Delayed Scheduler", "Implemented Mechanism": "Redis Sorted Sets + atomic Lua dispatch + backlog gate", "Problem Solved": "Ordered dispatch, delayed execution, bounded stream lag"},
                {"Component": "Execution Safety (Phase 5)", "Implemented Mechanism": "Renewable leases, fencing tokens, delivery generations, Full Jitter retries, timeouts", "Problem Solved": "Split-brain prevention & bounded transient recovery"},
                {"Component": "Crash Recovery & DLQ", "Implemented Mechanism": "Redis XAUTOCLAIM + PG–Redis reconciliation + idempotent DLQ", "Problem Solved": "Zero lost jobs on worker crash or mid-flight failure"},
                {"Component": "API Idempotency", "Implemented Mechanism": "Idempotency-Key + canonical SHA-256 + PG unique constraint", "Problem Solved": "Duplicate-free retries & 409 conflict detection"},
                {"Component": "Distributed Rate Limiter", "Implemented Mechanism": "Atomic Redis Lua Token Bucket & Exact Sliding Window Log", "Problem Solved": "Consistent cross-replica quota enforcement"},
                {"Component": "Nginx + Admission Control", "Implemented Mechanism": "Round Robin + dynamic DNS + PG FOR UPDATE max capacity", "Problem Solved": "Scalable API tier & bounded queue overload protection"},
            ]
        )
        st.dataframe(matrix_df, use_container_width=True, hide_index=True)

        st.markdown(f"**Swagger API Documentation**: [{PUBLIC_API_URL}/docs]({PUBLIC_API_URL}/docs)")

        st.markdown("#### Recorded Benchmark & Verification Results")
        st.caption(
            "Recorded from isolated Phase 8 benchmarks and Phase 5–6 verification runs on Apple M1 (not live metrics)."
        )
        verified_df = pd.DataFrame(
            [
                {"Experiment": "API Scaling (Phase 8, u=20 read)", "Condition": "1 vs 2 vs 3 API replicas via Nginx", "Observed Result": "172.8 -> 313.2 (1.81x, p95 22ms) -> 294.2 req/s"},
                {"Experiment": "Worker AsyncIO Concurrency (Phase 8)", "Condition": "60 x 0.5s generate_report, 1x1 vs 1x3", "Observed Result": "32.35s (1.86 jobs/s) vs 11.60s (5.17 jobs/s, 2.79x)"},
                {"Experiment": "Worker Horizontal Scaling (Phase 8)", "Condition": "60 x 0.5s, 1x3 vs 2x3 vs 3x3", "Observed Result": "11.60s -> 7.20s (1.61x) -> 5.07s (11.83 jobs/s, 2.29x)"},
                {"Experiment": "Rate-Limiter Lua Ops (Phase 8, c=50)", "Condition": "1,000 Redis Lua decisions (accepted / saturated)", "Observed Result": "TB: 11.0k/13.3k dec/s (136B); SW: 12.5k/14.1k dec/s (1,880B)"},
                {"Experiment": "Worker Crash Recovery (Phase 8)", "Condition": "18 jobs (12x4s + 6 flaky), docker kill 1 worker", "Observed Result": "3/3 interrupted recovered; 18/18 completed in 21.04s"},
                {"Experiment": "Redis Outage Fail-Closed (Phase 8)", "Condition": "Stop bench Redis during POST/GET, then restore", "Observed Result": "503 fail-closed, 0 leaked jobs; resumed 201 -> completed"},
                {"Experiment": "Short Endurance (Phase 8, 5 min)", "Condition": "2 APIs, 2 workers, u=15 mixed 70/30", "Observed Result": "22,417 accepted (74.79 req/s, p95 41ms), 0.009% errors"},
                {"Experiment": "Concurrent Idempotency & Queue Cap (5D/6B)", "Condition": "5 identical POSTs + MAX_OUTSTANDING_JOBS=3", "Observed Result": "[201, 200x4], conflict 409; queue_full 503 at cap"},
            ]
        )
        st.dataframe(verified_df, use_container_width=True, hide_index=True)


# ---------------------------------------------------------------------------
# Main App
# ---------------------------------------------------------------------------

def render_sidebar(client: TaskFlowApiClient) -> None:
    with st.sidebar:
        st.markdown('<div class="tf-wordmark">TaskFlow</div>', unsafe_allow_html=True)
        st.markdown('<div class="tf-subtitle">Infrastructure Console</div>', unsafe_allow_html=True)

        selected = st.radio(
            "Navigation",
            SECTIONS,
            index=SECTIONS.index(st.session_state["active_section"]),
            label_visibility="collapsed",
        )
        st.session_state["active_section"] = selected

        st.markdown('<div class="tf-divider"></div>', unsafe_allow_html=True)
        st.markdown("**Refresh Controls**")
        st.session_state["auto_refresh"] = st.toggle(
            "Auto-refresh", value=bool(st.session_state["auto_refresh"])
        )
        st.session_state["refresh_seconds"] = st.selectbox(
            "Interval (seconds)",
            [5, 10, 30],
            index=[5, 10, 30].index(int(st.session_state["refresh_seconds"])),
        )
        if st.button("Refresh now", use_container_width=True):
            st.session_state["rate_limit_until"] = 0.0
            st.rerun()

        last_ts = st.session_state.get("last_refresh_utc") or "Not yet refreshed"
        st.caption(f"Last refresh: {last_ts}")

        st.markdown('<div class="tf-divider"></div>', unsafe_allow_html=True)
        st.markdown("**Connectivity**")
        health_res = client.get_health()
        if health_res.ok and isinstance(health_res.data, dict):
            h = health_res.data
            st.caption(f"API: reachable | PG: {h.get('database')} | Redis: {h.get('redis')}")
        else:
            st.caption(f"API: unreachable ({health_res.error or health_res.status_code})")
        st.caption(f"Swagger: {PUBLIC_API_URL}/docs")


def render_active_monitoring_section(client: TaskFlowApiClient, section: str) -> None:
    if section == "System Overview":
        render_system_overview(client)
    elif section == "Task Processing":
        render_task_processing(client)
    elif section == "Fault Tolerance & Reliability":
        render_fault_tolerance(client)
    elif section == "Rate Limiting & API Traffic":
        render_rate_limiting(client)


def main() -> None:
    st.set_page_config(
        page_title="TaskFlow — Infrastructure Console",
        layout="wide",
        initial_sidebar_state="expanded",
    )
    apply_console_styles()
    init_session_state()

    client = get_client()
    render_sidebar(client)

    active = st.session_state["active_section"]
    if active == "Playground & Engineering":
        # Playground stays outside auto-refreshing fragment so forms/results are never interrupted.
        render_playground(client)
    else:
        run_every = int(st.session_state["refresh_seconds"]) if st.session_state["auto_refresh"] else None

        @st.fragment(run_every=run_every)
        def _live_panel() -> None:
            render_active_monitoring_section(client, active)

        _live_panel()


if __name__ == "__main__":
    main()

