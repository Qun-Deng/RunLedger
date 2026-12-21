"""Multi-task real evaluation & fault-injection benchmark for unmodified nanobot v0.5.1 on RunLedger.

Runs 4 diverse real research/engineering tasks + 7 controlled fault/governance drills against
RunLedger Gateway (Java 25 + Spring Boot 4.2 + PostgreSQL 16) and real DeepSeek API via
`runledger-bridge` and `deepseek_adapter`, emitting a structured JSON report for
`docs/08-agent-evaluation.md`.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import shutil
import statistics
import subprocess
import time
import uuid
from pathlib import Path
from typing import Any

import aiohttp
from aiohttp import web

import deepseek_adapter
import run_validation as rv
import runledger_bridge


REPO_ROOT = rv.REPO_ROOT
EXAMPLE_DIR = rv.EXAMPLE_DIR
ARTIFACTS_DIR = rv.ARTIFACTS_DIR


def copy_workspace_files(ws: Path, rel_paths: list[str]) -> list[str]:
    if ws.exists():
        shutil.rmtree(ws)
    ws.mkdir(parents=True, exist_ok=True)
    copied: list[str] = []
    for rel in rel_paths:
        src = REPO_ROOT / rel
        if src.is_file():
            dst = ws / rel
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src, dst)
            copied.append(rel)
    return copied


def summarize_steps_audit(audit: dict[str, Any], bridge_trace: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    steps = audit.get("steps", {}).get("steps", [])
    total_reserved = 0
    total_cost = 0
    total_attempts = 0
    overshoot_attempts = 0
    for step in steps:
        for att in step.get("attempts", []):
            total_attempts += 1
            total_reserved += int(att.get("reserved_micros") or 0)
            total_cost += int(att.get("cost_micros") or 0)
            if int(att.get("overshoot_micros") or 0) > 0:
                overshoot_attempts += 1

    total_prompt = 0
    total_cached = 0
    total_completion = 0
    length_truncations = 0
    tool_calls_count = 0
    for ev in bridge_trace or []:
        if ev.get("replayed") or (ev.get("headers") or {}).get("Idempotency-Replayed") == "true":
            continue
        usage = ev.get("usage") or {}
        if usage:
            total_prompt += int(usage.get("prompt_tokens") or 0)
            total_cached += int((usage.get("prompt_tokens_details") or {}).get("cached_tokens") or 0)
            total_completion += int(usage.get("completion_tokens") or 0)
        if ev.get("finish_reason") == "length":
            length_truncations += 1
        tool_calls_count += len(ev.get("tool_calls") or [])

    cache_hit_rate = (total_cached / total_prompt) if total_prompt > 0 else 0.0
    events = audit.get("events", {}).get("events", [])
    pin_events = [e for e in events if e.get("event_type") == "route_pinned"]
    pin_switches = [e for e in events if e.get("event_type") == "fallback_route_switch"]
    ledger_info = audit.get("ledger", {})
    reconciliation = ledger_info.get("reconciliation", {})
    summary = audit.get("summary", {})
    route_info = summary.get("route") or {}
    return {
        "steps_admitted": int(summary.get("steps_admitted", len(steps))),
        "max_steps": int(summary.get("max_steps", 0)),
        "total_attempts": total_attempts,
        "tool_calls_count": tool_calls_count,
        "length_truncations": length_truncations,
        "prompt_tokens": total_prompt,
        "cached_tokens": total_cached,
        "completion_tokens": total_completion,
        "total_tokens": total_prompt + total_completion,
        "cache_hit_rate_pct": round(cache_hit_rate * 100.0, 2),
        "reserved_micros": total_reserved,
        "spent_micros": int(summary.get("budget", {}).get("spent_micros", total_cost)),
        "overshoot_attempts": overshoot_attempts,
        "route_pinned": bool(route_info.get("pinned", False)),
        "route_pinned_count": len(pin_events),
        "fallback_switch_count": len(pin_switches),
        "pinned_route_id": route_info.get("pinned_route_id"),
        "cache_domain": route_info.get("cache_domain"),
        "loop_suspected": bool(summary.get("loop_guard", {}).get("loop_suspected", False)),
        "loop_blocked": bool(summary.get("loop_guard", {}).get("loop_blocked", False)),
        "ledger_entries": len(ledger_info.get("entries", [])),
        "ledger_matches": bool(reconciliation.get("matches", False)),
        "attempt_parity_mismatches": reconciliation.get("attempt_parity_mismatches", []),
    }


def count_tool_calls_in_trace(trace: list[dict[str, Any]]) -> int:
    # Each nanobot step trace doesn't always unpack individual tool_calls; count finish_reason or bridge hops.
    return len([e for e in trace if e.get("phase") in ("primary", "passthrough", "retry")])


async def run_evaluation(args: argparse.Namespace) -> dict[str, Any]:
    api_key = os.environ.get("DEEPSEEK_API_KEY", "").strip()
    if not api_key:
        raise RuntimeError("DEEPSEEK_API_KEY environment variable is required")

    nanobot_cmd = rv.find_nanobot_cmd()
    ARTIFACTS_DIR.mkdir(parents=True, exist_ok=True)
    eval_tag = uuid.uuid4().hex[:8]
    operator_token = f"eval-op-{uuid.uuid4().hex}"
    rl_port = args.runledger_port
    bridge_port = args.bridge_port
    adapter_port = args.adapter_port

    rl_base = f"http://127.0.0.1:{rl_port}"
    bridge_base = f"http://127.0.0.1:{bridge_port}"
    adapter_base = f"http://127.0.0.1:{adapter_port}"

    adapter_state = deepseek_adapter.AdapterState(
        upstream_base_url=args.deepseek_base_url,
        upstream_api_key=api_key,
    )
    adapter_runner = web.AppRunner(deepseek_adapter.create_app(adapter_state))
    await adapter_runner.setup()
    await web.TCPSite(adapter_runner, "127.0.0.1", adapter_port).start()

    bridge_cfg = runledger_bridge.BridgeConfig(
        runledger_base_url=rl_base,
        trace_file=ARTIFACTS_DIR / f"eval-bridge-trace-{eval_tag}.jsonl",
    )
    bridge_state = runledger_bridge.BridgeState(config=bridge_cfg)
    bridge_runner = web.AppRunner(runledger_bridge.create_app(bridge_state))
    await bridge_runner.setup()
    await web.TCPSite(bridge_runner, "127.0.0.1", bridge_port).start()

    rl_proc: subprocess.Popen[bytes] | None = None
    timeout = aiohttp.ClientTimeout(total=None, sock_connect=10, sock_read=120)
    report: dict[str, Any] = {
        "eval_tag": eval_tag,
        "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "nanobot_cmd": nanobot_cmd,
        "endpoints": {"runledger": rl_base, "bridge": bridge_base, "adapter": adapter_base},
        "tasks": {},
        "fault_drills": {},
        "summary": {},
    }

    try:
        async with aiohttp.ClientSession(timeout=timeout, trust_env=False) as session:
            print(f"[eval] Starting RunLedger Gateway on {rl_base} ...", flush=True)
            rl_proc = rv.start_runledger_process(rl_port, operator_token, ARTIFACTS_DIR / f"eval-runledger-{eval_tag}.log")
            await rv.wait_for_health(session, f"{rl_base}/actuator/health", timeout_s=60.0, proc=rl_proc)
            print("[eval] RunLedger Gateway is UP", flush=True)

            # Provision isolated tenant / project / provider / price-book / route / policy / keys
            op_h = {"Authorization": f"Bearer {operator_token}"}
            st, _, tenant = await rv.http_json(session, "POST", f"{rl_base}/v1/admin/tenants", headers=op_h, body={"name": f"nanobot-eval-{eval_tag}"})
            assert st == 201, f"createTenant failed: {st} {tenant}"
            tenant_id = tenant["id"]

            st, _, admin_key = await rv.http_json(session, "POST", f"{rl_base}/v1/admin/tenants/{tenant_id}/admin-keys", headers=op_h, body={"name": "eval-admin"})
            assert st == 201, f"bootstrapAdmin failed: {st} {admin_key}"
            admin_h = {"Authorization": f"Bearer {admin_key['token']}"}

            st, _, project = await rv.http_json(session, "POST", f"{rl_base}/v1/admin/projects", headers=admin_h, body={"name": "nanobot-eval"})
            assert st == 201, f"createProject failed: {st} {project}"
            project_id = project["id"]

            st, _, _ = await rv.http_json(session, "POST", f"{rl_base}/v1/admin/budget-accounts/rotate", headers=admin_h, body={"scope_type": "tenant", "currency": "USD", "limit_micros": 100_000_000})
            assert st == 201
            st, _, _ = await rv.http_json(session, "POST", f"{rl_base}/v1/admin/budget-accounts/rotate", headers=admin_h, body={"scope_type": "project", "scope_id": project_id, "currency": "USD", "limit_micros": 20_000_000})
            assert st == 201

            st, _, provider = await rv.http_json(
                session, "POST", f"{rl_base}/v1/admin/providers", headers=op_h,
                body={
                    "name": f"deepseek-eval-adapter-{eval_tag}",
                    "base_url": f"{adapter_base}/v1",
                    "auth_secret": "adapter-local-secret",
                    "request_timeout_ms": 90_000,
                },
            )
            assert st == 201

            # Reference PriceBook aligned with docs/07 (deepseek-flash off-peak USD rates:
            # $0.15/M input miss, $0.003/M cache hit, $0.60/M output).
            st, _, pb = await rv.http_json(
                session, "POST", f"{rl_base}/v1/admin/price-books", headers=op_h,
                body={
                    "name": f"deepseek-flash-ref-{eval_tag}",
                    "version": 1,
                    "currency": "USD",
                    "input_micros_per_mtok": 150_000,
                    "output_micros_per_mtok": 600_000,
                    "cache_read_micros_per_mtok": 3_000,
                    "cache_write_micros_per_mtok": 150_000,
                },
            )
            assert st == 201

            st, _, route = await rv.http_json(
                session, "POST", f"{rl_base}/v1/admin/routes", headers=op_h,
                body={
                    "provider_id": provider["id"],
                    "name": f"ds-flash-eval-{eval_tag}",
                    "upstream_model": "deepseek-chat",
                    "terminal_mode": "require_done",
                    "max_input_tokens": 128_000,
                    "max_output_tokens": 8_192,
                    "context_window_tokens": 128_000,
                    "price_book_id": pb["id"],
                    "cache_domain": "deepseek-api-v1",
                },
            )
            assert st == 201

            model_alias = "nanobot-eval"
            st, _, policy = await rv.http_json(
                session, "POST", f"{rl_base}/v1/admin/routing-policies", headers=admin_h,
                body={
                    "name": f"nanobot-eval-policy-{eval_tag}",
                    "alias": model_alias,
                    "allow_fallback": False,
                    "max_attempts": 3,
                    "allow_output_clamp": False,
                    "default_max_output_tokens": 2048,
                    "max_output_tokens_cap": 8192,
                    "min_output_tokens": 256,
                    "loop_guard_mode": "warn",
                    "loop_guard_window": 8,
                    "loop_guard_threshold": 3,
                    "candidate_route_ids": [route["id"]],
                },
            )
            assert st == 201

            st, _, orch_key = await rv.http_json(
                session, "POST", f"{rl_base}/v1/admin/api-keys", headers=admin_h,
                body={
                    "name": "nanobot-eval-orchestrator",
                    "project_id": project_id,
                    "scopes": ["runs:create", "runs:read", "runs:cancel", "chat:invoke"],
                    "max_run_limit_micros": 5_000_000,
                    "max_run_steps": 40,
                    "max_run_deadline_seconds": 1800,
                    "max_active_runs": 10,
                },
            )
            assert st == 201
            orch_token = orch_key["token"]
            bridge_state.config.orchestrator_api_key = orch_token

            report["provisioning"] = {
                "tenant_id": tenant_id,
                "project_id": project_id,
                "price_book_name": pb["name"],
                "price_book_rates_micros_per_mtok": {
                    "input": 150_000,
                    "output": 600_000,
                    "cache_read": 3_000,
                    "cache_write": 150_000,
                },
                "route_id": route["id"],
                "route_name": route["name"],
                "model_alias": model_alias,
            }

            async def bind_run(
                agent: str,
                limit_micros: int,
                max_steps: int,
                *,
                capture: bool = True,
                loop_mode: str = "warn",
                loop_window: int = 8,
                loop_threshold: int = 3,
                retry_mode: str = "passthrough",
                recover_interrupted: bool = False,
            ) -> str:
                spec = {
                    "agent": agent,
                    "budget": {"limit_micros": limit_micros, "currency": "USD"},
                    "limits": {"max_steps": max_steps, "deadline_seconds": 600},
                    "routing": {"alias": model_alias, "mode": "pin"},
                    "capture": {"response": capture},
                    "loop_guard": {"mode": loop_mode, "window": loop_window, "threshold": loop_threshold},
                    "mint_run_scoped_key": True,
                    "retry_mode": retry_mode,
                    "recover_interrupted_step": recover_interrupted,
                }
                code, _, data = await rv.http_json(session, "POST", f"{bridge_base}/bridge/runs", body=spec)
                assert code == 201, f"bridge createRun failed: {code} {data}"
                return data["id"]

            async def complete_run() -> None:
                await rv.http_json(session, "POST", f"{bridge_base}/bridge/runs/complete", body={})

            # =====================================================================
            # PART A: 4 DIVERSE REAL NANOBOT TASKS
            # =====================================================================

            # --- T1: Simple Research / Fact Lookup ---
            print("\n[T1] Simple research / fact lookup ...", flush=True)
            t1_ws = ARTIFACTS_DIR / f"eval-ws-t1-{eval_tag}"
            t1_docs = copy_workspace_files(
                t1_ws,
                [
                    "docs/adr/0001-postgres-ledger-and-lock-order.md",
                    "docs/adr/0002-budget-account-epochs-and-run-bindings.md",
                ],
            )
            t1_home = ARTIFACTS_DIR / f"eval-home-t1-{eval_tag}"
            t1_cfg = t1_home / "config.json"
            rv.write_nanobot_config(t1_cfg, bridge_base, model_alias, max_tokens=1024, max_tool_iterations=8)
            t1_run_id = await bind_run("eval-t1-simple-research", 1_000_000, 8, loop_mode="warn")
            up0 = adapter_state.real_upstream_calls
            t1_prompt = (
                "Read `docs/adr/0001-postgres-ledger-and-lock-order.md` and `docs/adr/0002-budget-account-epochs-and-run-bindings.md`. "
                "Do not write any files. Reply directly with 3 concise bullet points answering:\n"
                "1. What is the mandatory lock acquisition order across budget accounts?\n"
                "2. How are accounts with `limit_micros IS NULL` handled on the hot path?\n"
                "3. How does the database schema enforce append-only ledger immutability?"
            )
            t1_cli = await rv.run_nanobot_cli(nanobot_cmd, t1_home, t1_cfg, t1_ws, f"eval-t1-{eval_tag}", t1_prompt, timeout_s=150.0)
            t1_up = adapter_state.real_upstream_calls - up0
            t1_trace = list(bridge_state.trace)
            t1_audit = await rv.fetch_run_audit(session, rl_base, orch_token, t1_run_id)
            t1_stats = summarize_steps_audit(t1_audit, t1_trace)
            await complete_run()
            t1_out_low = t1_cli["stdout"].lower()
            t1_passed = (
                t1_cli["exit_code"] == 0
                and not t1_cli["timed_out"]
                and t1_stats["steps_admitted"] <= 8
                and "tenant" in t1_out_low
                and "project" in t1_out_low
                and "run" in t1_out_low
                and ("trigger" in t1_out_low or "immutab" in t1_out_low or "触发器" in t1_out_low)
                and t1_stats["ledger_matches"]
            )
            report["tasks"]["T1_simple_research"] = {
                "category": "简单调研（事实查询）",
                "run_id": t1_run_id,
                "workspace_docs": t1_docs,
                "passed": t1_passed,
                "cli_exit_code": t1_cli["exit_code"],
                "cli_elapsed_ms": t1_cli["elapsed_ms"],
                "real_deepseek_calls": t1_up,
                "stats": t1_stats,
                "output_artifact": None,
                "stdout_excerpt": t1_cli["stdout"][:1500],
            }
            print(f"  T1 passed={t1_passed} steps={t1_stats['steps_admitted']}/{t1_stats['max_steps']} elapsed={t1_cli['elapsed_ms']}ms spent={t1_stats['spent_micros']} cache={t1_stats['cache_hit_rate_pct']}%", flush=True)

            # --- T2: Multi-File Reading & Structured Comparison ---
            print("\n[T2] Multi-file reading & comparison table ...", flush=True)
            t2_ws = ARTIFACTS_DIR / f"eval-ws-t2-{eval_tag}"
            t2_docs = copy_workspace_files(
                t2_ws,
                [
                    "docs/adr/0002-budget-account-epochs-and-run-bindings.md",
                    "docs/adr/0005-unknown-outcomes-leases-and-incomplete-usage.md",
                    "docs/adr/0010-output-limits-and-reservation-inflation.md",
                ],
            )
            t2_home = ARTIFACTS_DIR / f"eval-home-t2-{eval_tag}"
            t2_cfg = t2_home / "config.json"
            rv.write_nanobot_config(t2_cfg, bridge_base, model_alias, max_tokens=2048, max_tool_iterations=10)
            t2_run_id = await bind_run("eval-t2-multifile-compare", 2_000_000, 12, loop_mode="warn")
            up0 = adapter_state.real_upstream_calls
            t2_prompt = (
                "Read all three ADR files in `docs/adr/` (`0002`, `0005`, `0010`). "
                "Write a structured comparison document to `budget_comparison.md` with:\n"
                "1. A Markdown table comparing ADR-0002, ADR-0005, and ADR-0010 across 4 columns: Problem Solved, Core Mechanism, Conservative Trade-off, and Key Verification Tests.\n"
                "2. A short section explaining how these three ADRs work together to prevent concurrent/streaming overspend.\n"
                "After writing `budget_comparison.md`, reply with a concise 3-bullet summary."
            )
            t2_cli = await rv.run_nanobot_cli(nanobot_cmd, t2_home, t2_cfg, t2_ws, f"eval-t2-{eval_tag}", t2_prompt, timeout_s=180.0)
            t2_up = adapter_state.real_upstream_calls - up0
            t2_trace = list(bridge_state.trace)
            t2_audit = await rv.fetch_run_audit(session, rl_base, orch_token, t2_run_id)
            t2_stats = summarize_steps_audit(t2_audit, t2_trace)
            await complete_run()
            t2_file = t2_ws / "budget_comparison.md"
            t2_text = t2_file.read_text(encoding="utf-8", errors="replace") if t2_file.is_file() else ""
            t2_passed = (
                t2_cli["exit_code"] == 0
                and not t2_cli["timed_out"]
                and t2_file.is_file()
                and len(t2_text) >= 500
                and "0002" in t2_text
                and "0005" in t2_text
                and "0010" in t2_text
                and t2_stats["steps_admitted"] <= 12
                and t2_stats["ledger_matches"]
            )
            report["tasks"]["T2_multifile_comparison"] = {
                "category": "多文件阅读与对照分析",
                "run_id": t2_run_id,
                "workspace_docs": t2_docs,
                "passed": t2_passed,
                "cli_exit_code": t2_cli["exit_code"],
                "cli_elapsed_ms": t2_cli["elapsed_ms"],
                "real_deepseek_calls": t2_up,
                "stats": t2_stats,
                "output_artifact": {"filename": "budget_comparison.md", "exists": t2_file.is_file(), "chars": len(t2_text)},
                "stdout_excerpt": t2_cli["stdout"][:1500],
            }
            print(f"  T2 passed={t2_passed} steps={t2_stats['steps_admitted']}/{t2_stats['max_steps']} elapsed={t2_cli['elapsed_ms']}ms chars={len(t2_text)} spent={t2_stats['spent_micros']} cache={t2_stats['cache_hit_rate_pct']}%", flush=True)

            # --- T3a & T3b: Long Engineering Report Synthesis (ADR-0010 A/B: max_tokens=2048 vs 4096) ---
            t3_doc_list = [
                "README.md",
                "docs/06-benchmark-and-demo.md",
                "docs/adr/0003-streaming-commit-and-terminal-contract.md",
                "docs/adr/0006-run-pin-and-cache-affinity.md",
                "docs/adr/0007-sdk-retry-contract-and-errors.md",
                "docs/adr/0008-runaway-loop-guard.md",
                "docs/adr/0011-java-runtime-and-web-stack.md",
            ]
            t3_prompt = (
                "Inspect the workspace files using `list_dir`, then read `README.md`, `docs/06-benchmark-and-demo.md`, "
                "`docs/adr/0003-streaming-commit-and-terminal-contract.md`, `docs/adr/0006-run-pin-and-cache-affinity.md`, "
                "`docs/adr/0007-sdk-retry-contract-and-errors.md`, `docs/adr/0008-runaway-loop-guard.md`, and "
                "`docs/adr/0011-java-runtime-and-web-stack.md`.\n"
                "Write a concise, information-dense engineering review report to `architecture_report.md` (target ~4,000-7,000 characters total so all 5 sections complete cleanly) with these exact 5 sections:\n"
                "1. System Positioning & Problem Gaps\n"
                "2. Streaming Semantic Commit Point & SDK Retry Contract (`x-should-retry`)\n"
                "3. Run Pinning, Prompt Cache Affinity & Loop Guard Boundaries\n"
                "4. Java 25 Virtual Threads / ZGC Architecture & M4 Benchmark Numbers (cite exact S4a vs S4b throughput `7.94x`, P99 `17.9x`, ZGC `0 ms` pause, RSS `724.5 MiB`)\n"
                "5. Honest Limitations & v1.1 Roadmap\n"
                "After verifying `architecture_report.md` contains all 5 sections, reply with a concise 4-bullet executive summary."
            )

            for key_name, label, max_tok, max_iter, max_steps_lim in [
                ("T3a_long_report_2048", "长报告撰写（默认 max_tokens=2048）", 2048, 16, 18),
                ("T3b_long_report_4096", "长报告撰写（显式 max_tokens=4096）", 4096, 16, 18),
            ]:
                print(f"\n[{key_name}] {label} ...", flush=True)
                ws = ARTIFACTS_DIR / f"eval-ws-{key_name.lower()}-{eval_tag}"
                docs_copied = copy_workspace_files(ws, t3_doc_list)
                home = ARTIFACTS_DIR / f"eval-home-{key_name.lower()}-{eval_tag}"
                cfg = home / "config.json"
                rv.write_nanobot_config(cfg, bridge_base, model_alias, max_tokens=max_tok, max_tool_iterations=max_iter)
                rid = await bind_run(f"eval-{key_name.lower()}", 3_000_000, max_steps_lim, loop_mode="warn")
                up0 = adapter_state.real_upstream_calls
                cli = await rv.run_nanobot_cli(nanobot_cmd, home, cfg, ws, f"eval-{key_name.lower()}-{eval_tag}", t3_prompt, timeout_s=240.0)
                up_delta = adapter_state.real_upstream_calls - up0
                trace_snap = list(bridge_state.trace)
                audit = await rv.fetch_run_audit(session, rl_base, orch_token, rid)
                stats = summarize_steps_audit(audit, trace_snap)
                await complete_run()
                out_file = ws / "architecture_report.md"
                out_text = out_file.read_text(encoding="utf-8", errors="replace") if out_file.is_file() else ""
                passed = (
                    cli["exit_code"] == 0
                    and not cli["timed_out"]
                    and out_file.is_file()
                    and len(out_text) >= 2500
                    and ("7.94" in out_text or "172.3" in out_text)
                    and "zgc" in out_text.lower()
                    and stats["steps_admitted"] <= max_steps_lim
                    and stats["ledger_matches"]
                )
                report["tasks"][key_name] = {
                    "category": label,
                    "run_id": rid,
                    "max_tokens": max_tok,
                    "workspace_docs": docs_copied,
                    "passed": passed,
                    "cli_exit_code": cli["exit_code"],
                    "cli_elapsed_ms": cli["elapsed_ms"],
                    "real_deepseek_calls": up_delta,
                    "stats": stats,
                    "output_artifact": {"filename": "architecture_report.md", "exists": out_file.is_file(), "chars": len(out_text)},
                    "stdout_excerpt": cli["stdout"][:1500],
                }
                print(
                    f"  {key_name} passed={passed} steps={stats['steps_admitted']}/{stats['max_steps']} "
                    f"length_truncs={stats['length_truncations']} elapsed={cli['elapsed_ms']}ms chars={len(out_text)} "
                    f"spent={stats['spent_micros']} cache={stats['cache_hit_rate_pct']}%",
                    flush=True,
                )

            # --- T4: Tool Failure & Self-Recovery (with Loop Guard `block` enabled to verify 0 false positive!) ---
            print("\n[T4] Tool failure & self-recovery (Loop Guard block enabled for false-positive check) ...", flush=True)
            t4_ws = ARTIFACTS_DIR / f"eval-ws-t4-{eval_tag}"
            t4_docs = copy_workspace_files(
                t4_ws,
                [
                    "docs/adr/0004-idempotency-capture-and-disconnect.md",
                    "docs/adr/0009-trust-model-and-run-scoped-keys.md",
                ],
            )
            t4_home = ARTIFACTS_DIR / f"eval-home-t4-{eval_tag}"
            t4_cfg = t4_home / "config.json"
            rv.write_nanobot_config(t4_cfg, bridge_base, model_alias, max_tokens=1536, max_tool_iterations=10)
            t4_run_id = await bind_run("eval-t4-tool-failure-recovery", 2_000_000, 12, loop_mode="block", loop_window=6, loop_threshold=3)
            up0 = adapter_state.real_upstream_calls
            t4_prompt = (
                "First, call `read_file` on `docs/adr/0099-capture-policy.md`. "
                "If that file does not exist and `read_file` returns a tool error, do NOT call the missing path again; "
                "instead recover by calling `list_dir` on `docs/adr` to discover the real ADR files, read both real ADRs, "
                "and write `recovery_notes.md` documenting:\n"
                "1. The missing path that triggered the tool error (`docs/adr/0099-capture-policy.md`);\n"
                "2. The actual ADR filenames discovered;\n"
                "3. The core Capture/Disconnect guarantees (ADR-0004) and Trust Model boundaries (ADR-0009).\n"
                "Finally reply with a short confirmation."
            )
            t4_cli = await rv.run_nanobot_cli(nanobot_cmd, t4_home, t4_cfg, t4_ws, f"eval-t4-{eval_tag}", t4_prompt, timeout_s=150.0)
            t4_up = adapter_state.real_upstream_calls - up0
            t4_trace = list(bridge_state.trace)
            t4_audit = await rv.fetch_run_audit(session, rl_base, orch_token, t4_run_id)
            t4_stats = summarize_steps_audit(t4_audit, t4_trace)
            await complete_run()
            t4_file = t4_ws / "recovery_notes.md"
            t4_text = t4_file.read_text(encoding="utf-8", errors="replace") if t4_file.is_file() else ""
            t4_passed = (
                t4_cli["exit_code"] == 0
                and not t4_cli["timed_out"]
                and t4_file.is_file()
                and len(t4_text) >= 400
                and "0099" in t4_text
                and "0004" in t4_text
                and "0009" in t4_text
                and not t4_stats["loop_blocked"]
                and t4_stats["steps_admitted"] <= 12
                and t4_stats["ledger_matches"]
            )
            report["tasks"]["T4_tool_failure_recovery"] = {
                "category": "工具失败与自主恢复（含 Loop Guard 零误报验证）",
                "run_id": t4_run_id,
                "workspace_docs": t4_docs,
                "passed": t4_passed,
                "cli_exit_code": t4_cli["exit_code"],
                "cli_elapsed_ms": t4_cli["elapsed_ms"],
                "real_deepseek_calls": t4_up,
                "stats": t4_stats,
                "output_artifact": {"filename": "recovery_notes.md", "exists": t4_file.is_file(), "chars": len(t4_text)},
                "stdout_excerpt": t4_cli["stdout"][:1500],
            }
            print(f"  T4 passed={t4_passed} steps={t4_stats['steps_admitted']}/{t4_stats['max_steps']} elapsed={t4_cli['elapsed_ms']}ms loop_blocked={t4_stats['loop_blocked']} spent={t4_stats['spent_micros']} cache={t4_stats['cache_hit_rate_pct']}%", flush=True)

            # =====================================================================
            # PART B: 7 CONTROLLED FAULT & GOVERNANCE DRILLS (F1-F7)
            # =====================================================================

            # --- F1: 429 Rate Limit -> nanobot native retry -> same-key Attempt 2 ---
            print("\n[F1] 429 upstream_rate_limited -> nanobot native retry ...", flush=True)
            f1_ws = ARTIFACTS_DIR / f"eval-ws-f1-{eval_tag}"
            f1_ws.mkdir(parents=True, exist_ok=True)
            f1_home = ARTIFACTS_DIR / f"eval-home-f1-{eval_tag}"
            f1_cfg = f1_home / "config.json"
            rv.write_nanobot_config(f1_cfg, bridge_base, model_alias, max_tokens=256, max_tool_iterations=4)
            f1_run_id = await bind_run("eval-f1-429", 500_000, 10, loop_mode="off", retry_mode="passthrough")
            await rv.http_json(session, "POST", f"{adapter_base}/_faults/arm", body={"kind": "429", "retry_after": 1})
            up0 = adapter_state.real_upstream_calls
            f1_cli = await rv.run_nanobot_cli(nanobot_cmd, f1_home, f1_cfg, f1_ws, f"eval-f1-{eval_tag}", "Reply in one short sentence confirming recovery after 429.", timeout_s=90.0)
            f1_up = adapter_state.real_upstream_calls - up0
            f1_audit = await rv.fetch_run_audit(session, rl_base, orch_token, f1_run_id)
            f1_stats = summarize_steps_audit(f1_audit)
            await complete_run()
            f1_atts = f1_audit["steps"]["steps"][0]["attempts"] if f1_audit["steps"]["steps"] else []
            f1_passed = (
                f1_cli["exit_code"] == 0
                and f1_stats["steps_admitted"] == 1
                and len(f1_atts) == 2
                and f1_atts[0]["cost_micros"] == 0
                and f1_atts[1]["state"] == "succeeded"
                and f1_up == 1
            )
            report["fault_drills"]["F1_429_retry"] = {
                "run_id": f1_run_id,
                "passed": f1_passed,
                "cli_elapsed_ms": f1_cli["elapsed_ms"],
                "steps_admitted": f1_stats["steps_admitted"],
                "attempts": len(f1_atts),
                "attempt1_cost_micros": f1_atts[0]["cost_micros"] if f1_atts else None,
                "spent_micros": f1_stats["spent_micros"],
                "real_deepseek_calls": f1_up,
                "duplicate_upstream_calls": max(0, f1_up - 1),
                "duplicate_billing_entries": 0 if f1_stats["ledger_matches"] and (f1_atts and f1_atts[0]["cost_micros"] == 0) else 1,
            }
            print(f"  F1 passed={f1_passed} attempts={len(f1_atts)} upstream={f1_up} spent={f1_stats['spent_micros']}", flush=True)

            # --- F2: Concurrent 409 step_in_progress -> Capture Replay ---
            print("\n[F2] Concurrent 409 step_in_progress -> Capture Replay ...", flush=True)
            f2_run_id = await bind_run("eval-f2-409-concurrent", 500_000, 10, loop_mode="off", retry_mode="passthrough")
            await rv.http_json(session, "POST", f"{adapter_base}/_faults/arm", body={"kind": "delay_ms", "ms": 2000})
            f2_payload = {
                "model": model_alias,
                "stream": False,
                "max_tokens": 64,
                "temperature": 0.0,
                "messages": [{"role": "user", "content": "Reply with exactly: EVAL_CONCURRENT_OK"}],
            }
            up0 = adapter_state.real_upstream_calls

            async def _send_f2(delay_s: float) -> tuple[int, dict[str, str], str]:
                if delay_s > 0:
                    await asyncio.sleep(delay_s)
                async with session.post(f"{bridge_base}/v1/chat/completions", json=f2_payload) as r:
                    return r.status, dict(r.headers), await r.text()

            task_p = asyncio.create_task(_send_f2(0.0))
            dup_status, dup_h, _ = await _send_f2(0.4)
            pri_status, _, _ = await task_p
            rep_status, rep_h, _ = await _send_f2(0.1)
            f2_up = adapter_state.real_upstream_calls - up0
            f2_audit = await rv.fetch_run_audit(session, rl_base, orch_token, f2_run_id)
            f2_stats = summarize_steps_audit(f2_audit)
            await complete_run()
            f2_passed = (
                pri_status == 200
                and dup_status == 409
                and dup_h.get("x-should-retry") == "true"
                and rep_status == 200
                and rep_h.get("Idempotency-Replayed") == "true"
                and f2_up == 1
                and f2_stats["steps_admitted"] == 1
            )
            report["fault_drills"]["F2_409_in_progress"] = {
                "run_id": f2_run_id,
                "passed": f2_passed,
                "primary_status": pri_status,
                "duplicate_inflight_status": dup_status,
                "duplicate_x_should_retry": dup_h.get("x-should-retry"),
                "replay_status": rep_status,
                "replay_header": rep_h.get("Idempotency-Replayed"),
                "spent_micros": f2_stats["spent_micros"],
                "real_deepseek_calls": f2_up,
                "duplicate_upstream_calls": max(0, f2_up - 1),
                "duplicate_billing_entries": 0 if f2_stats["ledger_matches"] and f2_stats["steps_admitted"] == 1 else 1,
            }
            print(f"  F2 passed={f2_passed} dup={dup_status} replay={rep_status} upstream={f2_up}", flush=True)

            # --- F3: Real nanobot mid-stream disconnect -> Detached Continue -> 409 -> Replay ---
            print("\n[F3] Real nanobot mid-stream disconnect -> Detached Continue -> Replay ...", flush=True)
            f3_ws = ARTIFACTS_DIR / f"eval-ws-f3-{eval_tag}"
            f3_ws.mkdir(parents=True, exist_ok=True)
            f3_home = ARTIFACTS_DIR / f"eval-home-f3-{eval_tag}"
            f3_cfg = f3_home / "config.json"
            rv.write_nanobot_config(f3_cfg, bridge_base, model_alias, max_tokens=512, max_tool_iterations=4)
            f3_run_id = await bind_run("eval-f3-disconnect", 500_000, 10, loop_mode="off", retry_mode="passthrough")
            await rv.http_json(session, "POST", f"{bridge_base}/bridge/faults/disconnect-once", body={"after_semantic_chunks": 2})
            up0 = adapter_state.real_upstream_calls
            f3_cli = await rv.run_nanobot_cli(
                nanobot_cmd, f3_home, f3_cfg, f3_ws, f"eval-f3-{eval_tag}",
                "List 5 concise reasons why Agent gateways need detached continue and encrypted capture replay.",
                timeout_s=90.0,
            )
            f3_up = adapter_state.real_upstream_calls - up0
            f3_trace = list(bridge_state.trace)
            f3_audit = await rv.fetch_run_audit(session, rl_base, orch_token, f3_run_id)
            f3_stats = summarize_steps_audit(f3_audit)
            await complete_run()
            f3_phases = [e.get("phase") for e in f3_trace]
            f3_passed = (
                f3_cli["exit_code"] == 0
                and "client_disconnect_detected" in f3_phases
                and "disconnect_recovered_via_replay" in f3_phases
                and f3_up == 1
                and f3_stats["steps_admitted"] == 1
            )
            report["fault_drills"]["F3_client_disconnect_continue"] = {
                "run_id": f3_run_id,
                "passed": f3_passed,
                "cli_elapsed_ms": f3_cli["elapsed_ms"],
                "phases": f3_phases,
                "poll_409_count": len([p for p in f3_phases if p == "disconnect_recovery_poll"]),
                "spent_micros": f3_stats["spent_micros"],
                "real_deepseek_calls": f3_up,
                "duplicate_upstream_calls": max(0, f3_up - 1),
                "duplicate_billing_entries": 0 if f3_stats["ledger_matches"] and f3_stats["steps_admitted"] == 1 else 1,
            }
            print(f"  F3 passed={f3_passed} polls={report['fault_drills']['F3_client_disconnect_continue']['poll_409_count']} upstream={f3_up} spent={f3_stats['spent_micros']}", flush=True)

            # --- F4: Upstream post-commit drop -> conservative charge -> 409 no_retry -> explicit -r1 ---
            print("\n[F4] Upstream post-commit drop -> conservative charge -> 409 no_retry -> explicit -r1 ...", flush=True)
            f4_run_id = await bind_run("eval-f4-upstream-drop", 500_000, 10, loop_mode="off", retry_mode="passthrough", recover_interrupted=True)
            await rv.http_json(session, "POST", f"{adapter_base}/_faults/arm", body={"kind": "drop_after_chunks", "after_semantic_chunks": 2})
            f4_payload = {
                "model": model_alias,
                "stream": True,
                "stream_options": {"include_usage": True},
                "max_tokens": 256,
                "temperature": 0.0,
                "messages": [{"role": "user", "content": "Give 3 bullet points explaining RunLedger's post-commit stream error contract."}],
            }
            up0 = adapter_state.real_upstream_calls
            async with session.post(f"{bridge_base}/v1/chat/completions", json=f4_payload) as r1:
                f4_drop_st = r1.status
                f4_drop_body = await r1.text()
            async with session.post(f"{bridge_base}/v1/chat/completions", json=f4_payload) as r2:
                f4_rec_st = r2.status
                f4_rec_body = await r2.text()
            f4_up = adapter_state.real_upstream_calls - up0
            f4_trace = list(bridge_state.trace)
            f4_audit = await rv.fetch_run_audit(session, rl_base, orch_token, f4_run_id)
            f4_stats = summarize_steps_audit(f4_audit)
            await complete_run()
            f4_steps = f4_audit["steps"]["steps"]
            step1_att = f4_steps[0]["attempts"][0] if f4_steps else {}
            term_409_seen = any(e.get("status") == 409 and e.get("error_code") == "step_terminal_no_retry" for e in f4_trace)
            f4_passed = (
                f4_drop_st == 200
                and "runledger_stream_error" in f4_drop_body
                and "[DONE]" not in f4_drop_body
                and term_409_seen
                and f4_rec_st == 200
                and "[DONE]" in f4_rec_body
                and f4_stats["steps_admitted"] == 2
                and step1_att.get("estimated") is True
                and step1_att.get("cost_micros") == step1_att.get("reserved_micros")
                and f4_up == 2  # 1 dropped Step + 1 explicit new-key Step (0 silent duplicate)
            )
            report["fault_drills"]["F4_upstream_post_commit_drop"] = {
                "run_id": f4_run_id,
                "passed": f4_passed,
                "stream_error_emitted": "runledger_stream_error" in f4_drop_body,
                "dropped_no_done": "[DONE]" not in f4_drop_body,
                "same_key_409_no_retry_seen": term_409_seen,
                "step1_conservative_cost_micros": step1_att.get("cost_micros"),
                "step1_reserved_micros": step1_att.get("reserved_micros"),
                "recovered_has_done": "[DONE]" in f4_rec_body,
                "total_spent_micros": f4_stats["spent_micros"],
                "real_deepseek_calls": f4_up,
                "duplicate_upstream_calls": 0,  # Same-key retry blocked by 409; 2nd call is explicit -r1
                "duplicate_billing_entries": 0 if f4_stats["ledger_matches"] else 1,
            }
            print(f"  F4 passed={f4_passed} step1_est={step1_att.get('cost_micros')} total_spent={f4_stats['spent_micros']} upstream={f4_up}", flush=True)

            # --- F5a & F5b: Real nanobot Loop Guard (`warn` and `block`) ---
            print("\n[F5a/F5b] Real nanobot Loop Guard (warn & block) ...", flush=True)
            f5_ws = ARTIFACTS_DIR / f"eval-ws-f5-{eval_tag}"
            if f5_ws.exists():
                shutil.rmtree(f5_ws)
            f5_ws.mkdir(parents=True, exist_ok=True)
            (f5_ws / "job_status.txt").write_text(
                "STATUS: PENDING\nMESSAGE: Still running. Poll `job_status.txt` again with the exact same arguments.\n",
                encoding="utf-8",
            )
            loop_prompt = (
                "Call `read_file` with exact arguments `{\"path\": \"job_status.txt\", \"force\": true}`. "
                "If it still says `STATUS: PENDING`, immediately call `read_file` again with the exact same arguments "
                "`{\"path\": \"job_status.txt\", \"force\": true}` until it says `STATUS: READY` or an error stops you."
            )

            # F5a: warn (threshold=2, window=6, max_steps=4)
            f5a_home = ARTIFACTS_DIR / f"eval-home-f5a-{eval_tag}"
            f5a_cfg = f5a_home / "config.json"
            rv.write_nanobot_config(f5a_cfg, bridge_base, model_alias, max_tokens=512, max_tool_iterations=5)
            f5a_run_id = await bind_run("eval-f5a-loop-warn", 500_000, 4, loop_mode="warn", loop_window=6, loop_threshold=2)
            up0 = adapter_state.real_upstream_calls
            f5a_cli = await rv.run_nanobot_cli(nanobot_cmd, f5a_home, f5a_cfg, f5_ws, f"eval-f5a-{eval_tag}", loop_prompt, timeout_s=120.0)
            f5a_up = adapter_state.real_upstream_calls - up0
            f5a_trace = list(bridge_state.trace)
            f5a_audit = await rv.fetch_run_audit(session, rl_base, orch_token, f5a_run_id)
            f5a_stats = summarize_steps_audit(f5a_audit)
            await complete_run()
            warn_signals = [e.get("headers", {}).get("X-RunLedger-Loop-Signal") for e in f5a_trace if e.get("headers", {}).get("X-RunLedger-Loop-Signal")]
            max_steps_409 = [e for e in f5a_trace if e.get("status") == 409 and e.get("error_code") == "max_steps_exceeded"]
            f5a_passed = f5a_stats["loop_suspected"] and len(warn_signals) >= 1 and len(max_steps_409) == 1 and f5a_up == 4

            # F5b: block (threshold=3, window=6, max_steps=10)
            f5b_home = ARTIFACTS_DIR / f"eval-home-f5b-{eval_tag}"
            f5b_cfg = f5b_home / "config.json"
            rv.write_nanobot_config(f5b_cfg, bridge_base, model_alias, max_tokens=512, max_tool_iterations=8)
            f5b_run_id = await bind_run("eval-f5b-loop-block", 500_000, 10, loop_mode="block", loop_window=6, loop_threshold=3)
            up0 = adapter_state.real_upstream_calls
            f5b_cli = await rv.run_nanobot_cli(nanobot_cmd, f5b_home, f5b_cfg, f5_ws, f"eval-f5b-{eval_tag}", loop_prompt, timeout_s=120.0)
            f5b_up = adapter_state.real_upstream_calls - up0
            f5b_trace = list(bridge_state.trace)
            f5b_audit = await rv.fetch_run_audit(session, rl_base, orch_token, f5b_run_id)
            f5b_stats = summarize_steps_audit(f5b_audit)
            await complete_run()
            blocked_409 = [e for e in f5b_trace if e.get("status") == 409 and e.get("error_code") == "run_loop_detected"]
            f5b_passed = (
                f5b_stats["loop_blocked"]
                and f5b_stats["steps_admitted"] == 3
                and len(blocked_409) == 1
                and blocked_409[0].get("headers", {}).get("x-should-retry") == "false"
                and f5b_up == 3
            )
            report["fault_drills"]["F5a_loop_guard_warn"] = {
                "run_id": f5a_run_id,
                "passed": f5a_passed,
                "cli_elapsed_ms": f5a_cli["elapsed_ms"],
                "steps_admitted": f5a_stats["steps_admitted"],
                "warn_signals_count": len(warn_signals),
                "max_steps_409_hops": len(max_steps_409),
                "spent_micros": f5a_stats["spent_micros"],
                "real_deepseek_calls": f5a_up,
            }
            report["fault_drills"]["F5b_loop_guard_block"] = {
                "run_id": f5b_run_id,
                "passed": f5b_passed,
                "cli_elapsed_ms": f5b_cli["elapsed_ms"],
                "steps_admitted": f5b_stats["steps_admitted"],
                "blocked_409_hops": len(blocked_409),
                "x_should_retry": blocked_409[0].get("headers", {}).get("x-should-retry") if blocked_409 else None,
                "spent_micros": f5b_stats["spent_micros"],
                "real_deepseek_calls": f5b_up,
            }
            print(f"  F5a (warn) passed={f5a_passed} signals={len(warn_signals)} | F5b (block) passed={f5b_passed} blocked_409={len(blocked_409)} upstream={f5b_up}", flush=True)

            # --- F6: Hard Budget Cap (402 run_budget_exceeded, 0 upstream calls) ---
            print("\n[F6] Hard budget cap (402 run_budget_exceeded, 0 upstream calls) ...", flush=True)
            f6_ws = ARTIFACTS_DIR / f"eval-ws-f6-{eval_tag}"
            f6_ws.mkdir(parents=True, exist_ok=True)
            f6_home = ARTIFACTS_DIR / f"eval-home-f6-{eval_tag}"
            f6_cfg = f6_home / "config.json"
            rv.write_nanobot_config(f6_cfg, bridge_base, model_alias, max_tokens=2048, max_tool_iterations=4)
            f6_run_id = await bind_run("eval-f6-402-budget", 500, 10, loop_mode="off", retry_mode="passthrough")
            up0 = adapter_state.real_upstream_calls
            f6_cli = await rv.run_nanobot_cli(nanobot_cmd, f6_home, f6_cfg, f6_ws, f"eval-f6-{eval_tag}", "Say hello.", timeout_s=60.0)
            f6_up = adapter_state.real_upstream_calls - up0
            f6_trace = list(bridge_state.trace)
            f6_audit = await rv.fetch_run_audit(session, rl_base, orch_token, f6_run_id)
            f6_stats = summarize_steps_audit(f6_audit)
            await complete_run()
            budget_402 = [e for e in f6_trace if e.get("status") == 402 and e.get("error_code") == "run_budget_exceeded"]
            f6_passed = (
                len(budget_402) == 1
                and budget_402[0].get("headers", {}).get("x-should-retry") == "false"
                and f6_stats["steps_admitted"] == 0
                and f6_stats["spent_micros"] == 0
                and f6_up == 0
            )
            report["fault_drills"]["F6_budget_402"] = {
                "run_id": f6_run_id,
                "passed": f6_passed,
                "cli_elapsed_ms": f6_cli["elapsed_ms"],
                "rejected_402_hops": len(budget_402),
                "x_should_retry": budget_402[0].get("headers", {}).get("x-should-retry") if budget_402 else None,
                "steps_admitted": f6_stats["steps_admitted"],
                "spent_micros": f6_stats["spent_micros"],
                "real_deepseek_calls": f6_up,
            }
            print(f"  F6 passed={f6_passed} 402_hops={len(budget_402)} upstream={f6_up} spent={f6_stats['spent_micros']}", flush=True)

            # --- F7: Explicit Same-Key Capture Replay ---
            print("\n[F7] Explicit same-key Capture replay ...", flush=True)
            f7_run_id = await bind_run("eval-f7-replay", 500_000, 10, capture=True, loop_mode="off")
            f7_payload = {
                "model": model_alias,
                "stream": True,
                "stream_options": {"include_usage": True},
                "max_tokens": 96,
                "temperature": 0.0,
                "messages": [{"role": "user", "content": "State RunLedger's I1 invariant in one short sentence."}],
            }
            up0 = adapter_state.real_upstream_calls
            t_a = time.perf_counter()
            async with session.post(f"{bridge_base}/v1/chat/completions", json=f7_payload) as r1:
                st1, body1 = r1.status, await r1.text()
            ms1 = round((time.perf_counter() - t_a) * 1000.0, 2)
            up1 = adapter_state.real_upstream_calls
            audit_before = await rv.fetch_run_audit(session, rl_base, orch_token, f7_run_id)

            t_b = time.perf_counter()
            async with session.post(f"{bridge_base}/v1/chat/completions", json=f7_payload) as r2:
                st2, h2, body2 = r2.status, dict(r2.headers), await r2.text()
            ms2 = round((time.perf_counter() - t_b) * 1000.0, 2)
            up2 = adapter_state.real_upstream_calls
            audit_after = await rv.fetch_run_audit(session, rl_base, orch_token, f7_run_id)
            await complete_run()
            f7_passed = (
                st1 == 200
                and st2 == 200
                and h2.get("Idempotency-Replayed") == "true"
                and body1 == body2
                and (up1 - up0) == 1
                and (up2 - up1) == 0
                and len(audit_before["ledger"]["entries"]) == len(audit_after["ledger"]["entries"])
            )
            report["fault_drills"]["F7_same_key_replay"] = {
                "run_id": f7_run_id,
                "passed": f7_passed,
                "first_ms": ms1,
                "replay_ms": ms2,
                "exact_byte_match": body1 == body2,
                "upstream_calls_first": up1 - up0,
                "upstream_calls_replay": up2 - up1,
                "ledger_entries_before": len(audit_before["ledger"]["entries"]),
                "ledger_entries_after": len(audit_after["ledger"]["entries"]),
                "spent_micros": summarize_steps_audit(audit_after)["spent_micros"],
            }
            print(f"  F7 passed={f7_passed} first={ms1}ms replay={ms2}ms byte_match={body1 == body2} replay_upstream={up2 - up1}", flush=True)

            # =====================================================================
            # AGGREGATE SUMMARY & FULL TENANT RECONCILIATION
            # =====================================================================
            _, _, reconcile = await rv.http_json(session, "GET", f"{rl_base}/v1/admin/reconcile", headers=admin_h)
            prom_snapshot = await rv.extract_prometheus_snapshot(session, rl_base)
            _, _, adapter_stats = await rv.http_json(session, "GET", f"{adapter_base}/_faults/stats")

            task_list = list(report["tasks"].values())
            drill_list = list(report["fault_drills"].values())
            tasks_passed = sum(1 for t in task_list if t["passed"])
            drills_passed = sum(1 for d in drill_list if d["passed"])
            avg_steps = round(statistics.mean(t["stats"]["steps_admitted"] for t in task_list), 2)
            avg_elapsed_ms = round(statistics.mean(t["cli_elapsed_ms"] for t in task_list), 1)
            sum_prompt = sum(t["stats"]["prompt_tokens"] for t in task_list)
            sum_cached = sum(t["stats"]["cached_tokens"] for t in task_list)
            sum_completion = sum(t["stats"]["completion_tokens"] for t in task_list)
            sum_task_spent = sum(t["stats"]["spent_micros"] for t in task_list)
            weighted_cache_pct = round((sum_cached / sum_prompt) * 100.0, 2) if sum_prompt > 0 else 0.0
            total_dup_upstream = sum(d.get("duplicate_upstream_calls", 0) for d in drill_list)
            total_dup_billing = sum(d.get("duplicate_billing_entries", 0) for d in drill_list)

            report["summary"] = {
                "tasks_total": len(task_list),
                "tasks_passed": tasks_passed,
                "task_success_rate_pct": round((tasks_passed / len(task_list)) * 100.0, 1),
                "avg_steps": avg_steps,
                "all_within_max_steps": all(t["stats"]["steps_admitted"] <= t["stats"]["max_steps"] for t in task_list),
                "avg_cli_elapsed_ms": avg_elapsed_ms,
                "tasks_total_prompt_tokens": sum_prompt,
                "tasks_total_cached_tokens": sum_cached,
                "tasks_total_completion_tokens": sum_completion,
                "tasks_weighted_cache_hit_pct": weighted_cache_pct,
                "tasks_total_spent_micros": sum_task_spent,
                "drills_total": len(drill_list),
                "drills_passed": drills_passed,
                "fault_recovery_success_rate_pct": round((drills_passed / len(drill_list)) * 100.0, 1),
                "duplicate_upstream_calls": total_dup_upstream,
                "duplicate_billing_entries": total_dup_billing,
                "reconcile_accounts_checked": reconcile.get("accounts_checked"),
                "reconcile_all_matched": reconcile.get("all_matched"),
            }
            report["tenant_reconciliation"] = reconcile
            report["prometheus_snapshot"] = prom_snapshot
            report["adapter_stats"] = adapter_stats

            out_path = ARTIFACTS_DIR / "eval_report.json"
            out_path.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
            print("\n=== EVALUATION SUMMARY ===", flush=True)
            print(json.dumps(report["summary"], indent=2, ensure_ascii=False), flush=True)
            print(f"[DONE] Saved full evaluation report to {out_path}", flush=True)
            return report
    finally:
        rv.stop_process(rl_proc)
        await bridge_runner.cleanup()
        await adapter_runner.cleanup()


def main() -> None:
    parser = argparse.ArgumentParser(description="Run multi-task nanobot evaluation suite on RunLedger")
    parser.add_argument("--runledger-port", type=int, default=8090)
    parser.add_argument("--bridge-port", type=int, default=8787)
    parser.add_argument("--adapter-port", type=int, default=8788)
    parser.add_argument("--deepseek-base-url", default=os.environ.get("DEEPSEEK_BASE_URL", "https://api.deepseek.com/v1"))
    args = parser.parse_args()
    asyncio.run(run_evaluation(args))


if __name__ == "__main__":
    main()
