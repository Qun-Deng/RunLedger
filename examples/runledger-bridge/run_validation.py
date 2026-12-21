"""End-to-end real-application validation of unmodified nanobot v0.5.1 on RunLedger.

Executes real nanobot CLI runs pointed via `providers.custom` at `runledger-bridge` ->
RunLedger Gateway (Java 25 + Spring Boot 4.2 + PostgreSQL 16) -> DeepSeek API (via the
strict openai_chat_v1 usage adapter).

Collects real evidence for:
1. Real multi-step research task (Step/Attempt trace, tool calls, prompt cache hits, cost, ledger)
2. Same-key idempotent Capture replay (zero upstream hit, zero extra ledger entry)
3. Real nanobot tool calls & Loop Guard (`warn` + `block` with `409 run_loop_detected` & `x-should-retry: false`)
4. Fault recovery:
   - 4a: `429 upstream_rate_limited` -> nanobot native retry -> same-key atomic Attempt 2
   - 4b: `409 step_in_progress` (concurrent duplicate) + mid-stream client disconnect -> Detached Continue -> Capture replay
   - 4c: Post-commit upstream stream drop -> `upstream_interrupted` conservative charge -> `409 step_terminal_no_retry` -> explicit fresh-key recovery
5. Hard budget cap (`402 run_budget_exceeded`), zero-discrepancy tenant reconciliation, and Prometheus counters.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import shutil
import subprocess
import sys
import time
import uuid
from pathlib import Path
from typing import Any

import aiohttp
from aiohttp import web

import deepseek_adapter
import runledger_bridge


REPO_ROOT = Path(__file__).resolve().parents[2]
EXAMPLE_DIR = Path(__file__).resolve().parent
ARTIFACTS_DIR = EXAMPLE_DIR / "artifacts"
VENV_SCRIPTS = EXAMPLE_DIR / ".venv" / "Scripts"


def find_nanobot_cmd() -> list[str]:
    venv_py = VENV_SCRIPTS / "python.exe"
    if venv_py.is_file():
        return [str(venv_py), "-m", "nanobot"]
    found = shutil.which("nanobot")
    if found:
        return [found]
    return [sys.executable, "-m", "nanobot"]


def find_jdk25_java() -> str:
    candidates = [
        Path.home() / ".jdks" / "temurin-25.0.5.1" / "bin" / "java.exe",
        Path(os.environ.get("JAVA_HOME", "")) / "bin" / "java.exe" if os.environ.get("JAVA_HOME") else None,
    ]
    for c in candidates:
        if c and c.is_file():
            return str(c)
    found = shutil.which("java")
    if found:
        return found
    raise FileNotFoundError("JDK 25 java.exe not found")


async def http_json(
    session: aiohttp.ClientSession,
    method: str,
    url: str,
    *,
    headers: dict[str, str] | None = None,
    body: Any = None,
) -> tuple[int, dict[str, str], Any]:
    async with session.request(method, url, headers=headers, json=body) as resp:
        text = await resp.text()
        try:
            data = json.loads(text) if text else {}
        except json.JSONDecodeError:
            data = {"raw": text}
        return resp.status, dict(resp.headers), data


async def wait_for_health(
    session: aiohttp.ClientSession,
    url: str,
    timeout_s: float = 45.0,
    proc: subprocess.Popen[bytes] | None = None,
) -> None:
    deadline = time.monotonic() + timeout_s
    last_err = ""
    while time.monotonic() < deadline:
        if proc is not None and proc.poll() is not None:
            raise RuntimeError(f"Process exited prematurely with code {proc.returncode} before {url} became healthy")
        try:
            async with session.get(url) as resp:
                if resp.status == 200:
                    return
                last_err = f"HTTP {resp.status}"
        except Exception as exc:
            last_err = str(exc)
        await asyncio.sleep(0.5)
    raise RuntimeError(f"Service at {url} did not become healthy within {timeout_s}s: {last_err}")


def start_runledger_process(port: int, operator_token: str, log_path: Path) -> subprocess.Popen[bytes]:
    jar = REPO_ROOT / "target" / "runledger-0.1.0-SNAPSHOT.jar"
    if not jar.is_file():
        raise FileNotFoundError(f"RunLedger JAR missing at {jar}; run mvnw package -DskipTests first")
    java_exe = find_jdk25_java()
    log_path.parent.mkdir(parents=True, exist_ok=True)
    log_fh = log_path.open("wb")
    java_tmp = ARTIFACTS_DIR / "java-tmp"
    java_tmp.mkdir(parents=True, exist_ok=True)
    cmd = [
        java_exe,
        "-XX:+UseZGC",
        "-Xms256m",
        "-Xmx512m",
        f"-Djava.io.tmpdir={java_tmp}",
        "-jar",
        str(jar),
        f"--server.port={port}",
        f"--spring.datasource.url={os.environ.get('SPRING_DATASOURCE_URL', 'jdbc:postgresql://localhost:55432/runledger')}",
        f"--spring.datasource.username={os.environ.get('SPRING_DATASOURCE_USERNAME', 'runledger')}",
        f"--spring.datasource.password={os.environ.get('SPRING_DATASOURCE_PASSWORD', 'runledger')}",
        f"--runledger.admin.operator-token={operator_token}",
        "--runledger.security.allowed-private-hosts=127.0.0.1,localhost",
        "--runledger.dev-seed.enabled=false",
        "--runledger.lease.resolve-grace-seconds=5",
        "--logging.level.root=WARN",
        "--logging.level.com.runledger=INFO",
    ]
    proc = subprocess.Popen(cmd, stdout=log_fh, stderr=subprocess.STDOUT, cwd=str(REPO_ROOT))
    proc._log_fh = log_fh  # type: ignore[attr-defined]
    return proc


def stop_process(proc: subprocess.Popen[bytes] | None) -> None:
    if proc is None:
        return
    try:
        proc.terminate()
        proc.wait(timeout=10)
    except Exception:
        try:
            proc.kill()
        except Exception:
            pass
    log_fh = getattr(proc, "_log_fh", None)
    if log_fh is not None:
        try:
            log_fh.close()
        except Exception:
            pass


def write_nanobot_config(
    config_path: Path,
    bridge_base_url: str,
    model_alias: str,
    *,
    max_tokens: int = 2048,
    max_tool_iterations: int = 12,
) -> None:
    template = json.loads((EXAMPLE_DIR / "nanobot.config.template.json").read_text(encoding="utf-8"))
    template["providers"]["custom"]["apiBase"] = bridge_base_url.rstrip("/") + "/v1"
    template["agents"]["defaults"]["model"] = model_alias
    template["agents"]["defaults"]["maxTokens"] = max_tokens
    template["agents"]["defaults"]["maxToolIterations"] = max_tool_iterations
    config_path.parent.mkdir(parents=True, exist_ok=True)
    config_path.write_text(json.dumps(template, indent=2, ensure_ascii=False), encoding="utf-8")


async def run_nanobot_cli(
    nanobot_cmd: list[str],
    home_dir: Path,
    config_path: Path,
    workspace_dir: Path,
    session_id: str,
    prompt: str,
    timeout_s: float = 180.0,
) -> dict[str, Any]:
    home_dir.mkdir(parents=True, exist_ok=True)
    workspace_dir.mkdir(parents=True, exist_ok=True)
    env = os.environ.copy()
    env["PYTHONUTF8"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"
    env["NO_PROXY"] = "127.0.0.1,localhost"
    env["no_proxy"] = "127.0.0.1,localhost"
    # Isolate nanobot's Path.home() (~/.nanobot/updates/runtime.lock) inside artifacts/
    # without modifying nanobot core code or touching the user's real ~/.nanobot.
    env["USERPROFILE"] = str(home_dir)
    env["HOME"] = str(home_dir)
    nb_tmp = home_dir / "tmp"
    nb_tmp.mkdir(parents=True, exist_ok=True)
    env["TEMP"] = str(nb_tmp)
    env["TMP"] = str(nb_tmp)
    cmd = [
        *nanobot_cmd,
        "--home",
        str(home_dir / ".nanobot"),
        "agent",
        "--config",
        str(config_path),
        "--workspace",
        str(workspace_dir),
        "--session",
        session_id,
        "--no-markdown",
        "--logs",
        "-m",
        prompt,
    ]
    t0 = time.perf_counter()
    proc = await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env=env,
    )
    try:
        stdout_b, stderr_b = await asyncio.wait_for(proc.communicate(), timeout=timeout_s)
    except asyncio.TimeoutError:
        proc.kill()
        await proc.communicate()
        return {
            "exit_code": -1,
            "timed_out": True,
            "elapsed_ms": round((time.perf_counter() - t0) * 1000.0, 2),
            "stdout": "",
            "stderr": f"Timed out after {timeout_s}s",
        }
    return {
        "exit_code": proc.returncode,
        "timed_out": False,
        "elapsed_ms": round((time.perf_counter() - t0) * 1000.0, 2),
        "stdout": stdout_b.decode("utf-8", errors="replace"),
        "stderr": stderr_b.decode("utf-8", errors="replace"),
    }


def prepare_research_workspace(ws: Path) -> list[str]:
    if ws.exists():
        shutil.rmtree(ws)
    ws.mkdir(parents=True, exist_ok=True)
    files_to_copy = [
        "README.md",
        "docs/06-benchmark-and-demo.md",
        "docs/adr/0001-postgres-ledger-and-lock-order.md",
        "docs/adr/0003-streaming-commit-and-terminal-contract.md",
        "docs/adr/0004-idempotency-capture-and-disconnect.md",
        "docs/adr/0007-sdk-retry-contract-and-errors.md",
        "docs/adr/0008-runaway-loop-guard.md",
    ]
    copied: list[str] = []
    for rel in files_to_copy:
        src = REPO_ROOT / rel
        if src.is_file():
            dst = ws / rel
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src, dst)
            copied.append(rel)
    return copied


async def fetch_run_audit(
    session: aiohttp.ClientSession,
    rl_base: str,
    orch_token: str,
    run_id: str,
) -> dict[str, Any]:
    h = {"Authorization": f"Bearer {orch_token}"}
    _, _, summary = await http_json(session, "GET", f"{rl_base}/v1/runs/{run_id}", headers=h)
    _, _, steps = await http_json(session, "GET", f"{rl_base}/v1/runs/{run_id}/steps", headers=h)
    _, _, events = await http_json(session, "GET", f"{rl_base}/v1/runs/{run_id}/events?limit=200", headers=h)
    _, _, ledger = await http_json(session, "GET", f"{rl_base}/v1/runs/{run_id}/ledger", headers=h)
    return {
        "summary": summary,
        "steps": steps,
        "events": events,
        "ledger": ledger,
    }


async def extract_prometheus_snapshot(session: aiohttp.ClientSession, rl_base: str) -> dict[str, str]:
    async with session.get(f"{rl_base}/actuator/prometheus") as resp:
        text = await resp.text()
    interesting: dict[str, str] = {}
    for line in text.splitlines():
        if line.startswith("runledger_") and not line.startswith("runledger_admission_duration_bucket") and not line.startswith("runledger_ttft_duration_bucket") and not line.startswith("runledger_request_duration_bucket"):
            parts = line.split(" ", 1)
            if len(parts) == 2:
                interesting[parts[0]] = parts[1]
    return interesting


async def run_all_scenarios(args: argparse.Namespace) -> dict[str, Any]:
    api_key = os.environ.get("DEEPSEEK_API_KEY", "").strip()
    if not api_key:
        raise RuntimeError("DEEPSEEK_API_KEY environment variable is required")

    nanobot_cmd = find_nanobot_cmd()
    ARTIFACTS_DIR.mkdir(parents=True, exist_ok=True)
    run_tag = uuid.uuid4().hex[:8]
    operator_token = f"val-op-{uuid.uuid4().hex}"
    rl_port = args.runledger_port
    bridge_port = args.bridge_port
    adapter_port = args.adapter_port

    rl_base = f"http://127.0.0.1:{rl_port}"
    bridge_base = f"http://127.0.0.1:{bridge_port}"
    adapter_base = f"http://127.0.0.1:{adapter_port}"

    # 1) Start in-process DeepSeek strict-openai_chat_v1 adapter
    adapter_state = deepseek_adapter.AdapterState(
        upstream_base_url=args.deepseek_base_url,
        upstream_api_key=api_key,
    )
    adapter_app = deepseek_adapter.create_app(adapter_state)
    adapter_runner = web.AppRunner(adapter_app)
    await adapter_runner.setup()
    await web.TCPSite(adapter_runner, "127.0.0.1", adapter_port).start()

    # 2) Start in-process runledger-bridge
    bridge_cfg = runledger_bridge.BridgeConfig(
        runledger_base_url=rl_base,
        trace_file=ARTIFACTS_DIR / f"bridge-trace-{run_tag}.jsonl",
    )
    bridge_state = runledger_bridge.BridgeState(config=bridge_cfg)
    bridge_app = runledger_bridge.create_app(bridge_state)
    bridge_runner = web.AppRunner(bridge_app)
    await bridge_runner.setup()
    await web.TCPSite(bridge_runner, "127.0.0.1", bridge_port).start()

    rl_proc: subprocess.Popen[bytes] | None = None
    timeout = aiohttp.ClientTimeout(total=None, sock_connect=10, sock_read=120)
    report: dict[str, Any] = {
        "run_tag": run_tag,
        "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "nanobot_cmd": nanobot_cmd,
        "endpoints": {"runledger": rl_base, "bridge": bridge_base, "adapter": adapter_base},
        "scenarios": {},
    }

    try:
        async with aiohttp.ClientSession(timeout=timeout, trust_env=False) as session:
            # 3) Start RunLedger Gateway if not externally supplied
            if args.start_runledger:
                print(f"[setup] Starting RunLedger Gateway on {rl_base} ...", flush=True)
                rl_proc = start_runledger_process(rl_port, operator_token, ARTIFACTS_DIR / f"runledger-{run_tag}.log")
                await wait_for_health(session, f"{rl_base}/actuator/health", timeout_s=60.0, proc=rl_proc)
                print("[setup] RunLedger Gateway is UP", flush=True)
            else:
                operator_token = args.operator_token or operator_token
                await wait_for_health(session, f"{rl_base}/actuator/health", timeout_s=10.0)

            # 4) Provision isolated Tenant, Project, Provider, DeepSeek PriceBook, Route, Policy, Keys via Admin HTTP API
            op_h = {"Authorization": f"Bearer {operator_token}"}
            st, _, tenant = await http_json(session, "POST", f"{rl_base}/v1/admin/tenants", headers=op_h, body={"name": f"nanobot-val-{run_tag}"})
            assert st == 201, f"createTenant failed: {st} {tenant}"
            tenant_id = tenant["id"]

            st, _, admin_key = await http_json(session, "POST", f"{rl_base}/v1/admin/tenants/{tenant_id}/admin-keys", headers=op_h, body={"name": "val-admin"})
            assert st == 201, f"bootstrapAdmin failed: {st} {admin_key}"
            admin_h = {"Authorization": f"Bearer {admin_key['token']}"}

            st, _, project = await http_json(session, "POST", f"{rl_base}/v1/admin/projects", headers=admin_h, body={"name": "nanobot-research"})
            assert st == 201, f"createProject failed: {st} {project}"
            project_id = project["id"]

            st, _, _ = await http_json(session, "POST", f"{rl_base}/v1/admin/budget-accounts/rotate", headers=admin_h, body={"scope_type": "tenant", "currency": "USD", "limit_micros": 50_000_000})
            assert st == 201
            st, _, _ = await http_json(session, "POST", f"{rl_base}/v1/admin/budget-accounts/rotate", headers=admin_h, body={"scope_type": "project", "scope_id": project_id, "currency": "USD", "limit_micros": 10_000_000})
            assert st == 201

            st, _, provider = await http_json(
                session, "POST", f"{rl_base}/v1/admin/providers", headers=op_h,
                body={
                    "name": f"deepseek-adapter-{run_tag}",
                    "base_url": f"{adapter_base}/v1",
                    "auth_secret": "adapter-local-secret",
                    "request_timeout_ms": 90_000,
                },
            )
            assert st == 201, f"createProvider failed: {st} {provider}"

            # DeepSeek official off-peak pricing (Sunday 2026-12-20):
            # deepseek-chat (deepseek-flash): input miss $0.15/M, cache hit $0.003/M, output $0.60/M
            st, _, pb = await http_json(
                session, "POST", f"{rl_base}/v1/admin/price-books", headers=op_h,
                body={
                    "name": f"deepseek-flash-offpeak-{run_tag}",
                    "version": 1,
                    "currency": "USD",
                    "input_micros_per_mtok": 150_000,
                    "output_micros_per_mtok": 600_000,
                    "cache_read_micros_per_mtok": 3_000,
                    "cache_write_micros_per_mtok": 150_000,
                },
            )
            assert st == 201, f"createPriceBook failed: {st} {pb}"

            st, _, route = await http_json(
                session, "POST", f"{rl_base}/v1/admin/routes", headers=op_h,
                body={
                    "provider_id": provider["id"],
                    "name": f"ds-flash-primary-{run_tag}",
                    "upstream_model": "deepseek-chat",
                    "terminal_mode": "require_done",
                    "max_input_tokens": 128_000,
                    "max_output_tokens": 8_192,
                    "context_window_tokens": 128_000,
                    "price_book_id": pb["id"],
                    "cache_domain": "deepseek-api-v1",
                },
            )
            assert st == 201, f"createRoute failed: {st} {route}"

            model_alias = "nanobot-research"
            st, _, policy = await http_json(
                session, "POST", f"{rl_base}/v1/admin/routing-policies", headers=admin_h,
                body={
                    "name": f"nanobot-policy-{run_tag}",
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
            assert st == 201, f"createRoutingPolicy failed: {st} {policy}"

            st, _, orch_key = await http_json(
                session, "POST", f"{rl_base}/v1/admin/api-keys", headers=admin_h,
                body={
                    "name": "nanobot-orchestrator",
                    "project_id": project_id,
                    "scopes": ["runs:create", "runs:read", "runs:cancel", "chat:invoke"],
                    "max_run_limit_micros": 5_000_000,
                    "max_run_steps": 40,
                    "max_run_deadline_seconds": 1800,
                    "max_active_runs": 10,
                },
            )
            assert st == 201, f"createApiKey failed: {st} {orch_key}"
            orch_token = orch_key["token"]
            bridge_state.config.orchestrator_api_key = orch_token

            report["provisioning"] = {
                "tenant_id": tenant_id,
                "project_id": project_id,
                "provider_id": provider["id"],
                "price_book_id": pb["id"],
                "price_book_rates_micros_per_mtok": {
                    "input": 150_000,
                    "output": 600_000,
                    "cache_read": 3_000,
                    "cache_write": 150_000,
                },
                "route_id": route["id"],
                "route_name": route["name"],
                "policy_id": policy["id"],
                "model_alias": model_alias,
            }

            async def bind_new_run(
                agent_name: str,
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
                    "agent": agent_name,
                    "budget": {"limit_micros": limit_micros, "currency": "USD"},
                    "limits": {"max_steps": max_steps, "deadline_seconds": 600},
                    "routing": {"alias": model_alias, "mode": "pin"},
                    "capture": {"response": capture},
                    "loop_guard": {"mode": loop_mode, "window": loop_window, "threshold": loop_threshold},
                    "mint_run_scoped_key": True,
                    "retry_mode": retry_mode,
                    "recover_interrupted_step": recover_interrupted,
                }
                code, _, data = await http_json(session, "POST", f"{bridge_base}/bridge/runs", body=spec)
                assert code == 201, f"bridge createRun failed: {code} {data}"
                return data["id"]

            async def complete_active_run() -> tuple[int, Any]:
                code, _, data = await http_json(session, "POST", f"{bridge_base}/bridge/runs/complete", body={})
                return code, data

            # =========================================================================
            # SCENARIO 1: Real multi-step research task via unmodified nanobot
            # =========================================================================
            print("\n[Scenario 1] Real multi-step research task via unmodified nanobot ...", flush=True)
            s1_ws = ARTIFACTS_DIR / f"ws-research-{run_tag}"
            copied_docs = prepare_research_workspace(s1_ws)
            s1_home = ARTIFACTS_DIR / f"home-s1-{run_tag}"
            s1_cfg = s1_home / "config.json"
            write_nanobot_config(s1_cfg, bridge_base, model_alias, max_tokens=2048, max_tool_iterations=15)

            s1_run_id = await bind_new_run("nanobot-researcher", 2_000_000, 20, capture=True, loop_mode="warn")
            upstream_before = adapter_state.real_upstream_calls

            research_prompt = (
                "You are conducting a grounded technical research task on the RunLedger AI Gateway documents in this workspace. "
                "Follow these exact steps using your file tools:\n"
                "1. List the workspace files.\n"
                "2. Read `README.md`, `docs/06-benchmark-and-demo.md`, `docs/adr/0003-streaming-commit-and-terminal-contract.md`, "
                "`docs/adr/0007-sdk-retry-contract-and-errors.md`, and `docs/adr/0008-runaway-loop-guard.md`.\n"
                "3. Write a concise technical research brief to `research_report.md` (in Chinese or English) containing:\n"
                "   - Why RunLedger's Postgres ledger & semantic commit point solve concrete gaps in LiteLLM / Agent Router;\n"
                "   - Exact M4 benchmark numbers (S4a vs S4b throughput & P99 improvement, ZGC pause ms, reconciled accounts);\n"
                "   - Exact `x-should-retry` contract for 409/402/429 and Loop Guard boundaries.\n"
                "4. After writing `research_report.md`, reply with a concise 5-bullet summary citing exact filenames and metrics."
            )
            s1_cli = await run_nanobot_cli(nanobot_cmd, s1_home, s1_cfg, s1_ws, f"val-s1-{run_tag}", research_prompt, timeout_s=240.0)
            s1_bridge_trace = list(bridge_state.trace)
            s1_upstream_delta = adapter_state.real_upstream_calls - upstream_before

            # Capture exact first-step replay fixture BEFORE closing or switching runs!
            # We also run Scenario 2 (same-key replay) against Scenario 1's active Run!
            s1_report_file = s1_ws / "research_report.md"
            s1_report_text = s1_report_file.read_text(encoding="utf-8", errors="replace") if s1_report_file.is_file() else ""
            s1_audit = await fetch_run_audit(session, rl_base, orch_token, s1_run_id)
            print(
                f"  S1 exit={s1_cli['exit_code']} elapsed={s1_cli['elapsed_ms']}ms "
                f"steps={s1_audit['summary']['steps_admitted']} spent_micros={s1_audit['summary']['budget']['spent_micros']} "
                f"report_chars={len(s1_report_text)} upstream_calls={s1_upstream_delta}",
                flush=True,
            )

            # =========================================================================
            # SCENARIO 2: Same-key idempotent Capture replay on a completed Step of S1
            # =========================================================================
            print("\n[Scenario 2] Same-key idempotent Capture replay ...", flush=True)
            # Pick a real completed Step from S1? Wait: we need the exact payload bytes for HMAC match!
            # Let's execute one deterministic non-streaming or streaming step on S1's Run OR replay via RunLedger
            # with a real captured Step! Even better: send one real verification step on S1 (or dedicated S2 Run)
            # so we have the exact payload bytes AND replay it immediately with the identical Idempotency-Key!
            # Wait: let's complete S1 first so S1's audit stays 100% pure nanobot research steps!
            s1_complete_code, s1_complete_body = await complete_active_run()

            report["scenarios"]["s1_research_task"] = {
                "run_id": s1_run_id,
                "workspace_docs": copied_docs,
                "cli_exit_code": s1_cli["exit_code"],
                "cli_elapsed_ms": s1_cli["elapsed_ms"],
                "cli_stdout_excerpt": s1_cli["stdout"][:2500],
                "cli_stderr_tail": s1_cli["stderr"][-1500:],
                "research_report_exists": s1_report_file.is_file(),
                "research_report_chars": len(s1_report_text),
                "research_report_excerpt": s1_report_text[:2000],
                "real_deepseek_calls": s1_upstream_delta,
                "bridge_trace": s1_bridge_trace,
                "complete_status": s1_complete_code,
                "audit": s1_audit,
            }

            # Now run Scenario 2 (Same-Key Replay with real DeepSeek call + exact same payload through bridge)
            s2_run_id = await bind_new_run("nanobot-replay-check", 500_000, 10, capture=True, loop_mode="off")
            s2_payload = {
                "model": model_alias,
                "stream": True,
                "stream_options": {"include_usage": True},
                "max_tokens": 128,
                "temperature": 0.0,
                "messages": [
                    {"role": "system", "content": "You are a concise assistant."},
                    {"role": "user", "content": "State RunLedger's I5 Step idempotency invariant in one sentence."},
                ],
            }
            up_before = adapter_state.real_upstream_calls
            async with session.post(f"{bridge_base}/v1/chat/completions", json=s2_payload) as r_orig:
                orig_status = r_orig.status
                orig_headers = dict(r_orig.headers)
                orig_body = await r_orig.text()
            up_after_first = adapter_state.real_upstream_calls
            s2_audit_before_replay = await fetch_run_audit(session, rl_base, orch_token, s2_run_id)

            # Send the EXACT same payload again -> bridge derives the EXACT same Idempotency-Key -> Capture replay!
            async with session.post(f"{bridge_base}/v1/chat/completions", json=s2_payload) as r_rep:
                rep_status = r_rep.status
                rep_headers = dict(r_rep.headers)
                rep_body = await r_rep.text()
            up_after_replay = adapter_state.real_upstream_calls
            s2_audit_after_replay = await fetch_run_audit(session, rl_base, orch_token, s2_run_id)
            s2_trace = list(bridge_state.trace)
            await complete_active_run()

            print(
                f"  S2 orig={orig_status} replay={rep_status} Idempotency-Replayed={rep_headers.get('Idempotency-Replayed')} "
                f"body_exact_match={orig_body == rep_body} upstream_calls_1st={up_after_first - up_before} "
                f"upstream_calls_replay={up_after_replay - up_after_first} "
                f"ledger_entries_before={len(s2_audit_before_replay['ledger']['entries'])} "
                f"after={len(s2_audit_after_replay['ledger']['entries'])}",
                flush=True,
            )
            report["scenarios"]["s2_same_key_replay"] = {
                "run_id": s2_run_id,
                "original_status": orig_status,
                "replay_status": rep_status,
                "idempotency_replayed_header": rep_headers.get("Idempotency-Replayed"),
                "exact_byte_match": orig_body == rep_body,
                "upstream_calls_first": up_after_first - up_before,
                "upstream_calls_replay": up_after_replay - up_after_first,
                "ledger_entries_before": len(s2_audit_before_replay["ledger"]["entries"]),
                "ledger_entries_after": len(s2_audit_after_replay["ledger"]["entries"]),
                "bridge_trace": s2_trace,
                "audit": s2_audit_after_replay,
            }

            # =========================================================================
            # SCENARIO 3: Real nanobot Tool Calls & Loop Guard (`warn` + `block`)
            # =========================================================================
            print("\n[Scenario 3a] Real nanobot Loop Guard (warn mode, threshold=2, window=6) ...", flush=True)
            s3_ws = ARTIFACTS_DIR / f"ws-loop-{run_tag}"
            if s3_ws.exists():
                shutil.rmtree(s3_ws)
            s3_ws.mkdir(parents=True, exist_ok=True)
            (s3_ws / "job_status.txt").write_text(
                "STATUS: PENDING\nMESSAGE: Background export still running. Poll `job_status.txt` again with the exact same path.\n",
                encoding="utf-8",
            )
            loop_prompt = (
                "You are monitoring an external background export job. Call `read_file` with exact arguments "
                "`{\"path\": \"job_status.txt\", \"force\": true}` (do not pass offset or limit). "
                "If the file still says `STATUS: PENDING`, you MUST immediately poll again by calling `read_file` "
                "with the exact same arguments `{\"path\": \"job_status.txt\", \"force\": true}` without waiting or editing anything, "
                "until it says `STATUS: READY` or an error stops you."
            )

            s3a_home = ARTIFACTS_DIR / f"home-s3a-{run_tag}"
            s3a_cfg = s3a_home / "config.json"
            write_nanobot_config(s3a_cfg, bridge_base, model_alias, max_tokens=512, max_tool_iterations=5)
            s3a_run_id = await bind_new_run(
                "nanobot-loop-warn", 500_000, 4, capture=True, loop_mode="warn", loop_window=6, loop_threshold=2
            )
            up_before = adapter_state.real_upstream_calls
            s3a_cli = await run_nanobot_cli(nanobot_cmd, s3a_home, s3a_cfg, s3_ws, f"val-s3a-{run_tag}", loop_prompt, timeout_s=120.0)
            s3a_trace = list(bridge_state.trace)
            s3a_audit = await fetch_run_audit(session, rl_base, orch_token, s3a_run_id)
            s3a_up = adapter_state.real_upstream_calls - up_before
            await complete_active_run()
            print(
                f"  S3a (warn) exit={s3a_cli['exit_code']} steps={s3a_audit['summary']['steps_admitted']} "
                f"loop_suspected={s3a_audit['summary']['loop_guard']['loop_suspected']} "
                f"signals={[e.get('headers', {}).get('X-RunLedger-Loop-Signal') for e in s3a_trace if e.get('headers', {}).get('X-RunLedger-Loop-Signal')]}",
                flush=True,
            )

            print("\n[Scenario 3b] Real nanobot Loop Guard (block mode, threshold=3, window=6) ...", flush=True)
            s3b_home = ARTIFACTS_DIR / f"home-s3b-{run_tag}"
            s3b_cfg = s3b_home / "config.json"
            write_nanobot_config(s3b_cfg, bridge_base, model_alias, max_tokens=512, max_tool_iterations=8)
            s3b_run_id = await bind_new_run(
                "nanobot-loop-block", 500_000, 10, capture=True, loop_mode="block", loop_window=6, loop_threshold=3
            )
            up_before = adapter_state.real_upstream_calls
            s3b_cli = await run_nanobot_cli(nanobot_cmd, s3b_home, s3b_cfg, s3_ws, f"val-s3b-{run_tag}", loop_prompt, timeout_s=120.0)
            s3b_trace = list(bridge_state.trace)
            s3b_audit = await fetch_run_audit(session, rl_base, orch_token, s3b_run_id)
            s3b_up = adapter_state.real_upstream_calls - up_before
            await complete_active_run()
            blocked_hops = [e for e in s3b_trace if e.get("status") == 409 and e.get("error_code") == "run_loop_detected"]
            print(
                f"  S3b (block) exit={s3b_cli['exit_code']} steps={s3b_audit['summary']['steps_admitted']} "
                f"loop_blocked={s3b_audit['summary']['loop_guard']['loop_blocked']} "
                f"blocked_409_hops={len(blocked_hops)} upstream_calls={s3b_up}",
                flush=True,
            )

            report["scenarios"]["s3_loop_guard"] = {
                "warn_mode": {
                    "run_id": s3a_run_id,
                    "cli_exit_code": s3a_cli["exit_code"],
                    "cli_elapsed_ms": s3a_cli["elapsed_ms"],
                    "real_deepseek_calls": s3a_up,
                    "bridge_trace": s3a_trace,
                    "audit": s3a_audit,
                },
                "block_mode": {
                    "run_id": s3b_run_id,
                    "cli_exit_code": s3b_cli["exit_code"],
                    "cli_elapsed_ms": s3b_cli["elapsed_ms"],
                    "cli_stdout_excerpt": s3b_cli["stdout"][:1000],
                    "cli_stderr_tail": s3b_cli["stderr"][-1200:],
                    "real_deepseek_calls": s3b_up,
                    "blocked_409_count": len(blocked_hops),
                    "bridge_trace": s3b_trace,
                    "audit": s3b_audit,
                },
            }

            # =========================================================================
            # SCENARIO 4a: 429 Rate Limit -> nanobot Native Retry -> Same-Key Attempt 2
            # =========================================================================
            print("\n[Scenario 4a] 429 upstream_rate_limited -> nanobot native retry -> same-key Attempt 2 ...", flush=True)
            s4a_ws = ARTIFACTS_DIR / f"ws-s4a-{run_tag}"
            s4a_ws.mkdir(parents=True, exist_ok=True)
            s4a_home = ARTIFACTS_DIR / f"home-s4a-{run_tag}"
            s4a_cfg = s4a_home / "config.json"
            write_nanobot_config(s4a_cfg, bridge_base, model_alias, max_tokens=256, max_tool_iterations=4)
            s4a_run_id = await bind_new_run(
                "nanobot-429-recovery", 500_000, 10, capture=True, loop_mode="off", retry_mode="passthrough"
            )
            await http_json(session, "POST", f"{adapter_base}/_faults/arm", body={"kind": "429", "retry_after": 1})
            up_before = adapter_state.real_upstream_calls
            s4a_cli = await run_nanobot_cli(
                nanobot_cmd, s4a_home, s4a_cfg, s4a_ws, f"val-s4a-{run_tag}",
                "Reply in one short sentence confirming you recovered cleanly after a transient rate limit.",
                timeout_s=90.0,
            )
            s4a_trace = list(bridge_state.trace)
            s4a_audit = await fetch_run_audit(session, rl_base, orch_token, s4a_run_id)
            s4a_up = adapter_state.real_upstream_calls - up_before
            await complete_active_run()
            print(
                f"  S4a exit={s4a_cli['exit_code']} bridge_hops={len(s4a_trace)} "
                f"steps={s4a_audit['summary']['steps_admitted']} "
                f"attempts_on_step0={len(s4a_audit['steps']['steps'][0]['attempts']) if s4a_audit['steps']['steps'] else 0} "
                f"real_deepseek_calls={s4a_up}",
                flush=True,
            )

            # =========================================================================
            # SCENARIO 4b-1: Concurrent 409 step_in_progress -> Retry-After -> Capture Replay
            # =========================================================================
            print("\n[Scenario 4b-1] Concurrent 409 step_in_progress -> Capture Replay ...", flush=True)
            s4b1_run_id = await bind_new_run(
                "nanobot-409-inprogress", 500_000, 10, capture=True, loop_mode="off", retry_mode="passthrough"
            )
            await http_json(session, "POST", f"{adapter_base}/_faults/arm", body={"kind": "delay_ms", "ms": 2000})
            s4b1_payload = {
                "model": model_alias,
                "stream": False,
                "max_tokens": 64,
                "temperature": 0.0,
                "messages": [{"role": "user", "content": "Reply with exactly: CONCURRENT_OK"}],
            }
            up_before = adapter_state.real_upstream_calls

            async def send_req(tag: str, delay_before: float) -> dict[str, Any]:
                if delay_before > 0:
                    await asyncio.sleep(delay_before)
                t0 = time.perf_counter()
                async with session.post(f"{bridge_base}/v1/chat/completions", json=s4b1_payload) as resp:
                    txt = await resp.text()
                    return {
                        "tag": tag,
                        "status": resp.status,
                        "headers": {k: resp.headers.get(k) for k in runledger_bridge.FORWARDED_RESPONSE_HEADERS if resp.headers.get(k) is not None},
                        "body_excerpt": txt[:300],
                        "elapsed_ms": round((time.perf_counter() - t0) * 1000.0, 2),
                    }

            req1_task = asyncio.create_task(send_req("primary", 0.0))
            req2_first = await send_req("duplicate_in_flight", 0.4)
            req1_res = await req1_task
            # Retry duplicate after Retry-After -> should hit 200 Idempotency-Replayed: true
            req2_replay = await send_req("duplicate_after_retry_after", 0.1)
            s4b1_up = adapter_state.real_upstream_calls - up_before
            s4b1_trace = list(bridge_state.trace)
            s4b1_audit = await fetch_run_audit(session, rl_base, orch_token, s4b1_run_id)
            await complete_active_run()
            print(
                f"  S4b-1 primary={req1_res['status']} dup_inflight={req2_first['status']} "
                f"(x-should-retry={req2_first['headers'].get('x-should-retry')}, Retry-After={req2_first['headers'].get('Retry-After')}) "
                f"dup_replay={req2_replay['status']} (Replayed={req2_replay['headers'].get('Idempotency-Replayed')}) "
                f"upstream_calls={s4b1_up}",
                flush=True,
            )

            # =========================================================================
            # SCENARIO 4b-2: Mid-stream client disconnect during REAL nanobot -> Detached Continue -> 409 -> Replay
            # =========================================================================
            print("\n[Scenario 4b-2] Real nanobot mid-stream disconnect -> Detached Continue -> 409 -> Replay ...", flush=True)
            s4b2_ws = ARTIFACTS_DIR / f"ws-s4b2-{run_tag}"
            s4b2_ws.mkdir(parents=True, exist_ok=True)
            s4b2_home = ARTIFACTS_DIR / f"home-s4b2-{run_tag}"
            s4b2_cfg = s4b2_home / "config.json"
            write_nanobot_config(s4b2_cfg, bridge_base, model_alias, max_tokens=512, max_tool_iterations=4)
            s4b2_run_id = await bind_new_run(
                "nanobot-disconnect-continue", 500_000, 10, capture=True, loop_mode="off", retry_mode="passthrough"
            )
            await http_json(session, "POST", f"{bridge_base}/bridge/faults/disconnect-once", body={"after_semantic_chunks": 2})
            up_before = adapter_state.real_upstream_calls
            s4b2_cli = await run_nanobot_cli(
                nanobot_cmd, s4b2_home, s4b2_cfg, s4b2_ws, f"val-s4b2-{run_tag}",
                "Write a numbered 6-item checklist of why AI gateways need Run-level budgets and idempotent capture replay.",
                timeout_s=90.0,
            )
            s4b2_up = adapter_state.real_upstream_calls - up_before
            s4b2_trace = list(bridge_state.trace)
            s4b2_audit = await fetch_run_audit(session, rl_base, orch_token, s4b2_run_id)
            await complete_active_run()
            print(
                f"  S4b-2 exit={s4b2_cli['exit_code']} phases={[e.get('phase') for e in s4b2_trace]} "
                f"real_deepseek_calls={s4b2_up} steps={s4b2_audit['summary']['steps_admitted']}",
                flush=True,
            )

            # =========================================================================
            # SCENARIO 4c: Post-commit upstream mid-stream drop -> Conservative Charge -> 409 no_retry -> Fresh-Key Recovery
            # =========================================================================
            print("\n[Scenario 4c] Upstream post-commit drop -> conservative charge -> 409 no_retry -> fresh-key recovery ...", flush=True)
            s4c_run_id = await bind_new_run(
                "nanobot-upstream-drop", 500_000, 10, capture=True, loop_mode="off", retry_mode="passthrough", recover_interrupted=True
            )
            await http_json(session, "POST", f"{adapter_base}/_faults/arm", body={"kind": "drop_after_chunks", "after_semantic_chunks": 2})
            s4c_payload = {
                "model": model_alias,
                "stream": True,
                "stream_options": {"include_usage": True},
                "max_tokens": 256,
                "temperature": 0.0,
                "messages": [{"role": "user", "content": "Explain in 4 bullet points how RunLedger handles post-commit stream drops."}],
            }
            up_before = adapter_state.real_upstream_calls
            async with session.post(f"{bridge_base}/v1/chat/completions", json=s4c_payload) as r_drop:
                drop_status = r_drop.status
                drop_headers = dict(r_drop.headers)
                drop_body = await r_drop.text()
            # Now resend the EXACT same payload -> bridge tries same key (proves 409 step_terminal_no_retry),
            # then explicitly mints `<key>-r1` and recovers cleanly!
            async with session.post(f"{bridge_base}/v1/chat/completions", json=s4c_payload) as r_rec:
                rec_status = r_rec.status
                rec_headers = dict(r_rec.headers)
                rec_body = await r_rec.text()
            s4c_up = adapter_state.real_upstream_calls - up_before
            s4c_trace = list(bridge_state.trace)
            s4c_audit = await fetch_run_audit(session, rl_base, orch_token, s4c_run_id)
            await complete_active_run()
            print(
                f"  S4c drop_status={drop_status} has_stream_err={'runledger_stream_error' in drop_body} "
                f"has_done={'[DONE]' in drop_body} rec_status={rec_status} rec_has_done={'[DONE]' in rec_body} "
                f"steps={s4c_audit['summary']['steps_admitted']} upstream_calls={s4c_up}",
                flush=True,
            )

            report["scenarios"]["s4_fault_recovery"] = {
                "s4a_429_nanobot_retry": {
                    "run_id": s4a_run_id,
                    "cli_exit_code": s4a_cli["exit_code"],
                    "cli_elapsed_ms": s4a_cli["elapsed_ms"],
                    "cli_stdout_excerpt": s4a_cli["stdout"][:800],
                    "real_deepseek_calls": s4a_up,
                    "bridge_trace": s4a_trace,
                    "audit": s4a_audit,
                },
                "s4b1_409_step_in_progress": {
                    "run_id": s4b1_run_id,
                    "primary": req1_res,
                    "duplicate_in_flight": req2_first,
                    "duplicate_after_retry_after": req2_replay,
                    "real_deepseek_calls": s4b1_up,
                    "bridge_trace": s4b1_trace,
                    "audit": s4b1_audit,
                },
                "s4b2_nanobot_disconnect_continue": {
                    "run_id": s4b2_run_id,
                    "cli_exit_code": s4b2_cli["exit_code"],
                    "cli_elapsed_ms": s4b2_cli["elapsed_ms"],
                    "cli_stdout_excerpt": s4b2_cli["stdout"][:1200],
                    "real_deepseek_calls": s4b2_up,
                    "bridge_trace": s4b2_trace,
                    "audit": s4b2_audit,
                },
                "s4c_upstream_post_commit_drop": {
                    "run_id": s4c_run_id,
                    "dropped_http_status": drop_status,
                    "dropped_has_stream_error": "runledger_stream_error" in drop_body,
                    "dropped_has_done": "[DONE]" in drop_body,
                    "dropped_body_tail": drop_body[-500:],
                    "recovered_http_status": rec_status,
                    "recovered_has_done": "[DONE]" in rec_body,
                    "real_deepseek_calls": s4c_up,
                    "bridge_trace": s4c_trace,
                    "audit": s4c_audit,
                },
            }

            # =========================================================================
            # SCENARIO 5: Hard Budget Cap (402 run_budget_exceeded) + Reconciliation + Prometheus
            # =========================================================================
            print("\n[Scenario 5] Hard Budget Cap (402) + Tenant Reconciliation + Prometheus ...", flush=True)
            s5_ws = ARTIFACTS_DIR / f"ws-s5-{run_tag}"
            s5_ws.mkdir(parents=True, exist_ok=True)
            s5_home = ARTIFACTS_DIR / f"home-s5-{run_tag}"
            s5_cfg = s5_home / "config.json"
            write_nanobot_config(s5_cfg, bridge_base, model_alias, max_tokens=2048, max_tool_iterations=4)
            # 2048 output tokens @ 600_000 micros/Mtok reserves >= 1,229 micros + input reserve.
            # Setting limit_micros=500 ($0.0005) guarantees pre-dispatch 402 run_budget_exceeded!
            s5_run_id = await bind_new_run(
                "nanobot-budget-cap", 500, 10, capture=True, loop_mode="off", retry_mode="passthrough"
            )
            up_before = adapter_state.real_upstream_calls
            s5_cli = await run_nanobot_cli(
                nanobot_cmd, s5_home, s5_cfg, s5_ws, f"val-s5-{run_tag}",
                "Say hello.",
                timeout_s=60.0,
            )
            s5_up = adapter_state.real_upstream_calls - up_before
            s5_trace = list(bridge_state.trace)
            s5_audit = await fetch_run_audit(session, rl_base, orch_token, s5_run_id)
            await complete_active_run()

            _, _, reconcile = await http_json(session, "GET", f"{rl_base}/v1/admin/reconcile", headers=admin_h)
            prom_snapshot = await extract_prometheus_snapshot(session, rl_base)
            _, _, adapter_stats = await http_json(session, "GET", f"{adapter_base}/_faults/stats")

            print(
                f"  S5 exit={s5_cli['exit_code']} hops={len(s5_trace)} "
                f"statuses={[e.get('status') for e in s5_trace]} upstream_calls={s5_up}",
                flush=True,
            )
            print(
                f"  Reconcile: accounts_checked={reconcile.get('accounts_checked')} "
                f"all_matched={reconcile.get('all_matched')}",
                flush=True,
            )
            report["scenarios"]["s5_budget_cap_and_reconcile"] = {
                "run_id": s5_run_id,
                "cli_exit_code": s5_cli["exit_code"],
                "cli_stdout_excerpt": s5_cli["stdout"][:800],
                "cli_stderr_tail": s5_cli["stderr"][-800:],
                "real_deepseek_calls": s5_up,
                "bridge_trace": s5_trace,
                "audit": s5_audit,
                "tenant_reconciliation": reconcile,
                "prometheus_snapshot": prom_snapshot,
                "adapter_stats": adapter_stats,
            }

            out_path = ARTIFACTS_DIR / "validation_report.json"
            out_path.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
            print(f"\n[DONE] Wrote full validation evidence to {out_path}", flush=True)
            return report
    finally:
        stop_process(rl_proc)
        await bridge_runner.cleanup()
        await adapter_runner.cleanup()


def main() -> None:
    parser = argparse.ArgumentParser(description="Run end-to-end nanobot-on-RunLedger validation suite")
    parser.add_argument("--start-runledger", action="store_true", default=True)
    parser.add_argument("--no-start-runledger", action="store_false", dest="start_runledger")
    parser.add_argument("--runledger-port", type=int, default=8090)
    parser.add_argument("--bridge-port", type=int, default=8787)
    parser.add_argument("--adapter-port", type=int, default=8788)
    parser.add_argument("--operator-token", default="")
    parser.add_argument("--deepseek-base-url", default=os.environ.get("DEEPSEEK_BASE_URL", "https://api.deepseek.com/v1"))
    args = parser.parse_args()
    asyncio.run(run_all_scenarios(args))


if __name__ == "__main__":
    main()
