# `runledger-bridge` — Unmodified `nanobot` on RunLedger

Minimal OpenAI-compatible bridge connecting an **unmodified `HKUDS/nanobot` (`v0.5.1`)** instance (configured via `providers.custom`) to **RunLedger**'s governed Run/Step/Attempt control and data planes.

## Architecture

```text
nanobot v0.5.1 (unchanged core, providers.custom -> http://127.0.0.1:8787/v1)
  │  Standard OpenAI /v1/chat/completions (SSE stream + stream_options.include_usage)
  ▼
runledger_bridge.py (127.0.0.1:8787)
  │  • Mints Run via Orchestrator key (POST /v1/runs, mint_run_scoped_key=true)
  │  • Sends ONLY run-scoped key + X-Run-Id + deterministic Idempotency-Key
  │  • Preserves x-should-retry / Retry-After / X-RunLedger-* headers
  │  • Recovers mid-stream bridge<->RunLedger disconnects via same-key polling
  │    (409 step_in_progress -> 200 Idempotency-Replayed: true, delta-deduplicated)
  │  • Records per-hop JSONL traces for audit alongside RunLedger's /steps, /events, /ledger
  ▼
RunLedger Gateway (Java 25 + Spring Boot 4.2 + PostgreSQL 16, 127.0.0.1:8090)
  │  Auth -> Idempotency/Capture -> 3-tier Hard Budget -> Run Pin -> Late Commit -> Loop Guard
  ▼
deepseek_adapter.py (127.0.0.1:8788, optional interop & fault-injection sidecar)
  │  • Strips DeepSeek vendor-specific top-level usage keys (`prompt_cache_hit_tokens`,
  │    `prompt_cache_miss_tokens`) while preserving `prompt_tokens_details.cached_tokens`,
  │    leaving RunLedger Core v1's strict fail-closed `openai_chat_v1` profile untouched
  │  • Exposes local fault hooks (`429`, latency delay, post-commit TCP drop) for drills
  ▼
Real DeepSeek API (https://api.deepseek.com/v1, model: deepseek-chat)
```

## Files

- `runledger_bridge.py` — Core bridge server (`POST /v1/chat/completions`, `GET /v1/models`, `POST /bridge/runs`, `POST /bridge/runs/complete`, `GET /bridge/trace`).
- `deepseek_adapter.py` — DeepSeek -> strict `openai_chat_v1` usage normalizer & controlled fault injector.
- `nanobot.config.template.json` — Unmodified `nanobot` config pointing `providers.custom` to `runledger-bridge`.
- `run_validation.py` — Deep case-study validation harness (research task, same-key replay, Loop Guard `warn`/`block`, `429`/`409`/mid-stream disconnect recovery, `402` budget cliff, full tenant reconciliation) backing `docs/07-agent-on-runledger.md`.
- `run_evaluation.py` — Multi-task quantitative evaluation & fault-drill suite (5 real `nanobot` runs with the long-report A/B counted separately, plus 8 fault/governance drills) backing `docs/08-agent-evaluation.md`.
- `test_bridge.py` — Offline unit & protocol-contract tests (7 tests; runs in GitHub Actions `python-bridge` job with only `aiohttp`, no external API key required).

## Quickstart

1. **Ensure PostgreSQL 16 and RunLedger JAR are ready** (from repo root):

   ```powershell
   Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
   .\scripts\start-deps.ps1
   . .\scripts\env.ps1
   .\mvnw.cmd -B -ntp package -DskipTests
   ```

2. **Create a clean isolated Python environment with `uv` (recommended) and install `requirements.txt`** (first time only):

   ```powershell
   uv venv examples\runledger-bridge\.venv
   uv pip install --python examples\runledger-bridge\.venv\Scripts\python.exe -r examples\runledger-bridge\requirements.txt
   ```

   *(If you only want to run the 7 offline bridge/adapter tests without installing `nanobot-ai`, installing `aiohttp>=3.14.3,<4.0.0` is sufficient — this is what `.github/workflows/ci.yml`'s `python-bridge` job runs.)*

3. **Run offline bridge & adapter unit tests**:

   ```powershell
   examples\runledger-bridge\.venv\Scripts\python.exe -m unittest discover -s examples\runledger-bridge -p "test_*.py" -v
   ```

4. **Run the real `nanobot` + DeepSeek validation or multi-task evaluation suite**:

   ```powershell
   # Requires DEEPSEEK_API_KEY in the environment
   & examples\runledger-bridge\.venv\Scripts\python.exe examples\runledger-bridge\run_validation.py
   & examples\runledger-bridge\.venv\Scripts\python.exe examples\runledger-bridge\run_evaluation.py
   ```

5. **Standalone manual usage** (connect any `nanobot` session to a live RunLedger):

   ```powershell
   python examples\runledger-bridge\runledger_bridge.py `
     --runledger-url http://127.0.0.1:8090 `
     --orchestrator-key $env:RUNLEDGER_ORCHESTRATOR_KEY `
     --model-alias nanobot-research
   ```

   Point `nanobot`'s `~/.nanobot/config.json` (or `--config`) to `http://127.0.0.1:8787/v1` using `nanobot.config.template.json`.

See [docs/07-agent-on-runledger.md](../../docs/07-agent-on-runledger.md) for the deep case study and [docs/08-agent-evaluation.md](../../docs/08-agent-evaluation.md) for the multi-task evaluation summary.
