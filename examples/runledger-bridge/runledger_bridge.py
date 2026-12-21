"""runledger-bridge: minimal OpenAI-compatible bridge connecting unmodified nanobot
(or any OpenAI Chat Completions agent) to RunLedger's Run/Step/Attempt governance plane.

Core responsibilities:
1. Run lifecycle: mints a governed Run via Orchestrator key (`POST /v1/runs` with
   `mint_run_scoped_key: true`) and uses ONLY the run-scoped key for data-plane calls
   (enforcing ADR-0009 trust boundaries).
2. Mandatory Step Idempotency: derives a deterministic `Idempotency-Key` from the
   canonicalized OpenAI request body so identical retries (from nanobot's built-in
   retry loop or explicit replays) map to the exact same RunLedger Step.
3. Resilience & Observability:
   - Preserves RunLedger's `x-should-retry` / `Retry-After` / `X-RunLedger-*` headers.
   - Handles mid-stream bridge<->RunLedger disconnects by polling RunLedger with the
     same `Idempotency-Key` (backing off on `409 step_in_progress`) until RunLedger's
     detached-continue settles and serves `200 Idempotency-Replayed: true`, resuming
     unseen SSE events seamlessly without duplicating output or upstream calls.
   - Detects post-commit `runledger_stream_error` (`upstream_interrupted`) without
     forging `[DONE]`, verifies `409 step_terminal_no_retry` on same-key retry, and
     optionally performs explicit fresh-key recovery (`-r1`) when armed.
   - Records structured per-hop JSONL traces for post-run audit alongside RunLedger's
     `/v1/runs/{id}/{steps,events,ledger}` APIs.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import aiohttp
from aiohttp import web


FORWARDED_RESPONSE_HEADERS = (
    "X-Run-Id",
    "X-Step-Id",
    "X-RunLedger-Attempt",
    "X-RunLedger-Route",
    "X-RunLedger-Run-Remaining-Steps",
    "X-RunLedger-Run-Remaining-Micros",
    "X-RunLedger-Output-Clamped",
    "X-RunLedger-Effective-Max-Output",
    "X-RunLedger-Loop-Signal",
    "Idempotency-Replayed",
    "x-should-retry",
    "Retry-After",
)


def canonical_request_hash(payload: dict[str, Any]) -> str:
    """Stable SHA-256 hex digest over canonicalized JSON request body."""
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def parse_sse_blocks(buffer: bytearray) -> list[bytes]:
    """Extract complete SSE event blocks terminated by a blank line (LF-LF or CRLF-CRLF)."""
    blocks: list[bytes] = []
    while True:
        idx_lf = buffer.find(b"\n\n")
        idx_crlf = buffer.find(b"\r\n\r\n")
        if idx_lf == -1 and idx_crlf == -1:
            break
        if idx_lf != -1 and (idx_crlf == -1 or idx_lf < idx_crlf):
            end = idx_lf + 2
        else:
            end = idx_crlf + 4
        blocks.append(bytes(buffer[:end]))
        del buffer[:end]
    return blocks


def inspect_sse_block(block: bytes) -> dict[str, Any]:
    """Passively inspect one SSE event block for semantic delta, tool calls, usage, [DONE], or stream error."""
    info: dict[str, Any] = {
        "is_done": False,
        "has_semantic_delta": False,
        "stream_error": None,
        "finish_reason": None,
        "usage": None,
        "tool_call_deltas": [],
    }
    data_lines: list[str] = []
    for raw_line in block.decode("utf-8", errors="replace").splitlines():
        if raw_line.startswith("data:"):
            val = raw_line[5:]
            if val.startswith(" "):
                val = val[1:]
            data_lines.append(val)
    if not data_lines:
        return info
    data = "\n".join(data_lines).strip()
    if data == "[DONE]":
        info["is_done"] = True
        return info
    try:
        obj = json.loads(data)
    except json.JSONDecodeError:
        return info
    if not isinstance(obj, dict):
        return info
    if isinstance(obj.get("error"), dict):
        info["stream_error"] = obj["error"]
        return info
    if isinstance(obj.get("usage"), dict):
        info["usage"] = obj["usage"]
    choices = obj.get("choices")
    if isinstance(choices, list) and choices and isinstance(choices[0], dict):
        ch0 = choices[0]
        if ch0.get("finish_reason"):
            info["finish_reason"] = ch0["finish_reason"]
        delta = ch0.get("delta")
        if isinstance(delta, dict):
            if delta.get("content") or delta.get("reasoning_content") or delta.get("refusal"):
                info["has_semantic_delta"] = True
            tcs = delta.get("tool_calls")
            if isinstance(tcs, list) and tcs:
                info["has_semantic_delta"] = True
                info["tool_call_deltas"] = tcs
    return info


class StreamToolCallCollector:
    """Passively assembles OpenAI streaming tool_calls deltas for bridge observability."""

    def __init__(self) -> None:
        self._calls: dict[int, dict[str, str]] = {}

    def feed(self, deltas: list[dict[str, Any]]) -> None:
        for pos, item in enumerate(deltas):
            if not isinstance(item, dict):
                continue
            idx = item.get("index")
            if not isinstance(idx, int):
                idx = pos
            entry = self._calls.setdefault(idx, {"id": "", "name": "", "arguments": ""})
            if item.get("id"):
                entry["id"] = str(item["id"])
            fn = item.get("function")
            if isinstance(fn, dict):
                if fn.get("name"):
                    entry["name"] += str(fn["name"])
                if fn.get("arguments"):
                    entry["arguments"] += str(fn["arguments"])

    def result(self) -> list[dict[str, str]]:
        return [self._calls[idx] for idx in sorted(self._calls)]


@dataclass
class BridgeConfig:
    runledger_base_url: str
    orchestrator_api_key: str = ""
    run_id: str = ""
    run_scoped_key: str = ""
    model_alias: str = ""
    rewrite_model: bool = True
    retry_mode: str = "passthrough"  # "passthrough" (let nanobot retry) or "bridge"
    recover_interrupted_step: bool = False
    trace_file: Path | None = None
    request_timeout_s: float = 120.0
    max_replay_wait_s: float = 30.0
    replay_poll_interval_s: float = 0.4


@dataclass
class BridgeState:
    config: BridgeConfig
    step_seq: int = 0
    payload_to_key: dict[str, str] = field(default_factory=dict)
    interrupted_keys: dict[str, int] = field(default_factory=dict)  # base_key -> recovery_count
    trace: list[dict[str, Any]] = field(default_factory=list)
    simulate_disconnect_after_semantic_chunks: int = 0
    _lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    def reset_for_run(self, run_id: str, run_scoped_key: str, model_alias: str) -> None:
        self.config.run_id = run_id
        self.config.run_scoped_key = run_scoped_key
        if model_alias:
            self.config.model_alias = model_alias
        self.step_seq = 0
        self.payload_to_key.clear()
        self.interrupted_keys.clear()
        self.trace.clear()
        self.simulate_disconnect_after_semantic_chunks = 0

    def record_trace(self, entry: dict[str, Any]) -> None:
        self.trace.append(entry)
        if self.config.trace_file is not None:
            self.config.trace_file.parent.mkdir(parents=True, exist_ok=True)
            with self.config.trace_file.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(entry, ensure_ascii=False) + "\n")

    async def resolve_idempotency_key(
        self,
        req_hash: str,
        explicit_key: str | None = None,
        force_new: bool = False,
    ) -> tuple[str, bool]:
        """Return (idempotency_key, reused_existing)."""
        async with self._lock:
            if explicit_key:
                return explicit_key, explicit_key in self.payload_to_key.values()
            if not force_new and req_hash in self.payload_to_key:
                return self.payload_to_key[req_hash], True
            self.step_seq += 1
            key = f"nb-s{self.step_seq:02d}-{req_hash[:12]}"
            self.payload_to_key[req_hash] = key
            return key, False

    async def next_recovery_key(self, req_hash: str, base_key: str) -> str:
        async with self._lock:
            n = self.interrupted_keys.get(base_key, 0) + 1
            self.interrupted_keys[base_key] = n
            recovery_key = f"{base_key}-r{n}"
            self.payload_to_key[req_hash] = recovery_key
            return recovery_key


def _extract_selected_headers(headers: Any) -> dict[str, str]:
    out: dict[str, str] = {}
    for name in FORWARDED_RESPONSE_HEADERS:
        val = headers.get(name)
        if val is not None:
            out[name] = val
    return out


def _extract_non_stream_tool_calls(body_bytes: bytes) -> list[dict[str, str]]:
    try:
        obj = json.loads(body_bytes.decode("utf-8", errors="replace"))
    except json.JSONDecodeError:
        return []
    choices = obj.get("choices")
    if not isinstance(choices, list) or not choices:
        return []
    msg = choices[0].get("message") if isinstance(choices[0], dict) else None
    tcs = msg.get("tool_calls") if isinstance(msg, dict) else None
    if not isinstance(tcs, list):
        return []
    out: list[dict[str, str]] = []
    for tc in tcs:
        if not isinstance(tc, dict):
            continue
        fn = tc.get("function") or {}
        out.append({
            "id": str(tc.get("id") or ""),
            "name": str(fn.get("name") or ""),
            "arguments": str(fn.get("arguments") or ""),
        })
    return out


def _extract_error_code(body_bytes: bytes) -> str | None:
    try:
        obj = json.loads(body_bytes.decode("utf-8", errors="replace"))
    except json.JSONDecodeError:
        return None
    err = obj.get("error") if isinstance(obj, dict) else None
    if isinstance(err, dict) and isinstance(err.get("code"), str):
        return err["code"]
    return None


async def _create_run_on_runledger(
    session: aiohttp.ClientSession,
    config: BridgeConfig,
    run_spec: dict[str, Any],
) -> dict[str, Any]:
    if not config.orchestrator_api_key:
        raise web.HTTPBadRequest(text="Bridge has no orchestrator_api_key configured")
    url = config.runledger_base_url.rstrip("/") + "/v1/runs"
    payload = dict(run_spec)
    payload.setdefault("mint_run_scoped_key", True)
    async with session.post(
        url,
        json=payload,
        headers={"Authorization": f"Bearer {config.orchestrator_api_key}"},
    ) as resp:
        text = await resp.text()
        if resp.status != 201:
            raise web.HTTPBadGateway(text=f"RunLedger createRun failed ({resp.status}): {text}")
        return json.loads(text)


STATE_KEY: web.AppKey[BridgeState] = web.AppKey("state", BridgeState)
HTTP_KEY: web.AppKey[aiohttp.ClientSession] = web.AppKey("http", aiohttp.ClientSession)


def create_app(state: BridgeState) -> web.Application:
    app = web.Application(client_max_size=12 * 1024 * 1024)
    app[STATE_KEY] = state

    async def on_startup(application: web.Application) -> None:
        timeout = aiohttp.ClientTimeout(total=None, sock_connect=10, sock_read=state.config.request_timeout_s)
        # trust_env=False ensures loopback traffic to RunLedger never hits host HTTP_PROXY.
        application[HTTP_KEY] = aiohttp.ClientSession(timeout=timeout, trust_env=False)

    async def on_cleanup(application: web.Application) -> None:
        session = application.get(HTTP_KEY)
        if session is not None:
            await session.close()

    app.on_startup.append(on_startup)
    app.on_cleanup.append(on_cleanup)

    async def handle_health(_request: web.Request) -> web.Response:
        return web.json_response({
            "status": "ok",
            "run_id": state.config.run_id or None,
            "model_alias": state.config.model_alias or None,
            "retry_mode": state.config.retry_mode,
            "recover_interrupted_step": state.config.recover_interrupted_step,
            "steps_tracked": len(state.payload_to_key),
            "trace_entries": len(state.trace),
        })

    async def handle_models(_request: web.Request) -> web.Response:
        alias = state.config.model_alias or "runledger-model"
        return web.json_response({
            "object": "list",
            "data": [{"id": alias, "object": "model", "owned_by": "runledger-bridge"}],
        })

    async def handle_bind_or_create_run(request: web.Request) -> web.Response:
        body = await request.json()
        if "run_id" in body and "run_scoped_key" in body:
            state.reset_for_run(
                body["run_id"],
                body["run_scoped_key"],
                body.get("model_alias", state.config.model_alias),
            )
            if "retry_mode" in body:
                state.config.retry_mode = body["retry_mode"]
            if "recover_interrupted_step" in body:
                state.config.recover_interrupted_step = bool(body["recover_interrupted_step"])
            return web.json_response({"bound": True, "run_id": state.config.run_id, "model_alias": state.config.model_alias})

        created = await _create_run_on_runledger(request.app[HTTP_KEY], state.config, body)
        alias = (created.get("routing") or {}).get("alias") or state.config.model_alias
        state.reset_for_run(created["id"], created["run_scoped_key"], alias)
        if "retry_mode" in body:
            state.config.retry_mode = body["retry_mode"]
        if "recover_interrupted_step" in body:
            state.config.recover_interrupted_step = bool(body["recover_interrupted_step"])
        redacted = {k: v for k, v in created.items() if k != "run_scoped_key"}
        redacted["run_scoped_key_minted"] = bool(created.get("run_scoped_key"))
        return web.json_response(redacted, status=201)

    async def handle_complete_run(request: web.Request) -> web.Response:
        if not state.config.run_id:
            return web.json_response({"error": "no_active_run"}, status=400)
        url = f"{state.config.runledger_base_url.rstrip('/')}/v1/runs/{state.config.run_id}/complete"
        async with request.app[HTTP_KEY].post(
            url,
            json={},
            headers={"Authorization": f"Bearer {state.config.orchestrator_api_key}"},
        ) as resp:
            text = await resp.text()
            return web.Response(status=resp.status, text=text, content_type="application/json")

    async def handle_arm_disconnect(request: web.Request) -> web.Response:
        body = await request.json()
        state.simulate_disconnect_after_semantic_chunks = int(body.get("after_semantic_chunks", 1))
        return web.json_response({
            "armed_disconnect_after_semantic_chunks": state.simulate_disconnect_after_semantic_chunks,
        })

    async def handle_trace(_request: web.Request) -> web.Response:
        return web.json_response({
            "run_id": state.config.run_id or None,
            "model_alias": state.config.model_alias or None,
            "entries": state.trace,
        })

    async def _poll_replay_after_disconnect(
        session: aiohttp.ClientSession,
        url: str,
        headers: dict[str, str],
        outbound_bytes: bytes,
        idem_key: str,
        req_hash: str,
    ) -> tuple[int, dict[str, str], bytes, list[dict[str, Any]]]:
        """Poll RunLedger with the same Idempotency-Key until detached stream finishes & Capture replays."""
        deadline = time.monotonic() + state.config.max_replay_wait_s
        poll_events: list[dict[str, Any]] = []
        poll_round = 0
        while time.monotonic() < deadline:
            poll_round += 1
            t0 = time.perf_counter()
            async with session.post(url, data=outbound_bytes, headers=headers) as resp:
                resp_bytes = await resp.read()
                sel_headers = _extract_selected_headers(resp.headers)
                err_code = _extract_error_code(resp_bytes) if resp.status >= 400 else None
                poll_entry = {
                    "ts": time.time(),
                    "phase": "disconnect_recovery_poll",
                    "poll_round": poll_round,
                    "run_id": state.config.run_id,
                    "idempotency_key": idem_key,
                    "request_hash": req_hash[:16],
                    "status": resp.status,
                    "error_code": err_code,
                    "headers": sel_headers,
                    "latency_ms": round((time.perf_counter() - t0) * 1000.0, 2),
                }
                poll_events.append(poll_entry)
                state.record_trace(poll_entry)
                if resp.status == 200:
                    return resp.status, sel_headers, resp_bytes, poll_events
                if resp.status == 409 and err_code == "step_in_progress":
                    retry_after = float(sel_headers.get("Retry-After", state.config.replay_poll_interval_s))
                    await asyncio.sleep(min(retry_after, state.config.replay_poll_interval_s))
                    continue
                return resp.status, sel_headers, resp_bytes, poll_events
        return 504, {"x-should-retry": "false"}, b'{"error":{"code":"replay_wait_timeout","message":"Timed out waiting for detached stream replay"}}', poll_events

    async def handle_chat_completions(request: web.Request) -> web.StreamResponse:
        if not state.config.run_id or not state.config.run_scoped_key:
            return web.json_response(
                {"error": {"message": "Bridge has no bound RunLedger Run", "type": "bridge_error", "code": "no_active_run"}},
                status=503,
            )

        raw_body = await request.read()
        try:
            payload = json.loads(raw_body.decode("utf-8"))
        except Exception as exc:
            return web.json_response(
                {"error": {"message": f"Invalid JSON: {exc}", "type": "invalid_request_error", "code": "invalid_json"}},
                status=400,
            )

        if state.config.rewrite_model and state.config.model_alias:
            payload["model"] = state.config.model_alias

        is_stream = bool(payload.get("stream", False))
        req_hash = canonical_request_hash(payload)
        explicit_key = request.headers.get("X-Bridge-Idempotency-Key")
        force_new = request.headers.get("X-Bridge-Force-New-Key", "").lower() == "true"
        idem_key, key_reused = await state.resolve_idempotency_key(req_hash, explicit_key, force_new)
        outbound_bytes = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")

        url = state.config.runledger_base_url.rstrip("/") + "/v1/chat/completions"
        session: aiohttp.ClientSession = request.app[HTTP_KEY]

        max_bridge_rounds = 4 if state.config.retry_mode == "bridge" else 1
        recovery_attempted = False

        round_no = 0
        while True:
            round_no += 1
            rl_headers = {
                "Authorization": f"Bearer {state.config.run_scoped_key}",
                "X-Run-Id": state.config.run_id,
                "Idempotency-Key": idem_key,
                "Content-Type": "application/json",
                "Accept": "text/event-stream" if is_stream else "application/json",
            }
            t_start = time.perf_counter()

            # Check if a controlled client-disconnect drill is armed for this streaming call.
            disconnect_threshold = 0
            if is_stream and state.simulate_disconnect_after_semantic_chunks > 0:
                disconnect_threshold = state.simulate_disconnect_after_semantic_chunks
                state.simulate_disconnect_after_semantic_chunks = 0

            async with session.post(url, data=outbound_bytes, headers=rl_headers) as rl_resp:
                sel_headers = _extract_selected_headers(rl_resp.headers)
                ct = rl_resp.headers.get("Content-Type", "application/json")

                # Non-2xx or non-streaming response path
                if rl_resp.status != 200 or not ct.lower().startswith("text/event-stream"):
                    resp_bytes = await rl_resp.read()
                    err_code = _extract_error_code(resp_bytes) if rl_resp.status >= 400 else None
                    tool_calls = _extract_non_stream_tool_calls(resp_bytes) if rl_resp.status == 200 else []
                    trace_entry = {
                        "ts": time.time(),
                        "phase": "chat_completion",
                        "stream": is_stream,
                        "round": round_no,
                        "run_id": state.config.run_id,
                        "idempotency_key": idem_key,
                        "key_reused": key_reused or round_no > 1,
                        "request_hash": req_hash[:16],
                        "status": rl_resp.status,
                        "error_code": err_code,
                        "headers": sel_headers,
                        "tool_calls": tool_calls,
                        "latency_ms": round((time.perf_counter() - t_start) * 1000.0, 2),
                    }
                    state.record_trace(trace_entry)

                    # Optional explicit recovery if an earlier Step ended terminal `interrupted`
                    # and RunLedger just proved `409 step_terminal_no_retry` for the old key.
                    if (
                        rl_resp.status == 409
                        and err_code == "step_terminal_no_retry"
                        and state.config.recover_interrupted_step
                        and not recovery_attempted
                        and explicit_key is None
                    ):
                        recovery_attempted = True
                        old_key = idem_key
                        idem_key = await state.next_recovery_key(req_hash, old_key)
                        state.record_trace({
                            "ts": time.time(),
                            "phase": "explicit_new_key_recovery",
                            "run_id": state.config.run_id,
                            "from_idempotency_key": old_key,
                            "to_idempotency_key": idem_key,
                            "reason": "step_terminal_no_retry",
                        })
                        continue

                    should_retry = sel_headers.get("x-should-retry", "").lower() == "true"
                    if (
                        state.config.retry_mode == "bridge"
                        and round_no < max_bridge_rounds
                        and should_retry
                        and rl_resp.status in (409, 429, 503)
                    ):
                        wait_s = float(sel_headers.get("Retry-After", "1"))
                        await asyncio.sleep(min(wait_s, 3.0))
                        continue

                    out_resp = web.Response(status=rl_resp.status, body=resp_bytes, content_type=ct.split(";")[0])
                    for k, v in sel_headers.items():
                        out_resp.headers[k] = v
                    return out_resp

                # Streaming 200 SSE path
                stream_resp = web.StreamResponse(status=200, headers={"Content-Type": "text/event-stream; charset=utf-8", "Cache-Control": "no-cache"})
                for k, v in sel_headers.items():
                    stream_resp.headers[k] = v
                await stream_resp.prepare(request)

                buf = bytearray()
                collector = StreamToolCallCollector()
                delivered_blocks = 0
                semantic_blocks = 0
                saw_done = False
                stream_error: dict[str, Any] | None = None
                finish_reason: str | None = None
                usage_obj: dict[str, Any] | None = None
                disconnected_mid_stream = False

                try:
                    async for raw_chunk in rl_resp.content.iter_any():
                        if not raw_chunk:
                            continue
                        buf.extend(raw_chunk)
                        for block in parse_sse_blocks(buf):
                            info = inspect_sse_block(block)
                            if info["tool_call_deltas"]:
                                collector.feed(info["tool_call_deltas"])
                            if info["finish_reason"]:
                                finish_reason = info["finish_reason"]
                            if info["usage"]:
                                usage_obj = info["usage"]
                            if info["stream_error"]:
                                stream_error = info["stream_error"]
                            if info["is_done"]:
                                saw_done = True
                            if info["has_semantic_delta"]:
                                semantic_blocks += 1

                            await stream_resp.write(block)
                            delivered_blocks += 1

                            if disconnect_threshold > 0 and semantic_blocks >= disconnect_threshold and not saw_done:
                                # Intentionally abort bridge<->RunLedger TCP transport mid-stream!
                                # RunLedger enters detached-continue, drains upstream, and saves Capture.
                                disconnected_mid_stream = True
                                if rl_resp.connection is not None and rl_resp.connection.transport is not None:
                                    rl_resp.connection.transport.abort()
                                rl_resp.close()
                                break
                        if disconnected_mid_stream:
                            break
                except (aiohttp.ClientPayloadError, aiohttp.ServerDisconnectedError, aiohttp.ClientOSError, asyncio.TimeoutError):
                    if not saw_done and stream_error is None:
                        disconnected_mid_stream = True

                if disconnected_mid_stream:
                    state.record_trace({
                        "ts": time.time(),
                        "phase": "client_disconnect_detected",
                        "run_id": state.config.run_id,
                        "idempotency_key": idem_key,
                        "delivered_blocks_before_drop": delivered_blocks,
                        "semantic_blocks_before_drop": semantic_blocks,
                        "headers": sel_headers,
                        "latency_ms": round((time.perf_counter() - t_start) * 1000.0, 2),
                    })
                    # Recover via same-key polling -> 409 step_in_progress -> 200 Idempotency-Replayed: true
                    r_status, r_headers, r_bytes, _ = await _poll_replay_after_disconnect(
                        session, url, rl_headers, outbound_bytes, idem_key, req_hash
                    )
                    if r_status == 200:
                        replay_buf = bytearray(r_bytes)
                        replay_blocks = parse_sse_blocks(replay_buf)
                        resumed_blocks = 0
                        for idx, block in enumerate(replay_blocks):
                            info = inspect_sse_block(block)
                            if info["tool_call_deltas"] and idx >= delivered_blocks:
                                collector.feed(info["tool_call_deltas"])
                            if info["finish_reason"]:
                                finish_reason = info["finish_reason"]
                            if info["usage"]:
                                usage_obj = info["usage"]
                            if info["is_done"]:
                                saw_done = True
                            if idx >= delivered_blocks:
                                await stream_resp.write(block)
                                resumed_blocks += 1
                        state.record_trace({
                            "ts": time.time(),
                            "phase": "disconnect_recovered_via_replay",
                            "run_id": state.config.run_id,
                            "idempotency_key": idem_key,
                            "replayed_header": r_headers.get("Idempotency-Replayed"),
                            "total_replay_blocks": len(replay_blocks),
                            "skipped_already_delivered": delivered_blocks,
                            "resumed_blocks": resumed_blocks,
                            "saw_done": saw_done,
                            "finish_reason": finish_reason,
                            "usage": usage_obj,
                            "tool_calls": collector.result(),
                            "latency_ms": round((time.perf_counter() - t_start) * 1000.0, 2),
                        })
                    try:
                        await stream_resp.write_eof()
                    except (ConnectionResetError, aiohttp.ClientConnectionResetError):
                        pass
                    return stream_resp

                state.record_trace({
                    "ts": time.time(),
                    "phase": "chat_completion_stream",
                    "stream": True,
                    "round": round_no,
                    "run_id": state.config.run_id,
                    "idempotency_key": idem_key,
                    "key_reused": key_reused or round_no > 1,
                    "request_hash": req_hash[:16],
                    "status": 200,
                    "headers": sel_headers,
                    "sse_blocks": delivered_blocks,
                    "saw_done": saw_done,
                    "finish_reason": finish_reason,
                    "stream_error": stream_error,
                    "usage": usage_obj,
                    "tool_calls": collector.result(),
                    "latency_ms": round((time.perf_counter() - t_start) * 1000.0, 2),
                })
                try:
                    await stream_resp.write_eof()
                except (ConnectionResetError, aiohttp.ClientConnectionResetError):
                    pass
                return stream_resp

    app.router.add_get("/health", handle_health)
    app.router.add_get("/v1/models", handle_models)
    app.router.add_post("/v1/chat/completions", handle_chat_completions)
    app.router.add_post("/bridge/runs", handle_bind_or_create_run)
    app.router.add_post("/bridge/runs/complete", handle_complete_run)
    app.router.add_post("/bridge/faults/disconnect-once", handle_arm_disconnect)
    app.router.add_get("/bridge/trace", handle_trace)
    return app


def main() -> None:
    parser = argparse.ArgumentParser(description="RunLedger <-> nanobot OpenAI-compatible bridge")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8787)
    parser.add_argument("--runledger-url", default=os.environ.get("RUNLEDGER_BASE_URL", "http://127.0.0.1:8090"))
    parser.add_argument("--orchestrator-key", default=os.environ.get("RUNLEDGER_ORCHESTRATOR_KEY", ""))
    parser.add_argument("--run-id", default=os.environ.get("RUNLEDGER_RUN_ID", ""))
    parser.add_argument("--run-scoped-key", default=os.environ.get("RUNLEDGER_RUN_SCOPED_KEY", ""))
    parser.add_argument("--model-alias", default=os.environ.get("RUNLEDGER_MODEL_ALIAS", ""))
    parser.add_argument("--retry-mode", choices=("passthrough", "bridge"), default="passthrough")
    parser.add_argument("--recover-interrupted-step", action="store_true")
    parser.add_argument("--trace-file", default="")
    args = parser.parse_args()

    cfg = BridgeConfig(
        runledger_base_url=args.runledger_url,
        orchestrator_api_key=args.orchestrator_key,
        run_id=args.run_id,
        run_scoped_key=args.run_scoped_key,
        model_alias=args.model_alias,
        retry_mode=args.retry_mode,
        recover_interrupted_step=args.recover_interrupted_step,
        trace_file=Path(args.trace_file) if args.trace_file else None,
    )
    app = create_app(BridgeState(config=cfg))
    web.run_app(app, host=args.host, port=args.port, print=None)


if __name__ == "__main__":
    main()
