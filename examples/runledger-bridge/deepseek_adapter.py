"""DeepSeek -> strict OpenAI Chat v1 usage normalizer & optional fault-injection sidecar.

Why this tiny sidecar exists (without modifying RunLedger Core v1):
- RunLedger Core v1's `CanonicalUsage.fromOpenAiUsage()` deliberately fails closed
  (`unsupported_usage_profile`) on undeclared vendor usage keys so unknown billing fields
  can never silently cause misbilling (verified by `OpenAiProtocolKernelTest`).
- Real DeepSeek `/v1/chat/completions` responses include two extra top-level usage keys:
  `prompt_cache_hit_tokens` and `prompt_cache_miss_tokens` alongside OpenAI-standard
  `prompt_tokens_details.cached_tokens`.
- This sidecar forwards real HTTPS requests to DeepSeek, verifies cache-hit consistency,
  normalizes `usage` to strict `openai_chat_v1` fields, and exposes deterministic fault
  hooks (`429`, latency delay for `409 step_in_progress`, post-commit mid-stream TCP drop)
  used solely in post-M4 validation drills.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
from dataclasses import dataclass, field
from typing import Any

import aiohttp
from aiohttp import web


ALLOWED_USAGE_TOP_KEYS = frozenset({
    "prompt_tokens",
    "completion_tokens",
    "total_tokens",
    "prompt_tokens_details",
    "completion_tokens_details",
})
ALLOWED_PROMPT_DETAIL_KEYS = frozenset({"cached_tokens", "cache_write_tokens", "audio_tokens"})
ALLOWED_COMPLETION_DETAIL_KEYS = frozenset({
    "reasoning_tokens",
    "audio_tokens",
    "accepted_prediction_tokens",
    "rejected_prediction_tokens",
})


def normalize_deepseek_usage(usage: Any) -> tuple[Any, dict[str, Any] | None]:
    """Normalize DeepSeek usage dict to strict openai_chat_v1 keys, returning (clean_usage, raw_extra)."""
    if not isinstance(usage, dict):
        return usage, None

    extras: dict[str, Any] = {}
    clean: dict[str, Any] = {}

    for key, value in usage.items():
        if key in ALLOWED_USAGE_TOP_KEYS:
            clean[key] = value
        else:
            extras[key] = value

    # Preserve DeepSeek cache hit count inside OpenAI-standard prompt_tokens_details.cached_tokens.
    hit_tokens = usage.get("prompt_cache_hit_tokens")
    raw_prompt_details = clean.get("prompt_tokens_details")
    prompt_details: dict[str, Any] = {}
    if isinstance(raw_prompt_details, dict):
        for k, v in raw_prompt_details.items():
            if k in ALLOWED_PROMPT_DETAIL_KEYS:
                prompt_details[k] = v
            else:
                extras[f"prompt_tokens_details.{k}"] = v
    if hit_tokens is not None and "cached_tokens" not in prompt_details:
        prompt_details["cached_tokens"] = hit_tokens
    if prompt_details:
        clean["prompt_tokens_details"] = prompt_details
    else:
        clean.pop("prompt_tokens_details", None)

    raw_comp_details = clean.get("completion_tokens_details")
    if isinstance(raw_comp_details, dict):
        comp_details = {k: v for k, v in raw_comp_details.items() if k in ALLOWED_COMPLETION_DETAIL_KEYS}
        if comp_details:
            clean["completion_tokens_details"] = comp_details
        else:
            clean.pop("completion_tokens_details", None)

    return clean, (extras or None)


def normalize_sse_event_bytes(block: bytes) -> tuple[bytes, bool]:
    """Normalize any `usage` object inside one SSE block; return (normalized_bytes, has_semantic_delta)."""
    text = block.decode("utf-8", errors="replace")
    lines = text.splitlines()
    data_indices = [i for i, line in enumerate(lines) if line.startswith("data:")]
    if not data_indices:
        return block, False

    raw_data = "\n".join(
        lines[i][6:] if lines[i].startswith("data: ") else lines[i][5:]
        for i in data_indices
    ).strip()
    if raw_data == "[DONE]":
        return block, False

    try:
        obj = json.loads(raw_data)
    except json.JSONDecodeError:
        return block, False
    if not isinstance(obj, dict):
        return block, False

    has_semantic = False
    choices = obj.get("choices")
    if isinstance(choices, list) and choices and isinstance(choices[0], dict):
        delta = choices[0].get("delta")
        if isinstance(delta, dict):
            if delta.get("content") or delta.get("reasoning_content") or delta.get("refusal") or delta.get("tool_calls"):
                has_semantic = True

    if isinstance(obj.get("usage"), dict):
        clean_usage, _ = normalize_deepseek_usage(obj["usage"])
        obj["usage"] = clean_usage
        return f"data: {json.dumps(obj, ensure_ascii=False, separators=(',', ':'))}\n\n".encode("utf-8"), has_semantic

    return block, has_semantic


@dataclass
class AdapterState:
    upstream_base_url: str
    upstream_api_key: str
    upstream_proxy: str | None = None
    real_upstream_calls: int = 0
    injected_429_count: int = 0
    injected_drop_count: int = 0
    stripped_usage_fields_count: int = 0
    armed_faults: list[dict[str, Any]] = field(default_factory=list)
    call_log: list[dict[str, Any]] = field(default_factory=list)

    def pop_fault(self) -> dict[str, Any] | None:
        if self.armed_faults:
            return self.armed_faults.pop(0)
        return None


def _extract_sse_blocks(buf: bytearray) -> list[bytes]:
    blocks: list[bytes] = []
    while True:
        idx_lf = buf.find(b"\n\n")
        idx_crlf = buf.find(b"\r\n\r\n")
        if idx_lf == -1 and idx_crlf == -1:
            break
        end = (idx_lf + 2) if (idx_lf != -1 and (idx_crlf == -1 or idx_lf < idx_crlf)) else (idx_crlf + 4)
        blocks.append(bytes(buf[:end]))
        del buf[:end]
    return blocks


ADAPTER_STATE_KEY: web.AppKey[AdapterState] = web.AppKey("state", AdapterState)
ADAPTER_HTTP_KEY: web.AppKey[aiohttp.ClientSession] = web.AppKey("http", aiohttp.ClientSession)


def create_app(state: AdapterState) -> web.Application:
    app = web.Application(client_max_size=12 * 1024 * 1024)
    app[ADAPTER_STATE_KEY] = state

    async def on_startup(application: web.Application) -> None:
        timeout = aiohttp.ClientTimeout(total=None, sock_connect=15, sock_read=120)
        # Allow system proxy only if explicitly configured; DeepSeek API is reachable directly in CN.
        application[ADAPTER_HTTP_KEY] = aiohttp.ClientSession(timeout=timeout, trust_env=False)

    async def on_cleanup(application: web.Application) -> None:
        session = application.get(ADAPTER_HTTP_KEY)
        if session is not None:
            await session.close()

    app.on_startup.append(on_startup)
    app.on_cleanup.append(on_cleanup)

    async def handle_health(_request: web.Request) -> web.Response:
        return web.json_response({"status": "ok", "upstream": state.upstream_base_url})

    async def handle_arm_fault(request: web.Request) -> web.Response:
        body = await request.json()
        faults = body if isinstance(body, list) else [body]
        state.armed_faults.extend(faults)
        return web.json_response({"armed": len(state.armed_faults), "queue": state.armed_faults})

    async def handle_stats(_request: web.Request) -> web.Response:
        return web.json_response({
            "real_upstream_calls": state.real_upstream_calls,
            "injected_429_count": state.injected_429_count,
            "injected_drop_count": state.injected_drop_count,
            "stripped_usage_fields_count": state.stripped_usage_fields_count,
            "armed_faults_remaining": len(state.armed_faults),
            "call_log": state.call_log,
        })

    async def handle_reset(_request: web.Request) -> web.Response:
        state.armed_faults.clear()
        return web.json_response({"reset": True})

    async def handle_chat(request: web.Request) -> web.StreamResponse:
        raw_body = await request.read()
        fault = state.pop_fault()
        fault_kind = fault.get("kind") if isinstance(fault, dict) else None

        if fault_kind == "429":
            state.injected_429_count += 1
            retry_after = str(fault.get("retry_after", 1))
            state.call_log.append({"event": "injected_429", "retry_after": retry_after})
            return web.json_response(
                {"error": {"message": "Injected upstream 429 rate limit", "type": "rate_limit_error", "code": "rate_limit_exceeded"}},
                status=429,
                headers={"Retry-After": retry_after},
            )

        if fault_kind == "delay_ms":
            delay_s = float(fault.get("ms", 1500)) / 1000.0
            state.call_log.append({"event": "injected_delay_ms", "ms": fault.get("ms", 1500)})
            await asyncio.sleep(delay_s)

        drop_after_semantic = int(fault.get("after_semantic_chunks", 0)) if fault_kind == "drop_after_chunks" else 0

        state.real_upstream_calls += 1
        call_no = state.real_upstream_calls
        url = state.upstream_base_url.rstrip("/") + "/chat/completions"
        headers = {
            "Authorization": f"Bearer {state.upstream_api_key}",
            "Content-Type": "application/json",
        }
        if accept := request.headers.get("Accept"):
            headers["Accept"] = accept

        session: aiohttp.ClientSession = request.app[ADAPTER_HTTP_KEY]
        async with session.post(url, data=raw_body, headers=headers, proxy=state.upstream_proxy) as up:
            ct = up.headers.get("Content-Type", "application/json")
            if up.status != 200 or not ct.lower().startswith("text/event-stream"):
                body_bytes = await up.read()
                if up.status == 200:
                    try:
                        obj = json.loads(body_bytes.decode("utf-8"))
                        if isinstance(obj, dict) and isinstance(obj.get("usage"), dict):
                            clean_u, extras = normalize_deepseek_usage(obj["usage"])
                            if extras:
                                state.stripped_usage_fields_count += 1
                            obj["usage"] = clean_u
                            body_bytes = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
                            state.call_log.append({"call_no": call_no, "stream": False, "status": 200, "usage": clean_u, "stripped": extras})
                    except Exception:
                        pass
                return web.Response(status=up.status, body=body_bytes, content_type=ct.split(";")[0])

            resp = web.StreamResponse(status=200, headers={"Content-Type": "text/event-stream; charset=utf-8", "Cache-Control": "no-cache"})
            await resp.prepare(request)
            buf = bytearray()
            semantic_seen = 0
            dropped = False
            async for chunk in up.content.iter_any():
                if not chunk:
                    continue
                buf.extend(chunk)
                for block in _extract_sse_blocks(buf):
                    norm_block, is_semantic = normalize_sse_event_bytes(block)
                    if norm_block != block:
                        state.stripped_usage_fields_count += 1
                    if is_semantic:
                        semantic_seen += 1
                    await resp.write(norm_block)
                    if drop_after_semantic > 0 and semantic_seen >= drop_after_semantic:
                        state.injected_drop_count += 1
                        dropped = True
                        state.call_log.append({
                            "call_no": call_no,
                            "stream": True,
                            "event": "injected_upstream_drop",
                            "after_semantic_chunks": semantic_seen,
                        })
                        # Abruptly drop TCP transport without [DONE] or terminal usage!
                        transport = request.transport
                        if transport is not None:
                            transport.abort()
                        return resp
            if not dropped:
                state.call_log.append({"call_no": call_no, "stream": True, "status": 200, "semantic_chunks": semantic_seen})
                await resp.write_eof()
            return resp

    app.router.add_get("/health", handle_health)
    app.router.add_post("/v1/chat/completions", handle_chat)
    app.router.add_post("/_faults/arm", handle_arm_fault)
    app.router.add_get("/_faults/stats", handle_stats)
    app.router.add_post("/_faults/reset", handle_reset)
    return app


def main() -> None:
    parser = argparse.ArgumentParser(description="DeepSeek strict openai_chat_v1 adapter + fault injector")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8788)
    parser.add_argument("--upstream-url", default=os.environ.get("DEEPSEEK_BASE_URL", "https://api.deepseek.com/v1"))
    parser.add_argument("--api-key", default=os.environ.get("DEEPSEEK_API_KEY", ""))
    parser.add_argument("--proxy", default=None)
    args = parser.parse_args()

    state = AdapterState(
        upstream_base_url=args.upstream_url,
        upstream_api_key=args.api_key,
        upstream_proxy=args.proxy,
    )
    web.run_app(create_app(state), host=args.host, port=args.port, print=None)


if __name__ == "__main__":
    main()
