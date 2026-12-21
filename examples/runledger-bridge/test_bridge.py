"""Offline unit & protocol-contract tests for runledger-bridge and deepseek_adapter.

Starts local aiohttp fake RunLedger & fake DeepSeek servers — no external network or API key required.
"""

from __future__ import annotations

import asyncio
import json
import unittest
from typing import Any

import aiohttp
from aiohttp import web
from aiohttp.test_utils import AioHTTPTestCase, TestClient, TestServer

import deepseek_adapter
import runledger_bridge


class DeepSeekNormalizationTests(unittest.TestCase):
    def test_strips_deepseek_top_level_cache_fields_and_preserves_cached_tokens(self) -> None:
        raw_usage = {
            "prompt_tokens": 120,
            "completion_tokens": 30,
            "total_tokens": 150,
            "prompt_tokens_details": {"cached_tokens": 64},
            "prompt_cache_hit_tokens": 64,
            "prompt_cache_miss_tokens": 56,
        }
        clean, extras = deepseek_adapter.normalize_deepseek_usage(raw_usage)
        self.assertEqual(
            clean,
            {
                "prompt_tokens": 120,
                "completion_tokens": 30,
                "total_tokens": 150,
                "prompt_tokens_details": {"cached_tokens": 64},
            },
        )
        self.assertEqual(extras, {"prompt_cache_hit_tokens": 64, "prompt_cache_miss_tokens": 56})

    def test_backfills_cached_tokens_when_prompt_details_absent(self) -> None:
        raw_usage = {
            "prompt_tokens": 100,
            "completion_tokens": 20,
            "total_tokens": 120,
            "prompt_cache_hit_tokens": 80,
            "prompt_cache_miss_tokens": 20,
        }
        clean, extras = deepseek_adapter.normalize_deepseek_usage(raw_usage)
        self.assertEqual(clean["prompt_tokens_details"], {"cached_tokens": 80})
        self.assertNotIn("prompt_cache_hit_tokens", clean)
        self.assertIsNotNone(extras)

    def test_normalizes_sse_usage_chunk(self) -> None:
        raw_block = (
            'data: {"id":"1","choices":[{"index":0,"delta":{"content":""},"finish_reason":"stop"}],'
            '"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15,'
            '"prompt_cache_hit_tokens":4,"prompt_cache_miss_tokens":6}}\n\n'
        ).encode("utf-8")
        out, is_sem = deepseek_adapter.normalize_sse_event_bytes(raw_block)
        self.assertFalse(is_sem)
        parsed = json.loads(out.decode("utf-8").removeprefix("data: ").strip())
        self.assertEqual(parsed["usage"]["prompt_tokens_details"]["cached_tokens"], 4)
        self.assertNotIn("prompt_cache_hit_tokens", parsed["usage"])


class BridgeContractTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.received_headers: list[dict[str, str]] = []
        self.received_bodies: list[dict[str, Any]] = []
        self.scripted_handlers: list[Any] = []

        async def fake_runledger_chat(request: web.Request) -> web.StreamResponse:
            body = await request.json()
            self.received_headers.append(dict(request.headers))
            self.received_bodies.append(body)
            handler = self.scripted_handlers.pop(0)
            return await handler(request, body)

        rl_app = web.Application()
        rl_app.router.add_post("/v1/chat/completions", fake_runledger_chat)
        self.rl_server = TestServer(rl_app)
        await self.rl_server.start_server()

        cfg = runledger_bridge.BridgeConfig(
            runledger_base_url=str(self.rl_server.make_url("")).rstrip("/"),
            run_id="11111111-1111-1111-1111-111111111111",
            run_scoped_key="lg_test_run_scoped_secret",
            model_alias="nanobot-research",
            retry_mode="bridge",
            recover_interrupted_step=True,
            replay_poll_interval_s=0.05,
        )
        self.bridge_state = runledger_bridge.BridgeState(config=cfg)
        self.bridge_server = TestServer(runledger_bridge.create_app(self.bridge_state))
        await self.bridge_server.start_server()
        self.client = TestClient(self.bridge_server)
        await self.client.start_server()

    async def asyncTearDown(self) -> None:
        await self.client.close()
        await self.bridge_server.close()
        await self.rl_server.close()

    async def test_429_retries_with_identical_idempotency_key_and_rewrites_model(self) -> None:
        async def h_429(_req: web.Request, _body: dict[str, Any]) -> web.Response:
            return web.json_response(
                {"error": {"code": "upstream_rate_limited", "message": "429"}},
                status=429,
                headers={"x-should-retry": "true", "Retry-After": "0.05"},
            )

        async def h_200(_req: web.Request, _body: dict[str, Any]) -> web.Response:
            return web.json_response(
                {
                    "id": "cmpl-1",
                    "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}],
                    "usage": {"prompt_tokens": 5, "completion_tokens": 2, "total_tokens": 7},
                },
                status=200,
                headers={"X-RunLedger-Attempt": "2", "X-RunLedger-Route": "ds-primary"},
            )

        self.scripted_handlers = [h_429, h_200]
        resp = await self.client.post(
            "/v1/chat/completions",
            json={"model": "custom-alias-from-nanobot", "stream": False, "messages": [{"role": "user", "content": "hi"}]},
        )
        self.assertEqual(resp.status, 200)
        self.assertEqual(resp.headers.get("X-RunLedger-Attempt"), "2")
        self.assertEqual(len(self.received_headers), 2)
        self.assertEqual(self.received_headers[0]["Idempotency-Key"], self.received_headers[1]["Idempotency-Key"])
        self.assertEqual(self.received_headers[0]["X-Run-Id"], "11111111-1111-1111-1111-111111111111")
        self.assertEqual(self.received_headers[0]["Authorization"], "Bearer lg_test_run_scoped_secret")
        self.assertEqual(self.received_bodies[0]["model"], "nanobot-research")

    async def test_terminal_409_loop_guard_and_402_budget_are_not_retried(self) -> None:
        async def h_loop(_req: web.Request, _body: dict[str, Any]) -> web.Response:
            return web.json_response(
                {"error": {"code": "run_loop_detected", "message": "blocked"}},
                status=409,
                headers={"x-should-retry": "false"},
            )

        async def h_budget(_req: web.Request, _body: dict[str, Any]) -> web.Response:
            return web.json_response(
                {"error": {"code": "run_budget_exceeded", "message": "budget"}},
                status=402,
                headers={"x-should-retry": "false"},
            )

        self.scripted_handlers = [h_loop, h_budget]
        r1 = await self.client.post(
            "/v1/chat/completions",
            json={"model": "x", "stream": False, "messages": [{"role": "user", "content": "loop"}]},
        )
        self.assertEqual(r1.status, 409)
        self.assertEqual(r1.headers.get("x-should-retry"), "false")

        r2 = await self.client.post(
            "/v1/chat/completions",
            json={"model": "x", "stream": False, "messages": [{"role": "user", "content": "budget"}]},
        )
        self.assertEqual(r2.status, 402)
        self.assertEqual(len(self.received_headers), 2)

    async def test_disconnect_mid_stream_recovers_via_409_then_capture_replay_without_duplication(self) -> None:
        chunks = [
            'data: {"choices":[{"index":0,"delta":{"role":"assistant","content":""}}]}\n\n',
            'data: {"choices":[{"index":0,"delta":{"content":"hello "}}]}\n\n',
            'data: {"choices":[{"index":0,"delta":{"content":"world"},"finish_reason":"stop"}],"usage":{"prompt_tokens":5,"completion_tokens":2,"total_tokens":7}}\n\n',
            "data: [DONE]\n\n",
        ]

        async def h_initial(req: web.Request, _body: dict[str, Any]) -> web.StreamResponse:
            sr = web.StreamResponse(status=200, headers={"Content-Type": "text/event-stream", "X-Step-Id": "step-1"})
            await sr.prepare(req)
            for c in chunks:
                try:
                    await sr.write(c.encode("utf-8"))
                    await asyncio.sleep(0.02)
                except Exception:
                    break
            return sr

        async def h_in_progress(_req: web.Request, _body: dict[str, Any]) -> web.Response:
            return web.json_response(
                {"error": {"code": "step_in_progress", "message": "in progress"}},
                status=409,
                headers={"x-should-retry": "true", "Retry-After": "0.05"},
            )

        async def h_replay(_req: web.Request, _body: dict[str, Any]) -> web.Response:
            return web.Response(
                status=200,
                body="".join(chunks).encode("utf-8"),
                content_type="text/event-stream",
                headers={"Idempotency-Replayed": "true", "X-Step-Id": "step-1"},
            )

        self.scripted_handlers = [h_initial, h_in_progress, h_replay]
        arm = await self.client.post("/bridge/faults/disconnect-once", json={"after_semantic_chunks": 1})
        self.assertEqual(arm.status, 200)

        resp = await self.client.post(
            "/v1/chat/completions",
            json={"model": "x", "stream": True, "messages": [{"role": "user", "content": "stream"}]},
        )
        self.assertEqual(resp.status, 200)
        raw = await resp.text()
        self.assertEqual(raw.count("hello "), 1)
        self.assertEqual(raw.count("world"), 1)
        self.assertIn("data: [DONE]", raw)
        # All 3 RunLedger calls used the exact same Idempotency-Key
        keys = {h["Idempotency-Key"] for h in self.received_headers}
        self.assertEqual(len(keys), 1)
        self.assertEqual(len(self.received_headers), 3)

    async def test_interrupted_step_proves_409_no_retry_then_explicit_new_key_recovery(self) -> None:
        async def h_term(_req: web.Request, _body: dict[str, Any]) -> web.Response:
            return web.json_response(
                {"error": {"code": "step_terminal_no_retry", "message": "Step is interrupted"}},
                status=409,
                headers={"x-should-retry": "false"},
            )

        async def h_recovered(_req: web.Request, _body: dict[str, Any]) -> web.Response:
            return web.json_response(
                {
                    "id": "cmpl-rec",
                    "choices": [{"index": 0, "message": {"role": "assistant", "content": "recovered"}, "finish_reason": "stop"}],
                    "usage": {"prompt_tokens": 5, "completion_tokens": 2, "total_tokens": 7},
                },
                status=200,
            )

        self.scripted_handlers = [h_term, h_recovered]
        resp = await self.client.post(
            "/v1/chat/completions",
            json={"model": "x", "stream": False, "messages": [{"role": "user", "content": "retry-after-interrupt"}]},
        )
        self.assertEqual(resp.status, 200)
        self.assertEqual(len(self.received_headers), 2)
        self.assertEqual(self.received_headers[1]["Idempotency-Key"], self.received_headers[0]["Idempotency-Key"] + "-r1")


if __name__ == "__main__":
    unittest.main()
