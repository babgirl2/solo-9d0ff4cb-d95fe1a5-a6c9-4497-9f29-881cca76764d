"""End-to-end tests for the shift-handover sample (交班取样).

The gateway, meter and the gateway's status endpoint run in a background
thread; the tests drive the Flask app and the internal sample flow exactly
the way the page does.  Covered: success + publish, round advance, timeout,
disconnect mid-sample, cross-round rejection, publish ordering, and two
overlapping samples where the late old round must not be published.
"""

from __future__ import annotations

import asyncio
import socket
import threading
import time

import pytest

from common import registers
from common.httpjson import JsonStatusServer
from gateway.core import GatewayConfig, ModbusGateway
from simulator.meter import MeterSimulator
from web import app as web_app


class BackgroundRig:
    def __init__(self) -> None:
        self.loop = asyncio.new_event_loop()
        self.thread = threading.Thread(target=self.loop.run_forever, daemon=True)
        self.thread.start()
        self.meter: MeterSimulator | None = None
        self.gateway: ModbusGateway | None = None
        self.status: JsonStatusServer | None = None

    def run(self, coro):
        return asyncio.run_coroutine_threadsafe(coro, self.loop).result(timeout=10)

    def start(self) -> None:
        async def _start():
            meter = MeterSimulator("127.0.0.1", 0)
            await meter.start()
            gateway = ModbusGateway(GatewayConfig(
                meter_host="127.0.0.1", meter_port=meter.bound_port,
                listen_host="127.0.0.1", listen_port=0,
                request_timeout=0.8, connect_timeout=0.5,
                reconnect_delay=0.1, late_response_quarantine=0.3,
            ))
            await gateway.start()
            status = JsonStatusServer(gateway.stats_snapshot, "127.0.0.1", 0)
            await status.start()
            for _ in range(100):
                if gateway.upstream_connected:
                    break
                await asyncio.sleep(0.02)
            assert gateway.upstream_connected
            return meter, gateway, status

        self.meter, self.gateway, self.status = self.run(_start())

    def stop(self) -> None:
        if self.status is not None:
            self.run(self.status.stop())
        if self.gateway is not None:
            self.run(self.gateway.stop())
        if self.meter is not None:
            self.run(self.meter.stop())
        self.loop.call_soon_threadsafe(self.loop.stop)
        self.thread.join(timeout=5)


@pytest.fixture
def rig(monkeypatch):
    rig = BackgroundRig()
    rig.start()
    monkeypatch.setattr(web_app, "GATEWAY_HOST", "127.0.0.1")
    monkeypatch.setattr(web_app, "GATEWAY_PORT", rig.gateway.listen_port)
    monkeypatch.setattr(web_app, "GATEWAY_STATUS_HOST", "127.0.0.1")
    monkeypatch.setattr(web_app, "GATEWAY_STATUS_PORT", rig.status.bound_port)
    monkeypatch.setattr(web_app, "METER_CONTROL_HOST", "127.0.0.1")
    monkeypatch.setattr(web_app, "METER_CONTROL_PORT", _unused_port())
    monkeypatch.setattr(web_app, "CLIENT_TIMEOUT", 3.0)
    monkeypatch.setattr(web_app, "STORE", web_app.SampleStore())
    try:
        yield rig
    finally:
        rig.stop()


def _unused_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def test_sample_success_publishes_and_next_sample_advances_the_round(rig):
    client = web_app.app.test_client()
    payload = client.post("/api/sample").get_json()
    attempt = payload["attempt"]
    assert attempt["ok"] is True
    assert attempt["published"] is True
    reading = attempt["reading"]
    assert reading["round"] == 1
    assert reading["instant"] == registers.instant_flow_value(1)
    assert reading["total"] == registers.total_value(1)
    assert reading["connection_seq"] == rig.gateway.stats.upstream_connects
    assert payload["published"]["round"] == 1

    state = client.get("/api/sample/state").get_json()
    assert state["published"]["round"] == 1
    assert state["attempt"]["reading"]["round"] == 1

    # The first sample completed the segment pair, so the meter has moved on.
    payload = client.post("/api/sample").get_json()
    assert payload["attempt"]["ok"] is True
    assert payload["attempt"]["reading"]["round"] == 2
    assert payload["attempt"]["reading"]["instant"] == registers.instant_flow_value(2)
    assert payload["published"]["round"] == 2


def test_sample_timeout_is_explained_and_keeps_the_published_reading(rig):
    client = web_app.app.test_client()
    assert client.post("/api/sample").get_json()["attempt"]["ok"] is True

    # Hold both sample replies past the gateway's request timeout.
    rig.run(rig.meter.apply(stall_next=2, stall_ms=2000))
    payload = client.post("/api/sample").get_json()
    attempt = payload["attempt"]
    assert attempt["ok"] is False
    assert "0x0B" in attempt["reason"] or "超时" in attempt["reason"]
    # The published reading survives the failed sample.
    assert payload["published"]["round"] == 1
    state = client.get("/api/sample/state").get_json()
    assert state["published"]["round"] == 1


def test_sample_disconnect_midway_is_explained_and_keeps_the_published_reading(rig):
    client = web_app.app.test_client()
    assert client.post("/api/sample").get_json()["attempt"]["ok"] is True

    rig.run(rig.meter.apply(stall_next=2, stall_ms=5000))
    outcome: dict = {}

    def run_sample():
        outcome.update(web_app.perform_sample())

    thread = threading.Thread(target=run_sample)
    thread.start()
    time.sleep(0.3)  # both reads are in flight and stalled at the meter
    rig.run(rig.meter.set_offline(True))
    thread.join(timeout=10)
    rig.run(rig.meter.set_offline(False))

    attempt = outcome["attempt"]
    assert attempt["ok"] is False
    assert "连接" in attempt["reason"]
    assert outcome["published"]["round"] == 1
    assert web_app.STORE.snapshot()["published"]["round"] == 1


def test_sample_while_meter_offline_fails_fast(rig):
    rig.run(rig.meter.set_offline(True))
    for _ in range(100):
        if not rig.gateway.upstream_connected:
            break
        time.sleep(0.02)
    client = web_app.app.test_client()
    payload = client.post("/api/sample").get_json()
    assert payload["attempt"]["ok"] is False
    assert "未连接" in payload["attempt"]["reason"]
    assert payload["published"] is None
    rig.run(rig.meter.set_offline(False))


def test_cross_round_sample_is_rejected_with_a_reason(rig):
    """Feed the sampler two segments from different rounds via the read seam."""

    def fake_reads(specs):
        return [
            {"ok": True, "transaction_id": 0x5A01, "unit_id": 1, "elapsed_ms": 1.0,
             "registers": [registers.instant_flow_value(4), 4]},
            {"ok": True, "transaction_id": 0x5A02, "unit_id": 1, "elapsed_ms": 1.0,
             "registers": [7, 8, 5]},
        ]

    result = web_app.perform_sample(read_fn=lambda specs: fake_reads(specs))
    attempt = result["attempt"]
    assert attempt["ok"] is False
    assert "跨轮" in attempt["reason"]
    assert "第 4 轮" in attempt["reason"] and "第 5 轮" in attempt["reason"]
    assert result["published"] is None


def test_publish_ordering_connection_then_round():
    store = web_app.SampleStore()

    def reading(conn, round_):
        return {"connection_seq": conn, "round": round_,
                "instant": 0, "total": 0, "sampled_at": "t"}

    assert store.maybe_publish(reading(1, 6)) is True
    assert store.maybe_publish(reading(1, 5)) is False   # older round, late
    assert store.maybe_publish(reading(1, 6)) is False   # same round, not newer
    assert store.maybe_publish(reading(1, 7)) is True
    assert store.maybe_publish(reading(2, 1)) is True    # newer connection wins
    assert store.maybe_publish(reading(1, 9)) is False   # older connection loses
    assert store.snapshot()["published"]["connection_seq"] == 2
    assert store.snapshot()["published"]["round"] == 1


def test_overlapping_samples_late_old_round_is_not_published(rig):
    """Sample A is stalled at the meter; sample B (newer round) lands first."""
    # A's two replies are held 600 ms (below the gateway's 0.8 s timeout).
    rig.run(rig.meter.apply(stall_next=2, stall_ms=600))
    outcome_a: dict = {}

    def run_a():
        outcome_a.update(web_app.perform_sample())

    thread_a = threading.Thread(target=run_a)
    thread_a.start()
    time.sleep(0.25)  # A's reads are scheduled (and stalled) at the meter
    outcome_b = web_app.perform_sample()
    thread_a.join(timeout=10)

    assert outcome_b["attempt"]["ok"] is True
    assert outcome_b["attempt"]["published"] is True
    assert outcome_b["attempt"]["reading"]["round"] == 2

    assert outcome_a["attempt"]["ok"] is True
    assert outcome_a["attempt"]["reading"]["round"] == 1
    assert outcome_a["attempt"]["published"] is False
    assert "旧" in outcome_a["attempt"]["note"]

    # The newest complete reading stays published.
    assert web_app.STORE.snapshot()["published"]["round"] == 2
