"""Flask demo UI.

Two sample reads can be started at the same time.  Each read opens its own TCP
connection to the gateway, and both are given the same transaction id by
default, which is exactly the case the gateway has to disambiguate.  The meter
controls (delay / stall / offline / reverse order) go to the simulator's control
port.

On top of that the page offers the shift-handover sample (交班取样): one click
issues two FC03 reads through the gateway for the fixed segments defined in
:mod:`common.registers`.  A sample only counts when both reads succeed, carry
the same sampling round, and the meter connection stayed up for the whole
sample.  The newest complete reading is published in (connection, round)
order; the latest attempt and the published reading are shown separately.

The page never talks Modbus to the meter directly; only the gateway does.
"""

from __future__ import annotations

import json
import logging
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

from flask import Flask, jsonify, render_template, request

from common import client, modbus, registers

app = Flask(__name__)

GATEWAY_HOST = os.environ.get("UI_GATEWAY_HOST", "127.0.0.1")
GATEWAY_PORT = int(os.environ.get("UI_GATEWAY_PORT", "5020"))
GATEWAY_STATUS_HOST = os.environ.get("UI_GATEWAY_STATUS_HOST", "127.0.0.1")
GATEWAY_STATUS_PORT = int(os.environ.get("UI_GATEWAY_STATUS_PORT", "8081"))
METER_CONTROL_HOST = os.environ.get("UI_METER_HOST", "127.0.0.1")
METER_CONTROL_PORT = int(os.environ.get("UI_METER_CONTROL_PORT", "8082"))
CLIENT_TIMEOUT = float(os.environ.get("UI_CLIENT_TIMEOUT", "6"))


def _now() -> float:
    return time.monotonic() * 1000.0


def _read_one(spec: dict) -> dict:
    started = _now()
    try:
        result = client.read_holding_registers(
            GATEWAY_HOST,
            GATEWAY_PORT,
            address=int(spec.get("address", 0)),
            quantity=int(spec.get("quantity", 2)),
            transaction_id=int(spec.get("transaction_id", 1)) & 0xFFFF,
            unit_id=int(spec.get("unit_id", 1)) & 0xFF,
            timeout=CLIENT_TIMEOUT,
        )
        return {"ok": True, **result.as_dict()}
    except client.ClientTimeout as exc:
        return {
            "ok": False,
            "error": str(exc),
            "error_kind": "timeout",
            "elapsed_ms": round(_now() - started, 1),
        }
    except modbus.ModbusExceptionPDU as exc:
        return {
            "ok": False,
            "error": str(exc),
            "error_kind": "exception",
            "exception_code": exc.exception_code,
            "exception_name": modbus.EXCEPTION_NAMES.get(exc.exception_code),
            "elapsed_ms": round(_now() - started, 1),
        }
    except Exception as exc:  # noqa: BLE001 - shown on the page
        return {
            "ok": False,
            "error": str(exc),
            "error_kind": "client",
            "elapsed_ms": round(_now() - started, 1),
        }


def _read_concurrently(specs: list[dict]) -> list[dict]:
    """Run every spec in its own thread, released by one shared barrier."""
    results: list[dict | None] = [None] * len(specs)
    barrier = threading.Barrier(len(specs))

    def run(index: int, spec: dict) -> None:
        barrier.wait(timeout=5)
        results[index] = _read_one(spec)

    threads = [
        threading.Thread(target=run, args=(index, spec), daemon=True)
        for index, spec in enumerate(specs)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(CLIENT_TIMEOUT + 3.0)
    return [r if r is not None else {"ok": False, "error": "read thread did not finish",
                                     "error_kind": "client"}
            for r in results]


# ---------------------------------------------------------------------------
# Shift-handover sample (交班取样)
#
# One sample = two FC03 reads through the gateway, one per fixed segment.
# Success requires: both reads answered, both carrying the same sampling
# round, and the gateway's meter connection unchanged (no disconnect, no
# reconnect) from before the first read until after both answers arrived.
# Publishing is ordered by (meter connection sequence, sampling round): only a
# strictly newer complete reading replaces the published one, so a late old
# round never overwrites a newer result.
# ---------------------------------------------------------------------------

SAMPLE_TXIDS = {"instant": 0x5A01, "total": 0x5A02}
SEGMENT_LABELS = {"instant": "瞬时流量段", "total": "累计量段"}


def _sample_specs() -> list[dict]:
    return [
        {"address": registers.INSTANT_ADDRESS, "quantity": registers.INSTANT_QUANTITY,
         "transaction_id": SAMPLE_TXIDS["instant"], "unit_id": 1},
        {"address": registers.TOTAL_ADDRESS, "quantity": registers.TOTAL_QUANTITY,
         "transaction_id": SAMPLE_TXIDS["total"], "unit_id": 1},
    ]


class SampleStore:
    """Thread-safe holder for the latest sample attempt and the publication."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._attempt: dict | None = None
        self._published: dict | None = None

    def record_attempt(self, attempt: dict) -> None:
        with self._lock:
            self._attempt = attempt

    def maybe_publish(self, reading: dict) -> bool:
        """Replace the published reading only with a strictly newer one.

        Order: first the meter connection sequence (a newer connection always
        wins, because rounds restart per connection), then the sampling round
        within that connection.
        """
        with self._lock:
            if self._published is not None:
                old_key = (self._published["connection_seq"], self._published["round"])
                new_key = (reading["connection_seq"], reading["round"])
                if new_key <= old_key:
                    return False
            self._published = reading
            return True

    def snapshot(self) -> dict:
        with self._lock:
            return {"attempt": self._attempt, "published": self._published}


STORE = SampleStore()


def _gateway_stats() -> dict:
    with urllib.request.urlopen(
        f"http://{GATEWAY_STATUS_HOST}:{GATEWAY_STATUS_PORT}/stats", timeout=3
    ) as response:
        return json.loads(response.read().decode())


def _connection_changed(before: dict, after: dict) -> bool:
    return (
        not after.get("upstream_connected")
        or after.get("upstream_connects") != before.get("upstream_connects")
        or after.get("upstream_disconnects") != before.get("upstream_disconnects")
    )


def _connection_note(before: dict, after: dict) -> str:
    """Human-readable description of how the meter link changed."""
    parts = []
    if after.get("upstream_connects") != before.get("upstream_connects"):
        parts.append(f"连接序号 {before.get('upstream_connects')} → "
                     f"{after.get('upstream_connects')}")
    if after.get("upstream_disconnects") != before.get("upstream_disconnects"):
        parts.append(f"断开次数 {before.get('upstream_disconnects')} → "
                     f"{after.get('upstream_disconnects')}")
    if not after.get("upstream_connected"):
        parts.append("当前仍未恢复")
    return "，".join(parts)


def _describe_read_failure(name: str, result: dict) -> str:
    label = SEGMENT_LABELS[name]
    kind = result.get("error_kind")
    if kind == "timeout":
        return f"{label}读超时（{result.get('elapsed_ms', '?')} ms 无应答）"
    if kind == "exception":
        code = result.get("exception_code")
        if code == modbus.EXCEPTION_GATEWAY_PATH_UNAVAILABLE:
            return f"{label}读失败：网关到仪表的链路不可用（0x0A）"
        if code == modbus.EXCEPTION_GATEWAY_TARGET_FAILED:
            return f"{label}读失败：仪表未应答或取样期间连接中断（0x0B）"
        return (f"{label}读返回仪表异常 0x{code:02X}"
                f"（{result.get('exception_name') or 'unknown'}）")
    return f"{label}读失败：{result.get('error', '未知错误')}"


def perform_sample(read_fn=None) -> dict:
    """Run one handover sample and update the store.  Returns the attempt."""
    started = _now()
    attempt: dict = {"ok": False}

    def finish(reason: str | None = None, reading: dict | None = None,
               published: bool = False, note: str | None = None,
               extra: dict | None = None) -> dict:
        attempt["elapsed_ms"] = round(_now() - started, 1)
        attempt["finished_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
        if reason is not None:
            attempt["reason"] = reason
        if reading is not None:
            attempt["ok"] = True
            attempt["reading"] = reading
            attempt["published"] = published
            if note:
                attempt["note"] = note
        if extra:
            attempt.update(extra)
        STORE.record_attempt(attempt)
        return {"attempt": attempt, "published": STORE.snapshot()["published"]}

    try:
        before = _gateway_stats()
    except Exception as exc:  # noqa: BLE001 - reported on the page
        return finish(f"无法读取网关状态，取样未开始：{exc}")
    if not before.get("upstream_connected"):
        return finish("仪表未连接（网关上游断开），取样未开始")

    specs = _sample_specs()
    results = (read_fn or _read_concurrently)(specs)
    reads = dict(zip(("instant", "total"), results))

    try:
        after = _gateway_stats()
    except Exception as exc:  # noqa: BLE001
        return finish(f"两笔读取已返回，但无法确认取样期间的连接状态：{exc}",
                      extra={"reads": reads})

    failures = {name: result for name, result in reads.items() if not result.get("ok")}
    if failures:
        reason = "；".join(_describe_read_failure(name, result)
                          for name, result in failures.items())
        if _connection_changed(before, after):
            reason += f"；取样期间仪表连接已断开或重建（{_connection_note(before, after)}）"
        return finish(reason, extra={"reads": reads})

    if _connection_changed(before, after):
        return finish(
            f"取样期间仪表连接断开或重建（{_connection_note(before, after)}），"
            f"本次读数作废",
            extra={"reads": reads},
        )

    instant_regs = reads["instant"]["registers"]
    total_regs = reads["total"]["registers"]
    instant_round = instant_regs[registers.ROUND_OFFSETS["instant"]]
    total_round = total_regs[registers.ROUND_OFFSETS["total"]]
    if instant_round != total_round:
        return finish(
            f"两段读数跨轮：瞬时流量第 {instant_round} 轮，"
            f"累计量第 {total_round} 轮，本次取样无效",
            extra={"reads": reads},
        )

    reading = {
        "connection_seq": before["upstream_connects"],
        "round": instant_round,
        "instant": instant_regs[0],
        "total": (total_regs[0] << 16) | total_regs[1],
        "sampled_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }
    published = STORE.maybe_publish(reading)
    note = None
    if not published:
        current = STORE.snapshot()["published"]
        note = (f"读数有效但属于旧数据（已发布连接 {current['connection_seq']} "
                f"第 {current['round']} 轮），未覆盖发布结果")
    return finish(reading=reading, published=published, note=note)


@app.get("/")
def index():
    return render_template("index.html")


@app.get("/api/gateway/state")
def api_gateway_state():
    try:
        with urllib.request.urlopen(
            f"http://{GATEWAY_STATUS_HOST}:{GATEWAY_STATUS_PORT}/stats", timeout=3
        ) as response:
            return jsonify(json.loads(response.read().decode()))
    except Exception as exc:  # noqa: BLE001
        return jsonify({"ok": False, "error": str(exc)}), 502


@app.post("/api/read")
def api_read():
    spec = request.get_json(silent=True) or {}
    return jsonify(_read_one(spec))


@app.post("/api/read_both")
def api_read_both():
    body = request.get_json(silent=True) or {}
    specs = body.get("reads") or []
    if not 1 <= len(specs) <= 8:
        return jsonify({"error": "provide 1..8 reads"}), 400
    return jsonify({"reads": _read_concurrently(specs)})


@app.post("/api/sample")
def api_sample():
    return jsonify(perform_sample())


@app.get("/api/sample/state")
def api_sample_state():
    return jsonify(STORE.snapshot())


@app.get("/api/meter/state")
def api_meter_state():
    try:
        with urllib.request.urlopen(
            f"http://{METER_CONTROL_HOST}:{METER_CONTROL_PORT}/state", timeout=3
        ) as response:
            return jsonify(json.loads(response.read().decode()))
    except Exception as exc:  # noqa: BLE001
        return jsonify({"ok": False, "error": str(exc)}), 502


@app.post("/api/meter/<action>")
def api_meter(action: str):
    allowed = {"delay", "mode", "offline", "stall", "reset", "window"}
    if action not in allowed:
        return jsonify({"ok": False, "error": "unknown action"}), 404
    payload = request.get_json(silent=True) or {}
    query = urllib.parse.urlencode(payload)
    url = f"http://{METER_CONTROL_HOST}:{METER_CONTROL_PORT}/{action}"
    if query:
        url += f"?{query}"
    req = urllib.request.Request(url, method="POST", data=b"")
    try:
        with urllib.request.urlopen(req, timeout=5) as response:
            body = response.read().decode()
            return jsonify(json.loads(body) if body else {})
    except urllib.error.HTTPError as exc:
        body = exc.read().decode()
        return jsonify({"ok": False, "error": body}), exc.code
    except Exception as exc:  # noqa: BLE001
        return jsonify({"ok": False, "error": f"meter control unreachable: {exc}"}), 502


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    app.run(
        host=os.environ.get("UI_HOST", "0.0.0.0"),
        port=int(os.environ.get("UI_PORT", "8080")),
        threaded=True,
    )


if __name__ == "__main__":
    main()
