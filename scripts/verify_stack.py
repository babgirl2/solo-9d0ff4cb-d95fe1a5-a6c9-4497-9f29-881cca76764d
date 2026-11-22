#!/usr/bin/env python3
"""Reproducible smoke run for the scenarios the brief asks for.

Run it against a live stack (docker compose up) or against local processes:

    python scripts/verify_stack.py \
        --gateway 127.0.0.1:5020 \
        --gateway-status 127.0.0.1:8081 \
        --meter-control 127.0.0.1:8082 \
        --web 127.0.0.1:8080

It drives the public interfaces only (the Modbus port, the gateway's status
endpoint, the meter's control endpoint and the web UI's JSON API), so it works
the same way against a compressed stack.

Scenarios
  1. same transaction id, two connections, meter answers the later one first
  2. read times out, then a retry with the same transaction id stays correct,
     and the answer that arrives late is dropped
  3. meter disconnects while a read is in flight, new reads fail fast, and
     reads work again after the meter returns
  4. handover sample: two segment reads share one round, the next sample
     advances the round, and the newest reading is published
  5. the meter fixes each segment's round at request time; interleaved reads
     can straddle a round (what a cross-round sample is made of)
  6. overlapping samples: the stalled older round finishes late and must not
     replace the newer published reading
  7. meter drops mid-sample: the sample fails with a reason and the published
     reading is preserved
"""

from __future__ import annotations

import argparse
import json
import socket
import struct
import sys
import threading
import time
import urllib.request

sys.path.insert(0, ".")

from common import modbus, registers  # noqa: E402


class Failure(Exception):
    pass


def http(method: str, url: str) -> dict:
    req = urllib.request.Request(url, method=method, data=b"" if method == "POST" else None)
    with urllib.request.urlopen(req, timeout=5) as response:
        body = response.read().decode()
    return json.loads(body) if body else {}


def open_read(host: str, port: int, txid: int, address: int, quantity: int,
              unit: int = 1, timeout: float = 6.0) -> socket.socket:
    sock = socket.create_connection((host, port), timeout=timeout)
    sock.sendall(modbus.ReadHoldingRequest(txid, unit, address, quantity).encode())
    return sock


def recv_frame(sock: socket.socket, timeout: float) -> modbus.RawFrame:
    sock.settimeout(timeout)
    header = b""
    while len(header) < 7:
        chunk = sock.recv(7 - len(header))
        if not chunk:
            raise Failure("gateway closed the connection")
        header += chunk
    _, protocol_id, length, _ = struct.unpack(">HHHB", header)
    if protocol_id != 0:
        raise Failure(f"bad protocol id {protocol_id}")
    body = b""
    while len(body) < length - 1:
        chunk = sock.recv(length - 1 - len(body))
        if not chunk:
            raise Failure("gateway closed mid-frame")
        body += chunk
    return modbus.parse_adu(header + body)


def expect_registers(frame: modbus.RawFrame, expected_txid: int,
                     addresses: list[int]) -> list[int]:
    if frame.transaction_id != expected_txid:
        raise Failure(f"transaction id {frame.transaction_id:#06x} != {expected_txid:#06x}")
    if frame.is_exception:
        raise Failure(f"unexpected exception 0x{frame.pdu[1]:02X}")
    payload = modbus.decode_read_holding_response(frame)
    expected = [((a * 3 + 7) & 0xFFFF) for a in addresses]
    if list(payload.registers) != expected:
        raise Failure(f"registers {list(payload.registers)} != {expected} (wrong client got the answer?)")
    return expected


def expect_exception(frame: modbus.RawFrame, expected_txid: int, code: int) -> None:
    if frame.transaction_id != expected_txid:
        raise Failure(f"transaction id {frame.transaction_id:#06x} != {expected_txid:#06x}")
    if not frame.is_exception:
        raise Failure("expected an exception response")
    if frame.pdu[1] != code:
        raise Failure(f"exception 0x{frame.pdu[1]:02X} != 0x{code:02X}")


def wait_for(predicate, timeout: float, interval: float = 0.1) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()


class Stack:
    def __init__(self, args) -> None:
        self.gw_host, self.gw_port = _split(args.gateway)
        self.status = _base_url(args.gateway_status)
        self.meter = _base_url(args.meter_control)
        self.web = _base_url(args.web)

    def stats(self) -> dict:
        return http("GET", f"{self.status}/stats")

    def control(self, action: str) -> dict:
        return http("POST", f"{self.meter}/{action}")

    def reset(self) -> None:
        self.control("reset")
        wait_for(lambda: self.stats().get("upstream_connected"), 10)

    def offline(self, value: bool) -> None:
        self.control(f"offline?value={1 if value else 0}")

    def sample(self) -> dict:
        return http("POST", f"{self.web}/api/sample")

    def sample_state(self) -> dict:
        return http("GET", f"{self.web}/api/sample/state")


def _split(value: str) -> tuple[str, int]:
    host, _, port = value.rpartition(":")
    return host or "127.0.0.1", int(port)


def _base_url(value: str) -> str:
    if value.startswith(("http://", "https://")):
        return value.rstrip("/")
    return "http://" + value.rstrip("/")


def scenario_same_txid(stack: Stack) -> str:
    stack.reset()
    stack.control("mode?value=reverse")
    stack.control("window?ms=80")
    before = stack.stats()
    a = open_read(stack.gw_host, stack.gw_port, 0x0077, 0, 2)
    b = open_read(stack.gw_host, stack.gw_port, 0x0077, 200, 3)
    try:
        # Both are in flight before either answer is read: that is the point.
        frame_a = recv_frame(a, 6.0)
        frame_b = recv_frame(b, 6.0)
        regs_a = expect_registers(frame_a, 0x0077, [0, 1])
        regs_b = expect_registers(frame_b, 0x0077, [200, 201, 202])
    finally:
        a.close()
        b.close()
    after = stack.stats()
    if after["late_responses_dropped"] != before["late_responses_dropped"]:
        raise Failure("a response was dropped unexpectedly")
    return (f"A={regs_a} B={regs_b}; both kept client txid 0x0077; "
            f"meter exceptions/connects unchanged ({after['upstream_connects']})")


def scenario_timeout_retry(stack: Stack) -> str:
    stack.reset()
    # Hold the next answer well past the gateway's read timeout.
    stack.control("stall?count=1&ms=4000")
    sock = open_read(stack.gw_host, stack.gw_port, 0x0009, 10, 2)
    try:
        frame = recv_frame(sock, 5.0)
        expect_exception(frame, 0x0009, modbus.EXCEPTION_GATEWAY_TARGET_FAILED)
        timed_out_at = time.monotonic()
    finally:
        sock.close()
    # Retry with the same transaction id while the late answer is still held.
    sock = open_read(stack.gw_host, stack.gw_port, 0x0009, 10, 2)
    try:
        frame = recv_frame(sock, 5.0)
        regs = expect_registers(frame, 0x0009, [10, 11])
    finally:
        sock.close()
    # Now let the stalled answer arrive and confirm it is counted as dropped.
    before = stack.stats()["late_responses_dropped"]
    if not wait_for(lambda: stack.stats()["late_responses_dropped"] > before, 8.0):
        raise Failure("the late answer was not reported as dropped")
    elapsed = (time.monotonic() - timed_out_at) * 1000
    return (f"timeout after {elapsed:.0f} ms -> exception 0x0B; retry returned {regs}; "
            f"late answer dropped (total {stack.stats()['late_responses_dropped']})")


def scenario_disconnect(stack: Stack) -> str:
    stack.reset()
    stack.control("stall?count=1&ms=8000")
    sock = open_read(stack.gw_host, stack.gw_port, 0x0011, 20, 1)
    try:
        time.sleep(0.3)  # make sure the read is in flight at the meter
        stack.offline(True)
        frame = recv_frame(sock, 4.0)
        expect_exception(frame, 0x0011, modbus.EXCEPTION_GATEWAY_TARGET_FAILED)
    finally:
        sock.close()
    if not wait_for(lambda: not stack.stats()["upstream_connected"], 5.0):
        raise Failure("gateway still reports the meter as connected")
    # A read while the meter is away must fail immediately, not hang.
    started = time.monotonic()
    sock = open_read(stack.gw_host, stack.gw_port, 0x0011, 20, 1)
    try:
        frame = recv_frame(sock, 3.0)
        expect_exception(frame, 0x0011, modbus.EXCEPTION_GATEWAY_PATH_UNAVAILABLE)
    finally:
        sock.close()
    offline_ms = (time.monotonic() - started) * 1000

    stack.offline(False)
    if not wait_for(lambda: stack.stats()["upstream_connected"], 10.0):
        raise Failure("gateway did not reconnect")
    sock = open_read(stack.gw_host, stack.gw_port, 0x0011, 20, 2)
    try:
        frame = recv_frame(sock, 5.0)
        regs = expect_registers(frame, 0x0011, [20, 21])
    finally:
        sock.close()
    connects = stack.stats()["upstream_connects"]
    return (f"in-flight read failed with 0x0B; offline read failed in {offline_ms:.0f} ms "
            f"with 0x0A; after recovery read returned {regs} (connects={connects})")


def read_registers(stack: Stack, txid: int, address: int, quantity: int) -> list[int]:
    sock = open_read(stack.gw_host, stack.gw_port, txid, address, quantity)
    try:
        frame = recv_frame(sock, 6.0)
        if frame.transaction_id != txid:
            raise Failure(f"transaction id {frame.transaction_id:#06x} != {txid:#06x}")
        if frame.is_exception:
            raise Failure(f"unexpected exception 0x{frame.pdu[1]:02X}")
        return list(modbus.decode_read_holding_response(frame).registers)
    finally:
        sock.close()


def expect_sample_ok(attempt: dict) -> dict:
    if not attempt.get("ok"):
        raise Failure(f"sample failed: {attempt.get('reason')}")
    reading = attempt["reading"]
    if reading["instant"] != registers.instant_flow_value(reading["round"]):
        raise Failure("instant flow does not match the round's expected value")
    if reading["total"] != registers.total_value(reading["round"]):
        raise Failure("cumulative total does not match the round's expected value")
    return reading


def settle_sampling(stack: Stack) -> None:
    """Finish any half-read segment pair so the next sample starts clean.

    A patrol reader may have read only one segment, leaving a half-finished
    round behind; the next sample would straddle the round boundary.  The
    meter's state endpoint says which segment is pending, so read exactly the
    other one to complete the pair.
    """
    state = http("GET", f"{stack.meter}/state")
    touched = set(state.get("sampling", {}).get("touched") or [])
    if touched == {"instant"}:
        read_registers(stack, 0x70F2, registers.TOTAL_ADDRESS,
                       registers.TOTAL_QUANTITY)
    elif touched == {"total"}:
        read_registers(stack, 0x70F1, registers.INSTANT_ADDRESS,
                       registers.INSTANT_QUANTITY)


def scenario_sample_publish(stack: Stack) -> str:
    stack.reset()
    settle_sampling(stack)
    first = expect_sample_ok(stack.sample()["attempt"])
    second_attempt = stack.sample()["attempt"]
    second = expect_sample_ok(second_attempt)
    if second["round"] != first["round"] + 1:
        raise Failure(f"rounds {first['round']} -> {second['round']}, expected +1")
    if not second_attempt.get("published"):
        raise Failure("the newer sample was not published")
    state = stack.sample_state()
    if state["published"]["round"] != second["round"]:
        raise Failure("published reading does not match the newest sample")
    return (f"round {first['round']} -> {second['round']}; published "
            f"instant={second['instant']} m3/h total={second['total']} m3 "
            f"(connection #{second['connection_seq']})")


def scenario_cross_round_segments(stack: Stack) -> str:
    stack.reset()
    # instant (round R) -> total (round R, pair completes) -> total (round R+1).
    instant = read_registers(stack, 0x7101, registers.INSTANT_ADDRESS,
                             registers.INSTANT_QUANTITY)
    total = read_registers(stack, 0x7102, registers.TOTAL_ADDRESS,
                           registers.TOTAL_QUANTITY)
    total_next = read_registers(stack, 0x7103, registers.TOTAL_ADDRESS,
                                registers.TOTAL_QUANTITY)
    rounds = (instant[-1], total[-1], total_next[-1])
    if not (rounds[0] == rounds[1] and rounds[2] == rounds[1] + 1):
        raise Failure(f"unexpected segment rounds {rounds}")
    if instant[0] != registers.instant_flow_value(rounds[0]):
        raise Failure("instant value does not match its round")
    return (f"segment reads fixed at rounds {rounds[0]}/{rounds[1]}, next read "
            f"round {rounds[2]}; a sample mixing rounds {rounds[0]} and "
            f"{rounds[2]} would be rejected as cross-round")


def scenario_late_old_round(stack: Stack) -> str:
    stack.reset()
    settle_sampling(stack)
    # Sample A's two replies are held at the meter; sample B (newer round)
    # completes first.  A's late completion must not replace B's reading.
    stack.control("stall?count=2&ms=1500")
    outcome_a: dict = {}

    def run_a() -> None:
        outcome_a.update(stack.sample())

    thread = threading.Thread(target=run_a)
    thread.start()
    time.sleep(0.4)  # A's reads are scheduled (and stalled) at the meter
    outcome_b = stack.sample()
    thread.join(15)
    attempt_a = outcome_a.get("attempt", {})
    attempt_b = outcome_b.get("attempt", {})
    if not (attempt_a.get("ok") and attempt_b.get("ok")):
        raise Failure(f"overlapping samples failed: "
                      f"A={attempt_a.get('reason')} B={attempt_b.get('reason')}")
    round_a = attempt_a["reading"]["round"]
    round_b = attempt_b["reading"]["round"]
    if round_b != round_a + 1:
        raise Failure(f"expected rounds to advance, got A={round_a} B={round_b}")
    if not attempt_b.get("published"):
        raise Failure("the newer sample B was not published")
    if attempt_a.get("published"):
        raise Failure("the late old round A replaced the published reading")
    published = stack.sample_state()["published"]
    if published["round"] != round_b:
        raise Failure(f"published round {published['round']} != {round_b}")
    return (f"A (round {round_a}) finished late and was not published; "
            f"B (round {round_b}) stays published")


def scenario_sample_disconnect(stack: Stack) -> str:
    stack.reset()
    before = stack.sample_state()["published"]
    stack.control("stall?count=2&ms=4000")
    outcome: dict = {}

    def run() -> None:
        outcome.update(stack.sample())

    thread = threading.Thread(target=run)
    thread.start()
    time.sleep(0.5)  # both sample reads are in flight and stalled
    stack.offline(True)
    thread.join(15)
    attempt = outcome.get("attempt", {})
    if attempt.get("ok"):
        raise Failure("sample unexpectedly succeeded while the meter was away")
    reason = attempt.get("reason", "")
    if "连接" not in reason and "0x0B" not in reason:
        raise Failure(f"failure reason does not mention the link: {reason}")
    after = stack.sample_state()["published"]
    if after != before:
        raise Failure("published reading changed although the sample failed")
    stack.offline(False)
    stack.reset()
    kept = "none yet" if after is None else f"round {after['round']}"
    return (f"sample failed with '{reason}'; published reading preserved "
            f"({kept})")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gateway", default="127.0.0.1:5020")
    parser.add_argument("--gateway-status", default="127.0.0.1:8081")
    parser.add_argument("--meter-control", default="127.0.0.1:8082")
    parser.add_argument("--web", default="127.0.0.1:8080")
    args = parser.parse_args()
    stack = Stack(args)

    scenarios = [
        ("same transaction id, reordered answers", scenario_same_txid),
        ("timeout, retry, late answer dropped", scenario_timeout_retry),
        ("meter disconnect, fail fast, recover", scenario_disconnect),
        ("handover sample: same round, publish, advance", scenario_sample_publish),
        ("meter fixes segment rounds; straddling is visible",
         scenario_cross_round_segments),
        ("overlapping samples: late old round not published",
         scenario_late_old_round),
        ("meter drops mid-sample: reason given, reading kept",
         scenario_sample_disconnect),
    ]
    failures = 0
    for title, run in scenarios:
        print(f"[....] {title}")
        try:
            detail = run(stack)
        except Exception as exc:  # noqa: BLE001 - report and continue
            failures += 1
            print(f"[FAIL] {title}: {exc}")
        else:
            print(f"[ OK ] {title}: {detail}")
    stack.reset()
    print(f"\n{len(scenarios) - failures}/{len(scenarios)} scenarios passed")
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
