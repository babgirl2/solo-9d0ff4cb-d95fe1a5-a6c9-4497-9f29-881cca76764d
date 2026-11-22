"""Integration tests for the meter's sampling-round semantics.

The meter fixes a segment's readings and sampling round when the read request
is processed (the reply may still be delayed), and updates one round of
readings once both fixed segments have been read.  Rounds restart on every
new meter connection.  These tests run against a real meter + gateway pair.
"""

from __future__ import annotations

import asyncio
import struct

import pytest

from common import modbus, registers
from gateway.core import GatewayConfig, ModbusGateway
from simulator.meter import MeterSimulator, register_value


class Client:
    """Thin asyncio Modbus client used inside the tests."""

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        self.reader = reader
        self.writer = writer

    @classmethod
    async def connect(cls, port: int) -> "Client":
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        return cls(reader, writer)

    def send_read(self, transaction_id: int, address: int, quantity: int,
                  unit_id: int = 1) -> None:
        self.writer.write(modbus.ReadHoldingRequest(
            transaction_id, unit_id, address, quantity).encode())

    async def read_registers(self, timeout: float = 5.0) -> tuple[int, tuple[int, ...]]:
        header = await asyncio.wait_for(self.reader.readexactly(6), timeout)
        _, protocol_id, length = struct.unpack(">HHH", header)
        assert protocol_id == 0
        body = await asyncio.wait_for(self.reader.readexactly(length), timeout)
        frame = modbus.parse_adu(header + body)
        assert not frame.is_exception
        decoded = modbus.decode_read_holding_response(frame)
        return decoded.transaction_id, decoded.registers

    async def close(self) -> None:
        self.writer.close()
        try:
            await self.writer.wait_closed()
        except Exception:
            pass


@pytest.fixture
async def rig():
    meter = MeterSimulator(host="127.0.0.1", port=0, request_window=0.05)
    await meter.start()
    gateway = ModbusGateway(GatewayConfig(
        meter_host="127.0.0.1",
        meter_port=meter.bound_port,
        listen_host="127.0.0.1",
        listen_port=0,
        request_timeout=1.0,
        connect_timeout=1.0,
        reconnect_delay=0.1,
        late_response_quarantine=0.2,
    ))
    await gateway.start()
    for _ in range(100):
        if gateway.upstream_connected:
            break
        await asyncio.sleep(0.02)
    assert gateway.upstream_connected, "gateway did not connect to the meter"
    try:
        yield meter, gateway
    finally:
        await gateway.stop()
        await meter.stop()


async def read_segment(client: Client, txid: int, segment: str) -> tuple[int, ...]:
    if segment == "instant":
        client.send_read(txid, registers.INSTANT_ADDRESS, registers.INSTANT_QUANTITY)
    else:
        client.send_read(txid, registers.TOTAL_ADDRESS, registers.TOTAL_QUANTITY)
    _, values = await client.read_registers()
    return values


async def test_segment_pair_shares_one_round_and_then_advances(rig):
    _, gateway = rig
    client = await Client.connect(gateway.listen_port)
    try:
        instant = await read_segment(client, 1, "instant")
        total = await read_segment(client, 2, "total")
        assert instant == (registers.instant_flow_value(1), 1)
        expected_total = registers.total_value(1)
        assert total == (expected_total >> 16, expected_total & 0xFFFF, 1)
        # The pair is complete, so the meter has updated one round of readings.
        instant_next = await read_segment(client, 3, "instant")
        assert instant_next == (registers.instant_flow_value(2), 2)
    finally:
        await client.close()


async def test_delayed_reply_carries_values_fixed_at_request_time(rig):
    """A stalled reply must keep the round/values from when it was read."""
    meter, gateway = rig
    await meter.apply(stall_next=1, stall_ms=400)
    client = await Client.connect(gateway.listen_port)
    try:
        client.send_read(1, registers.INSTANT_ADDRESS, registers.INSTANT_QUANTITY)
        await asyncio.sleep(0.1)  # the first reply is stalled at the meter
        # These two are answered immediately; the pair completes round 1 and
        # the meter moves to round 2 while the first reply is still held.
        total = await read_segment(client, 2, "total")
        assert total[-1] == 1
        instant_round2 = await read_segment(client, 3, "instant")
        assert instant_round2 == (registers.instant_flow_value(2), 2)
        # Now the stalled reply arrives: round 1 values, fixed at request time.
        txid, stalled = await client.read_registers(timeout=2.0)
        assert txid == 1
        assert stalled == (registers.instant_flow_value(1), 1)
    finally:
        await client.close()


async def test_interleaved_segment_reads_can_straddle_a_round(rig):
    """The interleaving a cross-round sample is made of: rounds 1, 1, 2."""
    _, gateway = rig
    client = await Client.connect(gateway.listen_port)
    try:
        instant = await read_segment(client, 1, "instant")   # round 1, touched {i}
        total = await read_segment(client, 2, "total")       # round 1, pair done
        total_next = await read_segment(client, 3, "total")  # round 2
        assert instant[-1] == 1
        assert total[-1] == 1
        assert total_next[-1] == 2
        # A sample built from the 1st and 3rd read would see rounds (1, 2).
        assert instant[-1] != total_next[-1]
    finally:
        await client.close()


async def test_round_restarts_on_a_new_meter_connection(rig):
    meter, gateway = rig
    client = await Client.connect(gateway.listen_port)
    try:
        await read_segment(client, 1, "instant")
        await read_segment(client, 2, "total")  # completes round 1
        instant = await read_segment(client, 3, "instant")
        assert instant[-1] == 2

        await meter.set_offline(True)
        for _ in range(100):
            if not gateway.upstream_connected:
                break
            await asyncio.sleep(0.02)
        await meter.set_offline(False)
        for _ in range(100):
            if gateway.upstream_connected:
                break
            await asyncio.sleep(0.05)
        assert gateway.upstream_connected

        instant = await read_segment(client, 4, "instant")
        assert instant == (registers.instant_flow_value(1), 1)
    finally:
        await client.close()


async def test_other_reads_do_not_touch_the_sampling_round(rig):
    _, gateway = rig
    client = await Client.connect(gateway.listen_port)
    try:
        # Ordinary patrol reads, and an inexact overlap of the segment, are
        # plain register content and do not count as segment reads.
        client.send_read(1, 0, 2)
        _, values = await client.read_registers()
        assert values == (register_value(0), register_value(1))
        client.send_read(2, registers.INSTANT_ADDRESS, 3)  # wrong quantity
        _, values = await client.read_registers()
        assert values == tuple(register_value(a) for a in range(300, 303))

        # Re-reading one segment alone never completes the pair.
        assert (await read_segment(client, 3, "instant"))[-1] == 1
        assert (await read_segment(client, 4, "instant"))[-1] == 1
        assert (await read_segment(client, 5, "total"))[-1] == 1
        # Pair complete only now.
        assert (await read_segment(client, 6, "instant"))[-1] == 2
    finally:
        await client.close()
