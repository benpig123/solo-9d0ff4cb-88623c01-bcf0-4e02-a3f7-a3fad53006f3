"""调度修复回归测试。

覆盖任务要求的语义：
1. 每张表独立周期，单表失联超时不拖慢健康表；每表周期可单独配置；
2. 每表至多一个在途采样，忙时错过的周期直接跳过；
3. 手动请求搭车在途采样 / 发起新采样，并发手动请求合并为同一轮结果；
4. 超时保留上次读数与时间、记录错误，恢复应答后自动续采；
5. 手动请求排队等待期间发起换号：轮到时表仍暂停 -> 409，换号本身照常提交；
6. 待核验暂停期间新到手动请求立即 409（既有行为保持）。
"""
from __future__ import annotations

import asyncio

import httpx
import pytest

from app.config import MeterConfig, Settings
from app.main import create_app


async def _wait_until(pred, timeout: float = 6.0, interval: float = 0.02):
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while True:
        if pred():
            return
        if loop.time() >= deadline:
            raise AssertionError(f"条件在 {timeout}s 内未满足")
        await asyncio.sleep(interval)


@pytest.fixture
async def factory(sims):
    """构造使用进程内样表的网关应用；可定制周期/超时/每表周期。"""
    resources: list[tuple] = []

    async def make(*, interval: float = 0.2, timeout: float = 0.4,
                   window: float = 1.0, per_meter_interval: dict | None = None):
        per_meter_interval = per_meter_interval or {}
        meters = tuple(
            MeterConfig(
                id=r.sim.meter_id, host="127.0.0.1", port=r.modbus_port,
                station_id=r.sim.station_id,
                control_url=f"http://127.0.0.1:{r.control_port}",
                interval_s=per_meter_interval.get(r.sim.meter_id),
            )
            for r in sims
        )
        settings = Settings(meters=meters, sample_interval_s=interval,
                            verify_window_s=window, bus_timeout_s=timeout)
        app = create_app(settings)
        cm = app.router.lifespan_context(app)
        await cm.__aenter__()
        http = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test",
            timeout=httpx.Timeout(30.0))
        await http.__aenter__()
        resources.append((app, http, cm))
        return app, http

    yield make

    for _app, http, cm in reversed(resources):
        await http.aclose()
        await cm.__aexit__(None, None, None)


async def test_per_meter_period_is_independent_config(factory):
    """MeterConfig.interval_s 可单独覆盖周期；未配置的表沿用全局周期。"""
    app, _client = await factory(
        interval=5.0, timeout=0.4, per_meter_interval={"meter-a": 0.15})
    rt_a = app.state.drill.runtimes["meter-a"]
    rt_b = app.state.drill.runtimes["meter-b"]

    await asyncio.sleep(0.8)
    assert rt_a.period_s == 0.15
    assert rt_b.period_s == 5.0
    assert rt_a.stats.ticks >= 4          # 0.15s 周期：约 5 个节拍
    assert rt_b.stats.ticks == 0          # 全局 5s：观察窗内尚无节拍


async def test_dead_meter_does_not_block_healthy_meter(factory, sims):
    """meter-a 整表失联（每次采样等满超时），meter-b 仍按自己的周期更新。"""
    app, client = await factory(interval=0.2, timeout=0.5)
    drill = app.state.drill
    a = drill.meters["meter-a"]
    b = drill.meters["meter-b"]
    rt_a = drill.runtimes["meter-a"]
    sim_b = sims[1].sim

    await _wait_until(lambda: a.last_reading is not None and b.last_reading is not None)
    good_a = dict(a.last_reading)
    good_a_at = a.last_sample_at
    b_requests_before = sim_b.counters.requests_answered

    # meter-a 失联：TCP 可连但不应答
    sims[0].sim.faults.offline = True
    await _wait_until(lambda: a.last_error is not None, timeout=4)

    # 观察 2.2s：记录 b 的时间戳更新次数与样表请求计数
    timestamps: list[str | None] = []
    end = asyncio.get_running_loop().time() + 2.2
    while asyncio.get_running_loop().time() < end:
        timestamps.append(b.last_sample_at)
        await asyncio.sleep(0.1)
    distinct_b = {t for t in timestamps if t}
    assert len(distinct_b) >= 6, f"健康表更新被拖慢，仅 {len(distinct_b)} 个新时间戳"
    # 每轮成功采样 = 序列号读 + 读数读 = 2 个请求；0.2s 周期下应远超 6 轮
    assert sim_b.counters.requests_answered - b_requests_before >= 12

    # 超时后保留上次成功读数与时间，并记录错误
    assert a.last_reading == good_a
    assert a.last_sample_at == good_a_at
    assert "不应答" in (a.last_error or "")
    assert rt_a.stats.failures >= 1
    assert rt_a.stats.skipped_busy >= 1   # 0.5s 采样 > 0.2s 周期：有跳拍

    # 失联期间手动采样得到明确 504，旧读数仍保留
    r = await client.post("/meters/meter-a/sample")
    assert r.status_code == 504
    assert "超时" in r.json()["detail"]
    assert a.last_reading == good_a

    # 恢复应答后自动续采：错误清空、时间刷新，手动采样恢复 200
    sims[0].sim.faults.offline = False
    await _wait_until(
        lambda: a.last_error is None and a.last_sample_at != good_a_at, timeout=5)
    r = await client.post("/meters/meter-a/sample")
    assert r.status_code == 200
    assert r.json()["serial"] == "PMTR0001"
    assert a.last_error is None


async def test_busy_ticks_skipped_and_manual_coalesces(factory, sims):
    """慢表（每应答延迟 0.3s）：忙时周期跳过；两个并发手动合并为同一轮结果。"""
    app, client = await factory(interval=0.1, timeout=2.0)
    rt_a = app.state.drill.runtimes["meter-a"]
    sim_a = sims[0].sim
    sim_a.faults.response_delay_s = 0.3

    # 两个手动请求同时到达：第一个发起 flight，第二个搭车
    r1, r2 = await asyncio.gather(
        client.post("/meters/meter-a/sample"),
        client.post("/meters/meter-a/sample"),
    )
    assert r1.status_code == 200, r1.text
    assert r2.status_code == 200, r2.text
    body1, body2 = r1.json(), r2.json()
    assert body1["sampled_at"] == body2["sampled_at"]
    assert body1["elapsed_ms"] == body2["elapsed_ms"]
    assert body1["reading"] == body2["reading"]
    assert rt_a.stats.manual_started == 1
    assert rt_a.stats.manual_joined == 1
    # 合并后只有一次实际采样 = 2 个 Modbus 请求（序列号 + 读数）；
    # 首个 0.1s 节拍在该轮在途期间只计跳过，不会另发采样。
    assert sim_a.counters.requests_answered == 2

    # 继续跑约 1s：0.1s 节拍在约 0.6s 的慢采样期间大量命中“忙则跳过”
    await asyncio.sleep(1.0)
    assert rt_a.stats.ticks >= 5
    assert rt_a.stats.skipped_busy >= 3
    assert rt_a.stats.attempts <= 4  # 每轮约 0.6s，1.6s 内最多 3 轮左右


async def test_queued_manual_during_change_returns_409(factory, sims):
    """手动采样在途/排队时发起换号：排队请求轮到时表仍暂停 -> 409；换号提交。"""
    app, client = await factory(interval=30.0, timeout=0.5, window=0.5)
    drill = app.state.drill
    a = drill.meters["meter-a"]
    rt_a = drill.runtimes["meter-a"]
    sims[0].sim.faults.response_delay_s = 0.35

    # 第一个手动请求到达并开启在途采样（两轮 Modbus 各延迟 0.35s ≈ 0.7s）
    m1 = asyncio.create_task(client.post("/meters/meter-a/sample"))
    await _wait_until(lambda: rt_a.in_flight)
    # 第二个手动请求到达，搭车排队
    m2 = asyncio.create_task(client.post("/meters/meter-a/sample"))
    await asyncio.sleep(0.05)

    # 此时发起换号：网关立即把本表置为 paused（早于总线预检）
    ch_task = asyncio.create_task(client.post(
        "/changes", json={"meter_id": "meter-a", "new_station_id": 7,
                          "verify_window_s": 0.5}))
    await _wait_until(lambda: a.sampling == "paused")

    r1 = await asyncio.wait_for(m1, timeout=10)
    r2 = await asyncio.wait_for(m2, timeout=10)
    assert r1.status_code == 409, r1.text
    assert r2.status_code == 409, r2.text
    detail = r1.json()["detail"]
    assert "暂停" in detail and "排队" in detail

    ch_resp = await asyncio.wait_for(ch_task, timeout=20)
    assert ch_resp.status_code == 201, ch_resp.text
    ch = ch_resp.json()
    assert ch["status"] == "committed"
    assert ch["evidence"]["old_id_silent"] is True
    assert ch["evidence"]["new_id_serial"] == "PMTR0001"
    # 时间线应记录暂停事件
    assert any(e["event"] == "pause_sampling" for e in ch["timeline"])

    # 提交后恢复采样，站号切到 7；后续手动采样走新号
    await _wait_until(lambda: a.sampling == "active" and a.active_change_id is None)
    assert a.station_id == 7
    r = await client.post("/meters/meter-a/sample")
    assert r.status_code == 200
    assert r.json()["station_id"] == 7


async def test_manual_immediate_409_while_pending(factory, sims):
    """待核验暂停期间，新到的手动请求立即 409（既有行为保持）。"""
    app, client = await factory(interval=30.0, timeout=0.4, window=0.4)
    sims[0].sim.faults.new_id_silent_seconds = 2.0

    r = await client.post("/changes", json={
        "meter_id": "meter-a", "new_station_id": 9, "verify_window_s": 0.6})
    assert r.status_code == 201
    assert r.json()["status"] == "pending_verification"

    r = await client.post("/meters/meter-a/sample")
    assert r.status_code == 409
    assert "暂停" in r.json()["detail"]
