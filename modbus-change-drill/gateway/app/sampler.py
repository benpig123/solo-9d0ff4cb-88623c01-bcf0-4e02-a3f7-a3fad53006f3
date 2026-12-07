"""每表独立的采样调度：固定周期节拍 + 单飞（single-flight）。

调度语义（本次修复的核心）
--------------------------
1. **互不等待**：每张表一个独立的周期节拍任务（``_tick_loop``），周期取
   ``MeterConfig.interval_s``，缺省用全局 ``Settings.sample_interval_s``。
   某张表应答超时只会占住它自己的 ``_flight``，不会拖慢其它表的节拍。
2. **每表至多一次实际采样**：``_flight`` 是该表唯一的在途采样任务。周期
   节拍到达时若上一轮仍未完成，直接跳过这个周期并计 ``skipped_busy``，
   不排队、不叠加。
3. **手动请求搭车**：``manual()`` 到达时若已有在途采样，就等待并返回那一轮
   的结果；若空闲，则由该手动请求发起一轮新采样并返回其结果。多个并发手动
   请求因此合并为同一次实际采样。
4. **换号暂停优先**：换号发起时该表立即进入 ``paused``，节拍不再发采样
   请求。已经在等待在途采样的手动请求，在采样结束、“轮到”它时复查暂停态：
   若仍暂停，返回 409，而不是把采样结果交出去。
5. **超时保留旧值**：``_run_flight`` 只有成功才覆盖 ``last_reading`` /
   ``last_sample_at``；失败只写 ``last_error`` 并计数、记日志，下一节拍
   继续尝试，表恢复应答后自动刷新。
"""
from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from . import bus
from .errors import DrillError

if TYPE_CHECKING:
    from .drill import Drill

log = logging.getLogger("app.sampler")


@dataclass
class SampleStats:
    """调度可观测计数（随 /meters/{id} 的 scheduler 字段暴露）。"""

    ticks: int = 0                 # 周期节拍总数
    attempts: int = 0              # 实际启动的采样轮次（flight）数
    skipped_busy: int = 0          # 因上一轮仍在跑而跳过的周期数
    manual_started: int = 0        # 由手动请求发起的采样轮次
    manual_joined: int = 0         # 搭车到在途采样的手动请求数
    failures: int = 0              # 采样失败轮次（含超时/不可达）

    def view(self) -> dict:
        return {
            "ticks": self.ticks,
            "sample_attempts": self.attempts,
            "skipped_busy_ticks": self.skipped_busy,
            "manual_started": self.manual_started,
            "manual_joined": self.manual_joined,
            "failures": self.failures,
        }


class MeterRuntime:
    """单张表的调度器：一个节拍任务 + 至多一个在途采样任务。"""

    def __init__(self, drill: "Drill", meter: Any):
        self._drill = drill
        self.m = meter
        self.stats = SampleStats()
        self._stop = asyncio.Event()
        self._tick_task: asyncio.Task | None = None
        self._flight: asyncio.Task | None = None

    # ---------------- 配置 / 状态 ----------------
    @property
    def period_s(self) -> float:
        return self.m.cfg.interval_s or self._drill.settings.sample_interval_s

    @property
    def in_flight(self) -> bool:
        return self._flight is not None and not self._flight.done()

    def stats_view(self) -> dict:
        return {
            "period_s": self.period_s,
            "in_flight": self.in_flight,
            **self.stats.view(),
        }

    # ---------------- 生命周期 ----------------
    def start(self) -> None:
        if self._tick_task is None:
            self._tick_task = asyncio.create_task(
                self._tick_loop(), name=f"tick-{self.m.cfg.id}")

    async def stop(self) -> None:
        self._stop.set()
        if self._tick_task is not None:
            self._tick_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._tick_task
            self._tick_task = None
        if self._flight is not None:
            self._flight.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._flight
            self._flight = None

    # ---------------- 周期节拍 ----------------
    async def _tick_loop(self) -> None:
        # 固定周期：每次等待一个 period 后触发；_on_tick 本身不等待采样，
        # 所以长采样只会让后续节拍命中“忙则跳过”，不会拉长节拍间隔。
        while not self._stop.is_set():
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=self.period_s)
            except asyncio.TimeoutError:
                pass
            else:
                return  # stop 事件置位
            self._on_tick()

    def _on_tick(self) -> None:
        self.stats.ticks += 1
        m = self.m
        if m.sampling != "active" or m.active_change_id is not None:
            return  # 换号暂停期间不发任何采样请求
        if self.in_flight:
            self.stats.skipped_busy += 1  # 忙时错过的周期直接跳过
            return
        self._launch_flight(kind="periodic")

    # ---------------- 单飞采样 ----------------
    def _launch_flight(self, kind: str) -> asyncio.Task:
        task = asyncio.create_task(
            self._run_flight(), name=f"sample-{self.m.cfg.id}-{kind}")
        self._flight = task
        self.stats.attempts += 1
        task.add_done_callback(self._on_flight_done)
        return task

    def _on_flight_done(self, task: asyncio.Task) -> None:
        if self._flight is task:
            self._flight = None
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None:
            # 后台 flight 没有 await 者；取回异常，避免
            # “Task exception was never retrieved” 告警。
            log.debug("meter %s flight %s failed: %r", self.m.cfg.id, task.get_name(), exc)

    async def manual(self) -> dict:
        """手动采样：搭车在途轮次，或发起新轮次；返回该轮读数结果。"""
        m = self.m
        if m.sampling != "active" or m.active_change_id is not None:
            raise self._paused()

        if self.in_flight:
            # 到达时采样尚未完成：合并到这一轮，返回它的结果
            self.stats.manual_joined += 1
            flight = self._flight
        else:
            # 到达时没有在途采样：由本次手动请求开启“到达后才开始”的采样
            self.stats.manual_started += 1
            flight = self._launch_flight(kind="manual")

        try:
            result = await flight
            error: Exception | None = None
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # 失败信息先留存，暂停复查优先于错误映射
            result, error = None, exc

        # 轮到本请求拿到采样结果时，若换号已把本表暂停 -> 409。
        if m.sampling != "active" or m.active_change_id is not None:
            log.info("meter %s manual sample rejected (409): change pause in effect",
                     m.cfg.id)
            raise self._paused(queued=True)

        if error is not None:
            raise self._map_bus_error(error)
        return result  # type: ignore[return-value]

    @staticmethod
    def _paused(queued: bool = False) -> DrillError:
        if queued:
            return DrillError(
                409, "表计正在换号暂停：排队的手动采样轮到时表仍暂停，请求拒绝（409）；"
                     "暂停期间不发送采样请求")
        return DrillError(409, "表计正在换号演练，采样已暂停")

    @staticmethod
    def _map_bus_error(exc: Exception) -> DrillError:
        if isinstance(exc, bus.BusTimeout):
            return DrillError(504, f"Modbus 应答超时：{exc}；"
                                   f"已保留上次成功的读数与时间，错误已记录")
        if isinstance(exc, bus.BusUnreachable):
            return DrillError(502, f"Modbus 表计不可达：{exc}；"
                                   f"已保留上次成功的读数与时间，错误已记录")
        return DrillError(502, f"采样失败：{exc}；已保留上次成功的读数与时间")

    async def _run_flight(self) -> dict:
        """一次实际采样（序列号 + 读数）。成功才更新最近读数。"""
        m = self.m
        cfg = m.cfg
        timeout = self._drill.settings.bus_timeout_s
        t0 = time.monotonic()
        try:
            serial = await bus.read_serial(cfg.host, cfg.port, m.station_id, timeout)
            reading = await bus.read_reading(cfg.host, cfg.port, m.station_id, timeout)
        except bus.BusError as exc:
            self.stats.failures += 1
            m.last_error = f"{type(exc).__name__}: {exc}"
            log.warning(
                "meter %s sample failed (%s); keep last good reading=%s at %s",
                cfg.id, m.last_error, m.last_reading, m.last_sample_at)
            raise

        elapsed_ms = (time.monotonic() - t0) * 1000
        m.serial = serial
        m.last_reading = reading
        m.last_sample_at = _now_iso()
        if m.last_error is not None:
            log.info("meter %s sampling recovered after error: %s", cfg.id, m.last_error)
        m.last_error = None
        return {
            "meter_id": cfg.id,
            "station_id": m.station_id,
            "serial": serial,
            "reading": reading,
            "elapsed_ms": round(elapsed_ms, 1),
            "sampled_at": m.last_sample_at,
        }


def _now_iso() -> str:
    from datetime import datetime, timezone

    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")
