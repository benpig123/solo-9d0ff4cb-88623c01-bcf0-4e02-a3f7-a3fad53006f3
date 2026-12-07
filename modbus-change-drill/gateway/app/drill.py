"""换号演练状态机 + 表计注册表。

采样调度已拆到 :mod:`app.sampler`：每张表一个独立周期节拍、单飞采样、
手动请求搭车、暂停复查 409、超时保留上次读数。本模块只负责：

- 表计/换号单的内存状态与视图；
- 换号流程：预检（占用检查 + 读当前序列号）→ 暂停本表采样 → 写站号 →
  核验窗口内反复取证：
    提交条件（两条同时具备才改走新号）：
      1. 旧站号不再应答
      2. 新站号读到与预检一致的序列号
    窗口耗尽仍证据不足 → 标为待核验（pending_verification），该表采样保持暂停。
- 复查（recheck）只读：重复取证，绝不再写站号。
"""
from __future__ import annotations

import asyncio
import itertools
import time
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone

from . import bus
from .config import MeterConfig, Settings
from .errors import DrillError  # re-exported for backward compatibility
from .sampler import MeterRuntime

__all__ = ["Drill", "DrillError", "MeterState", "ChangeRecord",
           "COMMITTED", "PENDING", "VERIFYING"]

COMMITTED = "committed"
PENDING = "pending_verification"
VERIFYING = "verifying"


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


@dataclass
class MeterState:
    cfg: MeterConfig
    station_id: int
    serial: str | None = None
    sampling: str = "active"           # active | paused
    active_change_id: str | None = None
    last_reading: dict | None = None
    last_sample_at: str | None = None
    last_error: str | None = None

    def view(self) -> dict:
        return {
            "id": self.cfg.id,
            "host": self.cfg.host,
            "port": self.cfg.port,
            "station_id": self.station_id,
            "serial": self.serial,
            "sampling": self.sampling,
            "active_change_id": self.active_change_id,
            "last_reading": self.last_reading,
            "last_sample_at": self.last_sample_at,
            "last_error": self.last_error,
            "control_url": self.cfg.control_url,
        }


@dataclass
class ChangeRecord:
    id: str
    meter_id: str
    old_station_id: int
    new_station_id: int
    serial_expected: str
    status: str = VERIFYING
    write_response: str | None = None  # ok | timeout | error: ...
    evidence: dict = field(default_factory=lambda: {
        "old_id_silent": None,
        "old_id_serial": None,
        "new_id_serial": None,
        "verify_attempts": 0,
        "rechecks": 0,
    })
    timeline: list = field(default_factory=list)
    created_at: str = field(default_factory=_now_iso)
    updated_at: str = field(default_factory=_now_iso)

    def log(self, event: str, **detail):
        self.timeline.append({"t": _now_iso(), "event": event, **detail})
        self.updated_at = _now_iso()

    def view(self) -> dict:
        return asdict(self)


class Drill:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.meters: dict[str, MeterState] = {
            m.id: MeterState(cfg=m, station_id=m.station_id) for m in settings.meters
        }
        self.changes: dict[str, ChangeRecord] = {}
        # 换号/复查状态机的串行锁（与采样单飞互不阻塞）
        self._locks = {mid: asyncio.Lock() for mid in self.meters}
        # 每张表独立的采样调度器
        self.runtimes: dict[str, MeterRuntime] = {
            mid: MeterRuntime(self, m) for mid, m in self.meters.items()
        }
        self._seq = itertools.count(1)
        self._sampler_started = False

    # ---------------- 基础 ----------------
    def get_meter(self, meter_id: str) -> MeterState:
        m = self.meters.get(meter_id)
        if m is None:
            raise DrillError(404, f"未知表计: {meter_id}")
        return m

    def meter_view(self, meter_id: str) -> dict:
        m = self.get_meter(meter_id)
        view = m.view()
        view["scheduler"] = self.runtimes[meter_id].stats_view()
        return view

    def list_meters(self) -> list[dict]:
        return [self.meter_view(m.cfg.id) for m in self.meters.values()]

    def get_change(self, change_id: str) -> ChangeRecord:
        ch = self.changes.get(change_id)
        if ch is None:
            raise DrillError(404, f"未知换号单: {change_id}")
        return ch

    # ---------------- 采样调度（委托给每表 runtime） ----------------
    async def sample_now(self, meter_id: str) -> dict:
        """手动采样：合并/发起该表唯一的单飞采样；暂停排队语义见 MeterRuntime。"""
        self.get_meter(meter_id)  # 未知表 -> 404
        return await self.runtimes[meter_id].manual()

    async def start_sampler(self):
        if not self._sampler_started:
            for rt in self.runtimes.values():
                rt.start()
            self._sampler_started = True

    async def stop_sampler(self):
        for rt in self.runtimes.values():
            await rt.stop()
        self._sampler_started = False

    # ---------------- 换号 ----------------
    async def start_change(self, meter_id: str, new_station: int,
                           verify_window_s: float | None = None) -> ChangeRecord:
        m = self.get_meter(meter_id)
        async with self._locks[meter_id]:
            if m.active_change_id is not None:
                raise DrillError(409, f"表 {meter_id} 已有进行中的换号单 {m.active_change_id}")
            if new_station == m.station_id:
                raise DrillError(409, f"新站号 {new_station} 与当前站号相同")
            # 全厂注册表唯一策略：纯内存检查，不触碰总线；不通过则表状态不变
            self._check_not_occupied_sync(meter_id, new_station)

            # 立即暂停本表采样：此后周期节拍不再发采样请求；已在途的那一轮
            # 允许跑完，排队等待它的手动请求会在结束时复查暂停态 -> 409。
            m.sampling = "paused"
            try:
                await self._check_not_occupied_on_bus(m, new_station)
                cfg, timeout = m.cfg, self.settings.bus_timeout_s
                try:
                    serial_expected = await bus.read_serial(
                        cfg.host, cfg.port, m.station_id, timeout)
                except bus.BusError as exc:
                    raise DrillError(
                        502, f"预检失败：站号 {m.station_id} 读不到序列号（{exc}），未做任何改动"
                    ) from exc
            except DrillError:
                # 换号单尚未建立：启动前检查被退回/失败，回滚暂停，采样恢复
                m.sampling = "active"
                raise
            except Exception as exc:  # 兜底：任何预检异常都不能把表卡在暂停态
                m.sampling = "active"
                if isinstance(exc, bus.BusError):
                    raise DrillError(502, f"换号预检异常：{exc}，未做任何改动") from exc
                raise

            ch = ChangeRecord(
                id=f"CHG-{next(self._seq):04d}",
                meter_id=meter_id,
                old_station_id=m.station_id,
                new_station_id=new_station,
                serial_expected=serial_expected,
            )
            self.changes[ch.id] = ch
            m.active_change_id = ch.id
            ch.log("pause_sampling",
                   note="换号发起，本表采样暂停；在途采样跑完即止，"
                        "先前排队的手动请求轮到时若仍暂停则返回 409",
                   scheduler=self.runtimes[meter_id].stats.view())
            ch.log("created", note="预检通过", serial_expected=serial_expected)

            ch.log("write_sent", register=bus.STATION_ADDR, value=new_station)
            try:
                await bus.write_station_id(cfg.host, cfg.port, m.station_id,
                                           new_station, timeout)
                ch.write_response = "ok"
            except bus.BusTimeout:
                # 写应答丢失：写可能已生效，只能靠核验取证
                ch.write_response = "timeout"
            except bus.BusError as exc:
                ch.write_response = f"error: {exc}"
            ch.log("write_response", result=ch.write_response)

            window = verify_window_s or self.settings.verify_window_s
            deadline = time.monotonic() + window
            while True:
                ch.evidence["verify_attempts"] += 1
                if await self._verify_once(m, ch):
                    self._commit(m, ch)
                    break
                if time.monotonic() >= deadline:
                    ch.status = PENDING
                    ch.log("pending_verification",
                           note="证据不足，标为待核验；复查只读，不再写站号")
                    break
                await asyncio.sleep(0.3)
            return ch

    def _check_not_occupied_sync(self, meter_id: str, new_station: int):
        """全厂站号唯一策略：注册表内任何其它表占用即退回。"""
        for other in self.meters.values():
            if other.cfg.id != meter_id and other.station_id == new_station:
                raise DrillError(409, f"站号 {new_station} 已被 {other.cfg.id} 占用，退回")

    async def _check_not_occupied_on_bus(self, m: MeterState, new_station: int):
        """总线探测：目标端点上该站号若有设备应答，同样退回。"""
        cfg = m.cfg
        try:
            serial = await bus.read_serial(cfg.host, cfg.port, new_station,
                                           self.settings.bus_timeout_s)
        except (bus.BusTimeout, bus.BusUnreachable):
            return  # 静默 = 空闲
        raise DrillError(409, f"站号 {new_station} 在 {cfg.host}:{cfg.port} 已有设备应答 "
                              f"(serial={serial})，退回")

    async def _verify_once(self, m: MeterState, ch: ChangeRecord) -> bool:
        """一轮只读取证：旧号是否静默、新号序列号是否一致。"""
        cfg, timeout = m.cfg, self.settings.bus_timeout_s
        ev = ch.evidence
        try:
            ev["old_id_serial"] = await bus.read_serial(cfg.host, cfg.port,
                                                        ch.old_station_id, timeout)
            ev["old_id_silent"] = False
        except (bus.BusTimeout, bus.BusUnreachable):
            ev["old_id_silent"] = True
            ev["old_id_serial"] = None
        try:
            ev["new_id_serial"] = await bus.read_serial(cfg.host, cfg.port,
                                                        ch.new_station_id, timeout)
        except (bus.BusTimeout, bus.BusUnreachable):
            ev["new_id_serial"] = None
        ok = ev["old_id_silent"] is True and ev["new_id_serial"] == ch.serial_expected
        ch.log("verify", old_id_silent=ev["old_id_silent"],
               new_id_serial=ev["new_id_serial"], ok=ok)
        return ok

    def _commit(self, m: MeterState, ch: ChangeRecord):
        m.station_id = ch.new_station_id
        m.serial = ch.serial_expected
        m.sampling = "active"
        m.active_change_id = None
        ch.status = COMMITTED
        ch.log("committed", note="旧号不应答且新号序列号一致，改走新号，恢复采样")

    async def recheck(self, change_id: str) -> ChangeRecord:
        """只读复查：重复取证，绝不再写站号。"""
        ch = self.get_change(change_id)
        if ch.status == COMMITTED:
            raise DrillError(409, f"换号单 {change_id} 已提交，无需复查")
        m = self.meters[ch.meter_id]
        async with self._locks[ch.meter_id]:
            ch.evidence["rechecks"] += 1
            ch.log("recheck", note="只读复查")
            if await self._verify_once(m, ch):
                self._commit(m, ch)
            else:
                ch.status = PENDING
                ch.log("still_pending", note="证据仍不足")
            return ch
