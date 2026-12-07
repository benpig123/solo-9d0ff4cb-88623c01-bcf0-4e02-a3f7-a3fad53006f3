#!/usr/bin/env python3
"""端到端核对脚本（黑盒 HTTP，可对 Docker Compose 或本地进程栈运行）。

用法：
    GATEWAY_URL=http://localhost:8000 .venv/bin/python scripts/e2e_drill.py

核对两出规定剧本：
  A. 单表失联后恢复：meter-a 注入 offline -> 超时保留上次读数/时间、记错误，
     meter-b 按自己的周期持续更新（互不等待）；手动采样返回 504；清除故障后
     自动恢复续采。
  B. 手动采样排队时换号：慢表下两个并发手动请求合并为同一轮结果；随后在采样
     在途期间发起换号，排队的手动请求轮到时表仍暂停 -> 409；换号证据充分并
     提交，采样改走新号恢复。
另核对 /docs 与 /openapi.json 可访问。
"""
from __future__ import annotations

import asyncio
import os
import sys
from datetime import datetime

import httpx

BASE = os.environ.get("GATEWAY_URL", "http://127.0.0.1:8000").rstrip("/")
TIMEOUT = httpx.Timeout(40.0)

checks: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, evidence: str = "") -> bool:
    checks.append((name, bool(ok), evidence))
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" — {evidence}" if evidence else ""))
    return bool(ok)


def ts_parse(s: str | None) -> datetime | None:
    if not s:
        return None
    return datetime.fromisoformat(s)


async def get_meter(client: httpx.AsyncClient, mid: str) -> dict:
    r = await client.get(f"{BASE}/meters/{mid}")
    r.raise_for_status()
    return r.json()


async def wait_for_meter(client: httpx.AsyncClient, meter_id: str, pred,
                         timeout: float = 12.0) -> dict:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    last: dict = {}
    while loop.time() < deadline:
        last = await get_meter(client, meter_id)
        if pred(last):
            return last
        await asyncio.sleep(0.1)
    raise AssertionError(f"等待表计状态超时（{meter_id}）：{last}")


async def set_faults(client: httpx.AsyncClient, mid: str, **fields) -> dict:
    r = await client.post(f"{BASE}/simulators/{mid}/faults", json=fields)
    r.raise_for_status()
    return r.json()


async def reset_sim(client: httpx.AsyncClient, mid: str) -> None:
    r = await client.post(f"{BASE}/simulators/{mid}/reset", json={})
    r.raise_for_status()


def gap_report(timestamps: list[str]) -> tuple[int, float]:
    """返回不同时间戳个数与相邻时间戳最大间隔秒数。"""
    dts = sorted({t for t in timestamps if t})
    parsed = [ts_parse(t) for t in dts]
    gaps = [(b - a).total_seconds() for a, b in zip(parsed, parsed[1:])]
    return len(dts), max(gaps, default=0.0)


async def scenario_a_outage_recovery(client: httpx.AsyncClient) -> None:
    print("\n================ 剧本 A：单表失联后恢复 ================")
    await reset_sim(client, "meter-a")
    await reset_sim(client, "meter-b")

    await wait_for_meter(client, "meter-a", lambda m: m["last_reading"] is not None)
    await wait_for_meter(client, "meter-b", lambda m: m["last_reading"] is not None)
    a0 = await get_meter(client, "meter-a")
    good_reading = a0["last_reading"]
    good_at = a0["last_sample_at"]
    print(f"  基线 meter-a: station={a0['station_id']} serial={a0['serial']} "
          f"at={good_at} reading={good_reading}")

    print("  注入 meter-a offline=true（整表不应答）…")
    await set_faults(client, "meter-a", offline=True)

    # 观察窗随配置周期自适应（Compose 默认 SAMPLE_INTERVAL_S=5；本地快调为 1）
    b_base = await get_meter(client, "meter-b")
    period_b = b_base["scheduler"]["period_s"]
    obs = max(6.0, period_b * 4.5)
    b_series: list[str] = []
    loop = asyncio.get_running_loop()
    end = loop.time() + obs
    while loop.time() < end:
        b = await get_meter(client, "meter-b")
        b_series.append(b["last_sample_at"])
        await asyncio.sleep(min(0.25, period_b / 4))

    a_bad = await get_meter(client, "meter-a")
    b_now = await get_meter(client, "meter-b")
    n_b, max_gap = gap_report(b_series)
    expect_updates = max(3, round(obs / period_b) - 1)
    gap_limit = period_b * 2.0 + 0.5
    print(f"  失联 {obs:.0f}s 后 meter-a: last_error={a_bad['last_error']!r}")
    print(f"  失联后 meter-a 保留读数 at={a_bad['last_sample_at']} "
          f"reading={a_bad['last_reading']}")
    print(f"  meter-b 周期={period_b}s：时间戳更新 {n_b} 次，相邻最大间隔 {max_gap:.2f}s；"
          f"scheduler={b_now['scheduler']}")

    check("A1 超时记录错误（不应答）",
          a_bad["last_error"] is not None and "不应答" in a_bad["last_error"],
          str(a_bad["last_error"]))
    check("A2 保留上次成功读数", a_bad["last_reading"] == good_reading,
          f"frozen={a_bad['last_reading']}")
    check("A3 保留上次成功时间", a_bad["last_sample_at"] == good_at,
          f"frozen_at={a_bad['last_sample_at']}")
    check(f"A4 健康表按自身周期持续更新（≥{expect_updates} 次）", n_b >= expect_updates,
          f"distinct={n_b}，period={period_b}s，obs={obs:.0f}s")
    check("A5 健康表周期不被超时拖慢", max_gap < gap_limit,
          f"max_gap={max_gap:.2f}s < {gap_limit:.2f}s（meter-a 超时不占用 meter-b 节拍）")
    check("A6 meter-a 调度记录失败（跳拍数视周期/超时比）",
          a_bad["scheduler"]["failures"] >= 1,
          f"failures={a_bad['scheduler']['failures']} "
          f"skipped_busy={a_bad['scheduler']['skipped_busy_ticks']}")

    print("  失联期间手动采样 meter-a …")
    r = await client.post(f"{BASE}/meters/meter-a/sample")
    print(f"  手动采样 -> HTTP {r.status_code} {r.json().get('detail', '')}")
    check("A7 失联时手动采样返回 504", r.status_code == 504,
          f"status={r.status_code}")
    a_still = await get_meter(client, "meter-a")
    check("A8 手动失败后旧读数仍保留",
          a_still["last_reading"] == good_reading and a_still["last_sample_at"] == good_at)

    print("  清除 offline 故障，等待自动恢复 …")
    await set_faults(client, "meter-a", offline=False)
    a_rec = await wait_for_meter(
        client, "meter-a",
        lambda m: m["last_error"] is None and m["last_sample_at"] != good_at,
        timeout=max(12.0, period_b * 3 + 6))
    print(f"  恢复后 meter-a: at={a_rec['last_sample_at']} "
          f"reading={a_rec['last_reading']} error={a_rec['last_error']}")
    check("A9 恢复后错误清空且读数时间刷新",
          a_rec["last_error"] is None and a_rec["last_sample_at"] != good_at)

    r = await client.post(f"{BASE}/meters/meter-a/sample")
    body = r.json()
    print(f"  恢复后手动采样 -> HTTP {r.status_code} elapsed={body.get('elapsed_ms')}ms "
          f"reading={body.get('reading')}")
    check("A10 恢复后手动采样 200", r.status_code == 200 and body.get("serial") == "PMTR0001")


async def scenario_b_queue_change(client: httpx.AsyncClient) -> None:
    print("\n================ 剧本 B：手动采样排队时换号 ================")
    await reset_sim(client, "meter-a")
    # reset 后网关侧状态不变（仍站号 1、active）；给慢表延迟以制造在途窗口
    await set_faults(client, "meter-a", response_delay_s=0.8)

    # ---- B0：两个并发手动请求合并到同一轮采样 ----
    print("  并发两个手动采样（慢表 0.8s/应答）…")
    r1, r2 = await asyncio.gather(
        client.post(f"{BASE}/meters/meter-a/sample"),
        client.post(f"{BASE}/meters/meter-a/sample"),
    )
    b1, b2 = r1.json(), r2.json()
    print(f"  resp1={r1.status_code} sampled_at={b1.get('sampled_at')} "
          f"elapsed={b1.get('elapsed_ms')}")
    print(f"  resp2={r2.status_code} sampled_at={b2.get('sampled_at')} "
          f"elapsed={b2.get('elapsed_ms')}")
    ma = await get_meter(client, "meter-a")
    print(f"  scheduler stats={ma['scheduler']}")
    check("B0a 并发手动均 200", r1.status_code == 200 and r2.status_code == 200)
    check("B0b 两请求返回同一轮采样结果（sampled_at/elapsed 相同）",
          b1.get("sampled_at") == b2.get("sampled_at")
          and b1.get("elapsed_ms") == b2.get("elapsed_ms"),
          f"{b1.get('sampled_at')} vs {b2.get('sampled_at')}")
    check("B0c 第二个手动搭车在途采样", ma["scheduler"]["manual_joined"] >= 1,
          str(ma["scheduler"]))

    # ---- B1：采样在途时发起换号，排队手动请求应得 409 ----
    print("  再次发起手动采样并等待其进入在途 …")
    m1 = asyncio.create_task(client.post(f"{BASE}/meters/meter-a/sample"))
    await wait_for_meter(client, "meter-a", lambda m: m["scheduler"]["in_flight"],
                         timeout=5.0)
    print("  采样已在途；第二个手动请求排队 …")
    m2 = asyncio.create_task(client.post(f"{BASE}/meters/meter-a/sample"))
    await asyncio.sleep(0.15)

    print("  发起换号 meter-a 1 -> 7（verify_window_s=3）…")
    ch_task = asyncio.create_task(client.post(
        f"{BASE}/changes",
        json={"meter_id": "meter-a", "new_station_id": 7, "verify_window_s": 3}))
    paused = await wait_for_meter(client, "meter-a",
                                  lambda m: m["sampling"] == "paused", timeout=5.0)
    print(f"  网关已将 meter-a 置为 paused（active_change={paused['active_change_id']}）")

    q1 = await asyncio.wait_for(m1, timeout=15)
    q2 = await asyncio.wait_for(m2, timeout=15)
    d1, d2 = q1.json(), q2.json()
    print(f"  排队手动请求 1 -> HTTP {q1.status_code} detail={d1.get('detail')}")
    print(f"  排队手动请求 2 -> HTTP {q2.status_code} detail={d2.get('detail')}")
    check("B1a 排队手动请求返回 409", q1.status_code == 409 and q2.status_code == 409,
          f"{q1.status_code}/{q2.status_code}")
    check("B1b 409 原因是换号暂停/排队复查",
          "暂停" in d1.get("detail", "") and "排队" in d1.get("detail", ""),
          d1.get("detail", ""))

    ch_resp = await asyncio.wait_for(ch_task, timeout=35)
    ch = ch_resp.json()
    print(f"  换号单 {ch.get('id')} -> HTTP {ch_resp.status_code} status={ch.get('status')} "
          f"write={ch.get('write_response')}")
    print("  时间线：")
    for ev in ch.get("timeline", []):
        extra = {k: v for k, v in ev.items() if k not in ("t", "event")}
        print(f"    {ev['t']} {ev['event']} {extra}")
    check("B2 换号请求 201", ch_resp.status_code == 201)
    check("B3 证据充分提交 committed", ch.get("status") == "committed",
          f"status={ch.get('status')} evidence={ch.get('evidence')}")
    check("B4 旧号静默且新号序列号一致",
          ch["evidence"]["old_id_silent"] is True
          and ch["evidence"]["new_id_serial"] == "PMTR0001",
          str(ch["evidence"]))
    check("B5 时间线含 pause_sampling 事件",
          any(e["event"] == "pause_sampling" for e in ch.get("timeline", [])))

    ma = await wait_for_meter(
        client, "meter-a",
        lambda m: m["sampling"] == "active" and m["active_change_id"] is None,
        timeout=5.0)
    print(f"  提交后 meter-a: station={ma['station_id']} sampling={ma['sampling']} "
          f"scheduler={ma['scheduler']}")
    check("B6 提交后恢复采样且站号=7",
          ma["sampling"] == "active" and ma["station_id"] == 7)

    r = await client.post(f"{BASE}/meters/meter-a/sample")
    body = r.json()
    print(f"  新号手动采样 -> HTTP {r.status_code} station={body.get('station_id')} "
          f"serial={body.get('serial')}")
    check("B7 新号采样 200 且站号为 7",
          r.status_code == 200 and body.get("station_id") == 7
          and body.get("serial") == "PMTR0001")

    mb = await get_meter(client, "meter-b")
    check("B8 全程 meter-b 未受影响且仍在更新",
          mb["sampling"] == "active" and mb["last_reading"] is not None,
          f"station={mb['station_id']} at={mb['last_sample_at']}")


async def main() -> int:
    print(f"端到端核对目标：{BASE}")
    async with httpx.AsyncClient(base_url=BASE, timeout=TIMEOUT) as client:
        for _ in range(60):
            try:
                r = await client.get("/")
                if r.status_code == 200:
                    break
            except httpx.HTTPError:
                pass
            await asyncio.sleep(0.5)
        else:
            print("网关不可达，请先 docker compose up --build 或启动本地进程栈")
            return 2

        docs = await client.get("/docs")
        openapi = await client.get("/openapi.json")
        check("D1 /docs 可访问", docs.status_code == 200, f"HTTP {docs.status_code}")
        check("D2 /openapi.json 可访问", openapi.status_code == 200,
              f"HTTP {openapi.status_code}")

        try:
            await scenario_a_outage_recovery(client)
            await scenario_b_queue_change(client)
        except Exception as exc:
            print(f"\n[ERROR] 剧本执行异常: {type(exc).__name__}: {exc}")
            checks.append(("剧本执行无异常", False, repr(exc)))

    print("\n================ 核对汇总 ================")
    passed = sum(1 for _, ok, _ in checks if ok)
    for name, ok, evidence in checks:
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}" + (f" — {evidence}" if evidence and not ok else ""))
    print(f"\n{passed}/{len(checks)} 项通过")
    return 0 if passed == len(checks) else 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
