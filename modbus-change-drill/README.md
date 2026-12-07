# 泵站 Modbus 换号演练网关

泵站仪表改了 Modbus 站号、写入应答却可能没回来——本系统用 FastAPI 做网关，
接两台本地样例表，**真实走 Modbus TCP** 读序列号/读数、写站号，演练"安全换号"：

> 只有**旧号不再应答**且**新号读到同一序列号**，才改走新号；
> 证据不足标为**待核验**，复查**只读**，绝不再写站号。

## 架构

```
                ┌──────────────┐   Modbus TCP    ┌─────────────────┐
  值班员 ──────▶ │ FastAPI 网关  │ ──────────────▶ │ 样表 meter-a     │
   (/docs)      │  :8000       │ ──────────────▶ │ 站号1  :1502     │
                │  换号状态机   │                 │ 控制口 :9001     │
                │  后台采样器   │                 └─────────────────┘
                └──────────────┘                 ┌─────────────────┐
                        │        故障注入代理 ───▶ │ 样表 meter-b     │
                        └─────────────────────── │ 站号2  :1502     │
                                                  └─────────────────┘
```

- **样表**（`simulator/meter_sim.py`）：asyncio Modbus TCP 服务器。保持寄存器 0-3 放
  8 字符序列号、寄存器 10 放站号（可写）；输入寄存器 0-2 放流量/压力/温度。
  自带 HTTP 控制口注入五种故障：丢写应答、新号静默（核验超时）、旧号滞留、
  `offline` 整表失联（可连接但不应答）、`response_delay_s` 慢表延迟。
- **网关**（`gateway/app/`）：FastAPI + pymodbus 异步客户端（短连接、retries=0、
  超时语义确定）。换号状态机见 `drill.py`，Modbus 封装见 `bus.py`，
  **每表独立的采样调度（周期节拍 + 单飞）见 `sampler.py`**。

## 采样调度模型（修复“一张表不应答，全队等到超时”）

旧实现是**一个全局循环**：每轮先睡周期，再顺序采样所有表，且手动采样与后台
共用同一把锁、拿到锁后还要再发一次采样。一台死表每轮最多阻塞其它表数秒，
健康表读数被拖慢；手动请求也会重复触发采样。现在改为：

1. **每表一个独立节拍任务**（`MeterRuntime._tick_loop`），周期取
   `METERS_JSON` 中该表的 `interval_s`，缺省用 `SAMPLE_INTERVAL_S`。
   各表互不等待：meter-a 等满 `BUS_TIMEOUT_S` 只占住它自己的采样任务，
   meter-b 的节拍照常每周期触发。
2. **每表至多一次实际采样（single-flight）**：`_flight` 是该表唯一在途采样
   任务。周期节拍到达时若上一轮仍在跑，该周期直接跳过（计数
   `scheduler.skipped_busy_ticks`），不排队、不叠加。
3. **手动请求搭车**：`POST /meters/{id}/sample` 到达时若已有在途采样，就等待
   并返回**那一轮**的结果（多个并发手动请求合并为同一次 Modbus 采样、同一
   `sampled_at/elapsed_ms`）；若空闲，则由该手动请求发起新一轮。
4. **换号暂停与排队 409**：`POST /changes` 通过占用检查后**立即**把本表置为
   `paused`（早于总线预检；预检/占用退回时回滚为 active），此后节拍不再发
   采样请求。已在等待在途采样的手动请求，在采样结束、“轮到”它时复查暂停态：
   若仍暂停（换号单仍在核验/待核验），返回 **409**
   （`排队的手动采样轮到时表仍暂停`）；暂停后新到的手动请求同样立即 409。
5. **超时保留旧值**：采样只有成功才覆盖 `last_reading/last_sample_at`；
   超时/不可达时写 `last_error`（含异常类型与原因）、打 WARNING 日志、
   `scheduler.failures` 加一，下一节拍继续尝试；表恢复应答后自动刷新并清空
   错误。失联期间手动采样返回 **504**（超时）/ **502**（不可达），响应 detail
   说明已保留上次读数。
6. `GET /meters` 与 `GET /meters/{id}` 每条表计新增 `scheduler` 块：
   `period_s / in_flight / ticks / sample_attempts / skipped_busy_ticks /
   manual_started / manual_joined / failures`，便于在 /docs 与 curl 中核对调度。

> 端到端核对脚本 `scripts/e2e_drill.py` 黑盒驱动上述两出规定剧本，
> 对 Docker Compose 栈或本地进程栈均可运行：
> `GATEWAY_URL=http://localhost:8000 python scripts/e2e_drill.py`（24 项断言）。

## 启动（Docker Compose）

```bash
docker compose up --build
# 打开 http://localhost:8000/docs
```

本地无 Docker 时：

```bash
pip install -r requirements-dev.txt
cd simulator && METER_ID=meter-a SERIAL=PMTR0001 STATION_ID=1 MODBUS_PORT=11502 CONTROL_PORT=19001 python meter_sim.py &
cd simulator && METER_ID=meter-b SERIAL=PMTR0002 STATION_ID=2 MODBUS_PORT=11503 CONTROL_PORT=19002 python meter_sim.py &
cd gateway && uvicorn app.main:app --port 8000
```

## 演练剧本（/docs 或 curl）

```bash
# 1. 看表：两台表在采样式工作
curl localhost:8000/meters

# 2. 占用退回：新号已被占用 -> 409，原表照常采样
curl -X POST localhost:8000/changes -H 'Content-Type: application/json' \
     -d '{"meter_id":"meter-a","new_station_id":2}'

# 3. 正常换号 1 -> 7：提交，采样改走新号
curl -X POST localhost:8000/changes -H 'Content-Type: application/json' \
     -d '{"meter_id":"meter-a","new_station_id":7}'

# 4. 丢应答演练：写已生效但应答丢失 -> write_response=timeout，证据充分仍提交
curl -X POST localhost:8000/simulators/meter-b/faults -H 'Content-Type: application/json' \
     -d '{"drop_write_responses":true}'
curl -X POST localhost:8000/changes -H 'Content-Type: application/json' \
     -d '{"meter_id":"meter-b","new_station_id":8}'

# 5. 核验超时演练：新号静默 6s，窗口 2s -> 待核验；本表采样暂停(409)，
#    另一台表采样照常（响应含读数与耗时）；静默期过后只读复查 -> 提交
curl -X POST localhost:8000/simulators/meter-a/faults -H 'Content-Type: application/json' \
     -d '{"new_id_silent_seconds":6}'
curl -X POST localhost:8000/changes -H 'Content-Type: application/json' \
     -d '{"meter_id":"meter-a","new_station_id":9,"verify_window_s":2}'
curl -X POST localhost:8000/meters/meter-b/sample        # 核验未结束也可采样
curl -X POST localhost:8000/changes/CHG-XXXX/recheck     # 只读复查
```

### 剧本 6：单表失联后恢复（调度隔离 + 旧读数保留）

```bash
curl -X POST localhost:8000/simulators/meter-a/faults -H 'Content-Type: application/json' \
     -d '{"offline":true}'
sleep 6
curl localhost:8000/meters/meter-a        # last_error=BusTimeout…不应答；
                                         # last_reading/last_sample_at 停在最后成功值；
                                         # scheduler.failures↑、skipped_busy_ticks↑
curl localhost:8000/meters/meter-b        # 读数时间戳仍按周期刷新，最大间隔≈周期
curl -X POST localhost:8000/meters/meter-a/sample   # 504，旧读数仍在
curl -X POST localhost:8000/simulators/meter-a/faults -H 'Content-Type: application/json' \
     -d '{"offline":false}'
sleep 3
curl localhost:8000/meters/meter-a        # last_error=null，时间刷新，自动续采
```

### 剧本 7：手动采样排队时换号（单飞合并 + 暂停复查 409）

```bash
# 先给 meter-a 加 0.8s/应答延迟制造在途窗口，再并发两个手动采样：
curl -X POST localhost:8000/simulators/meter-a/faults -H 'Content-Type: application/json' \
     -d '{"response_delay_s":0.8}'
(curl -s -X POST localhost:8000/meters/meter-a/sample &
 curl -s -X POST localhost:8000/meters/meter-a/sample & wait)
# 两个响应的 sampled_at/elapsed_ms 完全相同（合并为一次采样，manual_joined=1）。

# 随后在采样在途时发起换号：排队的手动请求轮到时表已暂停 -> 409；换号单仍提交：
curl -s -X POST localhost:8000/meters/meter-a/sample &   # 慢采样在途
sleep 0.2
curl -s -X POST localhost:8000/meters/meter-a/sample &   # 排队搭车
sleep 0.2
curl -X POST localhost:8000/changes -H 'Content-Type: application/json' \
     -d '{"meter_id":"meter-a","new_station_id":7,"verify_window_s":3}'
wait
# 两个排队手动请求均返回 409（detail 含“排队…暂停”）；CHG 单 status=committed，
# 时间线含 pause_sampling 事件，提交后 meter-a 走新号 7 恢复采样。
```

一键黑盒核对（剧本 6/7 + `/docs`，共 24 项断言；观察窗按服务周期自适应）：

```bash
# 脚本仅依赖 httpx（requirements-dev 已含）；对 Compose 栈用 http://localhost:8000
GATEWAY_URL=http://localhost:8000 python scripts/e2e_drill.py
```

## API 一览

| 方法/路径 | 说明 |
|---|---|
| `GET /meters` · `GET /meters/{id}` | 表计状态（站号/采样状态/最近读数/`last_error`/`scheduler` 调度计数） |
| `POST /meters/{id}/sample` | 手动采样：与后台共用单飞采样，返回读数及耗时 `elapsed_ms`；暂停排队轮到时 409；失联 504/502 |
| `POST /changes` | 发起换号：`{meter_id, new_station_id, verify_window_s?}`；发起即暂停本表采样 |
| `GET /changes` · `GET /changes/{id}` | 换号单状态、证据、时间线（含 `pause_sampling` 事件） |
| `POST /changes/{id}/recheck` | 只读复查（不写站号） |
| `GET/POST /simulators/{id}/state·faults·reset` | 样表故障注入代理：`drop_write_responses / new_id_silent_seconds / old_id_linger / response_delay_s / offline` |
| `scripts/e2e_drill.py` | 两出规定剧本 + `/docs` 的 24 项黑盒断言，适配 Compose 与本地进程栈 |

换号单状态：`verifying`（窗口内）→ `committed`（已改走新号）或
`pending_verification`（待核验，本表采样保持暂停）。

## 已实现

- 两台本地样表，真实 Modbus TCP：读序列号（保持寄存器 0-3）、读数（输入寄存器
  0-2）、写站号（寄存器 10，FC 0x06）
- **采样调度修复（本次）**：每表独立周期节拍（支持 `METERS_JSON` 内每表
  `interval_s` 覆盖）；每表单飞采样，忙时跳拍计数；手动请求合并/发起单飞并
  返回同一轮结果；换号发起即暂停、排队手动请求轮到时仍暂停则 409；超时保留
  上次读数与时间、记录 `last_error`/日志、恢复后自动续采；手动失败映射 504/502
- 值班员选表+新站号；新号被占用（全厂注册表唯一 + 总线探测双重检查）即退回，
  退回发生在暂停之前，原表照常采样
- 发出改号后立即暂停该表采样（后台节拍 + 新到手动请求都暂停；在途采样跑完即止）
- 提交条件：旧号不应答 **且** 新号序列号与预检一致；否则窗口耗尽标为待核验
- 复查只读：重复取证，绝不重写站号（自测用样表写计数器断言）
- 另一台表的采样在核验未结束时可提交，响应含读数与耗时
- 故障注入：丢写应答 / 新号静默（核验超时）/ 旧号滞留 / 整表失联 `offline` /
  慢表 `response_delay_s`；网关故障代理的请求模型同步包含新字段（避免被
  Pydantic 静默丢弃）；换号单含完整证据与时间线（含 `pause_sampling`）
- Docker Compose 一键启动，`/docs` 演示；`scripts/e2e_drill.py` 黑盒核对

## 已验证（本次修复后实测）

- `pytest`：**13 项全部通过**（原 8 项换号/演练自测无回归 + 新增
  `tests/test_scheduler.py` 5 项：每表周期独立配置、死表不阻塞健康表且
  旧读数保留/恢复、忙时跳拍与并发手动合并、排队手动遇换号 409 且换号提交、
  待核验期手动立即 409）；新测试连跑 3 轮无 flake。
- 真实进程端到端（venv 内 uvicorn + 两台 `meter_sim.py` 进程，端口与
  Compose 一致的 8000/11502/11503/19001/19002，`SAMPLE_INTERVAL_S=1
  BUS_TIMEOUT_S=2`）：`scripts/e2e_drill.py` **24/24 断言通过**，关键实测：
  - **单表失联恢复**：meter-a `offline` 后 `last_error='BusTimeout: … 不应答'`，
    `last_reading/last_sample_at` 冻结在 `12:03:12.515` 的成功值；6s 内
    meter-b 产出 7 个新时间戳、相邻最大间隔 **1.00s**（周期 1s，未被 2s 超时
    拖慢）；meter-a `failures=2 skipped_busy_ticks=3`；失联期手动采样
    **504** 且旧值不变；清故障后约 3s 自动恢复、手动 200。
  - **排队时换号**：`response_delay_s=0.8` 下两个并发手动采样返回完全相同的
    `sampled_at=12:03:23.351`、`elapsed_ms=1603.3`（合并为一次采样，
    `manual_joined` 计数）；在途期间发起 1→7 换号，两个排队手动请求均
    **409**（detail 明示排队复查暂停）；`CHG-0001` 一次核验通过并
    `committed`，时间线含 `pause_sampling`，提交后新号 7 手动采样 200，
    meter-b 全程照常。
  - `/docs` 与 `/openapi.json` 均 200，OpenAPI 的 `FaultsUpdate` 含全部
    5 个故障字段；网关日志无 traceback。
- 说明：本沙箱**没有 Docker CLI/daemon（也无 docker.sock、无 root）**，
  无法实际执行 `docker compose up`；已用 `yaml` 校验 `docker-compose.yml`
  语法、确认三个 build 上下文与 Dockerfile 齐备，并以 README 记载的本地
  进程方式跑通与 Compose 完全相同的代码、端口和 API（e2e 脚本对 Compose
  默认 5s 周期自适应，可直接 `GATEWAY_URL=http://localhost:8000` 复跑）。

## 剩余工作

- 在带 Docker 的环境执行 `docker compose up --build` 并复跑
  `GATEWAY_URL=http://localhost:8000 python scripts/e2e_drill.py`（本环境
  缺容器运行时，Docker 构建/Compose 运行尚未实测；依赖已在同版本 Python 3.11
  venv 中按相同 requirements 安装并运行验证）
- 状态持久化（换号单/表计注册表/调度计数目前内存态，重启丢失；可落 SQLite）
- 待核验单的人工回滚接口（旧号仍应答时的 abort 流程）
- 鉴权与操作审计（当前无登录，仅限演练内网）
- 多表并发换号的速率限制、核验窗口指数退避；生产总线（RS485）下可再加
  跨换号取证与采样的事务级串行化
- 调度指标可接 Prometheus（当前仅 `/meters` 内计数）
