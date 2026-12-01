# 地图瓦片缩略图出图服务（索引化对冲调度）

地图发版前需要看整批瓦片的预览图。一个慢任务会拖住出图，本服务用
**FastAPI + 固定数量子进程槽位（默认 2 个）+ Pillow** 实现对冲（hedging）调度：
每个瓦片先跑原任务，满足条件时最多加跑一次副本，谁先出图就交付谁。

历史作业的旧预览**永久保留**，供值班员核对发版；调度器每个 tick 不再全量
扫描作业档案，而是由一组只含“在排队 / 在占槽”对象的索引驱动。

## 调度规则（行为与旧版一致）

| # | 规则 | 实现位置 |
|---|------|----------|
| 1 | 固定 2 个子进程槽，**进程实际退出（reap 到 returncode）后槽位才释放**；终止中的 `stopping` 进程仍占槽 | `manager.py` `_reap` / `_live` |
| 2 | 原任务运行**超过该作业设定的对冲阈值仍未出图**、**有空槽**、且**没有排队等待的原任务**时，才加跑一次副本（每块最多一次） | `manager.py` `_plan_duplicate_launches` |
| 3 | 同一块瓦片**只交付首份成功成品**，落盘为作业级唯一文件 `<job_id>.png`，并终止同块其余在跑进程 | `manager.py` `_deliver_first_success` |
| 4 | **所有已启动的尝试都结束仍无成品**才判定作业失败；原任务在阈值前就失败则不会加跑副本 | `manager.py` `_reap` 终态判定 |
| 5 | 有新瓦片排队等槽时，**撤掉“原进程仍在运行”的副本**让位（只撤副本，不撤原任务） | `manager.py` `_plan_preemption` |
| 6 | **子进程启动失败立即释放占位**与槽位，作业判失败，后续排队作业下一轮即可接管 | `manager.py` `_spawn` / `_commit_spawn_failure` |
| 7 | 作业**已经出图后，仍存活的副本（含 stopping）继续占槽，直到实际退出**才腾槽 | `manager.py` `_reap` + worker `--linger` |

调度在单一 asyncio 循环、每 100ms 一个 tick 内完成；所有状态变更在
`asyncio.Lock` 保护下进行，子进程创建/信号发送放在锁外。

## 复杂度优化（本次重点）

旧实现每个 tick 都 `list(self._jobs.values())` 全量扫描，并反复 O(J) 计算
占槽数与排队数；历史作业 J 越大，每轮访问作业记录的次数越多（最坏 O(J²)），
值班核对用的旧预览因此成了调度负担。

新实现把“档案”和“调度索引”分开：

| 结构 | 内容 | 规模界 |
|------|------|--------|
| `_jobs`（插入序 dict，永不删） | 全部作业，按接单顺序，旧预览长期可查 | J（仅查询/落档用） |
| `_pending`（deque） | 排队等槽的 job_id，接单顺序 | — |
| `_active`（有序集合） | 仍有存活尝试的作业 | ≤ 槽位 S |
| `_live`（set） | 占槽 attempt_id（含占位、stopping），`len()` 即占槽数 O(1) | ≤ S |
| `_attempts` / `_attempt_job` | attempt → 对象 / 所属作业，O(1) | ≤ S |
| `_preemptable`（set + 顺序 deque） | 可让位副本，陈旧项懒清理 | ≤ S |

每轮对**作业记录**的访问都经 `_touch()` 计数（重复访问累计），各路径只碰索引：

- `_reap`：先查 returncode，**真回收**才访问作业记录（空转轮 0 次）；
- `_plan_preemption`：每个被撤副本访问其作业 1 次；
- `_plan_original_launches`：每个本轮派发的原任务 1 次；
- `_plan_duplicate_launches`：仅在有空槽且无排队时遍历 `_active`（≤ S），
  满槽/有排队时直接短路，不访问任何作业记录。

**每轮作业记录访问次数 = O(S + D)**，S 为槽位总数、D 为本轮派发量，
与历史作业总数 J 无关。实测结构上界：`accesses ≤ 3·S + D`
（自测 T9 / 单元测试 C2 持续断言）。最近 30 轮明细可在 `GET /status`、
`GET /jobs` 的 `last_tick` / `recent_ticks` 字段查看。

## 目录结构

```
app/
  tiles.py    # 内置 3x3 地图图块（Pillow 生成 256x256 PNG）
  worker.py   # 子进程入口：sleep 模拟耗时 + Pillow 生成 64x64 缩略图，支持 --linger
  manager.py  # 索引化槽位 / 对冲 / 让位 / 首份交付 / 访问计数 的调度核心
  main.py     # FastAPI 路由与 /docs
scripts/
  selftest.py       # 端到端自测（标准库，自动拉起 uvicorn，T1-T9 共 48 项）
  test_scheduler.py # 纯进程内单元测试（假进程驱动，验证索引/访问界/边界）
Dockerfile, docker-compose.yml, requirements.txt
```

## 用 Docker Compose 启动

```bash
docker compose up --build
# 打开 http://localhost:8000/docs （Swagger UI，可直接提交作业）
```

环境变量（compose 中可改）：

| 变量 | 默认 | 说明 |
|------|------|------|
| `MAX_SLOTS` | 2 | 子进程槽位数 |
| `HEDGE_THRESHOLD` | 2.0 | 默认对冲阈值（秒），提交时可按瓦片覆盖 |
| `TICK_INTERVAL` | 0.1 | 调度 tick 间隔（秒） |
| `STATIC_DIR` / `OUT_DIR` | /data/static、/data/output | 内置图块与成品目录（compose 卷，旧预览持久化） |
| `SCHED_SPAWN_FAIL_AT` | 空 | 测试钩子：如 `"1,3"` 表示第 1、3 次 spawn 注入失败 |

## API（/docs 可直接操作）

- `GET  /tiles` — 内置图块 ID 列表（tile-0-0 … tile-2-2）
- `GET  /tiles/{tile_id}` — 查看原图
- `POST /jobs` — **提交一批瓦片**（单批最多 100 个），每块可分别设置
  原任务/副本耗时、模拟失败、对冲阈值，以及 `original_linger_after` /
  `duplicate_linger_after`（出图后继续存活秒数，模拟未退出副本）
- `GET  /jobs` — **按接单顺序**列出全部作业（含 `seq_no`），并返回
  `occupied_slots`（占槽数）、`queued_originals`（排队数）、
  `last_tick` / `recent_ticks`（每轮访问次数等统计）
- `GET  /jobs/{job_id}` — 凭原作业号查单作业详情
- `GET  /jobs/{job_id}/thumbnail` — **下载成品**（仅 succeeded 可下载，旧预览不清理）
- `GET  /status` — 调度统计：占槽、排队、active 数、总作业数与每轮访问明细
- `GET  /health`

提交示例：

```bash
curl -X POST http://localhost:8000/jobs -H 'Content-Type: application/json' -d '{
  "tiles": [
    {"tile_id": "tile-0-0", "original_duration": 5, "original_fail": true,
     "duplicate_duration": 1, "hedge_threshold": 2},
    {"tile_id": "tile-1-0", "original_duration": 0.5,
     "duplicate_linger_after": 6}
  ]
}'
```

尝试状态：`running / stopping / succeeded / failed / killed`；
作业状态：`pending / running / succeeded / failed`。

## 本地自测（无 Docker 时）

```bash
pip install -r requirements.txt
python scripts/selftest.py        # 端到端：自动拉起 uvicorn，48 项断言
python scripts/test_scheduler.py  # 纯进程内单元测试（不起子进程/端口）
```

端到端场景：T1 一次成功；T2 原任务失败副本补跑；T2b 阈值前失败不补跑；
T3 副本让位 + 实际退出才腾槽；T4 首份交付终止慢方；T5 排队时不启副本；
T6 双成功只留一份成品；**T7 出图后副本未退出仍占槽（linger + 信号宽限）**；
**T8 启动失败释放占位、后续作业接管**；**T9 60 个历史 + 8 个排队下的访问
次数界、接单顺序、旧成品可查可下载**。

## 设计说明 / 边界行为

- worker 先 sleep 模拟处理、再用 Pillow 出图；`--fail` 时以退出码 2 结束且不写文件。
- 成品先写临时文件再 `os.replace` 原子改名；首份成功后，其他尝试即便也写了文件也会被清理。
- 被终止的进程进入 `stopping`，**只有 reap 到实际退出才变为 `killed` 并释放槽位**。
- `--linger` 模式下 worker 安装 SIGTERM 宽限处理器（默认 1s），用于制造
  “已发终止信号但进程尚未实际退出”的真实窗口；非 linger 模式 SIGTERM 立即结束。
- 锁内只登记 `stopping` 状态与待发信号列表，**SIGTERM 统一在锁外发送**
  （首份成功与让位两条路径都经过该队列，避免只改状态不发信号）。
- 若一个 tick 内同时存在排队作业和可撤副本：先让位、再启动排队原任务、最后才评估副本，
  因此队列非空时永远不会启动新副本。
- 作业档案与成品不做 TTL/GC：服务重启后内存档案清空，但卷内 `<job_id>.png`
  成品仍保留（见“待补项”）。
