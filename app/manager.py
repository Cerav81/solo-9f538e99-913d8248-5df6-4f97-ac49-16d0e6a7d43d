"""任务与子进程槽位调度管理器（索引化调度核心）。

规则（对应需求，与旧版行为保持一致）：
  * 固定数量的子进程槽位（默认 2），进程实际退出（reap 到 returncode）后
    槽位才释放；终止中（stopping）的进程仍占槽；
  * 每个瓦片一个 Job，首份尝试为 original，最多再加跑一次 duplicate；
  * original 运行时间超过该 Job 的对冲阈值仍未出图、且有空槽、且系统中
    没有排队等待的 original 时，启动 duplicate；
  * 同一瓦片首份成功的成品即交付，终止该瓦片其余仍在跑的进程；
  * 所有已启动的尝试都结束仍无成品 -> Job 失败；
  * 有新瓦片排队等槽时，撤掉“原进程仍在运行”的副本（duplicate）以让位；
  * 子进程启动失败时立即释放占位尝试与槽位，后续排队作业可继续接管。

复杂度优化（本次重点）：
  旧实现每个 tick 都全量扫描 ``self._jobs`` 并反复 O(J) 计算占槽/排队，
  每轮对作业记录的访问量随历史作业总数增长（最坏 O(J^2)）。本版用一组
  只包含“在跑/在排队”对象的索引（_pending / _active / _live /
  _preemptable 等）驱动调度，规划阶段触及的作业记录数只与槽位总数 S 和
  本轮派发量 D 有关：O(S + D)，与历史作业数 J 无关。所有作业记录仍永久
  保留在 _jobs 中（接单顺序），旧成品不清理，供值班员核对发版。

每次调度轮次（tick）内对 Job 记录的访问都经 ``_touch`` 计数，重复访问
累计，统计结果可通过 ``stats_snapshot`` / GET /status、GET /jobs 查看。
"""
from __future__ import annotations

import asyncio
import os
import sys
import time
import uuid
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

from .tiles import all_tile_ids, generate_builtin_tiles, tile_path

# 尝试 / 任务状态
ST_RUNNING = "running"        # 进程存活（含尚未完成 spawn 的占位尝试）
ST_STOPPING = "stopping"      # 已发终止信号，等待实际退出
ST_SUCCEEDED = "succeeded"    # 进程退出码 0 且成品存在
ST_FAILED = "failed"          # 进程非零退出 / 未产出成品 / 启动失败
ST_KILLED = "killed"          # 被调度器终止后退出

JOB_PENDING = "pending"       # original 尚未启动
JOB_RUNNING = "running"
JOB_SUCCEEDED = "succeeded"
JOB_FAILED = "failed"

KIND_ORIGINAL = "original"
KIND_DUPLICATE = "duplicate"

_PROCESS_ALIVE_STATES = {ST_RUNNING, ST_STOPPING}

# 统计接口保留最近多少个调度轮次的明细
RECENT_TICK_STATS = 30


def _parse_spawn_fail_set() -> set[int]:
    """测试钩子：SCHED_SPAWN_FAIL_AT="2,5" 表示第 2、5 次 spawn 直接失败。

    仅用于自测“启动失败释放占位”路径，生产环境不设置即可。
    """
    raw = os.environ.get("SCHED_SPAWN_FAIL_AT", "").strip()
    if not raw:
        return set()
    out: set[int] = set()
    for part in raw.split(","):
        part = part.strip()
        if part:
            out.add(int(part))
    return out


@dataclass
class Attempt:
    attempt_id: str
    kind: str
    configured_duration: float
    simulate_fail: bool
    linger_after: float = 0.0
    state: str = ST_RUNNING
    returncode: Optional[int] = None
    started_at: float = field(default_factory=time.monotonic)
    ended_at: Optional[float] = None
    output_file: Optional[str] = None
    error: Optional[str] = None
    terminate_reason: Optional[str] = None
    process: Optional[asyncio.subprocess.Process] = field(
        default=None, repr=False)

    def to_dict(self) -> dict:
        return {
            "attempt_id": self.attempt_id,
            "kind": self.kind,
            "state": self.state,
            "configured_duration": self.configured_duration,
            "simulate_fail": self.simulate_fail,
            "linger_after": self.linger_after,
            "returncode": self.returncode,
            "started_at": self.started_at,
            "ended_at": self.ended_at,
            "elapsed": (self.ended_at - self.started_at)
            if self.ended_at is not None
            else (time.monotonic() - self.started_at),
            "output_file": self.output_file,
            "error": self.error,
            "terminate_reason": self.terminate_reason,
        }


@dataclass
class Job:
    job_id: str
    seq_no: int
    tile_id: str
    hedge_threshold: float
    original_duration: float
    duplicate_duration: float
    original_fail: bool
    duplicate_fail: bool
    original_linger: float = 0.0
    duplicate_linger: float = 0.0
    state: str = JOB_PENDING
    attempts: list[Attempt] = field(default_factory=list)
    result_attempt_id: Optional[str] = None
    result_path: Optional[str] = None
    error: Optional[str] = None
    created_at: float = field(default_factory=time.monotonic)
    done_at: Optional[float] = None

    @property
    def original(self) -> Optional[Attempt]:
        return self.attempts[0] if self.attempts else None

    @property
    def duplicate(self) -> Optional[Attempt]:
        for a in self.attempts[1:]:
            return a
        return None

    def to_dict(self) -> dict:
        return {
            "job_id": self.job_id,
            "seq_no": self.seq_no,
            "tile_id": self.tile_id,
            "state": self.state,
            "hedge_threshold": self.hedge_threshold,
            "original_duration": self.original_duration,
            "duplicate_duration": self.duplicate_duration,
            "original_fail": self.original_fail,
            "duplicate_fail": self.duplicate_fail,
            "original_linger_after": self.original_linger,
            "duplicate_linger_after": self.duplicate_linger,
            "attempts": [a.to_dict() for a in self.attempts],
            "result_attempt_id": self.result_attempt_id,
            "result_path": self.result_path,
            "error": self.error,
            "created_at": self.created_at,
            "done_at": self.done_at,
        }


class JobManager:
    def __init__(self, max_slots: int, static_dir: Path, out_dir: Path,
                 tick_interval: float = 0.1,
                 default_hedge_threshold: float = 2.0) -> None:
        self.max_slots = max_slots
        self.static_dir = Path(static_dir)
        self.out_dir = Path(out_dir)
        self.tick_interval = tick_interval
        self.default_hedge_threshold = default_hedge_threshold

        self.static_dir.mkdir(parents=True, exist_ok=True)
        self.out_dir.mkdir(parents=True, exist_ok=True)
        generate_builtin_tiles(self.static_dir)

        # ---- 全量档案（接单顺序，永不删除，旧预览长期可查）----
        self._jobs: dict[str, Job] = {}
        self._seq_counter = 0

        # ---- 调度索引：只装“在排队 / 在占槽”的对象，规模均以槽位 S 为界 ----
        # 排队等待 original 启动的 job_id（接单顺序）
        self._pending: deque[str] = deque()
        # 仍有存活尝试的 job_id（dict 充当有序集合，按进入顺序迭代）
        self._active: dict[str, None] = {}
        # 占槽尝试 id（running/stopping/占位都算，实际退出才摘除）
        self._live: set[str] = set()
        # attempt 索引，O(1) 找回对象与所属作业
        self._attempts: dict[str, Attempt] = {}
        self._attempt_job: dict[str, str] = {}
        # 可让位副本：集合判有效 + deque 保接单顺序（陈旧项懒清理）
        self._preemptable: set[str] = set()
        self._preemptable_order: deque[str] = deque()
        # 锁内置为 stopping、待锁外发送 SIGTERM 的尝试（attempt_id, reason）。
        # 关键：首份成功触发的终止也必须经这里真正发出信号，否则状态是
        # stopping 但进程永远收不到 SIGTERM，只能等其自然退出。
        self._pending_terminations: list[tuple[str, str]] = []

        # ---- 每轮访问计数 / 统计 ----
        self._cur_accesses = 0
        self.tick_count = 0
        self._last_tick: dict = {
            "tick": 0, "job_accesses": 0, "dispatches": 0,
            "preemptions": 0, "reaps": 0,
        }
        self._recent_ticks: deque[dict] = deque(
            maxlen=RECENT_TICK_STATS)

        # ---- 测试钩子 ----
        self._spawn_fail_at = _parse_spawn_fail_set()
        self._spawn_ordinal = 0

        self._lock = asyncio.Lock()
        self._tick_task: Optional[asyncio.Task] = None

    # ------------------------------------------------------------------ 生命周期
    async def start(self) -> None:
        if self._tick_task is None:
            self._tick_task = asyncio.create_task(self._tick_loop())

    async def stop(self) -> None:
        if self._tick_task is not None:
            self._tick_task.cancel()
            try:
                await self._tick_task
            except asyncio.CancelledError:
                pass
            self._tick_task = None
        async with self._lock:
            for job in self._jobs.values():
                for att in job.attempts:
                    if att.state in _PROCESS_ALIVE_STATES and att.process:
                        att.process.terminate()

    def list_tile_ids(self) -> list[str]:
        return all_tile_ids()

    # ------------------------------------------------------------------ 提交 / 查询
    async def submit(self, tile_id: str, hedge_threshold: Optional[float],
                     original_duration: float, duplicate_duration: float,
                     original_fail: bool, duplicate_fail: bool,
                     original_linger: float = 0.0,
                     duplicate_linger: float = 0.0) -> Job:
        if tile_id not in all_tile_ids():
            raise KeyError(tile_id)
        async with self._lock:
            self._seq_counter += 1
            job = Job(
                job_id=uuid.uuid4().hex,
                seq_no=self._seq_counter,
                tile_id=tile_id,
                hedge_threshold=(self.default_hedge_threshold
                                 if hedge_threshold is None
                                 else hedge_threshold),
                original_duration=max(0.0, original_duration),
                duplicate_duration=max(0.0, duplicate_duration),
                original_fail=original_fail,
                duplicate_fail=duplicate_fail,
                original_linger=max(0.0, original_linger),
                duplicate_linger=max(0.0, duplicate_linger),
            )
            # dict 保持插入顺序 == 接单顺序；同时进入排队队列
            self._jobs[job.job_id] = job
            self._pending.append(job.job_id)
        return job

    async def get_job(self, job_id: str) -> Optional[Job]:
        # 查询路径不计入“调度轮次访问”统计
        async with self._lock:
            return self._jobs.get(job_id)

    async def list_jobs(self) -> list[Job]:
        async with self._lock:
            return list(self._jobs.values())

    async def slot_snapshot(self) -> tuple[int, int]:
        """返回 (已占用槽位, 排队原任务数)，均为 O(1)。"""
        async with self._lock:
            return len(self._live), len(self._pending)

    async def stats_snapshot(self) -> dict:
        async with self._lock:
            return {
                "max_slots": self.max_slots,
                "occupied_slots": len(self._live),
                "queued_originals": len(self._pending),
                "active_jobs": len(self._active),
                "total_jobs": len(self._jobs),
                "tick_count": self.tick_count,
                "last_tick": dict(self._last_tick),
                "recent_ticks": list(self._recent_ticks),
            }

    # ------------------------------------------------------------------ 访问计数
    def _touch(self, job_id: str) -> Job:
        """登记一次对作业记录的访问（同一 tick 重复访问累计）。"""
        self._cur_accesses += 1
        return self._jobs[job_id]

    # ------------------------------------------------------------------ 主循环
    async def _tick_loop(self) -> None:
        while True:
            try:
                await self._tick()
            except asyncio.CancelledError:
                raise
            except Exception:  # 调度循环不能因单次异常退出
                import logging
                logging.getLogger("tile-scheduler").exception("tick failed")
            await asyncio.sleep(self.tick_interval)

    async def _tick(self) -> None:
        async with self._lock:
            # 每轮清零访问计数；规划只走索引，不扫全量 _jobs
            self._cur_accesses = 0
            reaps = self._reap()
            preempt_actions = self._plan_preemption()
            original_plan = self._plan_original_launches()
            duplicate_plan = self._plan_duplicate_launches()

            self.tick_count += 1
            stats = {
                "tick": self.tick_count,
                "job_accesses": self._cur_accesses,
                "dispatches": len(original_plan) + len(duplicate_plan),
                "preemptions": len(preempt_actions),
                "reaps": reaps,
            }
            self._last_tick = dict(stats)
            self._recent_ticks.append(dict(stats))

        # 子进程创建 / 信号发送放到锁外执行（涉及 await / 系统调用）
        terminations = self._pending_terminations
        self._pending_terminations = []
        for att, reason in preempt_actions:
            self._send_terminate_signal(att, reason)
        for attempt_id, reason in terminations:
            att = self._attempts.get(attempt_id)
            if att is not None and att.state in _PROCESS_ALIVE_STATES:
                self._send_terminate_signal(att, reason)

        for job_id, attempt_id in original_plan + duplicate_plan:
            await self._spawn(job_id, attempt_id)

    # ---------------- 回收已退出进程（实际退出才释放槽位）
    def _reap(self) -> int:
        reaped = 0
        now = time.monotonic()
        # 只遍历占槽尝试：规模 <= 槽位总数 S，与历史作业数无关。
        # 先查索引/returncode，确认“真的退出”才 _touch 作业记录，
        # 因此纯空转轮（无进程退出）对作业记录的访问为 0。
        for att_id in list(self._live):
            att = self._attempts.get(att_id)
            if att is None:
                continue
            proc = att.process
            if proc is None or proc.returncode is None:
                continue  # 占位（spawn 中）或尚未实际退出，槽位继续占用
            job_id = self._attempt_job.get(att_id)
            if job_id is None:
                continue
            job = self._touch(job_id)

            reaped += 1
            att.returncode = proc.returncode
            att.ended_at = now
            output = self.out_dir / f"{att.attempt_id}.png"
            if proc.returncode == 0 and output.exists():
                att.state = ST_SUCCEEDED
                att.output_file = str(output)
                self._deliver_first_success(job, att)
            elif att.state == ST_STOPPING:
                att.state = ST_KILLED
                att.error = (att.error or
                             f"terminated (exit {proc.returncode})")
                self._cleanup_orphan_output(output)
            else:
                att.state = ST_FAILED
                att.error = f"worker exited with code {proc.returncode}"
                self._cleanup_orphan_output(output)

            # 实际退出 -> 真正摘槽、清索引
            self._live.discard(att_id)
            self._attempt_job.pop(att_id, None)
            self._preemptable.discard(att_id)
            # 原进程结束后，其副本不再满足“原进程仍在跑”的让位条件
            if att.kind == KIND_ORIGINAL and job.duplicate is not None:
                self._preemptable.discard(job.duplicate.attempt_id)

            if not any(a.state in _PROCESS_ALIVE_STATES
                       for a in job.attempts):
                # 该作业已无存活尝试：终态判定（兜底成功分支）并退出 active
                self._active.pop(job_id, None)
                if job.state != JOB_SUCCEEDED:
                    if any(a.state == ST_SUCCEEDED
                           for a in job.attempts):
                        job.state = JOB_SUCCEEDED
                        job.done_at = now
                    else:
                        job.state = JOB_FAILED
                        job.done_at = now
                        job.error = job.error or (
                            "all attempts ended without a thumbnail "
                            f"({len(job.attempts)} attempt(s))")
        return reaped

    def _deliver_first_success(self, job: Job, att: Attempt) -> None:
        if job.state == JOB_SUCCEEDED:
            # 已有首份成品：这份属于多余产出，丢弃并保持原交付结果
            self._cleanup_orphan_output(Path(att.output_file or ""))
            att.output_file = None
            return

        canonical = self.out_dir / f"{job.job_id}.png"
        try:
            os.replace(att.output_file, canonical)
        except OSError:
            canonical = Path(att.output_file)
        att.output_file = str(canonical)
        job.result_path = str(canonical)
        job.result_attempt_id = att.attempt_id
        job.state = JOB_SUCCEEDED
        job.done_at = time.monotonic()
        job.error = None

        # 停掉同块其余仍在跑的进程（实际退出由后续 tick 回收，槽位仍占）
        for other in job.attempts:
            if other is att:
                continue
            if other.state in _PROCESS_ALIVE_STATES:
                other.state = ST_STOPPING
                other.terminate_reason = "first_success_delivered"
                if not other.error:
                    other.error = "terminated: first_success_delivered"
                self._preemptable.discard(other.attempt_id)
                # 锁内只登记状态；信号由 tick 在锁外统一发送
                self._pending_terminations.append(
                    (other.attempt_id, "first_success_delivered"))

    # ---------------- 让位：新瓦片等槽时撤掉副本（原进程仍在跑的）
    def _plan_preemption(self) -> list[tuple[Attempt, str]]:
        actions: list[tuple[Attempt, str]] = []
        if not self._pending:
            return actions
        # stopping 进程仍占槽，占用数不会因让位立刻下降；与旧版一致，
        # 一轮内把所有仍可撤的副本全部撤掉，直到没有可撤对象。
        while self._live and len(self._live) >= self.max_slots:
            # 懒清理 deque 中的陈旧项，保留接单顺序的 victim 选择
            while (self._preemptable_order
                   and self._preemptable_order[0] not in self._preemptable):
                self._preemptable_order.popleft()
            if not self._preemptable_order:
                break
            victim_id = self._preemptable_order.popleft()
            self._preemptable.discard(victim_id)

            job_id = self._attempt_job.get(victim_id)
            if job_id is None:
                continue
            job = self._touch(job_id)
            victim = self._attempts.get(victim_id)
            original = job.original
            # 双重校验：副本与原进程都须仍在 running
            if (victim is None or victim.state != ST_RUNNING
                    or original is None
                    or original.state != ST_RUNNING):
                continue

            victim.state = ST_STOPPING
            victim.terminate_reason = "preempted_for_queued_original"
            victim.error = "preempted: slot yielded to a queued tile"
            actions.append((victim, victim.terminate_reason))
        return actions

    # ---------------- 启动排队的原任务（按接单顺序进槽）
    def _plan_original_launches(self) -> list[tuple[str, str]]:
        launches: list[tuple[str, str]] = []
        while len(self._live) < self.max_slots and self._pending:
            job_id = self._pending.popleft()
            job = self._touch(job_id)
            if job.attempts or job.state != JOB_PENDING:
                continue  # 防御性：队列里只应出现未启动作业
            # 占位：先登记 running 尝试占住槽，spawn 在锁外完成
            att = Attempt(
                attempt_id=uuid.uuid4().hex,
                kind=KIND_ORIGINAL,
                configured_duration=job.original_duration,
                simulate_fail=job.original_fail,
                linger_after=job.original_linger,
            )
            job.attempts.append(att)
            job.state = JOB_RUNNING
            self._index_attempt(att, job_id)
            self._active[job_id] = None
            launches.append((job_id, att.attempt_id))
        return launches

    # ---------------- 对冲：超阈值仍未出图则加跑一次副本
    def _plan_duplicate_launches(self) -> list[tuple[str, str]]:
        launches: list[tuple[str, str]] = []
        if self._pending:
            return launches  # 有原任务排队时不加跑副本
        if len(self._live) >= self.max_slots:
            return launches  # 无空槽：不评估、不访问作业记录（空转轮零访问）
        now = time.monotonic()
        # 只遍历 active 作业：每个 active 至少占 1 槽，故 |active| <= S
        for job_id in list(self._active):
            if len(self._live) >= self.max_slots:
                break
            job = self._touch(job_id)
            if job.state not in (JOB_RUNNING, JOB_PENDING):
                continue
            original = job.original
            if (original is None or original.state != ST_RUNNING
                    or job.duplicate is not None):
                continue  # 只加跑一次；且原进程须仍在运行
            if now - original.started_at < job.hedge_threshold:
                continue
            att = Attempt(
                attempt_id=uuid.uuid4().hex,
                kind=KIND_DUPLICATE,
                configured_duration=job.duplicate_duration,
                simulate_fail=job.duplicate_fail,
                linger_after=job.duplicate_linger,
            )
            job.attempts.append(att)
            self._index_attempt(att, job_id)
            # 此刻原进程在跑 -> 新副本立即可作为让位候选
            self._preemptable.add(att.attempt_id)
            self._preemptable_order.append(att.attempt_id)
            launches.append((job_id, att.attempt_id))
        return launches

    # ------------------------------------------------------------------ 索引维护
    def _index_attempt(self, att: Attempt, job_id: str) -> None:
        self._live.add(att.attempt_id)
        self._attempts[att.attempt_id] = att
        self._attempt_job[att.attempt_id] = job_id

    def _drop_attempt_index(self, att_id: str) -> None:
        self._live.discard(att_id)
        self._attempts.pop(att_id, None)
        self._attempt_job.pop(att_id, None)
        self._preemptable.discard(att_id)

    # ------------------------------------------------------------------ 进程操作
    def _send_terminate_signal(self, att: Attempt, reason: str) -> None:
        # 状态已在锁内置为 stopping；锁外只发信号并补原因
        att.terminate_reason = reason
        if not att.error:
            att.error = f"terminated: {reason}"
        if att.process is not None:
            att.process.terminate()

    async def _spawn(self, job_id: str, attempt_id: str) -> None:
        self._spawn_ordinal += 1
        ordinal = self._spawn_ordinal
        injected_fail = ordinal in self._spawn_fail_at

        async with self._lock:
            job = self._jobs.get(job_id)
            att = self._attempts.get(attempt_id) if job else None
        if job is None or att is None:
            return

        src = tile_path(self.static_dir, job.tile_id)
        if not src.exists():
            await self._commit_spawn_failure(
                job_id, att, f"source tile missing: {src}")
            return
        try:
            if injected_fail:
                raise RuntimeError(
                    f"injected spawn failure (ordinal={ordinal})")
            proc = await asyncio.create_subprocess_exec(
                sys.executable, "-m", "app.worker",
                "--tile-id", job.tile_id,
                "--attempt-id", att.attempt_id,
                "--static-dir", str(self.static_dir),
                "--out-dir", str(self.out_dir),
                "--duration", str(att.configured_duration),
                *(("--linger", str(att.linger_after))
                  if att.linger_after > 0 else ()),
                *(("--fail",) if att.simulate_fail else ()),
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL,
                env={**os.environ, "PYTHONUNBUFFERED": "1"},
            )
        except (OSError, RuntimeError) as exc:
            # 启动失败：释放占位与槽位，让后续排队作业在下一轮接管
            await self._commit_spawn_failure(
                job_id, att, f"spawn failed: {exc}")
            return

        async with self._lock:
            # 提交期间不存在取消路径，占位应仍在
            if att.state == ST_RUNNING:
                att.process = proc
                att.started_at = time.monotonic()

    async def _commit_spawn_failure(self, job_id: str, att: Attempt,
                                    message: str) -> None:
        async with self._lock:
            att.state = ST_FAILED
            att.ended_at = time.monotonic()
            att.error = message
            self._drop_attempt_index(att.attempt_id)

            job = self._jobs.get(job_id)
            if job is None:
                return
            if not any(a.state in _PROCESS_ALIVE_STATES
                       for a in job.attempts):
                # 占位尝试是该作业唯一尝试 -> 作业判失败并退出 active，
                # 槽位已释放，排队中的后续作业可继续
                self._active.pop(job_id, None)
                if job.state != JOB_SUCCEEDED:
                    job.state = JOB_FAILED
                    job.done_at = time.monotonic()
                    job.error = message

    @staticmethod
    def _cleanup_orphan_output(path: Path) -> None:
        try:
            if path and path.exists():
                path.unlink()
        except OSError:
            pass
