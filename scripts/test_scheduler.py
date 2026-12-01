"""调度器索引/复杂度单元测试（纯进程内，不起子进程、不监听端口）。

直接用假 Process 驱动 JobManager._tick，断言：
  C1 大量历史作业不进入调度路径：满槽+排队时空转 tick 对作业记录零访问；
  C2 每轮访问次数的结构界：<= 3 * 槽位数 + 本轮派发量；
  C3 接单顺序（seq_no 与 _pending 顺序）；
  C4 启动失败释放占位、后续作业接管；
  C5 首份成功后“存活副本不腾槽、实际退出才释放”，且终止信号确实发出；
  C6 让位只撤副本、原任务不动。

运行：python scripts/test_scheduler.py（仅依赖标准库 + 项目自身）
"""
from __future__ import annotations

import asyncio
import site
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
# 兼容 `python -I`：隔离模式下 user site 不会自动加入，这里显式补上
# （Docker 镜像里依赖装在系统 site，不受影响）。
_user_site = site.getusersitepackages()
if _user_site not in sys.path:
    sys.path.append(_user_site)

from app.manager import (  # noqa: E402
    JOB_FAILED,
    JOB_SUCCEEDED,
    KIND_DUPLICATE,
    KIND_ORIGINAL,
    ST_FAILED,
    ST_KILLED,
    ST_RUNNING,
    ST_STOPPING,
    ST_SUCCEEDED,
    JobManager,
)

_failures: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    mark = "PASS" if cond else "FAIL"
    print(f"[{mark}] {name}" + (f" — {detail}" if detail else ""))
    if not cond:
        _failures.append(name)


class FakeProc:
    def __init__(self) -> None:
        self.returncode: int | None = None
        self.terminate_calls = 0
        self.terminate_reason: str | None = None

    def terminate(self) -> None:
        self.terminate_calls += 1


def make_manager(tmp: Path, max_slots: int = 2) -> JobManager:
    m = JobManager(
        max_slots=max_slots,
        static_dir=tmp / "static",
        out_dir=tmp / "output",
        tick_interval=0.01,
        default_hedge_threshold=2.0,
    )
    return m


def install_fake_spawn(m: JobManager, fail_ordinals: set[int] | None = None):
    """把真实 spawn 替换为登记 FakeProc 的假实现。"""
    fail_ordinals = fail_ordinals or set()

    async def fake_spawn(job_id: str, attempt_id: str) -> None:
        m._spawn_ordinal += 1
        ordinal = m._spawn_ordinal
        async with m._lock:
            att = m._attempts.get(attempt_id)
            if att is None:
                return
            if ordinal in fail_ordinals:
                att.state = ST_FAILED
                att.ended_at = 0.0
                att.error = f"injected spawn failure (ordinal={ordinal})"
                m._drop_attempt_index(att.attempt_id)
                job = m._jobs.get(job_id)
                if job and not any(
                        a.state in ("running", "stopping")
                        for a in job.attempts):
                    m._active.pop(job_id, None)
                    job.state = JOB_FAILED
                return
            att.process = FakeProc()
    m._spawn = fake_spawn


async def run() -> None:
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        tiles = ["tile-0-0", "tile-0-1", "tile-1-0", "tile-1-1",
                 "tile-2-0", "tile-2-1", "tile-2-2"]

        # ---------- C1/C2/C3：历史隔离、访问界、接单顺序 ----------
        print("== C1-C3 历史隔离 / 访问界 / 接单顺序 ==")
        m = make_manager(tmp, max_slots=2)
        install_fake_spawn(m)
        # 40 个历史作业：手工驱动到全部终态（假进程立刻 rc=0）
        for i in range(40):
            await m.submit(
                tile_id=tiles[i % len(tiles)], hedge_threshold=10.0,
                original_duration=0.01, duplicate_duration=0.01,
                original_fail=False, duplicate_fail=False)
        # 让假进程在每个 tick 前“自然退出”
        for _ in range(60):
            for att in list(m._attempts.values()):
                if att.process is not None and att.process.returncode is None:
                    att.process.returncode = 0
                    (m.out_dir / f"{att.attempt_id}.png").write_bytes(b"x")
            await m._tick()
            if not m._pending and not m._live:
                break
        st = await m.stats_snapshot()
        check("C1.1 40 个历史作业全部完成且无占槽",
              st["total_jobs"] == 40 and st["occupied_slots"] == 0
              and st["queued_originals"] == 0, str(st["total_jobs"]))
        jobs = await m.list_jobs()
        check("C3.1 seq_no 严格按接单顺序 1..40",
              [j.seq_no for j in jobs] == list(range(1, 41)))

        # 再压 6 个长作业（假进程不退出）：2 槽占满 + 4 排队
        for i in range(6):
            await m.submit(
                tile_id=tiles[i % len(tiles)], hedge_threshold=0.05,
                original_duration=10.0, duplicate_duration=1.0,
                original_fail=False, duplicate_fail=False)
        for _ in range(10):
            await m._tick()  # 假进程保持存活，模拟长跑
        st = await m.stats_snapshot()
        check("C1.2 满槽+排队稳态", st["occupied_slots"] == 2
              and st["queued_originals"] == 4, str({k: st[k] for k in
              ("occupied_slots", "queued_originals")}))
        recent = st["recent_ticks"]
        idle = [t for t in recent if t["dispatches"] == 0
                and t["reaps"] == 0 and t["preemptions"] == 0]
        check("C1.3 46 个作业在档但空转 tick 零访问作业记录",
              bool(idle) and all(t["job_accesses"] == 0 for t in idle),
              f"idle={len(idle)} sample={idle[:1]}")
        bound_ok = all(
            t["job_accesses"] <= 3 * st["max_slots"] + t["dispatches"]
            for t in recent)
        check("C2.1 每轮访问 <= 3*槽位+本轮派发量", bound_ok,
              f"max={max(t['job_accesses'] for t in recent)} "
              f"slots={st['max_slots']}")
        # 历史作业记录一个都不应出现在 active 索引里
        active_ids = set(m._active)
        hist_ids = {j.job_id for j in jobs}
        check("C1.4 active 索引不含任何历史作业",
              active_ids.isdisjoint(hist_ids))

        # ---------- C4：启动失败释放占位 ----------
        print("== C4 启动失败释放占位、后续接管 ==")
        m2 = make_manager(tmp, max_slots=2)
        install_fake_spawn(m2, fail_ordinals={1})
        ja = await m2.submit(
            tile_id=tiles[0], hedge_threshold=1.0,
            original_duration=1.0, duplicate_duration=1.0,
            original_fail=False, duplicate_fail=False)
        jb = await m2.submit(
            tile_id=tiles[1], hedge_threshold=1.0,
            original_duration=1.0, duplicate_duration=1.0,
            original_fail=False, duplicate_fail=False)
        await m2._tick()  # 第 1 次 spawn 注入失败
        await m2._tick()  # 释放的槽被第二个作业接管
        check("C4.1 首个作业 spawn 失败即判 failed、不占槽",
              ja.state == JOB_FAILED
              and ja.attempts[0].state == ST_FAILED
              and ja.attempts[0].attempt_id not in m2._live,
              ja.state)
        check("C4.2 后续作业拿到槽位并 running",
              jb.state == "running" and len(m2._live) == 1
              and jb.attempts[0].process is not None)

        # ---------- C5：首份成功后副本不腾槽、实际退出才释放 ----------
        print("== C5 存活副本等实际退出才腾槽 ==")
        m3 = make_manager(tmp, max_slots=2)
        install_fake_spawn(m3)
        jc = await m3.submit(
            tile_id=tiles[2], hedge_threshold=0.05,
            original_duration=10.0, duplicate_duration=1.0,
            original_fail=False, duplicate_fail=False)
        await m3._tick()  # original 占位+spawn
        await asyncio.sleep(0.08)  # 越过对冲阈值（阈值按真实 monotonic 判定）
        await m3._tick()  # duplicate 占位+spawn（两槽占满）
        check("C5.1 对冲后两个尝试都占槽",
              len(m3._live) == 2 and len(jc.attempts) == 2)
        # original 先成功：交付并终止 duplicate
        orig_proc = jc.original.process
        orig_proc.returncode = 0
        (m3.out_dir / f"{jc.original.attempt_id}.png").write_bytes(b"x")
        await m3._tick()
        dup = jc.duplicate
        check("C5.2 作业已 succeeded 且成品落盘",
              jc.state == JOB_SUCCEEDED and jc.result_path is not None)
        check("C5.3 副本进入 stopping 且仍占槽（未实际退出）",
              dup.state == ST_STOPPING and dup.attempt_id in m3._live
              and len(m3._live) == 1)
        check("C5.4 终止信号确实发给了副本",
              dup.process.terminate_calls == 1)
        # 副本实际退出（非零，模拟被信号终止）
        dup.process.returncode = 143
        await m3._tick()
        check("C5.5 副本 reap 为 killed、槽位释放",
              dup.state == ST_KILLED and len(m3._live) == 0
              and jc.job_id not in m3._active)

        # ---------- C6：让位只撤副本 ----------
        print("== C6 排队时副本让位、原任务不动 ==")
        m4 = make_manager(tmp, max_slots=2)
        install_fake_spawn(m4)
        jd = await m4.submit(
            tile_id=tiles[3], hedge_threshold=0.05,
            original_duration=10.0, duplicate_duration=10.0,
            original_fail=False, duplicate_fail=False)
        await m4._tick()
        await asyncio.sleep(0.08)  # 越过对冲阈值
        await m4._tick()  # 对冲占满两槽
        je = await m4.submit(
            tile_id=tiles[4], hedge_threshold=10.0,
            original_duration=1.0, duplicate_duration=1.0,
            original_fail=False, duplicate_fail=False)
        await m4._tick()  # 触发让位（副本 stopping，但实际退出前仍占槽）
        check("C6.1 副本被置 stopping 且收到信号",
              jd.duplicate.state == ST_STOPPING
              and jd.duplicate.process.terminate_calls == 1)
        check("C6.2 原任务不受影响仍 running",
              jd.original.state == ST_RUNNING
              and jd.original.process.terminate_calls == 0)
        check("C6.3a stopping 副本未实际退出前槽位不释放、排队作业继续等",
              len(m4._live) == 2 and not je.attempts
              and je.job_id in m4._pending)
        # 副本实际退出（被信号终止）后，下一轮才真正腾槽给排队作业
        jd.duplicate.process.returncode = 143
        await m4._tick()
        check("C6.3b 副本实际退出后排队作业拿到槽位",
              je.state == "running" and len(je.attempts) == 1
              and len(m4._live) == 2
              and jd.duplicate.state == ST_KILLED)


def main() -> int:
    asyncio.run(run())
    if _failures:
        print(f"\n单元测试失败 {len(_failures)} 项: {', '.join(_failures)}")
        return 1
    print("\n单元测试全部通过")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
