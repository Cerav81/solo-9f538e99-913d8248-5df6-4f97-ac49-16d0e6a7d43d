"""缩略图 worker：以独立子进程方式运行。

用法:
    python -m app.worker --tile-id tile-0-0 --attempt-id <uuid> \
        --static-dir /data/static --out-dir /data/output \
        --duration 3.0 [--linger 5.0] [--fail]

行为:
  * --duration: 模拟处理耗时（秒），先干活（sleep）再出图，便于编排超时/让位场景；
  * --linger:   出图/失败后继续存活的秒数（默认 0，立即退出）。用于模拟
                “作业已出图、但副本进程尚未实际退出、槽位仍被占用”的情形。
                linger 模式下安装 SIGTERM 宽限处理器：收到终止信号后最多
                再停留 GRACE_ON_TERM 秒才退出，保证调度器能观察到 stopping
                仍占槽的窗口；非 linger 模式保持默认 SIGTERM 立即结束；
  * --fail:     模拟处理失败，sleep 结束后以非零码退出，不写成品；
  * 成功时把 64x64 PNG 写到 <out-dir>/<attempt-id>.png，并在 stdout 打印输出路径。
"""
from __future__ import annotations

import argparse
import os
import signal
import sys
import time
from pathlib import Path

THUMBNAIL_SIZE = (64, 64)

# linger 进程收到 SIGTERM 后的宽限退出时间（秒）
GRACE_ON_TERM = 1.0


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Tile thumbnail worker")
    parser.add_argument("--tile-id", required=True)
    parser.add_argument("--attempt-id", required=True)
    parser.add_argument("--static-dir", required=True)
    parser.add_argument("--out-dir", required=True)
    parser.add_argument("--duration", type=float, default=1.0)
    parser.add_argument("--linger", type=float, default=0.0,
                        help="出图/失败后继续存活的秒数（保持占槽，模拟未退出副本）")
    parser.add_argument("--fail", action="store_true",
                        help="simulate a processing failure after the duration")
    return parser.parse_args(argv)


def _sleep_chunked(seconds: float, stop: dict | None = None,
                   step: float = 0.1) -> None:
    """分段 sleep，stop['flag'] 被置位后尽快返回。"""
    remaining = max(0.0, seconds)
    while remaining > 0:
        if stop is not None and stop.get("flag"):
            return
        time.sleep(min(step, remaining))
        remaining -= step


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)

    # linger 模式：SIGTERM 不立即杀死进程，而是置位标志并给一个宽限期，
    # 用来制造“已发终止信号但进程尚未实际退出、槽位仍占用”的真实窗口。
    stop: dict = {"flag": False}
    if args.linger > 0:
        def _on_term(signum, frame):  # noqa: ARG001
            stop["flag"] = True
            # 宽限后退出，调度器在此期间应持续把该尝试视作占槽
            time.sleep(GRACE_ON_TERM)
            os._exit(143)

        signal.signal(signal.SIGTERM, _on_term)

    # 非 linger 时保持默认：SIGTERM 立即结束；分段 sleep 仅为较快响应
    _sleep_chunked(args.duration, stop if args.linger > 0 else None)
    # linger 模式下若在处理阶段就收到终止信号，直接退出，不再出图
    if args.linger > 0 and stop["flag"]:
        os._exit(143)

    if args.fail:
        print(f"[worker] tile={args.tile_id} attempt={args.attempt_id} "
              f"simulated failure", flush=True)
        if args.linger > 0:
            _sleep_chunked(args.linger, stop)
        return 2

    static_dir = Path(args.static_dir)
    out_dir = Path(args.out_dir)
    src = static_dir / f"{args.tile_id}.png"
    if not src.exists():
        print(f"[worker] source tile not found: {src}", file=sys.stderr,
              flush=True)
        if args.linger > 0:
            _sleep_chunked(args.linger, stop)
        return 3

    # 先写临时文件再原子改名，避免调度器读到半成品
    out_dir.mkdir(parents=True, exist_ok=True)
    final_path = out_dir / f"{args.attempt_id}.png"
    tmp_path = out_dir / f".{args.attempt_id}.png.tmp"

    from PIL import Image

    with Image.open(src) as img:
        img.convert("RGB").resize(THUMBNAIL_SIZE, Image.LANCZOS).save(
            tmp_path, format="PNG")
    os.replace(tmp_path, final_path)

    print(f"[worker] tile={args.tile_id} attempt={args.attempt_id} "
          f"output={final_path}", flush=True)

    # 出图后继续存活：成品已交付，但进程未实际退出前槽位仍应被占用
    if args.linger > 0:
        _sleep_chunked(args.linger, stop)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
