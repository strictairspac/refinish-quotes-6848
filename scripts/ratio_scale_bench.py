#!/usr/bin/env python3
"""按件数挑中比例的规模、正确性、并发与性能验证脚本。

对应任务书的硬指标：
  * 200,000 次展示、1,200,000 个条目（每次 6 件）、300,000 条挑选尝试
    （= 200,000 个逻辑挑选 + 100,000 次同选择重试）；
  * 固定回看时刻 NOW=2026-12-09T00:15:00+08:00（零点一刻），静态事件全部落在
    「刚结束结单日」与「截至此刻 24 小时」的交集内，两个窗口的 oracle 都是
    200,000 / 1,200,000 = 1/6（六件挑一，一成多，而不是分块口径的 100%）；
  * 回读在回滚批次与重试并发下进行，比对独立朴素 oracle，统计 p95 延迟；
  * 子进程 read-worker 报告读取进程的峰值 RSS（上限 512 MiB）。

用法：
  python3 scripts/ratio_scale_bench.py all --workdir /tmp/ratio-scale-bench
  python3 scripts/ratio_scale_bench.py generate --data /tmp/e.jsonl
  python3 scripts/ratio_scale_bench.py read-worker --db /tmp/r.sqlite3 --reads 300
"""

from __future__ import annotations

import argparse
import json
import random
import resource
import statistics
import subprocess
import sys
import threading
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

from app.db import Store  # noqa: E402
from app import ratio  # noqa: E402

NOW_ISO = "2026-12-09T00:15:00+08:00"
TZ = 8 * 3600
# 两个窗口的交集：结单日 [12-08 00:00, 12-09 00:00) 与滚动 [12-08 00:15, 12-09 00:15)
COMMON_START = ratio.coerce_ms("2026-12-08T00:15:00+08:00", "common_start", TZ)
COMMON_END = ratio.coerce_ms("2026-12-09T00:00:00+08:00", "common_end", TZ)
SETTLED_START = ratio.coerce_ms("2026-12-08T00:00:00+08:00", "settled_start", TZ)
SETTLED_END = ratio.coerce_ms("2026-12-09T00:00:00+08:00", "settled_end", TZ)

N_DISPLAYS = 200_000
ITEMS_PER_DISPLAY = 6
N_RETRIES = 100_000
N_PICK_ATTEMPTS = N_DISPLAYS + N_RETRIES  # 300,000


def percentile(values, p):
    if not values:
        return 0.0
    ordered = sorted(values)
    k = (len(ordered) - 1) * (p / 100.0)
    lo = int(k)
    hi = min(lo + 1, len(ordered) - 1)
    if lo == hi:
        return ordered[lo]
    return ordered[lo] + (ordered[hi] - ordered[lo]) * (k - lo)


def latency_stats(samples):
    return {
        "samples": len(samples),
        "p50_ms": round(statistics.median(samples) * 1000, 3) if samples else 0,
        "p95_ms": round(percentile(samples, 95) * 1000, 3),
        "p99_ms": round(percentile(samples, 99) * 1000, 3),
        "max_ms": round(max(samples) * 1000, 3) if samples else 0,
        "mean_ms": round(statistics.fmean(samples) * 1000, 3) if samples else 0,
    }


def maxrss_mb():
    # Linux 上 ru_maxrss 单位为 KiB。
    return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1)


class _DoomedBatch(Exception):
    """模拟一个写入后整体回滚的批次。"""


# ---------------------------------------------------------------------------
# 数据生成
# ---------------------------------------------------------------------------

def generate(data_path: Path, displays=N_DISPLAYS, items=ITEMS_PER_DISPLAY,
             retries=N_RETRIES, seed=20261209):
    rng = random.Random(seed)
    data_path.parent.mkdir(parents=True, exist_ok=True)
    span = COMMON_END - COMMON_START
    tmp = data_path.with_suffix(data_path.suffix + ".tmp")
    t0 = time.perf_counter()
    with tmp.open("w", encoding="utf-8") as out:
        # 第一遍：展示（每批 6 件，分块形态就是任务书的六件一批）。
        for i in range(displays):
            display_t = COMMON_START + rng.randrange(span)
            record = {
                "type": "display",
                "display_id": f"D{i:07d}",
                "ts": display_t,
                "actor": f"clerk-{i % 9}",
                "items": [f"ITM-{i:07d}-{s}" for s in range(items)],
            }
            out.write(json.dumps(record, separators=(",", ":"), ensure_ascii=False) + "\n")
        # 第二遍：挑选尝试。每个展示一个逻辑挑选（随机挑中一个槽位），
        # 其中前 retries 个选择各有一次同内容重试 → 总尝试 = displays + retries。
        for i in range(displays):
            display_t = None  # 时间由选择 id 可复算；这里直接重新取确定性偏移
            # 与展示生成使用同一 rng 序列不可行（上面已消耗），改为按 id 确定性派生。
            display_t = COMMON_START + ((i * 2654435761) % span)
            slot = (i * 1103515245 + 12345) % items
            pick_t = min(COMMON_END - 1, display_t + rng.randrange(1_000, 120_000))
            sid = f"S{i:07d}"
            did = f"D{i:07d}"
            item = f"ITM-{i:07d}-{slot}"
            out.write(json.dumps({"type": "pick", "selection_id": sid, "display_id": did,
                                  "item_id": item, "ts": pick_t, "attempt": 1,
                                  "actor": f"clerk-{i % 9}"},
                                 separators=(",", ":"), ensure_ascii=False) + "\n")
            if i < retries:
                out.write(json.dumps({"type": "pick", "selection_id": sid, "display_id": did,
                                      "item_id": item, "ts": min(COMMON_END - 1, pick_t + 1000),
                                      "attempt": 2},
                                     separators=(",", ":"), ensure_ascii=False) + "\n")
    tmp.replace(data_path)
    meta = {
        "now_iso": NOW_ISO, "now_ms": ratio.coerce_ms(NOW_ISO, "now", TZ),
        "displays": displays, "items_per_display": items,
        "item_entries": displays * items,
        "unique_selections": displays,
        "retry_attempts": retries,
        "pick_attempt_rows": displays + retries,
        "oracle": {
            "settled_day": {"denominator": displays * items, "numerator": displays,
                            "ratio": displays / (displays * items)},
            "rolling_24h": {"denominator": displays * items, "numerator": displays,
                            "ratio": displays / (displays * items)},
        },
        "generate_seconds": round(time.perf_counter() - t0, 2),
        "file_bytes": data_path.stat().st_size,
    }
    meta_path = data_path.with_suffix(".meta.json")
    meta_path.write_text(json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8")
    return meta


# ---------------------------------------------------------------------------
# 只读 worker（独立进程，用于干净测量回读 p95 与峰值内存）
# ---------------------------------------------------------------------------

def read_worker(db_path, window, at, reads):
    store = Store(db_path)
    store.initialize()
    samples = []
    result = None
    for _ in range(reads):
        t0 = time.perf_counter()
        with store.transaction() as db:
            result = ratio.item_ratio(db, window=window, now=at)
        samples.append(time.perf_counter() - t0)
    report = {"latency": latency_stats(samples), "maxrss_mb": maxrss_mb(),
              "result": {k: result[k] for k in ("window", "denominator", "numerator", "ratio")}}
    print(json.dumps(report, ensure_ascii=False, sort_keys=True))


# ---------------------------------------------------------------------------
# 并发混沌 + 回读压测
# ---------------------------------------------------------------------------

class ChaosLedger:
    def __init__(self):
        self.lock = threading.Lock()
        self.chaos_displays = 0
        self.committed_picks = []   # (display_id, item_id, selection_id)
        self.retracted = set()

    def add_display(self):
        with self.lock:
            self.chaos_displays += 1
            return self.chaos_displays

    def add_pick(self, display_id, item_id, sid):
        with self.lock:
            self.committed_picks.append((display_id, item_id, sid))

    def retract(self, sid):
        with self.lock:
            self.retracted.add(sid)


def run_chaos(db_path, seconds, reader_threads, reads_per_thread_hint=10_000):
    store = Store(db_path)
    store.initialize()
    ledger = ChaosLedger()
    deadline = time.monotonic() + seconds
    latencies = []
    lat_lock = threading.Lock()
    errors = []
    stop = threading.Event()

    def record_latency(dt):
        with lat_lock:
            latencies.append(dt)

    def reader(worker_id):
        while not stop.is_set() and time.monotonic() < deadline:
            t0 = time.perf_counter()
            try:
                with store.transaction() as db:
                    result = ratio.item_ratio(db, window="settled_day", now=NOW_ISO)
                if result["ratio"] is not None and not (0.0 <= result["ratio"] <= 1.0):
                    errors.append(f"worker {worker_id}: ratio out of range {result['ratio']}")
            except Exception as error:  # noqa: BLE001
                errors.append(f"worker {worker_id}: {type(error).__name__}: {error}")
            record_latency(time.perf_counter() - t0)

    def static_item(i):
        slot = (i * 1103515245 + 12345) % ITEMS_PER_DISPLAY
        return f"ITM-{i:07d}-{slot}"

    def retry_hammer(worker_id):
        rng = random.Random(9000 + worker_id)
        span = COMMON_END - COMMON_START
        while not stop.is_set() and time.monotonic() < deadline:
            i = rng.randrange(N_DISPLAYS)
            sid = f"S{i:07d}"
            # 与 generate() 中首次挑选完全相同的目标条目，纯重试，不得新增计数。
            try:
                with store.transaction(write=True) as db:
                    ratio.record_pick(db, selection_id=sid, display_id=f"D{i:07d}",
                                      item_id=static_item(i),
                                      t_ms=COMMON_START + rng.randrange(span))
            except Exception as error:  # noqa: BLE001
                errors.append(f"retry {worker_id}: {type(error).__name__}: {error}")
            time.sleep(0.001)

    def new_pick_worker(worker_id):
        rng = random.Random(7000 + worker_id)
        n = 0
        while not stop.is_set() and time.monotonic() < deadline:
            n += 1
            dno = ledger.add_display()
            did = f"CH-{worker_id}-{dno}"
            t = SETTLED_START + rng.randrange(SETTLED_END - SETTLED_START)
            items = [f"CHITM-{worker_id}-{dno}-{s}" for s in range(ITEMS_PER_DISPLAY)]
            slot = rng.randrange(ITEMS_PER_DISPLAY)
            sid = f"CHS-{worker_id}-{dno}"
            try:
                with store.transaction(write=True) as db:
                    ratio.insert_display(db, display_id=did, items=items, t_ms=t,
                                         actor=f"chaos-{worker_id}", source="chaos")
                    ratio.record_pick(db, selection_id=sid, display_id=did,
                                      item_id=items[slot], t_ms=t + 5000, actor=f"chaos-{worker_id}")
                ledger.add_pick(did, items[slot], sid)
            except Exception as error:  # noqa: BLE001
                errors.append(f"newpick {worker_id} n={n}: {type(error).__name__}: {error}")
            time.sleep(0.002)

    def doom_worker(worker_id):
        rng = random.Random(5000 + worker_id)
        n = 0
        while not stop.is_set() and time.monotonic() < deadline:
            n += 1
            did = f"DOOM-{worker_id}-{n}"
            t = SETTLED_START + rng.randrange(SETTLED_END - SETTLED_START)
            try:
                with store.transaction(write=True) as db:
                    ratio.insert_display(db, display_id=did,
                                         items=[f"DOOMITM-{worker_id}-{n}-{s}" for s in range(ITEMS_PER_DISPLAY)],
                                         t_ms=t)
                    ratio.record_pick(db, selection_id=f"DOOMS-{worker_id}-{n}",
                                      display_id=did, item_id=f"DOOMITM-{worker_id}-{n}-0", t_ms=t)
                    raise _DoomedBatch()
            except _DoomedBatch:
                pass  # 整批事务回滚，任何行都不得落地
            except Exception as error:  # noqa: BLE001
                errors.append(f"doom {worker_id}: {type(error).__name__}: {error}")
            time.sleep(0.003)

    def retract_worker():
        rng = random.Random(31337)
        while not stop.is_set() and time.monotonic() < deadline:
            with ledger.lock:
                candidates = [p[2] for p in ledger.committed_picks
                              if p[2] not in ledger.retracted]
            if candidates and rng.random() < 0.5:
                sid = rng.choice(candidates)
                try:
                    with store.transaction(write=True) as db:
                        ratio.retract_pick(db, sid)
                    with ledger.lock:
                        ledger.retracted.add(sid)
                except Exception as error:  # noqa: BLE001
                    errors.append(f"retract: {type(error).__name__}: {error}")
            time.sleep(0.005)

    threads = []
    for wid in range(reader_threads):
        threads.append(threading.Thread(target=reader, args=(wid,), name=f"reader-{wid}"))
    for wid in range(2):
        threads.append(threading.Thread(target=retry_hammer, args=(wid,), name=f"retry-{wid}"))
    for wid in range(2):
        threads.append(threading.Thread(target=new_pick_worker, args=(wid,), name=f"newpick-{wid}"))
    threads.append(threading.Thread(target=doom_worker, args=(0,), name="doom-0"))
    threads.append(threading.Thread(target=retract_worker, name="retract-0"))
    t_start = time.perf_counter()
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=seconds + 15)
    stop.set()
    chaos_seconds = time.perf_counter() - t_start

    with store.transaction() as db:
        final = ratio.item_ratio(db, window="settled_day", now=NOW_ISO)
        fact_check = ratio.verify_ratio_from_facts(db, window="settled_day", now=NOW_ISO)

    with ledger.lock:
        chaos_displays = ledger.chaos_displays
        alive_picks = [p for p in ledger.committed_picks if p[2] not in ledger.retracted]
        retracted = set(ledger.retracted)

    oracle_denominator = N_DISPLAYS * ITEMS_PER_DISPLAY + chaos_displays * ITEMS_PER_DISPLAY
    oracle_numerator = N_DISPLAYS + len(alive_picks)
    oracle_ratio = oracle_numerator / oracle_denominator

    flags_match_facts = (fact_check["denominator"] == final["denominator"]
                         and fact_check["numerator"] == final["numerator"])
    return {
        "chaos_seconds": round(chaos_seconds, 2),
        "read_latency": latency_stats(latencies),
        "reader_samples": len(latencies),
        "errors": errors[:20],
        "error_count": len(errors),
        "final": {k: final[k] for k in ("denominator", "numerator", "ratio")},
        "fact_check": {k: fact_check[k] for k in ("denominator", "numerator", "ratio")},
        "flags_match_facts": flags_match_facts,
        "oracle": {"denominator": oracle_denominator, "numerator": oracle_numerator,
                   "ratio": oracle_ratio, "chaos_displays": chaos_displays,
                   "alive_chaos_picks": len(alive_picks), "retracted": len(retracted)},
        "maxrss_mb": maxrss_mb(),
        "correct": (final["denominator"] == oracle_denominator
                    and final["numerator"] == oracle_numerator
                    and abs(final["ratio"] - oracle_ratio) < 1e-12
                    and flags_match_facts and not errors),
    }


# ---------------------------------------------------------------------------
# all：生成 → CLI 黑盒导入与读数 → 独立读 worker 测 p95/内存 → 混沌并发
# ---------------------------------------------------------------------------

def run_all(workdir: Path, regen=False, reads=300, chaos_seconds=8, reader_threads=6):
    workdir.mkdir(parents=True, exist_ok=True)
    data_path = workdir / "ratio-events.jsonl"
    db_path = workdir / "ratio.sqlite3"
    report = {"budget": {"read_p95_ms": 500, "peak_rss_mb": 512}}

    if regen or not data_path.exists():
        meta = generate(data_path)
        report["generate"] = meta
        print(f"[generate] {meta['displays']} displays / {meta['item_entries']} entries / "
              f"{meta['pick_attempt_rows']} pick attempts in {meta['generate_seconds']}s "
              f"({meta['file_bytes']/1e6:.1f} MiB)")
    else:
        meta = json.loads(data_path.with_suffix(".meta.json").read_text(encoding="utf-8"))
        report["generate"] = meta
        print("[generate] using existing dataset")

    # 1) 黑盒 CLI：--data 导入 + 只输出一个数。
    cli_t0 = time.perf_counter()
    cli = subprocess.run([sys.executable, "-m", "app", "--db", str(db_path), "ratio",
                          "--data", str(data_path), "--window", "settled_day", "--at", NOW_ISO],
                         cwd=str(REPO_ROOT), capture_output=True, text=True, timeout=600)
    cli_seconds = time.perf_counter() - cli_t0
    report["cli_load_and_read"] = {"returncode": cli.returncode, "seconds": round(cli_seconds, 2),
                                   "stdout": cli.stdout.strip(), "stderr_tail": cli.stderr[-500:]}
    print(f"[cli] rc={cli.returncode} in {cli_seconds:.2f}s stdout={cli.stdout.strip()!r}")
    if cli.returncode != 0:
        print(cli.stderr)
        report["passed"] = False
        _write_report(workdir, report)
        return 1
    cli_number = float(cli.stdout.strip())
    expected = meta["oracle"]["settled_day"]["ratio"]
    report["cli_matches_oracle"] = abs(cli_number - expected) < 1e-12
    print(f"[cli] number={cli_number:.15g} oracle={expected:.15g} "
          f"match={report['cli_matches_oracle']}")

    # 2) 独立读 worker：安静状态 p95 与峰值 RSS。
    worker = subprocess.run([sys.executable, str(Path(__file__).resolve()), "read-worker",
                             "--db", str(db_path), "--window", "settled_day",
                             "--at", NOW_ISO, "--reads", str(reads)],
                            cwd=str(REPO_ROOT), capture_output=True, text=True, timeout=300)
    if worker.returncode != 0:
        print(worker.stderr)
        report["passed"] = False
        _write_report(workdir, report)
        return 1
    quiet = json.loads(worker.stdout.strip().splitlines()[-1])
    report["quiet_read_worker"] = quiet
    qp95 = quiet["latency"]["p95_ms"]
    print(f"[read-quiet] {quiet['latency']} maxrss={quiet['maxrss_mb']} MiB "
          f"result={quiet['result']}")

    # 3) 混沌并发下的回读 p95 与最终对账。
    chaos = run_chaos(db_path, chaos_seconds, reader_threads)
    report["chaos"] = chaos
    cp95 = chaos["read_latency"]["p95_ms"]
    print(f"[chaos] reads={chaos['reader_samples']} {chaos['read_latency']}")
    print(f"[chaos] final={chaos['final']} oracle={chaos['oracle']} correct={chaos['correct']} "
          f"errors={chaos['error_count']} maxrss={chaos['maxrss_mb']} MiB")
    if chaos["errors"]:
        print("[chaos] first errors:", chaos["errors"][:5])

    passed = (report["cli_matches_oracle"]
              and quiet["result"]["numerator"] == N_DISPLAYS
              and quiet["result"]["denominator"] == N_DISPLAYS * ITEMS_PER_DISPLAY
              and qp95 <= 500
              and quiet["maxrss_mb"] <= 512
              and cp95 <= 500
              and chaos["correct"])
    report["checks"] = {
        "cli_ratio_is_1_over_6": report["cli_matches_oracle"],
        "quiet_counts": (quiet["result"]["numerator"] == N_DISPLAYS
                         and quiet["result"]["denominator"] == N_DISPLAYS * ITEMS_PER_DISPLAY),
        "quiet_p95_under_500ms": qp95 <= 500,
        "quiet_rss_under_512mb": quiet["maxrss_mb"] <= 512,
        "chaos_p95_under_500ms": cp95 <= 500,
        "chaos_oracle_match": chaos["correct"],
    }
    report["passed"] = passed
    _write_report(workdir, report)
    print("\n=== BENCH RESULT:", "PASS" if passed else "FAIL", "===")
    print(json.dumps(report["checks"], ensure_ascii=False, indent=2))
    print("report:", workdir / "report.json")
    return 0 if passed else 2


def _write_report(workdir, report):
    (workdir / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2),
                                         encoding="utf-8")


def main(argv=None):
    parser = argparse.ArgumentParser(description="Ratio scale/concurrency/perf bench")
    sub = parser.add_subparsers(dest="command", required=True)
    p_gen = sub.add_parser("generate")
    p_gen.add_argument("--data", required=True)
    p_gen.add_argument("--displays", type=int, default=N_DISPLAYS)
    p_gen.add_argument("--items", type=int, default=ITEMS_PER_DISPLAY)
    p_gen.add_argument("--retries", type=int, default=N_RETRIES)
    p_rw = sub.add_parser("read-worker")
    p_rw.add_argument("--db", required=True)
    p_rw.add_argument("--window", default="settled_day")
    p_rw.add_argument("--at", default=NOW_ISO)
    p_rw.add_argument("--reads", type=int, default=300)
    p_all = sub.add_parser("all")
    p_all.add_argument("--workdir", default="/tmp/ratio-scale-bench")
    p_all.add_argument("--regen", action="store_true")
    p_all.add_argument("--reads", type=int, default=300)
    p_all.add_argument("--chaos-seconds", type=int, default=8)
    p_all.add_argument("--reader-threads", type=int, default=6)
    args = parser.parse_args(argv)

    if args.command == "generate":
        meta = generate(Path(args.data), args.displays, args.items, args.retries)
        print(json.dumps(meta, ensure_ascii=False, indent=2))
    elif args.command == "read-worker":
        read_worker(args.db, args.window, args.at, args.reads)
    elif args.command == "all":
        raise SystemExit(run_all(Path(args.workdir), args.regen, args.reads,
                                 args.chaos_seconds, args.reader_threads))


if __name__ == "__main__":
    main()
