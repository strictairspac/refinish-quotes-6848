"""按件数计算的「挑中比例」回看（接单组零点一刻日报）。

口径（与展示分块无关）
----------------------
* 分母 ``denominator``：窗口内实际展示的**条目（件）行数**。一次展示六件
  就是六行 ``ratio_items``；把同一批六件拆成六次单件展示，仍然是同样六行，
  所以比例不随分块变化。
* 分子 ``numerator``：这些条目里存在**已提交**挑选（``ratio_picks.status=
  'committed'``）的不同 ``(display_id, item_id)`` 数。一次六件只挑一件 → 1/6。
* 同一逻辑挑选的重试共用 ``selection_id``，在 ``ratio_picks`` 上只有一行、
  尝试次数累计在 ``attempts``，原始尝试落在 ``ratio_pick_attempts``，
  因此任何重试组合都不会重复计入。
* 回滚有两种形态：写事务整体回滚时行根本不落地（SQLite 原子性）；显式
  回滚/撤回的挑选以 ``status='rolled_back'`` 保留事实但不进分子。
* 读取在单个只读事务里完成，WAL 下与写入互不阻塞；聚合全部下推 SQLite，
  Python 侧只取回一行计数，百万条目下内存平稳。

「最近一天」的两个窗口
----------------------
* ``settled_day``（刚结束的结单日）：基准时刻所在业务时区里，刚刚过去的那个
  自然日 ``[当日 00:00, 次日 00:00)``。零点一刻回看时即昨天全天。
* ``rolling_24h``（截至此刻的 24 小时）：``[now-24h, now)``。

时间内部统一为 epoch 毫秒整数；输入接受 epoch 秒/毫秒、ISO8601 字符串。
朴素（无时区）时间按业务时区解释，默认 UTC+8，可用 ``tz_offset_seconds``
或环境变量 ``CATALOG_RATIO_TZ_OFFSET``（小时）覆盖。
"""

from __future__ import annotations

import hashlib
import os
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

from app.errors import BusinessError, Conflict, Missing
from app.jsoncodec import digest, dump, load, text

DEFAULT_TZ_OFFSET_SECONDS = 8 * 3600
DAY_MS = 24 * 60 * 60 * 1000

WINDOW_SETTLED = "settled_day"
WINDOW_ROLLING = "rolling_24h"

WINDOW_ALIASES = {
    WINDOW_SETTLED: WINDOW_SETTLED,
    "settled": WINDOW_SETTLED,
    "settled-date": WINDOW_SETTLED,
    "settled_day_window": WINDOW_SETTLED,
    "day": WINDOW_SETTLED,
    "today_settled": WINDOW_SETTLED,
    "last_settled_day": WINDOW_SETTLED,
    "结单日": WINDOW_SETTLED,
    "结算日": WINDOW_SETTLED,
    "刚结束的结单日": WINDOW_SETTLED,
    "昨天": WINDOW_SETTLED,
    WINDOW_ROLLING: WINDOW_ROLLING,
    "rolling24h": WINDOW_ROLLING,
    "rolling-24h": WINDOW_ROLLING,
    "rolling": WINDOW_ROLLING,
    "24h": WINDOW_ROLLING,
    "last_24h": WINDOW_ROLLING,
    "trailing_24h": WINDOW_ROLLING,
    "last24h": WINDOW_ROLLING,
    "24小时": WINDOW_ROLLING,
    "滚动24小时": WINDOW_ROLLING,
    "截至此刻24小时": WINDOW_ROLLING,
}

DISPLAY_ID_ALIASES = ("display_id", "impression_id", "impression", "batch_id", "show_id", "display", "id")
ITEM_ID_ALIASES = ("item_id", "item", "id")
ITEM_LIST_ALIASES = ("items", "item_ids", "entries", "pieces", "ids", "candidates")
TIME_ALIASES = ("ts", "timestamp", "time", "t_ms", "event_time", "shown_at", "created_at", "created")
PICK_ID_ALIASES = ("selection_id", "pick_id", "choose_id", "choice_id", "idempotency_key", "key", "id")
PICKED_ITEM_ALIASES = ("item_id", "picked_item", "picked_item_id", "target_item", "item", "selected_item")
STATUS_ALIASES = ("status", "state", "result")
ROLLBACK_STATES = {"rolled_back", "rolledback", "rollback", "reverted", "revoked", "retracted", "aborted", "failed", "error", "回滚", "已回滚", "撤回"}
COMMITTED_STATES = {"committed", "commit", "ok", "success", "succeeded", "confirmed", "accepted", "selected", "已提交", "成功"}
DISPLAY_TYPES = {"display", "displays", "show", "shows", "impression", "impressions", "expose", "exposure", "曝光", "展示"}
PICK_TYPES = {"pick", "picks", "selection", "selections", "choose", "chosen", "selected", "select", "feedback", "response", "挑选", "选择"}
ROLLBACK_TYPES = {"rollback", "rolled_back", "retract", "retraction", "cancel", "回滚", "撤回"}


def now_ms():
    return time.time_ns() // 1_000_000


def parse_tz_offset(value=None):
    """把时区偏移解析成**秒**。

    字符串来自 CLI/HTTP 查询参数，接受 None（读 ``CATALOG_RATIO_TZ_OFFSET``，
    默认 +8 小时）、``8`` / ``-5`` 这样的小时数、或 ``+08:00`` / ``-5:30``。
    数值型入参（内部 API 的 ``tz_offset_seconds``）一律按秒解释。
    """
    if value is None:
        raw = os.environ.get("CATALOG_RATIO_TZ_OFFSET", "8")
    elif isinstance(value, (int, float)) and not isinstance(value, bool):
        return int(value)
    else:
        raw = str(value).strip()
    if not raw:
        raise BusinessError("tz offset must not be empty")
    if raw[0] in "+-" and ":" in raw:
        sign = 1 if raw[0] == "+" else -1
        hours, minutes = raw[1:].split(":", 1)
        if not hours.isdigit() or not minutes.isdigit() or int(minutes) >= 60:
            raise BusinessError(f"Invalid tz offset: {value}")
        return sign * (int(hours) * 3600 + int(minutes) * 60)
    if raw[0] in "+-" and raw[1:].isdigit():
        return int(raw) * 3600
    if raw.isdigit():
        return int(raw) * 3600
    raise BusinessError(f"Invalid tz offset: {value}")


def coerce_ms(value, name="time", tz_offset_seconds=DEFAULT_TZ_OFFSET_SECONDS):
    """把多种时间表示归一成 epoch 毫秒。"""
    if value is None:
        return now_ms()
    if isinstance(value, bool):
        raise BusinessError(f"{name} must be a timestamp")
    if isinstance(value, int):
        if value <= 0:
            raise BusinessError(f"{name} must be a positive timestamp")
        return value if value > 10**11 else value * 1000
    if isinstance(value, float):
        if not (value == value and abs(value) != float("inf")) or value <= 0:
            raise BusinessError(f"{name} must be a finite timestamp")
        return int(value if value > 10**11 else value * 1000)
    if isinstance(value, str):
        raw = value.strip()
        if not raw:
            raise BusinessError(f"{name} must not be empty")
        if raw.isdigit() or (raw[0] in "+-" and raw[1:].isdigit()):
            return coerce_ms(int(raw), name, tz_offset_seconds)
        iso = raw[:-1] + "+00:00" if raw.endswith("Z") else raw
        try:
            parsed = datetime.fromisoformat(iso)
        except ValueError as error:
            raise BusinessError(f"Invalid {name}: {value}") from error
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone(timedelta(seconds=tz_offset_seconds)))
        return int(parsed.timestamp() * 1000)
    raise BusinessError(f"{name} has an unsupported timestamp type")


def normalize_window(window):
    if not isinstance(window, str) or not window.strip():
        raise BusinessError("window must be settled_day or rolling_24h")
    key = WINDOW_ALIASES.get(window.strip().lower() if window.strip().isascii() else window.strip())
    if key is None:
        raise BusinessError(f"Unknown window {window!r}; use settled_day or rolling_24h")
    return key


@dataclass(frozen=True)
class Window:
    key: str
    start_ms: int
    end_ms: int
    tz_offset_seconds: int
    label: str

    def as_dict(self):
        return {"window": self.key, "window_label": self.label,
                "start_ms": self.start_ms, "end_ms": self.end_ms,
                "tz_offset_seconds": self.tz_offset_seconds}


def _local_day_label(day_index):
    return (datetime(1970, 1, 1) + timedelta(days=day_index)).strftime("%Y-%m-%d")


def resolve_window(window=WINDOW_SETTLED, now=None, tz_offset_seconds=None):
    """返回半开区间 ``[start_ms, end_ms)`` 及业务日标签。"""
    key = normalize_window(window)
    offset = parse_tz_offset(tz_offset_seconds)
    now_m = coerce_ms(now, "now", offset)
    if key == WINDOW_ROLLING:
        return Window(key, now_m - DAY_MS, now_m, offset, "rolling_24h")
    local_second = now_m // 1000 + offset
    local_midnight_index = local_second // 86400
    end_ms = (local_midnight_index * 86400 - offset) * 1000
    start_ms = end_ms - DAY_MS
    return Window(key, start_ms, end_ms, offset, _local_day_label(local_midnight_index - 1))


def format_ratio(ratio):
    """CLI 只输出一个数时使用的最短可靠十进制表示。"""
    if ratio is None:
        return "0"
    return format(float(ratio), ".15g")


# ---------------------------------------------------------------------------
# 写入（均在调用方事务内执行；Service 用 write 事务包裹）
# ---------------------------------------------------------------------------

def _clean_id(value, name, maximum=200):
    return text(value, name, maximum)


def _clean_item_list(items):
    if not isinstance(items, list) or not items:
        raise BusinessError("A display requires a non-empty items list")
    cleaned = []
    seen = set()
    for raw in items:
        if isinstance(raw, dict):
            raw = raw.get("id") or raw.get("item_id") or raw.get("item")
        item = _clean_id(raw, "item_id", 120)
        if item in seen:
            continue
        seen.add(item)
        cleaned.append(item)
    if not cleaned:
        raise BusinessError("A display requires at least one valid item")
    return cleaned


def insert_display(db, *, display_id, items, t_ms=None, actor=None,
                   source="dataset", tz_offset_seconds=DEFAULT_TZ_OFFSET_SECONDS):
    """登记一次展示及其全部条目行（分块在此被摊平为件级事实）。"""
    display_id = _clean_id(display_id, "display_id", 160)
    item_ids = _clean_item_list(items)
    when = coerce_ms(t_ms, "display.ts", tz_offset_seconds)
    actor = _clean_id(actor, "actor", 80) if actor is not None else None
    stamped = now_ms()
    db.execute(
        "INSERT INTO ratio_displays(display_id,actor,t_ms,chunk_size,source,ingested_ms) "
        "VALUES (?,?,?,?,?,?) ON CONFLICT(display_id) DO NOTHING",
        (display_id, actor, when, len(item_ids), source, stamped))
    db.executemany(
        "INSERT OR IGNORE INTO ratio_items(display_id,slot,item_id,t_ms) VALUES (?,?,?,?)",
        [(display_id, slot, item, when) for slot, item in enumerate(item_ids)])
    return {"display_id": display_id, "entries": len(item_ids), "t_ms": when}


def record_pick(db, *, selection_id, display_id, item_id, t_ms=None, actor=None,
                 status="committed", attempts=1, idem_key=None, content_fp=None,
                 tz_offset_seconds=DEFAULT_TZ_OFFSET_SECONDS):
    """登记一次挑选（逻辑选择幂等；重试累计 attempts 与尝试明细）。"""
    selection_id = _clean_id(selection_id, "selection_id", 200)
    display_id = _clean_id(display_id, "display_id", 160)
    item_id = _clean_id(item_id, "item_id", 120)
    if status not in {"committed", "rolled_back"}:
        raise BusinessError("status must be committed or rolled_back")
    if type(attempts) is not int or attempts < 1 or attempts > 10_000:
        raise BusinessError("attempts must be a positive integer")
    when = coerce_ms(t_ms, "pick.ts", tz_offset_seconds)
    actor = _clean_id(actor, "actor", 80) if actor is not None else None
    existing = db.execute("SELECT * FROM ratio_picks WHERE selection_id=?",
                          (selection_id,)).fetchone()
    if existing is not None:
        if existing["display_id"] != display_id or existing["item_id"] != item_id:
            raise Conflict("Selection idempotency key was reused for different content",
                           details={"selection_id": selection_id})
        attempt_no = existing["attempts"] + 1
        db.execute("UPDATE ratio_picks SET attempts=?, t_ms=?, updated_ms=?, "
                   "actor=COALESCE(?, actor) WHERE selection_id=?",
                   (attempt_no, when, now_ms(), actor, selection_id))
        db.execute("INSERT OR IGNORE INTO ratio_pick_attempts"
                   "(selection_id,attempt_no,t_ms,actor,kind) VALUES (?,?,?,?, 'attempt')",
                   (selection_id, attempt_no, when, actor))
        return {"selection_id": selection_id, "recorded": False, "attempts": attempt_no,
                "status": existing["status"], "retry": True}
    entry = db.execute("SELECT 1 FROM ratio_items WHERE display_id=? AND item_id=?",
                       (display_id, item_id)).fetchone()
    if entry is None:
        raise BusinessError("Pick targets an item that was not part of the display")
    stamped = now_ms()
    db.execute(
        "INSERT INTO ratio_picks(selection_id,display_id,item_id,t_ms,actor,status,"
        "attempts,idem_key,content_fp,ingested_ms,updated_ms) VALUES (?,?,?,?,?,?,1,?,?,?,?)",
        (selection_id, display_id, item_id, when, actor, status,
         idem_key, content_fp, stamped, stamped))
    db.execute("INSERT OR IGNORE INTO ratio_pick_attempts"
               "(selection_id,attempt_no,t_ms,actor,kind) VALUES (?,?,?,?, 'attempt')",
               (selection_id, 1, when, actor))
    if status == "committed":
        # 物化为条目命中标志：读路径因此只需覆盖索引聚合。多条不同选择命中
        # 同一条目时也是幂等的（picked 只在 0/1 间）。
        db.execute("UPDATE ratio_items SET picked=1 WHERE display_id=? AND item_id=?",
                   (display_id, item_id))
    return {"selection_id": selection_id, "recorded": True, "attempts": 1,
            "status": status, "retry": False}


def _recompute_entry_flag(db, display_id, item_id):
    """按当前已提交挑选重算单个条目的 picked 标志（回滚/撤回后调用）。"""
    db.execute(
        "UPDATE ratio_items SET picked = CASE WHEN EXISTS ("
        "SELECT 1 FROM ratio_picks p WHERE p.display_id=ratio_items.display_id "
        "AND p.item_id=ratio_items.item_id AND p.status='committed') THEN 1 ELSE 0 END "
        "WHERE display_id=? AND item_id=?", (display_id, item_id))


def retract_pick(db, selection_id, *, t_ms=None, actor=None, kind="rollback"):
    """把一个已登记的逻辑挑选标记为回滚/撤回（保留事实，不再计入分子）。"""
    selection_id = _clean_id(selection_id, "selection_id", 200)
    when = coerce_ms(t_ms, "rollback.ts")
    actor = _clean_id(actor, "actor", 80) if actor is not None else None
    row = db.execute("SELECT attempts, display_id, item_id FROM ratio_picks WHERE selection_id=?",
                     (selection_id,)).fetchone()
    if row is None:
        raise Missing(f"Unknown selection: {selection_id}")
    db.execute("UPDATE ratio_picks SET status='rolled_back', updated_ms=? WHERE selection_id=?",
               (now_ms(), selection_id))
    db.execute("INSERT OR IGNORE INTO ratio_pick_attempts"
               "(selection_id,attempt_no,t_ms,actor,kind) VALUES (?,?,?,?,?)",
               (selection_id, row["attempts"] + 1, when, actor, kind))
    # 若该条目还有另一条已提交挑选，标志保持 1；否则清回 0。
    _recompute_entry_flag(db, row["display_id"], row["item_id"])
    return {"selection_id": selection_id, "status": "rolled_back"}


# ---------------------------------------------------------------------------
# 回读：唯一的业务出口，只返回计数与比例
# ---------------------------------------------------------------------------

def item_ratio(db, window=WINDOW_SETTLED, now=None, tz_offset_seconds=None):
    """计算窗口内按件数的挑中比例。返回 dict；``ratio`` 在空窗口时为 None。

    热路径是 ``ratio_items(t_ms, picked)`` 覆盖索引上的单次聚合：分母数条目
    行、分子求和命中标志。标志由写入/回滚路径在同一事务内维护，因此重试去重、
    回滚排除与并发原子性都在写入时保证，读取不做昂贵的 DISTINCT 连接。
    """
    win = resolve_window(window, now, tz_offset_seconds)
    row = db.execute(
        "SELECT COUNT(*) AS denominator, COALESCE(SUM(picked), 0) AS numerator "
        "FROM ratio_items WHERE t_ms >= ? AND t_ms < ?",
        (win.start_ms, win.end_ms)).fetchone()
    denominator = row["denominator"]
    numerator = row["numerator"]
    ratio = (numerator / denominator) if denominator else None
    return {**win.as_dict(), "denominator": denominator, "numerator": numerator,
            "ratio": ratio}


def verify_ratio_from_facts(db, window=WINDOW_SETTLED, now=None, tz_offset_seconds=None):
    """不依赖 picked 物化标志、直接从挑选事实连接重算（测试/巡检用的独立口径）。"""
    win = resolve_window(window, now, tz_offset_seconds)
    denominator = db.execute(
        "SELECT COUNT(*) AS c FROM ratio_items WHERE t_ms >= ? AND t_ms < ?",
        (win.start_ms, win.end_ms)).fetchone()["c"]
    numerator = db.execute(
        "SELECT COUNT(*) AS c FROM ("
        "SELECT DISTINCT p.display_id, p.item_id "
        "FROM ratio_picks AS p "
        "JOIN ratio_items AS i ON i.display_id = p.display_id AND i.item_id = p.item_id "
        "WHERE p.status = 'committed' AND i.t_ms >= ? AND i.t_ms < ?)",
        (win.start_ms, win.end_ms)).fetchone()["c"]
    return {**win.as_dict(), "denominator": denominator, "numerator": numerator,
            "ratio": (numerator / denominator) if denominator else None}


# 语义别名，方便不同调用方按直觉命名。
pick_ratio = item_ratio
selection_ratio = item_ratio
compute_item_ratio = item_ratio
read_ratio = item_ratio


def brute_force_oracle(displays, picks, window, now=None, tz_offset_seconds=DEFAULT_TZ_OFFSET_SECONDS):
    """供测试/压测脚本使用的独立朴素 oracle（直接吃内存事件规格）。

    ``displays``: [{"display_id","t_ms","items":[...]}]；
    ``picks``:   [{"selection_id","display_id","item_id","t_ms","status"}]，
                 重试可重复出现同一 selection_id。
    """
    win = resolve_window(window, now, tz_offset_seconds)
    window_entries = set()
    for display in displays:
        t = coerce_ms(display.get("t_ms") or display.get("ts"), "display.ts", tz_offset_seconds)
        if win.start_ms <= t < win.end_ms:
            for item in display["items"]:
                iid = item["id"] if isinstance(item, dict) else item
                window_entries.add((display["display_id"], iid))
    picked = set()
    seen_selection = set()
    for pick in picks:
        sid = pick.get("selection_id") or f"{pick['display_id']}:{pick['item_id']}"
        status = (pick.get("status") or "committed")
        if isinstance(status, str) and status.strip().lower() in ROLLBACK_STATES:
            status = "rolled_back"
        if status != "committed":
            continue
        if sid in seen_selection:
            continue
        seen_selection.add(sid)
        key = (pick["display_id"], pick["item_id"])
        if key in window_entries:
            picked.add(key)
    denominator = len(window_entries)
    numerator = len(picked & window_entries)
    return {"window": win.key, "start_ms": win.start_ms, "end_ms": win.end_ms,
            "denominator": denominator, "numerator": numerator,
            "ratio": (numerator / denominator) if denominator else None}


# ---------------------------------------------------------------------------
# 数据集文件导入（JSON 对象 / JSONL 事件流；字段名宽松兼容）
# ---------------------------------------------------------------------------

def _first(record, aliases, default=None):
    for key in aliases:
        if key in record and record[key] is not None:
            return record[key]
    return default


def _normalize_status(raw):
    if raw is None:
        return "committed"
    if isinstance(raw, bool):
        return "rolled_back" if raw else "committed"
    if isinstance(raw, (int, float)):
        # 数值状态码没有统一契约，按已提交处理；显式回滚请用字符串状态。
        return "committed"
    token = str(raw).strip().lower()
    if token in ROLLBACK_STATES:
        return "rolled_back"
    if token in COMMITTED_STATES:
        return "committed"
    # 未知状态保守视为未提交，避免把回滚/失败计入分子。
    return "rolled_back"


def _display_from_record(record, tz):
    display_id = _first(record, DISPLAY_ID_ALIASES)
    if display_id is None:
        return None
    raw_items = _first(record, ITEM_LIST_ALIASES)
    if raw_items is None and "item_id" in record:
        raw_items = [record["item_id"]]
    if isinstance(raw_items, str):
        raw_items = [part for part in raw_items.replace(";", ",").split(",") if part.strip()]
    if not isinstance(raw_items, list):
        raise BusinessError("Display items must be a list")
    t_ms = _first(record, TIME_ALIASES)
    return {"display_id": str(display_id), "items": raw_items,
            "t_ms": coerce_ms(t_ms, "display.ts", tz) if t_ms is not None else now_ms(),
            "actor": record.get("actor") or record.get("actor_name")}


def _pick_from_record(record, tz):
    display_id = _first(record, DISPLAY_ID_ALIASES)
    item_id = _first(record, PICKED_ITEM_ALIASES)
    if display_id is None or item_id is None:
        return None
    selection_id = _first(record, PICK_ID_ALIASES)
    if selection_id is None or str(selection_id) == str(display_id):
        selection_id = f"pick:{display_id}:{item_id}"
    t_ms = _first(record, TIME_ALIASES)
    status = _normalize_status(_first(record, STATUS_ALIASES, "committed"))
    attempt = record.get("attempt", record.get("attempt_no", record.get("retry", 1)))
    if isinstance(attempt, bool):
        attempt = 2 if attempt else 1
    try:
        attempt = int(attempt)
    except (TypeError, ValueError):
        attempt = 1
    return {"selection_id": str(selection_id), "display_id": str(display_id),
            "item_id": str(item_id),
            "t_ms": coerce_ms(t_ms, "pick.ts", tz) if t_ms is not None else now_ms(),
            "actor": record.get("actor") or record.get("actor_name"),
            "status": status, "attempts": max(1, attempt),
            "idem_key": record.get("idempotency_key") or record.get("idem_key")}


APP_FEEDBACK_EVENTS = {"opened", "selected", "completed", "rejected"}


def ingest_record(db, record, tz=DEFAULT_TZ_OFFSET_SECONDS, stats=None):
    """导入单条归一化事件（dict）。返回事件类别。"""
    if not isinstance(record, dict):
        raise BusinessError("Dataset events must be JSON objects")
    stats = stats if stats is not None else {}
    type_raw = record.get("type") or record.get("kind")
    kind = str(type_raw).strip().lower() if isinstance(type_raw, str) else ""
    feedback_event = record.get("event")
    fb_name = str(feedback_event).strip().lower() if isinstance(feedback_event, str) else None

    if kind in ROLLBACK_TYPES:
        pick = _pick_from_record(record, tz)
        if pick is None:
            raise BusinessError("Rollback event lacks selection identity")
        retract_pick(db, pick["selection_id"], t_ms=pick["t_ms"], actor=pick["actor"])
        stats["rollbacks"] = stats.get("rollbacks", 0) + 1
        return "rollback"

    # 应用自身 feedback 行：event 取值 opened/selected/completed/rejected，
    # 只有 selected 对应「挑中一件」，其余反馈不进挑选分子。
    if fb_name in APP_FEEDBACK_EVENTS:
        if fb_name != "selected":
            stats["ignored_events"] = stats.get("ignored_events", 0) + 1
            return "ignored"
        pick = _pick_from_record(record, tz)
        if pick is None:
            raise BusinessError("Selected feedback lacks impression/item identity")
        before = db.execute("SELECT 1 FROM ratio_picks WHERE selection_id=?",
                            (pick["selection_id"],)).fetchone()
        record_pick(db, **pick, tz_offset_seconds=tz)
        stats["pick_attempts"] = stats.get("pick_attempts", 0) + 1
        if before is None:
            stats["picks"] = stats.get("picks", 0) + 1
        return "pick"

    is_display_shape = (_first(record, ITEM_LIST_ALIASES) is not None
                        and _first(record, DISPLAY_ID_ALIASES) is not None)
    is_pick_shape = _first(record, PICKED_ITEM_ALIASES) is not None
    if kind in DISPLAY_TYPES or (kind not in PICK_TYPES and is_display_shape):
        display = _display_from_record(record, tz)
        if display is None:
            raise BusinessError("Display event lacks identity")
        insert_display(db, **display, tz_offset_seconds=tz)
        stats["displays"] = stats.get("displays", 0) + 1
        stats["items"] = stats.get("items", 0) + len(_clean_item_list(display["items"]))
        return "display"
    if kind in PICK_TYPES or is_pick_shape:
        pick = _pick_from_record(record, tz)
        if pick is None:
            raise BusinessError("Pick event lacks display/item identity")
        before = db.execute("SELECT 1 FROM ratio_picks WHERE selection_id=?",
                            (pick["selection_id"],)).fetchone()
        record_pick(db, **pick, tz_offset_seconds=tz)
        stats["pick_attempts"] = stats.get("pick_attempts", 0) + 1
        if before is None:
            stats["picks"] = stats.get("picks", 0) + 1
        return "pick"
    raise BusinessError(f"Unrecognized dataset event: {dump(record)[:200]}")


def load_events(db, payload, tz_offset_seconds=None):
    """导入已解析的数据集：``{displays:[...], picks:[...]}`` 或事件列表。"""
    tz = parse_tz_offset(tz_offset_seconds)
    if isinstance(payload, list):
        records = payload
        displays = picks = None
    elif isinstance(payload, dict):
        tz = parse_tz_offset(payload.get("tz_offset_seconds") or payload.get("tz") or tz)
        displays = payload.get("displays") or payload.get("impressions") or payload.get("shows")
        picks = payload.get("picks") or payload.get("selections") or payload.get("responses") or payload.get("feedback")
        events = payload.get("events")
        if events is not None and displays is None and picks is None:
            records = events
        else:
            records = None
    else:
        raise BusinessError("Dataset must be a JSON object or array")
    stats = {"displays": 0, "items": 0, "picks": 0, "pick_attempts": 0,
             "rollbacks": 0, "ignored_events": 0}
    if records is not None:
        for record in records:
            ingest_record(db, record, tz, stats)
        return stats
    if displays is not None:
        if not isinstance(displays, list):
            raise BusinessError("displays must be a list")
        for record in displays:
            ingest_record(db, record, tz, stats)
    if picks is not None:
        if not isinstance(picks, list):
            raise BusinessError("picks must be a list")
        for record in picks:
            ingest_record(db, record, tz, stats)
    return stats


def _record_kind(record):
    type_raw = record.get("type") or record.get("kind")
    return str(type_raw).strip().lower() if isinstance(type_raw, str) else ""


def _is_display_record(record):
    kind = _record_kind(record)
    if kind in DISPLAY_TYPES:
        return True
    return (kind not in PICK_TYPES and kind not in ROLLBACK_TYPES
            and _first(record, ITEM_LIST_ALIASES) is not None
            and _first(record, DISPLAY_ID_ALIASES) is not None)


def _file_fingerprint(path):
    digest_hash = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest_hash.update(chunk)
    return digest_hash.hexdigest()


def _remember_load(db, path, fingerprint, stats):
    db.execute(
        "INSERT INTO ratio_loads(path,fingerprint,stats,loaded_ms) VALUES (?,?,?,?) "
        "ON CONFLICT(path) DO UPDATE SET fingerprint=excluded.fingerprint,"
        "stats=excluded.stats,loaded_ms=excluded.loaded_ms",
        (str(path), fingerprint, dump(stats), now_ms()))


def load_file(db, path, tz_offset_seconds=None):
    """从 JSON 对象或 JSONL/NDJSON 文件幂等导入（JSONL 两遍扫描以流式处理）。

    同一文件路径且内容指纹不变时直接回放上次统计，不会因重复运行而把重试
    尝试次数累加上去；文件内容变化则按主键幂等合并新事实。
    """
    file_path = Path(path)
    if not file_path.exists():
        raise Missing(f"Data file not found: {path}")
    tz = parse_tz_offset(tz_offset_seconds)
    fingerprint = _file_fingerprint(file_path)
    stored = db.execute("SELECT fingerprint, stats FROM ratio_loads WHERE path=?",
                        (str(file_path),)).fetchone()
    if stored is not None and stored["fingerprint"] == fingerprint:
        stats = load(stored["stats"])
        stats["replayed"] = True
        return stats
    suffix = file_path.suffix.lower()
    if suffix in {".jsonl", ".ndjson", ".jsonlines"}:
        stats = {"displays": 0, "items": 0, "picks": 0, "pick_attempts": 0,
                 "rollbacks": 0, "ignored_events": 0}

        def lines():
            with file_path.open("r", encoding="utf-8") as handle:
                for line_no, line in enumerate(handle, 1):
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        yield line_no, load(line)
                    except BusinessError as error:
                        raise BusinessError(f"Malformed JSONL on line {line_no}: {error}") from error

        # 第一遍：先落地全部展示与条目，保证挑选的外键目标存在。
        for _line_no, record in lines():
            if _is_display_record(record):
                ingest_record(db, record, tz, stats)
        # 第二遍：导入挑选、重试与回滚事件。
        for _line_no, record in lines():
            if not _is_display_record(record):
                ingest_record(db, record, tz, stats)
    else:
        payload = load(file_path.read_bytes())
        stats = load_events(db, payload, tz)
    stats["replayed"] = False
    _remember_load(db, file_path, fingerprint, stats)
    return stats


def fingerprint_pick_payload(payload):
    """供服务层复用的内容指纹（与 journal.once 同风格）。"""
    return digest(payload)
