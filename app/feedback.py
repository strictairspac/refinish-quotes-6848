from collections import Counter
from uuid import uuid4

from app import ratio
from app.errors import BusinessError, Forbidden, Missing
from app.jsoncodec import dump, load, text

EVENTS = {"opened", "selected", "completed", "rejected"}


def expose(db, actor, generation, result):
    impression = uuid4().hex
    ids = list(dict.fromkeys(item["id"] for item in result["items"]))
    db.execute("INSERT INTO impressions(id,actor,generation,ids) VALUES (?,?,?,?)",
               (impression, actor, generation, dump(ids)))
    # 同步摊平为件级展示事实，供「按件数挑中比例」回读；与曝光记录同一事务。
    ratio.insert_display(db, display_id=impression, items=ids, actor=actor,
                         source="search-observe")
    return impression


def record(db, actor, payload):
    key = text(payload.get("impression_id"), "impression", 32)
    item = text(payload.get("item_id"), "item", 80)
    event = text(payload.get("event"), "event", 30)
    if event not in EVENTS:
        raise BusinessError("Unknown feedback event")
    row = db.execute("SELECT * FROM impressions WHERE id=?", (key,)).fetchone()
    if row is None:
        raise Missing("Impression does not exist")
    if row["actor"] != actor:
        raise Forbidden("Impression belongs to a different actor")
    if item not in load(row["ids"]):
        raise BusinessError("Item was absent from the recorded response")
    saved = db.execute("INSERT OR IGNORE INTO responses(impression,item,event) VALUES (?,?,?)",
                       (key, item, event)).rowcount == 1
    if event == "selected":
        # 选择身份对同一曝光条目稳定：重试同一反馈共用 selection_id，只计一次。
        event_time = payload.get("ts", payload.get("timestamp", payload.get("at")))
        ratio.record_pick(
            db, selection_id=f"feedback:{key}:{item}:selected",
            display_id=key, item_id=item,
            t_ms=event_time if event_time is not None else ratio.now_ms(),
            actor=actor)
    return {"impression_id": key, "item_id": item, "event": event,
            "generation": row["generation"], "recorded": saved}


def aggregate(db, generation):
    impressions = db.execute("SELECT COUNT(*) FROM impressions WHERE generation=?", (generation,)).fetchone()[0]
    events = Counter({row[0]: row[1] for row in db.execute(
        "SELECT event,COUNT(*) FROM responses JOIN impressions ON impressions.id=responses.impression "
        "WHERE generation=? GROUP BY event ORDER BY event", (generation,))})
    return {"generation": generation, "impressions": impressions, "events": dict(events)}
