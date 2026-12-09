from app import deltas, feedback, inventory, journal, observability, policies, ratio, release_checks, releases
from app.access import Actor
from app.db import Store
from app.domain.contracts import COMMANDS, DEMOS, OTHER_POLICY, POLICY, PROFILE, RECORDS
from app.errors import BusinessError
from app.jsoncodec import integer, object_value
import platform
from app.mutations import operate
from app.search import live_search


class CatalogService:
    def __init__(self, database):
        self.store = Store(database)
        self.store.initialize()

    def seed(self):
        with self.store.transaction(write=True) as db:
            current = releases.active(db)
            if current is not None:
                return {"created": False, **current}
            inventory.ingest(db, [{"id": row["id"], "sequence": 1, "record": row} for row in RECORDS])
            revision = policies.stage(db, POLICY, "seed")["revision"]
            alternate = policies.stage(db, OTHER_POLICY, "seed")["revision"]
            release = releases.publish(db, revision, 0, "seed", "seed")
            journal.append(db, "seed", "seed", release["generation"], {"alternate_revision": alternate})
            return {"created": True, **release}

    def profile(self):
        return {**PROFILE, "operations": COMMANDS, "sample_queries": [item[0] for item in DEMOS]}

    def status(self):
        mode = self.store.check()
        with self.store.transaction() as db:
            release = releases.active(db)
        return {"status": "ok", "python": platform.python_version(), "journal_mode": mode, "generation": release["generation"] if release else 0}

    def info(self, actor):
        actor.require("preview")
        with self.store.transaction() as db:
            return {"current": releases.active(db), "policies": policies.inventory(db),
                    "releases": releases.all_releases(db), "input_high_water": inventory.change_number(db)}

    def search(self, actor, query, observe=False):
        actor.require("search")
        if type(observe) is not bool:
            raise BusinessError("observe must be boolean")
        with self.store.transaction(write=observe) as db:
            result = live_search(db, query, actor)
            if observe:
                result["impression_id"] = feedback.expose(db, actor.name, result["generation"], result)
            return result

    def preview(self, actor, payload):
        actor.require("preview")
        with self.store.transaction() as db:
            return release_checks.preview(db, actor, payload)

    def deltas(self, actor, after=0, ceiling=None, limit=25):
        actor.require("preview")
        with self.store.transaction() as db:
            return deltas.changes_page(db, after, ceiling, limit)

    def events(self, actor, after=0):
        actor.require("audit")
        with self.store.transaction() as db:
            return journal.recent(db, after)

    def measurements(self, actor, generation):
        actor.require("audit")
        with self.store.transaction() as db:
            return observability.measurements(db, generation)

    def add_feedback(self, actor, payload):
        actor.require("feedback")
        with self.store.transaction(write=True) as db:
            return feedback.record(db, actor.name, payload)

    def item_ratio(self, actor, window=ratio.WINDOW_SETTLED, at=None, now=None,
                   tz_offset_seconds=None):
        """零点一刻回看：最近一天按件数算的挑中比例（只含一个比例数与计数）。

        ``at`` 与 ``now`` 都表示回看基准时刻（CLI/HTTP 用 ``at``，
        程序化调用常用 ``now``）。
        """
        actor.require("ratio")
        reference = at if at is not None else now
        with self.store.transaction() as db:
            return ratio.item_ratio(db, window=window, now=reference,
                                    tz_offset_seconds=tz_offset_seconds)

    # 直观别名：比例/挑中率/按件数口径都指向同一实现。
    pick_ratio = item_ratio
    selection_ratio = item_ratio

    def ratio_load_file(self, actor, path):
        """从 JSON/JSONL 数据集文件幂等导入展示条目与挑选（整文件一个事务）。"""
        actor.require("edit")
        with self.store.transaction(write=True) as db:
            return ratio.load_file(db, path)

    def ratio_record_pick(self, actor, payload):
        """登记一条件级挑选；payload 需含 selection_id/display_id/item_id。"""
        actor.require("feedback")
        body = object_value(payload)
        with self.store.transaction(write=True) as db:
            return ratio.record_pick(
                db,
                selection_id=body.get("selection_id") or body.get("pick_id"),
                display_id=body.get("display_id") or body.get("impression_id"),
                item_id=body.get("item_id") or body.get("picked_item"),
                t_ms=body.get("ts") or body.get("timestamp") or body.get("at"),
                actor=actor.name,
                status=body.get("status", "committed"),
                idem_key=body.get("idempotency_key"))

    def ratio_retract_pick(self, actor, selection_id, at=None):
        actor.require("publish")
        with self.store.transaction(write=True) as db:
            return ratio.retract_pick(db, selection_id, t_ms=at, actor=actor.name)

    def edit(self, actor, action, body, key):
        actor.require("publish" if action in {"publish", "rollback"} else
                      "workflow" if action == "operate" else "edit")
        body = object_value(body)
        with self.store.transaction(write=True) as db:
            def apply():
                if action == "ingest":
                    output = inventory.ingest(db, body.get("events"))
                elif action == "stage":
                    output = policies.stage(db, body.get("policy"), actor.name)
                elif action == "publish":
                    output = release_checks.publish(db, actor, body)
                elif action == "rollback":
                    current = releases.require_generation(db, body.get("expected_generation"))
                    if current is None:
                        raise BusinessError("No publication to roll back")
                    output = releases.publish(db, current["revision"], current["generation"], actor.name,
                                              "rollback", integer(body.get("target_generation"), "target_generation", 1))
                elif action == "operate":
                    output = operate(db, actor, body.get("command"), body.get("payload", {}),
                                     body.get("expected_generation"))
                else:
                    raise BusinessError("Unknown change operation")
                current = releases.active(db)
                journal.append(db, actor.name, action, current["generation"] if current else None,
                               {"result": {name: item for name, item in output.items() if name != "response"}})
                return output
            return journal.once(db, actor.name, key, action, body, apply)

    def demo(self):
        self.seed()
        actor = Actor("demo-viewer", "viewer")
        examples = []
        for query, expected in DEMOS:
            result = self.search(actor, query)
            actual = result["items"][0]["id"] if result["items"] else None
            examples.append({"query": query, "expected": expected, "actual": actual,
                             "pass": actual == expected, "generation": result["generation"]})
        return {"project": PROFILE["title"], "examples": examples,
                "passed": sum(example["pass"] for example in examples)}
