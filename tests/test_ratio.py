"""按件数挑中比例（app.ratio）的规则、并发与接入测试。

任务书的核心不变量：
* 六件一批只挑一件 = 1/6，而不是 100%；拆成六次单件展示结果相同；
* 同一挑选的重试不重复计入；回滚/未提交的挑选不进分子，已提交的不会消失；
* 结单日与滚动 24 小时两个窗口边界正确；
* CLI 默认只输出一个数，HTTP 走 /v1/ratio，现有搜索-反馈链路自动汇入。
"""

import http.client
import json
import re
import subprocess
import sys
import tempfile
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier

from app import ratio
from app.http_api import create_server
from tests.support import CatalogCase, VIEWER

NOW = "2026-12-09T00:15:00+08:00"
DAY = "2026-12-08T10:00:00+08:00"
NUMBER_RE = re.compile(r"^-?\d+(?:\.\d+)?(?:e[+-]?\d+)?$", re.IGNORECASE)

VIEW_TOKEN = "ratio-viewer-token-0123456789abcd"
EDIT_TOKEN = "ratio-editor-token-0123456789abcd"
PUB_TOKEN = "ratio-publisher-token-0123456789abcd"


def seed_six_piece_batch(store, *, display_id="BATCH-6", picked="F3", retries=0):
    with store.transaction(write=True) as db:
        ratio.insert_display(db, display_id=display_id,
                            items=[f"F{i}" for i in range(1, 7)], t_ms=DAY)
        ratio.record_pick(db, selection_id="SEL-1", display_id=display_id,
                          item_id=picked, t_ms="2026-12-08T10:01:00+08:00")
        for attempt in range(retries):
            ratio.record_pick(db, selection_id="SEL-1", display_id=display_id,
                              item_id=picked,
                              t_ms=f"2026-12-08T10:01:{5 + attempt:02d}+08:00")


class RatioSemanticsTests(CatalogCase):
    def read_ratio(self, window="settled_day", now=NOW):
        with self.catalog.store.transaction() as db:
            return ratio.item_ratio(db, window=window, now=now)

    def test_six_piece_batch_one_pick_is_one_sixth_not_full(self):
        seed_six_piece_batch(self.catalog.store)
        result = self.read_ratio()
        self.assertEqual(result["window_label"], "2026-12-08")
        self.assertEqual((result["numerator"], result["denominator"]), (1, 6))
        self.assertAlmostEqual(result["ratio"], 1 / 6, places=12)
        self.assertNotAlmostEqual(result["ratio"], 1.0, places=6)

    def test_split_into_six_single_displays_is_the_same_ratio(self):
        with self.catalog.store.transaction(write=True) as db:
            for i in range(1, 7):
                ratio.insert_display(db, display_id=f"SINGLE-{i}", items=[f"F{i}"], t_ms=DAY)
            ratio.record_pick(db, selection_id="SEL-SPLIT", display_id="SINGLE-3",
                             item_id="F3", t_ms=DAY)
        split = self.read_ratio()
        self.assertEqual(split["denominator"], 6)
        self.assertEqual(split["numerator"], 1)
        self.assertAlmostEqual(split["ratio"], 1 / 6, places=12)

    def test_batch_and_split_match_in_separate_databases(self):
        from app.db import Store

        def build(batch_shape):
            temporary = tempfile.TemporaryDirectory(prefix="ratio-shape-")
            self.addCleanup(temporary.cleanup)
            store = Store(Path(temporary.name) / "r.sqlite3")
            store.initialize()
            if batch_shape == "batch":
                seed_six_piece_batch(store)
            else:
                with store.transaction(write=True) as db:
                    for i in range(1, 7):
                        ratio.insert_display(db, display_id=f"S{i}", items=[f"F{i}"], t_ms=DAY)
                    ratio.record_pick(db, selection_id="S", display_id="S3", item_id="F3", t_ms=DAY)
            with store.transaction() as db:
                return ratio.item_ratio(db, now=NOW)

        batch = build("batch")
        split = build("split")
        self.assertEqual((batch["numerator"], batch["denominator"]), (1, 6))
        self.assertEqual((split["numerator"], split["denominator"]), (1, 6))
        self.assertAlmostEqual(batch["ratio"], split["ratio"], places=15)

    def test_window_boundaries_for_settled_day_and_rolling_24h(self):
        edges = [
            ("E1", "2026-12-08T00:00:00+08:00", True, False),   # 结单日起点；滚动起点 00:15
            ("E2", "2026-12-08T00:15:00+08:00", True, True),    # 两窗口共同起点（含）
            ("E3", "2026-12-09T00:00:00+08:00", False, True),   # 结单日终点（不含）；滚动内
            ("E4", "2026-12-09T00:14:59+08:00", False, True),   # 滚动终点前；已属新结单日
            ("E5", "2026-12-07T23:59:59+08:00", False, False),  # 都不在
        ]
        with self.catalog.store.transaction(write=True) as db:
            for did, ts, _settled, _rolling in edges:
                ratio.insert_display(db, display_id=did, items=[did + "-I"], t_ms=ts)
        settled = self.read_ratio("settled_day")
        rolling = self.read_ratio("rolling_24h")
        self.assertEqual(settled["denominator"], 2)   # E1, E2
        self.assertEqual(rolling["denominator"], 3)   # E2, E3, E4

    def test_retry_same_selection_is_counted_once(self):
        seed_six_piece_batch(self.catalog.store, retries=3)
        result = self.read_ratio()
        self.assertEqual(result["numerator"], 1)
        with self.catalog.store.connect() as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM ratio_picks").fetchone()[0], 1)
            self.assertEqual(db.execute("SELECT attempts FROM ratio_picks").fetchone()[0], 4)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM ratio_pick_attempts").fetchone()[0], 4)

    def test_concurrent_identical_retries_share_one_fact(self):
        seed_six_piece_batch(self.catalog.store)
        workers = 8
        gate = Barrier(workers)
        errors = []

        def retry(_):
            gate.wait(timeout=10)
            try:
                with self.catalog.store.transaction(write=True) as db:
                    ratio.record_pick(db, selection_id="SEL-1", display_id="BATCH-6",
                                      item_id="F3", t_ms=ratio.now_ms())
            except Exception as error:  # noqa: BLE001
                errors.append(error)

        with ThreadPoolExecutor(max_workers=workers) as pool:
            list(pool.map(retry, range(workers)))
        self.assertEqual(errors, [])
        result = self.read_ratio()
        self.assertEqual(result["numerator"], 1)
        with self.catalog.store.connect() as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM ratio_picks").fetchone()[0], 1)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM ratio_pick_attempts").fetchone()[0],
                             1 + workers)

    def test_retry_key_reused_for_different_content_conflicts(self):
        seed_six_piece_batch(self.catalog.store)
        from app.errors import Conflict
        with self.assertRaises(Conflict):
            with self.catalog.store.transaction(write=True) as db:
                ratio.record_pick(db, selection_id="SEL-1", display_id="BATCH-6",
                                  item_id="F4", t_ms=DAY)
        # 冲突后原挑选仍在，比例不变。
        self.assertEqual(self.read_ratio()["numerator"], 1)

    def test_rolled_back_pick_excluded_but_committed_survives(self):
        with self.catalog.store.transaction(write=True) as db:
            ratio.insert_display(db, display_id="D", items=["A", "B", "C"], t_ms=DAY)
            ratio.record_pick(db, selection_id="GOOD", display_id="D", item_id="A", t_ms=DAY)
            ratio.record_pick(db, selection_id="BAD", display_id="D", item_id="B",
                              t_ms=DAY, status="rolled_back")
        result = self.read_ratio()
        self.assertEqual((result["numerator"], result["denominator"]), (1, 3))
        # 显式撤回已提交挑选后，它从当天比例中移除（回滚语义本身正确）。
        with self.catalog.store.transaction(write=True) as db:
            ratio.retract_pick(db, "GOOD", t_ms=DAY)
        after = self.read_ratio()
        self.assertEqual(after["numerator"], 0)
        self.assertEqual(after["denominator"], 3)

    def test_failed_batch_transaction_rolls_back_completely(self):
        seed_six_piece_batch(self.catalog.store)
        from app.errors import Unavailable  # noqa: F401
        with self.assertRaises(RuntimeError):
            with self.catalog.store.transaction(write=True) as db:
                ratio.insert_display(db, display_id="DOOM", items=["X"], t_ms=DAY)
                ratio.record_pick(db, selection_id="DOOM-S", display_id="DOOM",
                                  item_id="X", t_ms=DAY)
                raise RuntimeError("simulated rollback")
        result = self.read_ratio()
        self.assertEqual((result["numerator"], result["denominator"]), (1, 6))
        with self.catalog.store.connect() as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM ratio_displays").fetchone()[0], 1)

    def test_pick_on_undisplayed_item_is_rejected(self):
        with self.assertRaisesRegex(Exception, "not part of the display"):
            with self.catalog.store.transaction(write=True) as db:
                ratio.record_pick(db, selection_id="X", display_id="MISSING",
                                  item_id="Z", t_ms=DAY)

    def test_unknown_window_and_bad_time_are_structured_errors(self):
        from app.errors import BusinessError
        with self.assertRaises(BusinessError):
            self.catalog.item_ratio(VIEWER, window="week", at=NOW)
        with self.assertRaises(BusinessError):
            self.read_ratio(now="not-a-time")

    def test_mixed_concurrency_reads_remain_consistent_and_final_oracle_matches(self):
        seed_six_piece_batch(self.catalog.store)
        stop = threading.Event()
        read_errors = []
        samples = []
        lock = threading.Lock()

        def reader():
            while not stop.is_set():
                t0 = __import__("time").perf_counter()
                try:
                    r = self.catalog.item_ratio(VIEWER, window="settled_day", at=NOW)
                    self.assertTrue(0.0 <= r["ratio"] <= 1.0)
                except Exception as error:  # noqa: BLE001
                    read_errors.append(error)
                with lock:
                    samples.append(__import__("time").perf_counter() - t0)

        def writer(n):
            for k in range(25):
                did = f"CW-{n}-{k}"
                with self.catalog.store.transaction(write=True) as db:
                    ratio.insert_display(db, display_id=did, items=[f"c{n}-{k}-{s}" for s in range(6)],
                                         t_ms=DAY)
                    ratio.record_pick(db, selection_id=f"CS-{n}-{k}", display_id=did,
                                      item_id=f"c{n}-{k}-{k % 6}", t_ms=DAY)

        readers = [threading.Thread(target=reader) for _ in range(4)]
        writers = [threading.Thread(target=writer, args=(n,)) for n in range(3)]
        for t in readers + writers:
            t.start()
        for t in writers:
            t.join()
        stop.set()
        for t in readers:
            t.join(timeout=10)
        self.assertEqual(read_errors, [])
        final = self.read_ratio()
        # 基础批 6 条/1 挑 + 3*25 个新批各 6 条/1 挑。
        self.assertEqual(final["denominator"], 6 + 3 * 25 * 6)
        self.assertEqual(final["numerator"], 1 + 3 * 25)
        self.assertLess(sorted(samples)[int(len(samples) * 0.95)], 0.5)

    def test_sql_matches_independent_brute_force_oracle(self):
        import random
        rng = random.Random(42)
        displays = []
        picks = []
        with self.catalog.store.transaction(write=True) as db:
            for d in range(40):
                did = f"OD-{d}"
                ts = ratio.coerce_ms(NOW) - rng.randrange(0, 48 * 3600 * 1000)
                items = [f"OI-{d}-{s}" for s in range(rng.choice([1, 6]))]
                displays.append({"display_id": did, "t_ms": ts, "items": items})
                ratio.insert_display(db, display_id=did, items=items, t_ms=ts)
                if rng.random() < 0.8:
                    slot = rng.randrange(len(items))
                    sid = f"OS-{d}"
                    status = "rolled_back" if rng.random() < 0.15 else "committed"
                    picks.append({"selection_id": sid, "display_id": did,
                                  "item_id": items[slot], "t_ms": ts + 1000, "status": status})
                    ratio.record_pick(db, selection_id=sid, display_id=did,
                                      item_id=items[slot], t_ms=ts + 1000, status=status)
                    if status == "committed" and rng.random() < 0.5:
                        picks.append({"selection_id": sid, "display_id": did,
                                      "item_id": items[slot], "t_ms": ts + 2000,
                                      "status": "committed"})
                        ratio.record_pick(db, selection_id=sid, display_id=did,
                                          item_id=items[slot], t_ms=ts + 2000)
        for window in ("settled_day", "rolling_24h"):
            with self.catalog.store.transaction() as db:
                sql_result = ratio.item_ratio(db, window=window, now=NOW)
                fact_result = ratio.verify_ratio_from_facts(db, window=window, now=NOW)
            oracle = ratio.brute_force_oracle(displays, picks, window, now=NOW)
            self.assertEqual(sql_result["denominator"], oracle["denominator"])
            self.assertEqual(sql_result["numerator"], oracle["numerator"])
            # 物化标志路径必须与直接从挑选事实连接的口径完全一致。
            self.assertEqual((fact_result["denominator"], fact_result["numerator"]),
                             (sql_result["denominator"], sql_result["numerator"]))
            if oracle["ratio"] is not None:
                self.assertAlmostEqual(sql_result["ratio"], oracle["ratio"], places=12)

    def test_v2_database_migrates_picked_flag_and_backfills(self):
        import sqlite3
        from app.db import Store
        from app.schema import VERSION as SCHEMA_VERSION
        old_path = Path(self.database).parent / "old-v2.sqlite3"
        old = sqlite3.connect(old_path)
        # 模拟本特性上一版（v2）的条目/挑选表：ratio_items 还没有 picked 列。
        old.executescript(
            """
            CREATE TABLE ratio_displays (
                display_id TEXT PRIMARY KEY, actor TEXT, t_ms INTEGER NOT NULL,
                chunk_size INTEGER NOT NULL, source TEXT NOT NULL, ingested_ms INTEGER NOT NULL);
            CREATE TABLE ratio_items (
                display_id TEXT NOT NULL REFERENCES ratio_displays(display_id) ON DELETE CASCADE,
                slot INTEGER NOT NULL, item_id TEXT NOT NULL, t_ms INTEGER NOT NULL,
                PRIMARY KEY (display_id, slot), UNIQUE (display_id, item_id));
            CREATE TABLE ratio_picks (
                selection_id TEXT PRIMARY KEY, display_id TEXT NOT NULL, item_id TEXT NOT NULL,
                t_ms INTEGER NOT NULL, actor TEXT, status TEXT NOT NULL DEFAULT 'committed',
                attempts INTEGER NOT NULL DEFAULT 1, idem_key TEXT, content_fp TEXT,
                ingested_ms INTEGER NOT NULL, updated_ms INTEGER NOT NULL,
                FOREIGN KEY (display_id, item_id) REFERENCES ratio_items(display_id, item_id));
            INSERT INTO ratio_displays(display_id,t_ms,chunk_size,source,ingested_ms)
                VALUES ('D',1796700000000,3,'dataset',1);
            INSERT INTO ratio_items(display_id,slot,item_id,t_ms) VALUES
                ('D',0,'A',1796700000000),('D',1,'B',1796700000000),('D',2,'C',1796700000000);
            INSERT INTO ratio_picks(selection_id,display_id,item_id,t_ms,status,attempts,ingested_ms,updated_ms)
                VALUES ('S1','D','A',1796700100000,'committed',1,1,1),
                       ('S2','D','B',1796700100000,'rolled_back',1,1,1);
            PRAGMA user_version=2;
            """)
        old.commit()
        old.close()
        Store(old_path).initialize()  # 迁移到当前版本并补建覆盖索引
        check = sqlite3.connect(old_path)
        self.assertEqual(check.execute("PRAGMA user_version").fetchone()[0], SCHEMA_VERSION)
        columns = {row[1] for row in check.execute("PRAGMA table_info(ratio_items)")}
        self.assertIn("picked", columns)
        flags = dict(check.execute("SELECT item_id, picked FROM ratio_items ORDER BY slot"))
        self.assertEqual(flags, {"A": 1, "B": 0, "C": 0})  # 已提交回填；回滚不计
        check.close()
        store = Store(old_path)
        with store.transaction() as db:
            result = ratio.item_ratio(db, window="settled_day", now=NOW)
        self.assertEqual((result["numerator"], result["denominator"]), (1, 3))

    def test_version_one_stamped_database_creates_ratio_tables(self):
        import sqlite3
        from app.db import Store
        old_path = Path(self.database).parent / "old-v1.sqlite3"
        old = sqlite3.connect(old_path)
        old.execute("PRAGMA user_version=1")
        old.commit()
        old.close()
        Store(old_path).initialize()
        check = sqlite3.connect(old_path)
        names = {row[0] for row in check.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")}
        self.assertIn("ratio_items", names)
        self.assertIn("ratio_picks", names)
        self.assertIn("ratio_loads", names)
        check.close()


class FeedbackBridgeTests(CatalogCase):
    def test_search_observe_and_selected_feedback_feed_the_ratio(self):
        generation = self.seed()
        from tests.support import nonempty_example
        query, expected = nonempty_example()
        result = self.catalog.search(VIEWER, query, observe=True)
        self.assertEqual(result["generation"], generation)
        feedback = self.catalog.add_feedback(
            VIEWER, {"impression_id": result["impression_id"], "item_id": expected,
                     "event": "selected"})
        self.assertTrue(feedback["recorded"])
        measured = self.catalog.item_ratio(VIEWER, window="rolling_24h")
        self.assertEqual(measured["denominator"], len(result["items"]))
        self.assertEqual(measured["numerator"], 1)
        self.assertAlmostEqual(measured["ratio"], 1 / len(result["items"]), places=12)

    def test_duplicate_feedback_retry_counts_once_in_ratio(self):
        self.seed()
        from tests.support import nonempty_example
        query, expected = nonempty_example()
        result = self.catalog.search(VIEWER, query, observe=True)
        payload = {"impression_id": result["impression_id"], "item_id": expected, "event": "selected"}
        self.assertTrue(self.catalog.add_feedback(VIEWER, payload)["recorded"])
        self.assertFalse(self.catalog.add_feedback(VIEWER, payload)["recorded"])
        measured = self.catalog.item_ratio(VIEWER, window="rolling_24h")
        self.assertEqual(measured["numerator"], 1)
        with self.catalog.store.connect() as db:
            sel = db.execute("SELECT attempts FROM ratio_picks").fetchone()
            self.assertIsNotNone(sel)
            self.assertEqual(sel[0], 2)

    def test_publication_rollback_does_not_erase_day_ratio(self):
        # 任务书的「回滚」也包括发布代次回滚：比例事实独立于 releases，
        # 回滚发布后当天的挑选既不重复也不消失。
        from app.domain.contracts import POLICY
        from tests.support import PUBLISHER, nonempty_example
        generation = self.seed()
        query, expected = nonempty_example()
        result = self.catalog.search(VIEWER, query, observe=True)
        self.catalog.add_feedback(
            VIEWER, {"impression_id": result["impression_id"], "item_id": expected,
                     "event": "selected"})
        before = self.catalog.item_ratio(VIEWER, window="rolling_24h")
        self.assertEqual(before["numerator"], 1)

        staged = self.edit("stage", {"policy": {**POLICY, "ratio_rollback_marker": 1}},
                           "ratio-stage-key", actor=PUBLISHER)
        new_generation = self.edit(
            "publish", {"revision": staged["revision"], "expected_generation": generation},
            "ratio-publish-key", actor=PUBLISHER)["generation"]
        self.assertGreater(new_generation, generation)
        self.edit("rollback",
                  {"expected_generation": new_generation, "target_generation": generation},
                  "ratio-rollback-key", actor=PUBLISHER)

        after = self.catalog.item_ratio(VIEWER, window="rolling_24h")
        self.assertEqual(after["denominator"], before["denominator"])
        self.assertEqual(after["numerator"], 1)
        self.assertAlmostEqual(after["ratio"], before["ratio"], places=12)
        # 同一挑选的重试仍然幂等。
        self.catalog.add_feedback(
            VIEWER, {"impression_id": result["impression_id"], "item_id": expected,
                     "event": "selected"})
        retried = self.catalog.item_ratio(VIEWER, window="rolling_24h")
        self.assertEqual(retried["numerator"], 1)


class RatioCliTests(CatalogCase):
    def run_ratio_cli(self, *args):
        repo_root = Path(__file__).resolve().parent.parent
        return subprocess.run(
            [sys.executable, "-m", "app", "--db", str(self.database), "ratio", *args],
            cwd=str(repo_root), capture_output=True, text=True, timeout=30)

    def test_cli_prints_exactly_one_number(self):
        seed_six_piece_batch(self.catalog.store)
        result = self.run_ratio_cli("--window", "settled_day", "--at", NOW)
        self.assertEqual(result.returncode, 0, result.stderr)
        token = result.stdout.strip()
        self.assertRegex(token, NUMBER_RE)
        self.assertNotIn("{", result.stdout)
        self.assertAlmostEqual(float(token), 1 / 6, places=10)

    def test_cli_json_format_reports_counts(self):
        seed_six_piece_batch(self.catalog.store)
        result = self.run_ratio_cli("--window", "settled_day", "--at", NOW, "--format", "json")
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report["numerator"], 1)
        self.assertEqual(report["denominator"], 6)
        self.assertAlmostEqual(report["ratio"], 1 / 6, places=12)

    def test_cli_loads_jsonl_and_replays_idempotently(self):
        data_path = Path(self.database).parent / "ratio-events.jsonl"
        data_path.write_text(
            '{"type":"display","display_id":"B1","ts":"2026-12-08T10:00:00+08:00",'
            '"items":["A","B","C","D","E","F"]}\n'
            '{"type":"pick","selection_id":"P1","display_id":"B1","item_id":"C",'
            '"ts":"2026-12-08T10:01:00+08:00"}\n'
            '{"type":"pick","selection_id":"P1","display_id":"B1","item_id":"C",'
            '"ts":"2026-12-08T10:01:05+08:00","attempt":2}\n',
            encoding="utf-8")
        first = self.run_ratio_cli("--data", str(data_path), "--at", NOW, "--format", "json")
        self.assertEqual(first.returncode, 0, first.stderr)
        first_report = json.loads(first.stdout)
        self.assertEqual(first_report["loaded"]["picks"], 1)
        self.assertFalse(first_report["loaded"]["replayed"])
        second = self.run_ratio_cli("--data", str(data_path), "--at", NOW, "--format", "json")
        self.assertEqual(second.returncode, 0, second.stderr)
        second_report = json.loads(second.stdout)
        self.assertTrue(second_report["loaded"]["replayed"])
        self.assertEqual(second_report["numerator"], 1)
        with self.catalog.store.connect() as db:
            self.assertEqual(db.execute("SELECT attempts FROM ratio_picks").fetchone()[0], 2)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM ratio_pick_attempts").fetchone()[0], 2)

    def test_cli_rejects_unknown_window_with_structured_error(self):
        result = self.run_ratio_cli("--window", "week", "--at", NOW)
        self.assertEqual(result.returncode, 2)
        error = json.loads(result.stderr)
        self.assertEqual(error["error"], "invalid_request")


class RatioHttpTests(CatalogCase):
    def setUp(self):
        super().setUp()
        from app.access import Actor
        tokens = {VIEW_TOKEN: VIEWER,
                  EDIT_TOKEN: Actor("http-editor", "editor"),
                  PUB_TOKEN: Actor("http-publisher", "publisher")}
        self.server = create_server(("127.0.0.1", 0), self.catalog, tokens)
        self.thread = threading.Thread(target=self.server.serve_forever,
                                       kwargs={"poll_interval": 0.02}, daemon=True)
        self.thread.start()
        self.addCleanup(self.close_server)
        seed_six_piece_batch(self.catalog.store)

    def close_server(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(2)

    def request(self, path, token=None, body=None):
        headers = {"Authorization": f"Bearer {token}"} if token else {}
        if body is not None:
            headers["Content-Type"] = "application/json"
        connection = http.client.HTTPConnection("127.0.0.1", self.server.server_port, timeout=5)
        try:
            connection.request("GET" if body is None else "POST", path,
                               json.dumps(body) if body is not None else None, headers)
            response = connection.getresponse()
            return response.status, json.loads(response.read())
        finally:
            connection.close()

    def test_ratio_endpoint_requires_auth_and_returns_number_fields(self):
        status, _ = self.request("/v1/ratio?window=settled_day&at=" + NOW.replace("+", "%2B"))
        self.assertEqual(status, 401)
        status, body = self.request(
            "/v1/ratio?window=settled_day&at=" + NOW.replace("+", "%2B"), VIEW_TOKEN)
        self.assertEqual(status, 200, body)
        self.assertEqual((body["numerator"], body["denominator"]), (1, 6))
        self.assertAlmostEqual(body["ratio"], 1 / 6, places=12)

    def test_ratio_endpoint_rejects_bad_window(self):
        status, body = self.request("/v1/ratio?window=nope", VIEW_TOKEN)
        self.assertEqual(status, 400)
        self.assertIn("error", body)

    def test_ratio_pick_endpoint_is_idempotent_for_retry(self):
        payload = {"selection_id": "HTTP-SEL", "display_id": "BATCH-6", "item_id": "F1",
                   "ts": "2026-12-08T10:02:00+08:00"}
        status, first = self.request("/v1/ratio/pick", VIEW_TOKEN, payload)
        self.assertEqual(status, 200, first)
        self.assertTrue(first["recorded"])
        status, second = self.request("/v1/ratio/pick", VIEW_TOKEN, payload)
        self.assertEqual(status, 200, second)
        self.assertFalse(second["recorded"])
        status, body = self.request(
            "/v1/ratio?window=settled_day&at=" + NOW.replace("+", "%2B"), VIEW_TOKEN)
        self.assertEqual(status, 200)
        # SEL-1 挑 F3 + HTTP-SEL 挑 F1：同一批 6 件中两件被挑。
        self.assertEqual(body["numerator"], 2)
        self.assertEqual(body["denominator"], 6)
