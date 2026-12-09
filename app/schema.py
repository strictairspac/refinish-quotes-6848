VERSION = 3

SCHEMA = """
CREATE TABLE IF NOT EXISTS documents (
    id TEXT PRIMARY KEY,
    sequence INTEGER NOT NULL CHECK(sequence > 0),
    body TEXT NOT NULL,
    withdrawn INTEGER NOT NULL CHECK(withdrawn IN (0,1))
);
CREATE TABLE IF NOT EXISTS changes (
    change_no INTEGER PRIMARY KEY AUTOINCREMENT,
    document_id TEXT NOT NULL,
    sequence INTEGER NOT NULL,
    body TEXT NOT NULL,
    withdrawn INTEGER NOT NULL,
    UNIQUE (document_id, sequence)
);
CREATE TABLE IF NOT EXISTS policies (
    revision INTEGER PRIMARY KEY AUTOINCREMENT,
    body TEXT NOT NULL,
    author TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS releases (
    generation INTEGER PRIMARY KEY AUTOINCREMENT,
    revision INTEGER NOT NULL REFERENCES policies(revision),
    parent INTEGER REFERENCES releases(generation),
    high_water INTEGER NOT NULL,
    checksum TEXT NOT NULL,
    reason TEXT NOT NULL,
    actor TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS release_documents (
    generation INTEGER NOT NULL REFERENCES releases(generation),
    document_id TEXT NOT NULL,
    sequence INTEGER NOT NULL,
    body TEXT NOT NULL,
    PRIMARY KEY (generation, document_id)
);
CREATE TABLE IF NOT EXISTS postings (
    generation INTEGER NOT NULL REFERENCES releases(generation),
    term TEXT NOT NULL,
    document_id TEXT NOT NULL,
    frequency INTEGER NOT NULL,
    PRIMARY KEY (generation, term, document_id)
);
CREATE TABLE IF NOT EXISTS live (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    generation INTEGER NOT NULL REFERENCES releases(generation)
);
CREATE TABLE IF NOT EXISTS journal (
    event INTEGER PRIMARY KEY AUTOINCREMENT,
    actor TEXT NOT NULL,
    action TEXT NOT NULL,
    generation INTEGER,
    details TEXT NOT NULL,
    created TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS requests (
    actor TEXT NOT NULL,
    key TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    response TEXT NOT NULL,
    PRIMARY KEY (actor, key)
);
CREATE TABLE IF NOT EXISTS impressions (
    id TEXT PRIMARY KEY,
    actor TEXT NOT NULL,
    generation INTEGER NOT NULL,
    ids TEXT NOT NULL,
    created TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS responses (
    impression TEXT NOT NULL REFERENCES impressions(id) ON DELETE CASCADE,
    item TEXT NOT NULL,
    event TEXT NOT NULL,
    created TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (impression, item, event)
);
CREATE INDEX IF NOT EXISTS changes_by_document ON changes(document_id, change_no DESC);
CREATE INDEX IF NOT EXISTS impression_actor ON impressions(actor, generation);
CREATE INDEX IF NOT EXISTS journal_generation ON journal(generation, event DESC);
CREATE TABLE IF NOT EXISTS ratio_displays (
    display_id TEXT PRIMARY KEY,
    actor TEXT,
    t_ms INTEGER NOT NULL,
    chunk_size INTEGER NOT NULL CHECK(chunk_size BETWEEN 1 AND 1000000),
    source TEXT NOT NULL DEFAULT 'dataset',
    ingested_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS ratio_items (
    display_id TEXT NOT NULL REFERENCES ratio_displays(display_id) ON DELETE CASCADE,
    slot INTEGER NOT NULL CHECK(slot >= 0),
    item_id TEXT NOT NULL,
    t_ms INTEGER NOT NULL,
    picked INTEGER NOT NULL DEFAULT 0 CHECK(picked IN (0,1)),
    PRIMARY KEY (display_id, slot),
    UNIQUE (display_id, item_id)
);
-- 回读热路径的覆盖索引：窗口范围 + 件数 + 命中标志都在索引内，
-- 百万条目聚合不需要回表，也不需要挑选表的 DISTINCT 连接。
CREATE INDEX IF NOT EXISTS ratio_items_window ON ratio_items(t_ms, picked);
CREATE TABLE IF NOT EXISTS ratio_picks (
    selection_id TEXT PRIMARY KEY,
    display_id TEXT NOT NULL,
    item_id TEXT NOT NULL,
    t_ms INTEGER NOT NULL,
    actor TEXT,
    status TEXT NOT NULL DEFAULT 'committed' CHECK(status IN ('committed','rolled_back')),
    attempts INTEGER NOT NULL DEFAULT 1 CHECK(attempts >= 1),
    idem_key TEXT,
    content_fp TEXT,
    ingested_ms INTEGER NOT NULL,
    updated_ms INTEGER NOT NULL,
    FOREIGN KEY (display_id, item_id) REFERENCES ratio_items(display_id, item_id)
);
CREATE INDEX IF NOT EXISTS ratio_picks_entry ON ratio_picks(display_id, item_id, status);
CREATE INDEX IF NOT EXISTS ratio_picks_t ON ratio_picks(t_ms);
CREATE TABLE IF NOT EXISTS ratio_pick_attempts (
    selection_id TEXT NOT NULL REFERENCES ratio_picks(selection_id) ON DELETE CASCADE,
    attempt_no INTEGER NOT NULL CHECK(attempt_no >= 1),
    t_ms INTEGER NOT NULL,
    actor TEXT,
    kind TEXT NOT NULL DEFAULT 'attempt' CHECK(kind IN ('attempt','rollback')),
    PRIMARY KEY (selection_id, attempt_no)
);
CREATE TABLE IF NOT EXISTS ratio_loads (
    path TEXT PRIMARY KEY,
    fingerprint TEXT NOT NULL,
    stats TEXT NOT NULL,
    loaded_ms INTEGER NOT NULL
);
"""


def _table_columns(db, table):
    return {row[1] for row in db.execute(f"PRAGMA table_info({table})")}


def migrate(db, version):
    """对已存在的旧库做增量升级（SCHEMA 里的 CREATE INDEX IF NOT EXISTS
    会在迁移之后补建新增索引）。"""
    if version < 3 and "ratio_items" in _table_names(db):
        columns = _table_columns(db, "ratio_items")
        if "picked" not in columns:
            # v2 的 ratio_items 没有命中标志；补列并按现存已提交挑选回填。
            db.execute("ALTER TABLE ratio_items ADD COLUMN picked INTEGER NOT NULL DEFAULT 0")
            db.execute(
                "UPDATE ratio_items SET picked=1 WHERE EXISTS ("
                "SELECT 1 FROM ratio_picks p "
                "WHERE p.display_id=ratio_items.display_id "
                "AND p.item_id=ratio_items.item_id AND p.status='committed')")


def _table_names(db):
    return {row[0] for row in db.execute(
        "SELECT name FROM sqlite_master WHERE type='table'")}
