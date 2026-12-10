#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
制品仓存储库服务（旧库/新库共用同一镜像，仅角色不同）。

- 仅依赖 Python 标准库：SQLite 持久化 + 极简 JSON/HTTP 协议，可离线启动。
- 每个库是独立容器、独立进程、独立数据文件（/data 挂持久卷），互不可见。
- 协议：POST /exec {"statements":[{"sql":..,"params":[..]}, ...]}，单事务执行；
  二进制参数/结果以 {"__blob__": base64} 包装。
- 维护接口：GET /stats 回报主库目录字节；POST /compact 做临时文件清理、
  WAL 检查点与 VACUUM 压实，回收退役制品/失效快照条目占用的页。
- 强杀/半写/残留临时文件后重启：SQLite WAL 自行恢复已确认事务；
  启动时只清理明确的 *.tmp/*.temp/*.part 等本服务临时文件，绝不触碰
  storage.db / -wal / -shm 与热回滚日志。
"""
import base64
import json
import os
import sqlite3
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

DB_PATH = os.environ.get("DB_PATH", "/data/storage.db")
PORT = int(os.environ.get("DB_PORT", "5001"))
ROLE = os.environ.get("DB_ROLE", "old")

DB_BASENAME = os.path.basename(DB_PATH) or "storage.db"

SCHEMA = [
    # 上传单：upload_no 为全局递增上传单号；idem_key 为客户端幂等建单号
    """CREATE TABLE IF NOT EXISTS orders(
         upload_no    INTEGER PRIMARY KEY,
         idem_key     TEXT NOT NULL UNIQUE,
         total_chunks INTEGER NOT NULL,
         sha256       TEXT NOT NULL,
         status       TEXT NOT NULL DEFAULT 'open',   -- open / voided / finalized
         artifact_no  INTEGER,
         created_at   INTEGER NOT NULL,
         updated_at   INTEGER NOT NULL)""",
    # 分块：同一 (upload_no, chunk_index) 只认首次字节，重传幂等
    """CREATE TABLE IF NOT EXISTS chunks(
         upload_no   INTEGER NOT NULL,
         chunk_index INTEGER NOT NULL,
         data        BLOB NOT NULL,
         sha256      TEXT NOT NULL,
         size        INTEGER NOT NULL,
         received_at INTEGER NOT NULL,
         PRIMARY KEY(upload_no, chunk_index))""",
    # 定稿制品：artifact_no 为全局递增制品号，存整包原字节。
    # 退役只置 retired=1 并把 data 置空（保留行作墓碑，保证编号连续/对账），
    # 字节回收交给 COMPACT（VACUUM）。
    """CREATE TABLE IF NOT EXISTS artifacts(
         artifact_no INTEGER PRIMARY KEY,
         upload_no    INTEGER NOT NULL UNIQUE,
         sha256       TEXT NOT NULL,
         size         INTEGER NOT NULL,
         data         BLOB,
         created_at   INTEGER NOT NULL,
         retired      INTEGER NOT NULL DEFAULT 0,
         retired_at   INTEGER)""",
    # 编号发生器持久化（对账与展示用；服务内单点分配保证跨库连续）
    """CREATE TABLE IF NOT EXISTS counters(
         name  TEXT PRIMARY KEY,
         value INTEGER NOT NULL)""",
    # 发行树整批提交的幂等台账：idem_key 唯一，seq 为整批递增发行序号
    """CREATE TABLE IF NOT EXISTS tree_batches(
         idem_key      TEXT PRIMARY KEY,
         seq           INTEGER NOT NULL UNIQUE,
         params_hash   TEXT NOT NULL,
         request_json  TEXT NOT NULL,
         response_json TEXT NOT NULL,
         created_at    INTEGER NOT NULL)""",
    # 当前发行树：相对路径 -> 已定稿未退役制品号
    """CREATE TABLE IF NOT EXISTS tree_entries(
         path        TEXT PRIMARY KEY,
         artifact_no INTEGER NOT NULL,
         seq         INTEGER NOT NULL,
         created_at  INTEGER NOT NULL,
         updated_at  INTEGER NOT NULL)""",
    "CREATE INDEX IF NOT EXISTS idx_tree_entries_art ON tree_entries(artifact_no)",
    # 快照：定格创建时刻的发行序号
    """CREATE TABLE IF NOT EXISTS snapshots(
         snapshot_no INTEGER PRIMARY KEY,
         seq         INTEGER NOT NULL,
         note        TEXT,
         created_at  INTEGER NOT NULL,
         closed      INTEGER NOT NULL DEFAULT 0,
         closed_at   INTEGER)""",
    # 快照定格的路径映射（只读；关闭后拒新读，压实可清理其条目）
    """CREATE TABLE IF NOT EXISTS snapshot_entries(
         snapshot_no INTEGER NOT NULL,
         path        TEXT NOT NULL,
         artifact_no INTEGER NOT NULL,
         sha256      TEXT NOT NULL,
         size        INTEGER NOT NULL,
         PRIMARY KEY(snapshot_no, path))""",
    "CREATE INDEX IF NOT EXISTS idx_snapshot_entries_art ON snapshot_entries(artifact_no)",
    # 库级元数据（如切流后主库指针，供 web 重启恢复）
    """CREATE TABLE IF NOT EXISTS meta(
         key   TEXT PRIMARY KEY,
         value TEXT NOT NULL)""",
]

# 仅清理这些明确的临时后缀/前缀；SQLite 自身的 -wal/-shm/-journal 绝不删除。
TEMP_SUFFIXES = (".tmp", ".temp", ".part", ".download", ".compact-tmp")
TEMP_MARKERS = ("etilqs_",)


def db_dir():
    return os.path.dirname(os.path.abspath(DB_PATH)) or "."


def list_dir_files(directory):
    out = []
    total = 0
    try:
        with os.scandir(directory) as it:
            for e in it:
                try:
                    if e.is_file(follow_symlinks=False):
                        st = e.stat(follow_symlinks=False)
                        out.append({"name": e.name, "size": st.st_size})
                        total += st.st_size
                except OSError:
                    pass
    except OSError:
        pass
    return out, total


def cleanup_temp_files(directory=None):
    """删除强杀可能留下的本服务临时文件，返回被删文件名列表。"""
    directory = directory or db_dir()
    removed = []
    try:
        names = os.listdir(directory)
    except OSError:
        return removed
    for name in names:
        low = name.lower()
        is_temp = low.endswith(TEMP_SUFFIXES) or any(
            low.startswith(m) for m in TEMP_MARKERS)
        if not is_temp:
            continue
        # 双保险：绝不碰主库及其 WAL/SHM/日志
        if name == DB_BASENAME or name.startswith(DB_BASENAME + "-"):
            continue
        full = os.path.join(directory, name)
        try:
            if os.path.isfile(full) or os.path.islink(full):
                os.remove(full)
                removed.append(name)
        except OSError:
            pass
    return removed


class Store:
    def __init__(self, path):
        self.path = path
        os.makedirs(os.path.dirname(path), exist_ok=True)
        # 启动先清残留临时文件（半写临时文件不参与任何已确认状态）
        cleanup_temp_files(os.path.dirname(path))
        self.conn = sqlite3.connect(path, check_same_thread=False)
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.execute("PRAGMA temp_store=MEMORY")
        for s in SCHEMA:
            self.conn.execute(s)
        self._migrate()
        self.conn.commit()
        # 打开后做一次被动检查点，让崩溃恢复后的 WAL 尽快归并
        try:
            self.conn.execute("PRAGMA wal_checkpoint(PASSIVE)")
        except sqlite3.Error:
            pass
        self.lock = threading.RLock()

    def _migrate(self):
        """对旧卷上的早期 schema 做幂等加列（全新卷无需）。"""
        cols = {r[1] for r in self.conn.execute("PRAGMA table_info(artifacts)")}
        if "retired" not in cols:
            self.conn.execute(
                "ALTER TABLE artifacts ADD COLUMN retired INTEGER NOT NULL DEFAULT 0")
        if "retired_at" not in cols:
            self.conn.execute(
                "ALTER TABLE artifacts ADD COLUMN retired_at INTEGER")

    def batch(self, statements):
        """在一个事务里执行多条语句；任何一条失败整体回滚。"""
        with self.lock:
            results = []
            try:
                self.conn.execute("BEGIN")
                for sql, params in statements:
                    cur = self.conn.execute(sql, params)
                    rows = [list(r) for r in cur.fetchall()] if cur.description else []
                    results.append({"rows": rows, "rowcount": cur.rowcount})
                self.conn.commit()
                return {"ok": True, "results": results}
            except Exception as e:  # 约束冲突等 -> 整体回滚并回报
                self.conn.rollback()
                return {"ok": False, "error": "%s: %s" % (type(e).__name__, e)}

    def stats(self):
        # 仅走文件系统，不碰 SQLite 连接/锁：状态轮询不会被压实（VACUUM）阻塞
        directory = db_dir()
        files, dir_bytes = list_dir_files(directory)
        return {"ok": True, "role": ROLE, "db_path": DB_PATH, "dir": directory,
                "dir_bytes": dir_bytes, "files": files}

    def compact(self):
        """压实：清临时文件 -> WAL 截断检查点 -> VACUUM 重建 -> 再检查点 -> 统计。"""
        with self.lock:
            removed = cleanup_temp_files(db_dir())
            self.conn.commit()
            self.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            try:
                before = self.conn.execute("PRAGMA page_count").fetchone()[0]
            except Exception:
                before = None
            # VACUUM 不能在事务内执行；上面已 commit，且锁保证没有 /exec 在途
            self.conn.execute("VACUUM")
            self.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            self.conn.commit()
            files, dir_bytes = list_dir_files(db_dir())
            pc = self.conn.execute("PRAGMA page_count").fetchone()[0]
            ps = self.conn.execute("PRAGMA page_size").fetchone()[0]
            return {"ok": True, "role": ROLE, "compacted": True,
                    "removed_temp": removed, "dir_bytes": dir_bytes,
                    "files": files, "page_count": pc, "page_size": ps,
                    "db_logical_bytes": pc * ps,
                    "pages_before": before}


STORE = None


def get_store():
    global STORE
    if STORE is None:
        STORE = Store(DB_PATH)
    return STORE


def enc(v):
    if isinstance(v, (bytes, bytearray, memoryview)):
        return {"__blob__": base64.b64encode(bytes(v)).decode("ascii")}
    return v


def dec(v):
    if isinstance(v, dict) and "__blob__" in v:
        return base64.b64decode(v["__blob__"])
    return v


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def _json(self, code, obj):
        body = json.dumps(obj).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = urlparse(self.path).path
        if path == "/health":
            self._json(200, {"ok": True, "role": ROLE})
        elif path == "/stats":
            try:
                self._json(200, get_store().stats())
            except Exception as e:
                self._json(500, {"ok": False, "error": str(e)})
        elif path == "/":
            self._json(200, {"service": "artifact-store", "role": ROLE, "db": DB_PATH})
        else:
            self._json(404, {"error": "not found"})

    def do_POST(self):
        path = urlparse(self.path).path
        if path in ("/compact", "/maintain/compact", "/vacuum"):
            try:
                self._json(200, get_store().compact())
            except Exception as e:
                import traceback
                traceback.print_exc()
                self._json(500, {"ok": False, "error": "%s: %s" % (type(e).__name__, e)})
            return
        if path != "/exec":
            return self._json(404, {"error": "not found"})
        try:
            n = int(self.headers.get("Content-Length") or 0)
            req = json.loads(self.rfile.read(n) or b"{}")
            statements = [
                (st["sql"], [dec(p) for p in st.get("params", [])])
                for st in req.get("statements", [])
            ]
            result = get_store().batch(statements)
            if result.get("ok"):
                for res in result["results"]:
                    res["rows"] = [[enc(v) for v in row] for row in res["rows"]]
            self._json(200, result)
        except Exception as e:
            self._json(400, {"ok": False, "error": str(e)})


def main():
    get_store()
    srv = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    srv.daemon_threads = True
    print("[db-%s] listening on :%d, db=%s" % (ROLE, PORT, DB_PATH), flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
