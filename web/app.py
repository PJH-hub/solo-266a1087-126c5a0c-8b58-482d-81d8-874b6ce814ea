#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
制品分块仓 · 发行树 / 快照 / 退役 / 压实 网页服务（仅依赖 Python 标准库）。

在原「分块上传 + 换库切流 + 对账」能力之上新增：
  1. 发行树整批提交（POST /api/tree/batches）：带幂等号，整批把相对路径绑定到
     已定稿未退役制品，或下架路径/目录前缀；每接受一批发递增发行序号 seq。
     同号同参回原序号，同号异参 409；路径非法/重叠或制品不合整批 4xx 拒收、
     不占序号。前缀下架按段匹配（foo/ 不伤 foobar/ 兄弟前缀），且不挡新挂。
  2. 快照（POST /api/snapshots）：定格当前 seq 与路径映射；按前缀+游标依 UTF-8
     字节序分页查树/快照（path/artifact_no/size/sha256），并按路径取件。
     关快照后拒新读，已在途的取件流读完。
  3. 退役（POST /api/artifacts/{no}/retire）：被当前树或未关快照引用的在用制品
     禁退役（409）；退役后按号直读 404、禁再挂；未关快照旧路径仍可取件。
  4. 压实（POST /api/admin/compact）：清扫退役字节与已关快照条目后 VACUUM，
     使主库目录 <= 未退役制品字节*1.2 + 2MiB（无在途单/快照/取件时）。
  5. 持久化恢复：主库指针写 meta 表；重启（含切流停旧后挂原卷重启）按标记恢复
     主库与全部编号发生器，作废/退役/下架不复活，序号续增。

原接口（/api/orders*、/api/artifacts/{no}、/api/cutover、/api/status、
/api/reconcile）的请求/回执语义保持不变，切流引擎与对账沿用原设计并把新表
纳入全量拷贝与幂等回放。
"""
import base64
import hashlib
import http.client
import json
import math
import os
import re
import socket as _socket
import stat as _stat
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlparse

OLD_DB_URL = os.environ.get("OLD_DB_URL", "http://db-old:5001")
NEW_DB_URL = os.environ.get("NEW_DB_URL", "http://db-new:5001")
OLD_DB_CONTAINER = os.environ.get("OLD_DB_CONTAINER", "db-old")
AUTO_STOP_OLD_DB = os.environ.get("AUTO_STOP_OLD_DB", "1") != "0"
DOCKER_SOCK = os.environ.get("DOCKER_SOCK", "/var/run/docker.sock")
PORT = int(os.environ.get("PORT", "8080"))
MAX_CHUNK = 32 * 1024 * 1024
MAX_TOTAL_CHUNKS = 100000
MAX_PATH_BYTES = 1024
PAGE_LIMIT_DEFAULT = 100
PAGE_LIMIT_MAX = 1000
SPACE_OVERHEAD = 1.2
SPACE_RESERVE_BYTES = 2 * 1024 * 1024


def now_ms():
    return int(time.time() * 1000)


# ---------------------------------------------------------------- DB client
class DbError(Exception):
    pass


def _enc_param(p):
    if isinstance(p, (bytes, bytearray)):
        return {"__blob__": base64.b64encode(bytes(p)).decode("ascii")}
    return p


def db_exec(target, statements, timeout=15):
    """statements: [(sql, [params...]), ...]，单事务执行，返回 [{rows,rowcount}]"""
    url = (OLD_DB_URL if target == "old" else NEW_DB_URL) + "/exec"
    payload = {"statements": [
        {"sql": sql, "params": [_enc_param(p) for p in params]}
        for sql, params in statements
    ]}
    req = urllib.request.Request(
        url, data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            resp = json.loads(r.read())
    except (urllib.error.URLError, OSError) as e:
        raise DbError("db %s unreachable: %s" % (target, e))
    if not resp.get("ok"):
        raise DbError("db %s: %s" % (target, resp.get("error", "unknown")))
    out = []
    for res in resp["results"]:
        rows = []
        for row in res["rows"]:
            rows.append([
                base64.b64decode(v["__blob__"]) if isinstance(v, dict) and "__blob__" in v else v
                for v in row
            ])
        out.append({"rows": rows, "rowcount": res["rowcount"]})
    return out


def db_one(target, sql, params=(), timeout=15):
    return db_exec(target, [(sql, list(params))], timeout=timeout)[0]["rows"]


def db_get_json(target, path, timeout=5):
    url = (OLD_DB_URL if target == "old" else NEW_DB_URL) + path
    try:
        with urllib.request.urlopen(url, timeout=timeout) as r:
            return json.loads(r.read())
    except Exception:
        return None


def db_compact(target, timeout=600):
    # 压实是 DB 服务上的 POST /compact（VACUUM 不能放在 /exec 事务里）
    url = (OLD_DB_URL if target == "old" else NEW_DB_URL) + "/compact"
    req = urllib.request.Request(url, data=b"{}",
                                headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.loads(r.read())
    except urllib.error.HTTPError as e:
        try:
            return json.loads(e.read())
        except Exception:
            return None
    except Exception:
        return None


def db_health(url, timeout=2):
    try:
        with urllib.request.urlopen(url + "/health", timeout=timeout) as r:
            return r.status == 200
    except Exception:
        return False


# ---------------------------------------------------------------- 业务操作 -> SQL（主库执行与备库回放共用）
UPSERT_COUNTER = ("INSERT INTO counters(name,value) VALUES(?,?) "
                  "ON CONFLICT(name) DO UPDATE SET value=MAX(value,excluded.value)")

PREFIX_DELETE_SQL = (
    "DELETE FROM tree_entries WHERE CAST(path AS BLOB) >= CAST(? AS BLOB) "
    "AND CAST(path AS BLOB) < CAST(? AS BLOB)")


def op_statements(op):
    """把一条已接受的业务操作翻译成幂等/单调的 SQL 序列。"""
    t = op["type"]
    if t == "create":
        return [
            ("INSERT OR IGNORE INTO orders"
             "(upload_no,idem_key,total_chunks,sha256,status,artifact_no,created_at,updated_at)"
             " VALUES(?,?,?,?,'open',NULL,?,?)",
             [op["upload_no"], op["idem_key"], op["total_chunks"], op["sha256"],
              op["created_at"], op["created_at"]]),
            (UPSERT_COUNTER, ["upload_no", op["upload_no"]]),
        ]
    if t == "chunk":
        return [
            ("INSERT OR IGNORE INTO chunks(upload_no,chunk_index,data,sha256,size,received_at)"
             " VALUES(?,?,?,?,?,?)",
             [op["upload_no"], op["index"], op["data"], op["sha256"], op["size"], op["received_at"]]),
        ]
    if t == "void":
        return [
            ("UPDATE orders SET status='voided',updated_at=? WHERE upload_no=? AND status='open'",
             [op["ts"], op["upload_no"]]),
        ]
    if t == "finalize":
        return [
            ("UPDATE orders SET status='finalized',artifact_no=?,updated_at=?"
             " WHERE upload_no=? AND status='open'",
             [op["artifact_no"], op["ts"], op["upload_no"]]),
            ("INSERT OR IGNORE INTO artifacts(artifact_no,upload_no,sha256,size,data,created_at,"
             "retired,retired_at) VALUES(?,?,?,?,?,?,0,NULL)",
             [op["artifact_no"], op["upload_no"], op["sha256"], op["size"], op["data"], op["ts"]]),
            (UPSERT_COUNTER, ["artifact_no", op["artifact_no"]]),
        ]
    if t == "tree_batch":
        stmts = [
            ("INSERT OR IGNORE INTO tree_batches"
             "(idem_key,seq,params_hash,request_json,response_json,created_at)"
             " VALUES(?,?,?,?,?,?)",
             [op["idem_key"], op["seq"], op["params_hash"], op["request_json"],
              op["response_json"], op["ts"]]),
        ]
        for b in op["binds"]:
            stmts.append((
                "INSERT INTO tree_entries(path,artifact_no,seq,created_at,updated_at)"
                " VALUES(?,?,?,?,?) ON CONFLICT(path) DO UPDATE SET"
                " artifact_no=excluded.artifact_no, seq=excluded.seq,"
                " updated_at=excluded.updated_at",
                [b["path"], b["artifact_no"], op["seq"], op["ts"], op["ts"]]))
        for p in op["unlinks"]:
            stmts.append(("DELETE FROM tree_entries WHERE path=?", [p]))
        for d in op["prefixes"]:
            lo, hi = prefix_byte_range(d)
            stmts.append((PREFIX_DELETE_SQL, [lo, hi]))
        stmts.append((UPSERT_COUNTER, ["tree_seq", op["seq"]]))
        return stmts
    if t == "snapshot_create":
        return [
            ("INSERT OR IGNORE INTO snapshots(snapshot_no,seq,note,created_at,closed,closed_at)"
             " VALUES(?,?,?,?,0,NULL)",
             [op["snapshot_no"], op["seq"], op.get("note"), op["ts"]]),
            ("INSERT OR IGNORE INTO snapshot_entries(snapshot_no,path,artifact_no,sha256,size)"
             " SELECT ?, t.path, t.artifact_no, a.sha256, a.size"
             " FROM tree_entries t JOIN artifacts a ON a.artifact_no=t.artifact_no",
             [op["snapshot_no"]]),
            (UPSERT_COUNTER, ["snapshot_no", op["snapshot_no"]]),
        ]
    if t == "snapshot_close":
        return [
            ("UPDATE snapshots SET closed=1,closed_at=? WHERE snapshot_no=? AND closed=0",
             [op["ts"], op["snapshot_no"]]),
        ]
    if t == "artifact_retire":
        return [
            ("UPDATE artifacts SET retired=1,retired_at=?,data=NULL"
             " WHERE artifact_no=? AND retired=0",
             [op["ts"], op["artifact_no"]]),
        ]
    raise ValueError("bad op " + t)


# ---------------------------------------------------------------- 路径/批次规范化
def prefix_byte_range(norm_prefix):
    """规范化目录前缀（以 '/' 结尾）对应的 UTF-8 字节半开区间 [lo, hi)。"""
    pb = norm_prefix.encode("utf-8")
    lo = pb
    hi = pb[:-1] + bytes([pb[-1] + 1])
    return lo, hi


def validate_file_path(p):
    if not isinstance(p, str):
        raise ApiError(400, "path must be a string")
    if not p:
        raise ApiError(400, "path must be non-empty")
    try:
        raw = p.encode("utf-8")
    except UnicodeEncodeError:
        raise ApiError(400, "path is not valid UTF-8")
    if len(raw) > MAX_PATH_BYTES:
        raise ApiError(400, "path too long (>%d bytes)" % MAX_PATH_BYTES)
    if "\x00" in p or any(ord(c) < 0x20 or ord(c) == 0x7f for c in p):
        raise ApiError(400, "path contains control characters")
    if "\\" in p:
        raise ApiError(400, "path must use '/' separators, backslash is not allowed")
    if p.startswith("/") or p.endswith("/"):
        raise ApiError(400, "relative file path must not start/end with '/'")
    segs = p.split("/")
    if any(s == "" for s in segs):
        raise ApiError(400, "path contains empty segment (double slash)")
    if any(s in (".", "..") for s in segs):
        raise ApiError(400, "path must not contain '.' or '..' segments")
    return p


def validate_prefix(p):
    """目录前缀：相对、段合法；允许且规范化为以 '/' 结尾。"""
    if not isinstance(p, str):
        raise ApiError(400, "prefix must be a string")
    if not p:
        raise ApiError(400, "prefix must be non-empty")
    try:
        raw = p.encode("utf-8")
    except UnicodeEncodeError:
        raise ApiError(400, "prefix is not valid UTF-8")
    if len(raw) > MAX_PATH_BYTES:
        raise ApiError(400, "prefix too long (>%d bytes)" % MAX_PATH_BYTES)
    if "\x00" in p or any(ord(c) < 0x20 or ord(c) == 0x7f for c in p):
        raise ApiError(400, "prefix contains control characters")
    if "\\" in p:
        raise ApiError(400, "prefix must use '/' separators, backslash is not allowed")
    if p.startswith("/"):
        raise ApiError(400, "prefix must be relative (no leading '/')")
    body = p[:-1] if p.endswith("/") else p
    segs = body.split("/")
    if any(s == "" for s in segs):
        raise ApiError(400, "prefix contains empty segment")
    if any(s in (".", "..") for s in segs):
        raise ApiError(400, "prefix must not contain '.' or '..' segments")
    return body + "/"


def parse_artifact_no(v):
    if isinstance(v, bool):
        raise ApiError(400, "artifact_no must be a positive integer")
    if isinstance(v, int):
        n = v
    elif isinstance(v, str) and re.fullmatch(r"\d{1,12}", v.strip()):
        n = int(v.strip())
    else:
        raise ApiError(400, "artifact_no must be a positive integer")
    if n < 1:
        raise ApiError(400, "artifact_no must be >= 1")
    return n


BIND_ACTIONS = {"bind", "mount", "put", "publish", "add", "link", "attach", "set",
                "release", "upsert", "map", "mapping", "assign", "fill"}
DEL_ACTIONS = {"unlink", "remove", "delete", "delist", "undeploy", "drop", "rm",
               "unmount", "unbind", "clear", "revoke"}
PREFIX_ACTIONS = {"remove_prefix", "unprefix", "delist_prefix", "remove_dir",
                  "rmdir", "clear_prefix", "prefix_remove", "delist_dir"}
ART_KEYS = ("artifact_no", "artifact_id", "artifactNo", "artifact_number",
            "artifactNumber", "art_no", "art_id", "artifact", "art", "no")
PATH_KEYS = ("path", "file_path", "filepath", "relative_path", "rel_path",
             "name", "key", "target", "file")
PREFIX_KEYS = ("prefix", "dir_prefix", "directory_prefix", "dir", "directory", "folder")


def _first_dict_key(d, keys):
    for k in keys:
        if k in d and d[k] is not None:
            return d[k]
    return None


def parse_batch_item(item):
    """把一个批内条目归一为 ('bind',path,art) / ('unlink',path) / ('prefix',norm)。"""
    if isinstance(item, str):
        return ("prefix", validate_prefix(item)) if item.endswith("/") else \
               ("unlink", validate_file_path(item))
    if not isinstance(item, dict):
        raise ApiError(400, "batch item must be an object or string")
    action = str(_first_dict_key(item, ("action", "op", "type", "method", "kind")) or "").strip().lower()
    p = _first_dict_key(item, PATH_KEYS)
    pref = _first_dict_key(item, PREFIX_KEYS)
    art = _first_dict_key(item, ART_KEYS)
    prefix_flag = item.get("is_prefix") is True or item.get("prefix_only") is True
    if action in PREFIX_ACTIONS:
        return ("prefix", validate_prefix(pref if isinstance(pref, str) else p))
    if isinstance(pref, str) and pref:
        return ("prefix", validate_prefix(pref))
    if action in DEL_ACTIONS:
        if prefix_flag and isinstance(p, str):
            return ("prefix", validate_prefix(p))
        if isinstance(p, str) and p.endswith("/"):
            return ("prefix", validate_prefix(p))
        return ("unlink", validate_file_path(p))
    if art is not None and str(art).strip() != "":
        return ("bind", validate_file_path(p), parse_artifact_no(art))
    if action in BIND_ACTIONS:
        raise ApiError(400, "bind item is missing artifact_no")
    # 无动作、无制品号：带 '/' 结尾按前缀下架，否则按精确路径下架
    if isinstance(p, str) and p:
        if p.endswith("/") or prefix_flag:
            return ("prefix", validate_prefix(p))
        return ("unlink", validate_file_path(p))
    raise ApiError(400, "cannot parse batch item: %r" % (item,))


IDEM_KEYS = ("idem_key", "idempotency_key", "idempotencyKey", "idemKey", "idem",
             "idem_no", "idempotency_no", "request_id", "batch_key", "idempotency")


def normalize_batch(body, header_key=None):
    """返回 (idem_key, normalized)；normalized 含 binds/unlinks/prefixes/hash。"""
    if isinstance(body, list):
        body = {"items": body}
    if not isinstance(body, dict):
        raise ApiError(400, "batch body must be a JSON object")
    key = None
    for k in IDEM_KEYS:
        v = body.get(k)
        if isinstance(v, str) and v.strip():
            key = v.strip()
            break
    if not key and isinstance(header_key, str) and header_key.strip():
        key = header_key.strip()
    if not key or len(key) > 200:
        raise ApiError(400, "idem_key must be a non-empty string (<=200 chars)")

    binds = {}          # path -> artifact_no（同路径同制品去重，异制品冲突）
    unlinks = set()
    prefixes = set()
    parse_errors = []

    def consume(item):
        kind, *rest = parse_batch_item(item)
        if kind == "bind":
            p, a = rest
            if p in binds and binds[p] != a:
                raise ApiError(422, "batch rejected: path %r bound to multiple artifacts" % p)
            binds[p] = a
        elif kind == "unlink":
            unlinks.add(rest[0])
        else:
            prefixes.add(rest[0])

    list_keys = ("bindings", "binds", "mounts", "mount", "put", "publishes",
                 "unlinks", "unlink", "delist", "removals", "deletions",
                 "remove", "prefixes", "remove_prefixes", "dir_prefixes",
                 "prefix_removals", "items", "ops", "operations", "changes",
                 "entries", "tree", "rows", "commands")
    for lk in list_keys:
        v = body.get(lk)
        if isinstance(v, list):
            for it in v:
                try:
                    consume(it)
                except ApiError:
                    raise
                except Exception as e:
                    parse_errors.append(str(e))
    # 并行数组：paths + artifact_nos -> 绑定；只有 paths -> 精确下架
    paths = body.get("paths")
    if isinstance(paths, list) and paths:
        arts = body.get("artifact_nos", body.get("artifact_numbers", body.get("artifact_no_list")))
        if isinstance(arts, list) and len(arts) == len(paths) and \
                all(isinstance(a, int) and not isinstance(a, bool) for a in arts):
            for p, a in zip(paths, arts):
                consume({"path": p, "artifact_no": a})
        else:
            for p in paths:
                consume(p)
    # 单条对象本身就是一个绑定/下架
    if not binds and not unlinks and not prefixes and isinstance(body.get("path"), str):
        consume(body)

    if parse_errors and not (binds or unlinks or prefixes):
        raise ApiError(400, "invalid batch items: %s" % "; ".join(parse_errors[:5]))
    if not (binds or unlinks or prefixes):
        raise ApiError(400, "batch contains no bindings or delist targets")

    targets = [("f", tuple(p.split("/")), p) for p in binds]
    targets += [("f", tuple(p.split("/")), p) for p in unlinks]
    targets += [("d", tuple(d[:-1].split("/")), d) for d in prefixes]
    _check_overlaps(targets)

    canonical = json.dumps(
        {"binds": sorted(binds.items()), "unlinks": sorted(unlinks),
         "prefixes": sorted(prefixes)}, sort_keys=True, ensure_ascii=False,
        separators=(",", ":"))
    params_hash = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    norm = {"binds": [{"path": p, "artifact_no": a} for p, a in sorted(binds.items())],
            "unlinks": sorted(unlinks), "prefixes": sorted(prefixes),
            "hash": params_hash, "canonical": canonical}
    return key, norm


def _prefix_relation(a, b):
    """段元组 a 是否是 b 的前缀（含相等）。"""
    return len(a) <= len(b) and a[:len(a)] == b[:len(a)]


def _check_overlaps(targets):
    """targets: [(kind 'f'|'d', segments tuple, raw)]；非法重叠整批拒收。"""
    for i in range(len(targets)):
        ki, si, ri = targets[i]
        for j in range(i + 1, len(targets)):
            kj, sj, rj = targets[j]
            overlap = False
            if ki == "f" and kj == "f":
                overlap = _prefix_relation(si, sj) or _prefix_relation(sj, si)
            elif ki == "d" and kj == "d":
                overlap = _prefix_relation(si, sj) or _prefix_relation(sj, si)
            elif ki == "f" and kj == "d":
                # 精确路径落在目录前缀之内（严格后代）才重叠；文件 a 与目录前缀 a/ 不相交
                overlap = len(si) > len(sj) and si[:len(sj)] == sj
            else:
                overlap = len(sj) > len(si) and sj[:len(si)] == si
            if overlap:
                raise ApiError(
                    422, "batch rejected: illegal overlapping paths %r and %r" % (ri, rj),
                    overlaps=[{"a": ri, "b": rj}])


# ---------------------------------------------------------------- 全局状态
class S:
    lock = threading.RLock()          # 单把大锁：保证主库读写与日志追加/翻转的原子性
    ready = False
    primary = "old"                   # 当前主库：old -> new（重启后按 meta 标记恢复）
    migrating = False                 # 切流期间为 True（写操作追加操作日志）
    op_log = []                       # 切流期间的增量操作日志
    next_upload_no = 1                # 上传单号发生器（单点分配，跨库连续）
    next_artifact_no = 1              # 制品号发生器（单点分配，跨库连续）
    next_tree_seq = 1                 # 发行序号发生器（每接受一批 +1）
    next_snapshot_no = 1              # 快照号发生器
    cutover = {"state": "idle", "started_at": None, "finished_at": None,
               "duration_ms": None, "copied_rows": 0, "replayed_ops": 0, "error": None}
    events = []                       # [ [ts_ms, msg], ... ]
    reconcile = None                  # 最近一次对账结果
    old_reachable = None
    new_reachable = None
    old_db_note = None
    last_compact = None               # 最近一次压实结果


def event(msg):
    with S.lock:
        S.events.append([now_ms(), msg])
        del S.events[:-200]
    print("[event] %s" % msg, flush=True)


class ApiError(Exception):
    def __init__(self, code, msg, **extra):
        super().__init__(msg)
        self.code = code
        self.msg = msg
        self.extra = extra


def apply_op(op):
    """已校验通过的操作：落当前主库；切流期间追加操作日志供回放。须在 S.lock 内调用。"""
    res = db_exec(S.primary, op_statements(op))
    if S.migrating:
        S.op_log.append(op)
    return res


# ---------------------------------------------------------------- 原业务接口（保持兼容）
def h_create(body):
    key = body.get("idem_key")
    total = body.get("total_chunks")
    sha = body.get("sha256")
    if not isinstance(key, str) or not key or len(key) > 200:
        raise ApiError(400, "idem_key must be a non-empty string (<=200 chars)")
    if not isinstance(total, int) or isinstance(total, bool) or not (1 <= total <= MAX_TOTAL_CHUNKS):
        raise ApiError(400, "total_chunks must be an int in [1,%d]" % MAX_TOTAL_CHUNKS)
    if not isinstance(sha, str) or not re.fullmatch(r"[0-9a-fA-F]{64}", sha):
        raise ApiError(400, "sha256 must be 64 hex chars")
    sha = sha.lower()
    with S.lock:
        rows = db_one(S.primary, "SELECT upload_no,total_chunks,sha256,status,created_at"
                                 " FROM orders WHERE idem_key=?", [key])
        if rows:
            no2, t2, s2, st2, ca2 = rows[0]
            if t2 == total and s2 == sha:
                # 同号同参 -> 回原号（幂等）
                return 200, {"upload_no": no2, "idem_key": key, "total_chunks": t2,
                             "sha256": s2, "status": st2, "created_at": ca2}
            # 同号异参 -> 冲突
            raise ApiError(409, "idem_key conflict: same key with different params",
                           existing={"upload_no": no2, "total_chunks": t2, "sha256": s2})
        no = S.next_upload_no
        ts = now_ms()
        op = {"type": "create", "upload_no": no, "idem_key": key,
              "total_chunks": total, "sha256": sha, "created_at": ts}
        apply_op(op)
        S.next_upload_no += 1
        return 201, {"upload_no": no, "idem_key": key, "total_chunks": total,
                      "sha256": sha, "status": "open", "created_at": ts}


def h_upload_chunk(no, body):
    idx = body.get("index")
    b64 = body.get("data_b64")
    if not isinstance(idx, int) or isinstance(idx, bool):
        raise ApiError(400, "index must be an int (0-based)")
    if not isinstance(b64, str):
        raise ApiError(400, "data_b64 must be base64 string")
    try:
        data = base64.b64decode(b64, validate=True)
    except Exception:
        raise ApiError(400, "data_b64 is not valid base64")
    if len(data) == 0:
        raise ApiError(400, "chunk must be non-empty")
    if len(data) > MAX_CHUNK:
        raise ApiError(400, "chunk too large")
    with S.lock:
        orows = db_one(S.primary, "SELECT total_chunks,status FROM orders WHERE upload_no=?", [no])
        if not orows:
            raise ApiError(404, "order not found")
        total, status = orows[0]
        if idx < 0 or idx >= total:
            raise ApiError(400, "chunk index out of range [0,%d)" % total)
        ex = db_one(S.primary, "SELECT data,sha256,size,received_at FROM chunks"
                               " WHERE upload_no=? AND chunk_index=?", [no, idx])
        csha = hashlib.sha256(data).hexdigest()
        if ex:
            d, s, sz, ra = ex[0]
            same_bytes = (d == data)
            # 压实可能已回收定稿/作废单的块字节（data 为空）：凭保留的 SHA-256/大小
            # 认定同块原样重传，回执逐字段不变；异字节仍走 409 且留原回执。
            if not same_bytes and (d is None or len(d) == 0) \
                    and s == csha and sz == len(data):
                same_bytes = True
            if same_bytes:
                # 同块原样重传 -> 回原回执
                return 200, {"upload_no": no, "chunk_index": idx, "size": sz,
                             "sha256": s, "received_at": ra}
            # 异字节 -> 冲突，留原块
            raise ApiError(409, "chunk conflict: different bytes, original kept",
                           original={"sha256": s, "size": sz, "received_at": ra})
        if status == "voided":
            raise ApiError(409, "order voided: chunk rejected")
        if status == "finalized":
            raise ApiError(409, "order finalized: chunk rejected")
        ts = now_ms()
        op = {"type": "chunk", "upload_no": no, "index": idx, "data": data,
              "sha256": csha, "size": len(data), "received_at": ts}
        apply_op(op)
        return 201, {"upload_no": no, "chunk_index": idx, "size": len(data),
                     "sha256": csha, "received_at": ts}


def h_void(no):
    with S.lock:
        rows = db_one(S.primary, "SELECT status,updated_at FROM orders WHERE upload_no=?", [no])
        if not rows:
            raise ApiError(404, "order not found")
        st, ua = rows[0]
        if st == "finalized":
            raise ApiError(409, "order finalized: cannot void")
        if st == "voided":
            return 200, {"upload_no": no, "status": "voided", "updated_at": ua}
        ts = now_ms()
        apply_op({"type": "void", "upload_no": no, "ts": ts})
        return 200, {"upload_no": no, "status": "voided", "updated_at": ts}


def h_finalize(no):
    with S.lock:
        rows = db_one(S.primary, "SELECT total_chunks,sha256,status,artifact_no"
                                 " FROM orders WHERE upload_no=?", [no])
        if not rows:
            raise ApiError(404, "order not found")
        total, sha, st, art = rows[0]
        if st == "finalized":
            # 重提 -> 回原制品号
            arows = db_one(S.primary, "SELECT sha256,size FROM artifacts WHERE artifact_no=?", [art])
            return 200, {"upload_no": no, "artifact_no": art, "sha256": arows[0][0],
                         "size": arows[0][1], "status": "finalized"}
        if st == "voided":
            raise ApiError(409, "order voided: cannot finalize")
        ch = db_one(S.primary, "SELECT chunk_index,data FROM chunks"
                               " WHERE upload_no=? ORDER BY chunk_index", [no])
        if len(ch) < total:
            raise ApiError(409, "order incomplete", received=len(ch), total=total)
        data = b"".join(r[1] for r in ch)
        actual = hashlib.sha256(data).hexdigest()
        if actual != sha:
            raise ApiError(422, "sha256 mismatch", declared=sha, actual=actual)
        ano = S.next_artifact_no
        ts = now_ms()
        apply_op({"type": "finalize", "upload_no": no, "artifact_no": ano,
                  "sha256": sha, "size": len(data), "data": data, "ts": ts})
        S.next_artifact_no += 1
        return 200, {"upload_no": no, "artifact_no": ano, "sha256": sha,
                     "size": len(data), "status": "finalized"}


def h_order_info(no):
    with S.lock:
        rows = db_one(S.primary, "SELECT idem_key,total_chunks,sha256,status,artifact_no,"
                                 "created_at,updated_at FROM orders WHERE upload_no=?", [no])
        if not rows:
            raise ApiError(404, "order not found")
        key, total, sha, st, art, ca, ua = rows[0]
        rc = db_one(S.primary, "SELECT COUNT(*) FROM chunks WHERE upload_no=?", [no])[0][0]
        return 200, {"upload_no": no, "idem_key": key, "total_chunks": total, "sha256": sha,
                     "status": st, "artifact_no": art, "received_chunks": rc,
                     "created_at": ca, "updated_at": ua}


def h_artifact_info(no):
    with S.lock:
        rows = db_one(S.primary, "SELECT upload_no,sha256,size,created_at,retired,retired_at"
                                 " FROM artifacts WHERE artifact_no=?", [no])
        if not rows:
            raise ApiError(404, "artifact not found")
        up, sha, sz, ca, retired, rat = rows[0]
        return 200, {"artifact_no": no, "upload_no": up, "sha256": sha, "size": sz,
                     "created_at": ca, "retired": bool(retired),
                     "status": "retired" if retired else "active", "retired_at": rat}


def h_download(no):
    with S.lock:
        rows = db_one(S.primary, "SELECT data,sha256,size,retired FROM artifacts"
                                 " WHERE artifact_no=?", [no])
        if not rows:
            raise ApiError(404, "artifact not found")
        data, sha, sz, retired = rows[0]
        if retired or data is None:
            # 退役后按号直读一律 404（墓碑行仍保留编号与元数据）
            raise ApiError(404, "artifact #%d retired" % no)
        return (data, {"X-Artifact-No": str(no), "X-Artifact-Sha256": sha,
                       "X-Artifact-Size": str(sz),
                       "Content-Disposition": 'attachment; filename="artifact-%d.bin"' % no})


# ---------------------------------------------------------------- 发行树：整批提交
def _batch_public(b, replay=False):
    return {
        "ok": True,
        "idem_key": b["idem_key"],
        "seq": b["seq"],
        "sequence": b["seq"],
        "seq_no": b["seq"],
        "release_seq": b["seq"],
        "release_no": b["seq"],
        "tree_seq": b["seq"],
        "batch_seq": b["seq"],
        "idempotent": bool(replay),
        "replayed": bool(replay),
        "status": "accepted",
        "bindings": len(b["binds"]),
        "bound": len(b["binds"]),
        "unlinked_paths": len(b["unlinks"]),
        "removed_paths": len(b["unlinks"]),
        "delisted_prefixes": len(b["prefixes"]),
        "removed_prefixes": len(b["prefixes"]),
        "counts": {"bindings": len(b["binds"]), "unlinks": len(b["unlinks"]),
                   "prefixes": len(b["prefixes"])},
        "applied": {"bindings": b["binds"], "unlinks": b["unlinks"], "prefixes": b["prefixes"]},
    }


def h_tree_batch(body, header_key=None):
    key, norm = normalize_batch(body, header_key)
    with S.lock:
        existing = db_one(S.primary, "SELECT seq,params_hash,response_json"
                                     " FROM tree_batches WHERE idem_key=?", [key])
        if existing:
            seq2, hash2, resp_json = existing[0]
            if hash2 != norm["hash"]:
                raise ApiError(409, "idem_key conflict: same idempotency key with different batch params",
                               existing={"seq": seq2, "sequence": seq2, "release_seq": seq2})
            try:
                resp = json.loads(resp_json)
            except Exception:
                resp = _batch_public({"idem_key": key, "seq": seq2, **norm}, replay=True)
            resp["idempotent"] = True
            resp["replayed"] = True
            return 200, resp
        # 制品合规：必须存在且未退役（定稿制品只可能由 finalize 产生）
        bad = []
        for bnd in norm["binds"]:
            an = bnd["artifact_no"]
            rows = db_one(S.primary, "SELECT retired FROM artifacts WHERE artifact_no=?", [an])
            if not rows:
                bad.append({"path": bnd["path"], "artifact_no": an,
                            "reason": "artifact not found (not finalized)"})
            elif rows[0][0]:
                bad.append({"path": bnd["path"], "artifact_no": an, "reason": "artifact retired"})
        if bad:
            # 整批拒收：尚未分配 seq、尚未写任何行 -> 不占号
            raise ApiError(422, "batch rejected: one or more artifacts are not finalized/active",
                           errors=bad, rejected=bad)
        seq = S.next_tree_seq
        ts = now_ms()
        pub = _batch_public({"idem_key": key, "seq": seq, **norm})
        op = {"type": "tree_batch", "idem_key": key, "seq": seq,
              "params_hash": norm["hash"], "request_json": norm["canonical"],
              "response_json": json.dumps(pub, ensure_ascii=False),
              "binds": norm["binds"], "unlinks": norm["unlinks"],
              "prefixes": norm["prefixes"], "ts": ts}
        apply_op(op)
        S.next_tree_seq += 1
        event("发行批 #%d 接受（幂等号 %s）：绑定 %d 路径 / 下架 %d 路径 / 前缀 %d"
              % (seq, key[:24], len(norm["binds"]), len(norm["unlinks"]), len(norm["prefixes"])))
        return 201, pub


# ---------------------------------------------------------------- 发行树/快照：分页与取件
def decode_cursor(cursor):
    if cursor is None:
        return None
    if not isinstance(cursor, str) or cursor == "":
        return None
    if cursor.startswith("b64:"):
        token = cursor[4:]
        try:
            pad = "=" * (-len(token) % 4)
            return base64.urlsafe_b64decode(token + pad).decode("utf-8")
        except Exception:
            return None
    # 兼容直接以最后路径作为游标的客户端
    return cursor


def encode_cursor(path):
    return "b64:" + base64.urlsafe_b64encode(path.encode("utf-8")).decode("ascii").rstrip("=")


def parse_page_params(qs):
    prefix = None
    for k in ("prefix", "path_prefix", "pathPrefix", "dir", "directory", "pre"):
        if qs.get(k):
            prefix = qs[k][0]
            break
    cursor = None
    for k in ("cursor", "next_cursor", "nextCursor", "after", "start_after"):
        if qs.get(k):
            cursor = qs[k][0]
            break
    limit = PAGE_LIMIT_DEFAULT
    for k in ("limit", "page_size", "pageSize", "per_page", "count", "max", "size"):
        if qs.get(k):
            try:
                n = int(qs[k][0])
                if n > 0:
                    limit = min(n, PAGE_LIMIT_MAX)
                break
            except (TypeError, ValueError):
                continue
    offset = None
    if qs.get("offset"):
        try:
            offset = max(0, int(qs["offset"][0]))
        except (TypeError, ValueError):
            offset = None
    return prefix, cursor, limit, offset


def _entry_obj(r):
    p, a, sz, sha = r
    return {"path": p, "artifact_no": a, "size": sz, "sha256": sha,
            "artifact": a, "artifact_no_int": a, "sha": sha, "bytes": sz}


def query_tree_page(source, qs):
    """source: ('tree',) 或 ('snapshot', no)。返回分页信封。调用方持 S.lock。"""
    prefix, cursor, limit, offset = parse_page_params(qs)
    if source[0] == "snapshot":
        snap_no = source[1]
        srows = db_one(S.primary, "SELECT seq,closed FROM snapshots WHERE snapshot_no=?", [snap_no])
        if not srows:
            raise ApiError(404, "snapshot not found")
        seq, closed = srows[0]
        if closed:
            raise ApiError(409, "snapshot #%d is closed: new reads rejected" % snap_no,
                           snapshot_no=snap_no, closed=True)
        # 快照条目已定格 path/artifact_no/size/sha256
        base_from = "snapshot_entries"
        path_col = "path"
        scope_where = "snapshot_no=?"
        scope_args = [snap_no]
        scope_val = snap_no
        scope_seq = seq
    else:
        # 当前树：size/sha256 取自制品表（制品行永久保留，退役仅置标记并空字节）
        base_from = "tree_entries t JOIN artifacts a ON a.artifact_no=t.artifact_no"
        path_col = "t.path"
        scope_where = None
        scope_args = []
        scope_val = None
        scope_seq = S.next_tree_seq - 1

    where, args = [], list(scope_args)
    if scope_where:
        where.append(scope_where)
    if prefix:
        # listing 的 prefix 按字面 UTF-8 字节字符串前缀处理（与 ORDER BY 字节序一致）
        pb = prefix.encode("utf-8")
        lo, hi = pb, pb[:-1] + bytes([pb[-1] + 1])
        where.append("CAST(%s AS BLOB) >= CAST(? AS BLOB) AND CAST(%s AS BLOB) < CAST(? AS BLOB)"
                      % (path_col, path_col))
        args.extend([lo, hi])
    cur_path = decode_cursor(cursor)
    use_offset = offset is not None and cur_path is None
    if cur_path is not None:
        where.append("%s > ?" % path_col)
        args.append(cur_path)
    if source[0] == "snapshot":
        select_cols = "path,artifact_no,size,sha256"
    else:
        select_cols = "t.path,t.artifact_no,a.size,a.sha256"
    sql = "SELECT %s FROM %s" % (select_cols, base_from)
    if where:
        sql += " WHERE " + " AND ".join(where)
    sql += " ORDER BY %s COLLATE BINARY" % path_col
    if use_offset:
        sql += " LIMIT ? OFFSET ?"
        args.extend([limit, offset])
    else:
        sql += " LIMIT ?"
        args.append(limit + 1)
    rows = db_one(S.primary, sql, args)
    if use_offset:
        page = rows[:limit]
        has_more = len(rows) >= limit
        next_offset = (offset or 0) + len(page) if has_more else None
        next_cursor = None
    else:
        has_more = len(rows) > limit
        page = rows[:limit]
        last = page[-1][0] if page else None
        next_cursor = encode_cursor(last) if has_more and last is not None else None
        next_offset = None
    entries = [_entry_obj(r) for r in page]
    return {
        "ok": True,
        "source": source[0],
        "snapshot_no": scope_val,
        "seq": scope_seq,
        "release_seq": scope_seq,
        "prefix": prefix or "",
        "limit": limit,
        "count": len(entries),
        "entries": entries,
        "items": entries,
        "rows": entries,
        "list": entries,
        "has_more": has_more,
        "truncated": has_more,
        "cursor": next_cursor,
        "next_cursor": next_cursor,
        "nextCursor": next_cursor,
        "next": next_cursor,
        "next_path": page[-1][0] if page else None,
        "offset": offset,
        "next_offset": next_offset,
    }


def h_tree_query(qs):
    with S.lock:
        return 200, query_tree_page(("tree",), qs)


def h_snapshot_tree(snap_no, qs):
    with S.lock:
        return 200, query_tree_page(("snapshot", snap_no), qs)


def _fetch_path(source, path):
    """按路径取件；返回 (data, headers)。调用方持 S.lock。"""
    if not isinstance(path, str) or not path:
        raise ApiError(400, "query parameter 'path' is required")
    path = unquote(path)
    if source[0] == "snapshot":
        snap_no = source[1]
        srows = db_one(S.primary, "SELECT closed FROM snapshots WHERE snapshot_no=?", [snap_no])
        if not srows:
            raise ApiError(404, "snapshot not found")
        if srows[0][0]:
            raise ApiError(409, "snapshot #%d is closed: new reads rejected" % snap_no,
                           snapshot_no=snap_no, closed=True)
        er = db_one(S.primary, "SELECT artifact_no FROM snapshot_entries"
                               " WHERE snapshot_no=? AND path=?", [snap_no, path])
        if not er:
            raise ApiError(404, "path %r not in snapshot #%d" % (path, snap_no))
        an = er[0][0]
    else:
        er = db_one(S.primary, "SELECT artifact_no FROM tree_entries WHERE path=?", [path])
        if not er:
            raise ApiError(404, "path %r not in release tree" % path)
        an = er[0][0]
    rows = db_one(S.primary, "SELECT data,sha256,size,retired FROM artifacts WHERE artifact_no=?", [an])
    if not rows:
        raise ApiError(404, "artifact #%d not found" % an)
    data, sha, sz, retired = rows[0]
    if retired or data is None:
        raise ApiError(404, "artifact #%d retired" % an)
    base = path.rsplit("/", 1)[-1] or ("artifact-%d.bin" % an)
    disp = "attachment; filename=\"artifact-%d.bin\"; filename*=UTF-8''%s" % (
        an, urllib.parse.quote(base, safe=""))
    return (data, {"X-Artifact-No": str(an), "X-Artifact-Sha256": sha,
                   "X-Artifact-Size": str(sz), "X-Tree-Path": urllib.parse.quote(path, safe=""),
                   "Content-Disposition": disp})


def h_path_fetch(qs):
    path = None
    for k in ("path", "file", "name", "key", "relative_path", "filepath"):
        if qs.get(k):
            path = qs[k][0]
            break
    if path is None:
        raise ApiError(400, "query parameter 'path' is required")
    with S.lock:
        data, headers = _fetch_path(("tree",), path)
    return (data, headers)


def h_snapshot_file(snap_no, qs):
    path = None
    for k in ("path", "file", "name", "key", "relative_path", "filepath"):
        if qs.get(k):
            path = qs[k][0]
            break
    if path is None:
        raise ApiError(400, "query parameter 'path' is required")
    with S.lock:
        data, headers = _fetch_path(("snapshot", snap_no), path)
    return (data, headers)


# ---------------------------------------------------------------- 快照管理
def _snapshot_obj(r, entry_count=None, entry_bytes=None):
    no, seq, note, ca, closed, cat = r[:6]
    if entry_count is None:
        entry_count = r[6] if len(r) > 6 else 0
    if entry_bytes is None and len(r) > 7:
        entry_bytes = r[7]
    return {"snapshot_no": no, "id": no, "snapshot_id": no, "ref": "snap-%d" % no,
            "seq": seq, "release_seq": seq, "note": note or "",
            "created_at": ca, "closed": bool(closed), "status": "closed" if closed else "open",
            "closed_at": cat, "entries": entry_count or 0,
            "entry_count": entry_count or 0, "bytes": entry_bytes or 0,
            "entry_bytes": entry_bytes or 0}


def h_create_snapshot(body):
    note = body.get("note") if isinstance(body, dict) else None
    if note is not None and not isinstance(note, str):
        note = str(note)
    if note and len(note) > 200:
        raise ApiError(400, "note too long (<=200 chars)")
    with S.lock:
        seq = S.next_tree_seq - 1
        no = S.next_snapshot_no
        ts = now_ms()
        op = {"type": "snapshot_create", "snapshot_no": no, "seq": seq,
              "note": note or None, "ts": ts}
        res = apply_op(op)
        count = 0
        try:
            count = res[1]["rowcount"]
            if count is None or count < 0:
                count = db_one(S.primary, "SELECT COUNT(*) FROM snapshot_entries WHERE snapshot_no=?", [no])[0][0]
        except Exception:
            count = db_one(S.primary, "SELECT COUNT(*) FROM snapshot_entries WHERE snapshot_no=?", [no])[0][0]
        S.next_snapshot_no += 1
        event("快照 #%d 已创建：定格发行序号 #%d，含 %d 条路径" % (no, seq, count))
        obj = {"snapshot_no": no, "id": no, "snapshot_id": no, "ref": "snap-%d" % no,
               "seq": seq, "release_seq": seq, "note": note or "", "created_at": ts,
               "closed": False, "status": "open", "closed_at": None,
               "entries": count, "entry_count": count, "bytes": 0, "entry_bytes": 0}
        return 201, {"ok": True, "snapshot": obj, **obj}


def h_list_snapshots():
    with S.lock:
        rows = db_one(S.primary,
                      "SELECT s.snapshot_no,s.seq,s.note,s.created_at,s.closed,s.closed_at,"
                      "(SELECT COUNT(*) FROM snapshot_entries e WHERE e.snapshot_no=s.snapshot_no),"
                      "(SELECT COALESCE(SUM(e.size),0) FROM snapshot_entries e WHERE e.snapshot_no=s.snapshot_no)"
                      " FROM snapshots s ORDER BY s.snapshot_no DESC LIMIT 200")
        snaps = [_snapshot_obj(r) for r in rows]
        open_n = sum(1 for s in snaps if not s["closed"])
        return 200, {"ok": True, "snapshots": snaps, "items": snaps, "list": snaps,
                     "count": len(snaps), "open_count": open_n}


def h_snapshot_meta(snap_no):
    with S.lock:
        rows = db_one(S.primary,
                      "SELECT s.snapshot_no,s.seq,s.note,s.created_at,s.closed,s.closed_at,"
                      "(SELECT COUNT(*) FROM snapshot_entries e WHERE e.snapshot_no=s.snapshot_no),"
                      "(SELECT COALESCE(SUM(e.size),0) FROM snapshot_entries e WHERE e.snapshot_no=s.snapshot_no)"
                      " FROM snapshots s WHERE s.snapshot_no=?", [snap_no])
        if not rows:
            raise ApiError(404, "snapshot not found")
        obj = _snapshot_obj(rows[0])
        return 200, {"ok": True, "snapshot": obj, **obj}


def h_close_snapshot(snap_no):
    with S.lock:
        rows = db_one(S.primary, "SELECT closed,closed_at FROM snapshots WHERE snapshot_no=?", [snap_no])
        if not rows:
            raise ApiError(404, "snapshot not found")
        closed, cat = rows[0]
        if closed:
            return 200, {"ok": True, "snapshot_no": snap_no, "id": snap_no,
                         "closed": True, "status": "closed", "closed_at": cat,
                         "idempotent": True}
        ts = now_ms()
        apply_op({"type": "snapshot_close", "snapshot_no": snap_no, "ts": ts})
        event("快照 #%d 已关闭：拒绝新读，在途取件读完" % snap_no)
        return 200, {"ok": True, "snapshot_no": snap_no, "id": snap_no,
                     "closed": True, "status": "closed", "closed_at": ts}


# ---------------------------------------------------------------- 退役
def h_retire_artifact(no, body=None):
    with S.lock:
        rows = db_one(S.primary, "SELECT retired,size FROM artifacts WHERE artifact_no=?", [no])
        if not rows:
            raise ApiError(404, "artifact not found")
        retired, size = rows[0]
        if retired:
            return 200, {"ok": True, "artifact_no": no, "id": no, "retired": True,
                         "status": "retired", "idempotent": True, "reclaimed_bytes": size}
        tree_use = db_one(S.primary, "SELECT path FROM tree_entries WHERE artifact_no=? LIMIT 10", [no])
        if tree_use:
            raise ApiError(409, "artifact #%d is in use by current release tree; cannot retire" % no,
                           artifact_no=no, reason="in_current_tree",
                           paths=[r[0] for r in tree_use])
        snap_use = db_one(
            S.primary,
            "SELECT s.snapshot_no, s.seq, e.path FROM snapshots s"
            " JOIN snapshot_entries e ON e.snapshot_no=s.snapshot_no"
            " WHERE e.artifact_no=? AND s.closed=0 ORDER BY s.snapshot_no LIMIT 20", [no])
        if snap_use:
            raise ApiError(409, "artifact #%d is referenced by open snapshot(s); cannot retire" % no,
                           artifact_no=no, reason="in_open_snapshot",
                           snapshots=[{"snapshot_no": r[0], "seq": r[1], "path": r[2]}
                                      for r in snap_use])
        ts = now_ms()
        apply_op({"type": "artifact_retire", "artifact_no": no, "ts": ts})
        event("制品 #%d 已退役：按号直读 404，禁止再挂；压实后回收 %d 字节" % (no, size or 0))
        return 200, {"ok": True, "artifact_no": no, "id": no, "retired": True,
                     "status": "retired", "retired_at": ts, "reclaimed_bytes": size or 0}


# ---------------------------------------------------------------- 空间统计与压实
def storage_snapshot():
    """调用方须持 S.lock。"""
    p = S.primary
    live = db_one(p, "SELECT COALESCE(SUM(size),0) FROM artifacts WHERE retired=0")[0][0]
    retired_bytes = db_one(p, "SELECT COALESCE(SUM(size),0) FROM artifacts WHERE retired=1")[0][0]
    n_active = db_one(p, "SELECT COUNT(*) FROM artifacts WHERE retired=0")[0][0]
    n_retired = db_one(p, "SELECT COUNT(*) FROM artifacts WHERE retired=1")[0][0]
    n_entries = db_one(p, "SELECT COUNT(*) FROM tree_entries")[0][0]
    n_snaps = db_one(p, "SELECT COUNT(*) FROM snapshots")[0][0]
    n_open_snaps = db_one(p, "SELECT COUNT(*) FROM snapshots WHERE closed=0")[0][0]
    stats = db_get_json(p, "/stats", timeout=5)
    dir_bytes = stats.get("dir_bytes") if stats else None
    bound = int(math.ceil(live * SPACE_OVERHEAD + SPACE_RESERVE_BYTES))
    space_ok = (dir_bytes is not None and dir_bytes <= bound)
    return {"primary": p, "live_artifact_bytes": live, "active_artifact_bytes": live,
            "artifact_bytes": live, "data_bytes": live, "unretired_bytes": live,
            "retired_artifact_bytes": retired_bytes,
            "dir_bytes": dir_bytes, "db_dir_bytes": dir_bytes, "disk_bytes": dir_bytes,
            "directory_bytes": dir_bytes, "used_bytes": dir_bytes,
            "bound_bytes": bound, "limit_bytes": bound,
            "overhead_factor": SPACE_OVERHEAD, "reserve_bytes": SPACE_RESERVE_BYTES,
            "space_ok": space_ok,
            "ratio": (round(dir_bytes / live, 4) if dir_bytes is not None and live > 0 else None),
            "counts": {"active_artifacts": n_active, "retired_artifacts": n_retired,
                       "tree_entries": n_entries, "snapshots": n_snaps,
                       "open_snapshots": n_open_snaps},
            "db_files": (stats or {}).get("files")}


def h_storage():
    with S.lock:
        st = storage_snapshot()
        return 200, {"ok": True, "storage": st, **st}


def h_compact(body=None):
    with S.lock:
        p = S.primary
        # 先在单事务内扫清可确认回收的逻辑数据：
        #  - 退役制品字节（墓碑行保留编号/元数据）
        #  - 已关快照条目（关闭后拒新读）
        #  - 非在途单（finalized/voided）的分块载荷：定稿整包已在 artifacts，
        #    对账/重传回执只需 sha256/size/received_at（同字节重传凭 SHA 认定）；
        #    在途(open)单的分块字节一律保留，保证传块/冲突/定稿零失败。
        sweep = db_exec(p, [
            ("UPDATE artifacts SET data=NULL WHERE retired=1 AND data IS NOT NULL", []),
            ("DELETE FROM snapshot_entries WHERE snapshot_no IN"
             " (SELECT snapshot_no FROM snapshots WHERE closed=1)", []),
            ("UPDATE chunks SET data=x'' WHERE COALESCE(length(data),0)>0"
             " AND upload_no IN (SELECT upload_no FROM orders WHERE status <> 'open')", []),
        ], timeout=300)
        stats = db_compact(p, timeout=600)
        if not stats or not stats.get("ok"):
            raise ApiError(502, "compact failed on primary %s: %s"
                           % (p, stats))
        st = storage_snapshot()
        result = {"ok": True, "compacted": True, "primary": p,
                  "removed_temp": stats.get("removed_temp", []),
                  "dir_bytes": stats.get("dir_bytes"), "db_dir_bytes": stats.get("dir_bytes"),
                  "disk_bytes": stats.get("dir_bytes"),
                  "db_logical_bytes": stats.get("db_logical_bytes"),
                  "page_count": stats.get("page_count"), "page_size": stats.get("page_size"),
                  "pages_before": stats.get("pages_before"),
                  "live_artifact_bytes": st["live_artifact_bytes"],
                  "retired_artifact_bytes": st["retired_artifact_bytes"],
                  "bound_bytes": st["bound_bytes"], "space_ok": st["space_ok"],
                  "sweep_results": [r.get("rowcount") for r in sweep],
                  "compacted_at": now_ms()}
        S.last_compact = result
        event("压实完成（主库=%s）：目录 %s B / 未退役制品 %s B / 上限 %s B / 达标=%s"
              % (p, result["dir_bytes"], result["live_artifact_bytes"],
                 result["bound_bytes"], result["space_ok"]))
        return 200, result


# ---------------------------------------------------------------- 切流
TABLES = {
    "orders": "upload_no,idem_key,total_chunks,sha256,status,artifact_no,created_at,updated_at",
    "chunks": "upload_no,chunk_index,data,sha256,size,received_at",
    # 退役标记/时间列必须随全量拷贝到新库，否则切流后退役会复活
    "artifacts": "artifact_no,upload_no,sha256,size,data,created_at,retired,retired_at",
    "counters": "name,value",
    "tree_batches": "idem_key,seq,params_hash,request_json,response_json,created_at",
    "tree_entries": "path,artifact_no,seq,created_at,updated_at",
    "snapshots": "snapshot_no,seq,note,created_at,closed,closed_at",
    "snapshot_entries": "snapshot_no,path,artifact_no,sha256,size",
    "meta": "key,value",
}


def copy_table(table, cols):
    """全量拷贝：INSERT OR IGNORE，绝不覆盖回放已写入的更新值。"""
    rows = db_one("old", "SELECT %s FROM %s" % (cols, table))
    ncol = len(cols.split(","))
    ph = "(" + ",".join(["?"] * ncol) + ")"
    if table == "counters" or table == "meta":
        sql = UPSERT_COUNTER if table == "counters" else (
            "INSERT INTO meta(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value")
    else:
        sql = "INSERT OR IGNORE INTO %s(%s) VALUES%s" % (table, cols, ph)
    for i in range(0, len(rows), 200):
        db_exec("new", [(sql, list(r)) for r in rows[i:i + 200]])
    return len(rows)


def replay_ops(ops):
    """把操作日志按序回放到新库；操作本身幂等单调，回放即收敛。"""
    for i in range(0, len(ops), 50):
        stmts = []
        for op in ops[i:i + 50]:
            stmts.extend(op_statements(op))
        db_exec("new", stmts, timeout=120)


def persist_primary_marker():
    """翻转前把主库指针 durable 写入新库 meta，供 web 重启恢复。"""
    db_exec("new", [(
        "INSERT INTO meta(key,value) VALUES('primary','new')"
        " ON CONFLICT(key) DO UPDATE SET value=excluded.value", []),
        ("INSERT INTO meta(key,value) VALUES('cutover_finished_at',?)"
         " ON CONFLICT(key) DO UPDATE SET value=excluded.value", [str(now_ms())])])


def cutover_worker():
    try:
        event("切流开始：旧库 → 新库（全量拷贝 + 增量回放，写入不中断）")
        for t, cols in TABLES.items():
            n = copy_table(t, cols)
            with S.lock:
                S.cutover["copied_rows"] += n
            event("全量拷贝 %s：%d 行" % (t, n))
        with S.lock:
            S.cutover["state"] = "replaying"
        event("全量拷贝完成，开始回放增量操作日志")
        rounds = 0
        while True:
            with S.lock:
                batch, S.op_log = S.op_log, []
            if batch:
                replay_ops(batch)
                with S.lock:
                    S.cutover["replayed_ops"] += len(batch)
            with S.lock:
                if not S.op_log:
                    persist_primary_marker()
                    S.primary = "new"
                    S.migrating = False
                    S.cutover["state"] = "done"
                    S.cutover["finished_at"] = time.time()
                    S.cutover["duration_ms"] = int(
                        (S.cutover["finished_at"] - S.cutover["started_at"]) * 1000)
                    break
                rounds += 1
            if rounds >= 10:
                # 持续高并发下兜底：持锁回放最后一批并翻转（写请求仅短暂等待，不失败）
                with S.lock:
                    batch, S.op_log = S.op_log, []
                    replay_ops(batch)
                    S.cutover["replayed_ops"] += len(batch)
                    persist_primary_marker()
                    S.primary = "new"
                    S.migrating = False
                    S.cutover["state"] = "done"
                    S.cutover["finished_at"] = time.time()
                    S.cutover["duration_ms"] = int(
                        (S.cutover["finished_at"] - S.cutover["started_at"]) * 1000)
                    break
        event("切流完成：主库已切至新库，耗时 %d ms，拷贝 %d 行，回放 %d 个操作"
              % (S.cutover["duration_ms"], S.cutover["copied_rows"], S.cutover["replayed_ops"]))
    except Exception as e:
        with S.lock:
            # 切流失败：新库数据不完整，留在旧库；丢弃未回放日志（旧库仍是全量事实源）
            S.migrating = False
            S.op_log = []
            S.cutover["state"] = "error"
            S.cutover["error"] = str(e)
        event("切流失败：%s（仍为主库=旧库，可修复后重试）" % e)
        return
    threading.Thread(target=auto_stop_old_db, daemon=True).start()


def h_cutover():
    with S.lock:
        st = S.cutover["state"]
        if st in ("copying", "replaying"):
            return 200, {"ok": True, "state": st, "note": "cutover already running"}
        if st == "done":
            return 200, {"ok": True, "state": "done", "note": "cutover already done",
                         "duration_ms": S.cutover["duration_ms"]}
        S.migrating = True
        S.cutover = {"state": "copying", "started_at": time.time(), "finished_at": None,
                     "duration_ms": None, "copied_rows": 0, "replayed_ops": 0, "error": None}
        threading.Thread(target=cutover_worker, daemon=True).start()
        return 202, {"ok": True, "state": "copying"}


# ---------------------------------------------------------------- 旧库容器管理
def _is_socket(path):
    try:
        return _stat.S_ISSOCK(os.stat(path).st_mode)
    except OSError:
        return False


def docker_stop_container(name):
    class UnixConn(http.client.HTTPConnection):
        def connect(self):
            self.sock = _socket.socket(_socket.AF_UNIX, _socket.SOCK_STREAM)
            self.sock.settimeout(10)
            self.sock.connect(DOCKER_SOCK)
    c = UnixConn("localhost")
    c.request("POST", "/containers/%s/stop?t=3" % name)
    r = c.getresponse()
    r.read()
    code = r.status
    c.close()
    return code


def auto_stop_old_db():
    """切流完成后停掉旧库容器，验证新库可独立承载（可通过 AUTO_STOP_OLD_DB=0 关闭）。"""
    time.sleep(2)
    if not AUTO_STOP_OLD_DB:
        note = "AUTO_STOP_OLD_DB=0：请手动执行 docker stop %s 验证旧库独立性" % OLD_DB_CONTAINER
        with S.lock:
            S.old_db_note = note
        event(note)
        return
    if not _is_socket(DOCKER_SOCK):
        note = "未挂载 docker.sock：请手动执行 docker stop %s" % OLD_DB_CONTAINER
        with S.lock:
            S.old_db_note = note
        event(note)
        return
    try:
        code = docker_stop_container(OLD_DB_CONTAINER)
        if code in (204, 304):
            note = "旧库容器 %s 已停止；新库独立承载全部读写" % OLD_DB_CONTAINER
        else:
            note = "停止旧库容器返回 %s，请手动 docker stop %s" % (code, OLD_DB_CONTAINER)
    except Exception as e:
        note = "停止旧库容器失败：%s；请手动 docker stop %s" % (e, OLD_DB_CONTAINER)
    with S.lock:
        S.old_db_note = note
    event(note)


def probe_loop():
    while True:
        for url, attr in ((OLD_DB_URL, "old_reachable"), (NEW_DB_URL, "new_reachable")):
            ok = db_health(url, timeout=1.5)
            with S.lock:
                setattr(S, attr, ok)
        time.sleep(2)


# ---------------------------------------------------------------- 对账（原逻辑）
def h_reconcile(body):
    ledger_orders = body.get("orders") or []
    with S.lock:
        p = S.primary
        db_orders = {r[0]: r for r in db_one(
            p, "SELECT upload_no,idem_key,total_chunks,sha256,status,artifact_no FROM orders")}
        db_chunks = {}
        for r in db_one(p, "SELECT upload_no,chunk_index,sha256 FROM chunks"):
            db_chunks.setdefault(r[0], {})[r[1]] = r[2]
        db_arts = {r[0]: r for r in db_one(
            p, "SELECT artifact_no,upload_no,sha256,size,data FROM artifacts")}
        mism = []
        led_nos = set()
        led_arts = set()
        for lo in ledger_orders:
            no = lo.get("upload_no")
            led_nos.add(no)
            o = db_orders.get(no)
            if not o:
                mism.append("单 #%s 库中缺失" % no)
                continue
            _, key, total, sha, st, art = o
            if key != lo.get("idem_key"):
                mism.append("单 #%s 建单号不一致" % no)
            if total != lo.get("total_chunks"):
                mism.append("单 #%s 总块数不一致" % no)
            if sha != lo.get("sha256"):
                mism.append("单 #%s 声明SHA-256不一致" % no)
            if st != lo.get("status"):
                mism.append("单 #%s 状态不一致 库=%s 回执=%s" % (no, st, lo.get("status")))
            if (art if art is not None else None) != (lo.get("artifact_no") or None):
                mism.append("单 #%s 制品号不一致 库=%s 回执=%s" % (no, art, lo.get("artifact_no")))
            lch = {int(k): v for k, v in (lo.get("chunks") or {}).items()}
            dch = db_chunks.get(no, {})
            if set(dch) != set(lch):
                mism.append("单 #%s 块集合不一致 库=%s 回执=%s" % (no, sorted(dch), sorted(lch)))
            else:
                for i, s in lch.items():
                    if dch[i] != s:
                        mism.append("单 #%s 块%d SHA-256不一致" % (no, i))
                        break
            if lo.get("status") == "finalized" and art is not None:
                led_arts.add(art)
                a = db_arts.get(art)
                if not a:
                    mism.append("制品 #%s 库中缺失" % art)
                else:
                    _, up2, asha, asz, adata = a
                    if up2 != no:
                        mism.append("制品 #%s 归属单号不一致" % art)
                    if asha != lo.get("sha256"):
                        mism.append("制品 #%s SHA-256不一致" % art)
                    if asz != lo.get("size"):
                        mism.append("制品 #%s 大小不一致" % art)
                    if adata is None or hashlib.sha256(adata).hexdigest() != lo.get("sha256"):
                        mism.append("制品 #%s 库内字节SHA-256复核不一致" % art)
        db_nos = set(db_orders)
        if db_nos != led_nos:
            mism.append("单号集合不一致 库-回执=%s 回执-库=%s"
                        % (sorted(db_nos - led_nos)[:5], sorted(led_nos - db_nos)[:5]))
        if db_nos and (min(db_nos) != 1 or max(db_nos) != len(db_nos)):
            mism.append("上传单号不连续（应 1..%d 连续）" % len(db_nos))
        db_art_nos = set(db_arts)
        if db_art_nos != led_arts:
            mism.append("制品号集合不一致 库=%s 回执=%s"
                        % (sorted(db_art_nos)[:8], sorted(led_arts)[:8]))
        if db_art_nos and (min(db_art_nos) != 1 or max(db_art_nos) != len(db_art_nos)):
            mism.append("制品号不连续（应 1..%d 连续）" % len(db_art_nos))
        result = {"state": "done", "ok": not mism, "checked": len(ledger_orders),
                  "mismatches": mism[:200],
                  "totals": {"orders": len(db_nos), "artifacts": len(db_art_nos),
                             "max_upload_no": max(db_nos) if db_nos else 0,
                             "max_artifact_no": max(db_art_nos) if db_art_nos else 0},
                  "primary": p, "finished_at": time.time()}
        S.reconcile = result
    event("对账完成：%s（逐笔核对 %d 单）" % ("逐笔一致" if result["ok"] else "存在不一致",
                                              result["checked"]))
    return 200, result


def h_status():
    with S.lock:
        p = S.primary
        by = {r[0]: r[1] for r in db_one(p, "SELECT status,COUNT(*) FROM orders GROUP BY status")}
        nch = db_one(p, "SELECT COUNT(*) FROM chunks")[0][0]
        nar = db_one(p, "SELECT COUNT(*) FROM artifacts")[0][0]
        tree_seq = S.next_tree_seq - 1
        n_batches = db_one(p, "SELECT COUNT(*) FROM tree_batches")[0][0]
        n_tree = db_one(p, "SELECT COUNT(*) FROM tree_entries")[0][0]
        snap_rows = db_one(
            p, "SELECT snapshot_no,seq,note,created_at,closed,closed_at"
               " FROM snapshots ORDER BY snapshot_no DESC LIMIT 30")
        snaps = [{"snapshot_no": r[0], "id": r[0], "snapshot_id": r[0], "ref": "snap-%d" % r[0],
                  "seq": r[1], "note": r[2] or "", "created_at": r[3],
                  "closed": bool(r[4]), "status": "closed" if r[4] else "open",
                  "closed_at": r[5]} for r in snap_rows]
        snap_open = sum(1 for s in snaps if not s["closed"])
        storage = storage_snapshot()
        return 200, {
            "primary": p,
            "cutover": dict(S.cutover),
            "counters": {"next_upload_no": S.next_upload_no,
                         "next_artifact_no": S.next_artifact_no,
                         "next_tree_seq": S.next_tree_seq,
                         "next_snapshot_no": S.next_snapshot_no},
            # 发行序号（整批递增）与快照摘要，页面与外部核对直接可用
            "seq": tree_seq, "release_seq": tree_seq, "tree_seq": tree_seq,
            "next_seq": S.next_tree_seq,
            "tree": {"seq": tree_seq, "entries": n_tree, "batches": n_batches},
            "snapshots": snaps, "snapshot_count": len(snaps), "open_snapshot_count": snap_open,
            "storage": storage,
            "last_compact": S.last_compact,
            "counts": {"orders": sum(by.values()), "open": by.get("open", 0),
                       "voided": by.get("voided", 0), "finalized": by.get("finalized", 0),
                       "chunks": nch, "artifacts": nar, "tree_entries": n_tree,
                       "batches": n_batches, "snapshots": len(snaps)},
            "old_db_reachable": S.old_reachable,
            "new_db_reachable": S.new_reachable,
            "old_db_note": S.old_db_note,
            "auto_stop_old_db": AUTO_STOP_OLD_DB,
            "events": list(reversed(S.events[-60:])),
        }


def h_recent_orders():
    with S.lock:
        p = S.primary
        rows = db_one(p, "SELECT upload_no,status,total_chunks,artifact_no,sha256"
                         " FROM orders ORDER BY upload_no DESC LIMIT 20")
        rc = {r[0]: r[1] for r in db_one(p, "SELECT upload_no,COUNT(*) FROM chunks"
                                         " GROUP BY upload_no")}
        return 200, {"orders": [
            {"upload_no": r[0], "status": r[1], "total_chunks": r[2], "artifact_no": r[3],
             "sha256": r[4], "received_chunks": rc.get(r[0], 0)} for r in rows]}


# ---------------------------------------------------------------- 页面
PAGE = r"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>制品分块仓 · 发行树 / 切流控制台</title>
<style>
 body{font-family:system-ui,"PingFang SC","Microsoft YaHei",sans-serif;background:#0f1420;color:#dbe4f5;margin:0;padding:24px}
 h1{font-size:20px;margin:0 0 16px} h2{font-size:13px;color:#8fa3c8;margin:0 0 8px;font-weight:600}
 h3{font-size:14px;margin:18px 0 8px;color:#c7d4f2}
 .grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(250px,1fr));gap:12px;margin-bottom:16px}
 .card{background:#171e30;border:1px solid #26304a;border-radius:10px;padding:14px;min-height:86px}
 .big{font-size:22px;font-weight:700}
 .ok{color:#4ade80}.warn{color:#fbbf24}.bad{color:#f87171}.mut{color:#8fa3c8;font-size:12px}
 button{background:#2563eb;color:#fff;border:0;border-radius:8px;padding:9px 16px;font-size:14px;cursor:pointer;margin-top:8px}
 button.sec{background:#334155} button.danger{background:#b91c1c}
 button:disabled{background:#334155;cursor:not-allowed}
 input,select,textarea{background:#0b1020;border:1px solid #26304a;color:#dbe4f5;border-radius:8px;padding:8px;font-size:13px;margin:2px 4px 2px 0}
 textarea{width:100%;box-sizing:border-box;min-height:120px;font-family:ui-monospace,Menlo,monospace}
 pre{background:#0b1020;border:1px solid #26304a;border-radius:10px;padding:12px;max-height:260px;overflow:auto;font-size:12px;white-space:pre-wrap;word-break:break-all}
 table{border-collapse:collapse;width:100%;font-size:12px;background:#171e30;border:1px solid #26304a;border-radius:10px}
 td,th{border-bottom:1px solid #26304a;padding:5px 8px;text-align:left;vertical-align:top}
 .pill{display:inline-block;padding:2px 10px;border-radius:99px;font-size:13px}
 .p-old{background:#7c2d12;color:#fed7aa}.p-new{background:#14532d;color:#bbf7d0}
 .p-open{background:#1e3a8a;color:#bfdbfe}.p-closed{background:#374151;color:#d1d5db}
 .bar{height:8px;background:#0b1020;border-radius:99px;overflow:hidden;margin:6px 0}
 .bar>i{display:block;height:100%;background:linear-gradient(90deg,#22c55e,#84cc16)}
 a{color:#7dd3fc}
 .row{display:flex;flex-wrap:wrap;align-items:center;gap:4px}
</style>
</head>
<body>
<h1>🗄️ 制品分块仓 · 发行树 / 快照 / 退役 / 压实 · 换库切流控制台</h1>
<div class="grid">
 <div class="card"><h2>当前主库</h2><div id="primary" class="big">…</div><div id="primarysub" class="mut">全部读写指向当前主库（重启按持久标记恢复）</div></div>
 <div class="card"><h2>切流控制（不停写 · 不硬切）</h2><div id="cutstate" class="big">…</div><div id="cutinfo" class="mut"></div><br><button id="cutbtn" onclick="doCutover()">开始切流 → 新库</button></div>
 <div class="card"><h2>编号发生器（递增不碰撞 · 重启续增）</h2><div id="counters" class="big">…</div><div id="counterssub" class="mut"></div></div>
 <div class="card"><h2>发行序号 / 快照</h2><div id="realseq" class="big">…</div><div id="snapline" class="mut"></div></div>
 <div class="card"><h2>两项字节（压实空间账）</h2><div id="bytesline" class="big" style="font-size:15px">…</div><div class="bar"><i id="spacebar" style="width:0%"></i></div><div id="spaceinfo" class="mut"></div><br><button class="sec" id="compactbtn" onclick="doCompact()">执行压实 VACUUM</button></div>
 <div class="card"><h2>库内统计</h2><div id="counts">…</div></div>
 <div class="card"><h2>旧库容器</h2><div id="olddb" class="big">…</div><div id="olddbsub" class="mut"></div></div>
 <div class="card"><h2>对账结果（库内 vs 压测回执）</h2><div id="recon" class="big">…</div><div id="reconsub" class="mut"></div></div>
</div>

<h3>📦 发行树浏览器（UTF-8 字节序 · 前缀 + 游标分页）</h3>
<div class="card">
 <div class="row">
  来源：<select id="treeSource" onchange="treeCursor=null;loadTree()"><option value="tree">当前发行树</option></select>
  前缀：<input id="prefix" placeholder="如 components/" size="22">
  每页：<input id="limit" value="20" style="width:70px">
  <button onclick="treeCursor=null;loadTree()">查询</button>
  <button class="sec" id="nextpagebtn" onclick="nextPage()">下一页 →</button>
  <span id="treeinfo" class="mut"></span>
 </div>
 <table id="tree-table" style="margin-top:8px"><thead><tr><th>路径</th><th>制品号</th><th>大小</th><th>SHA-256</th><th>取件</th></tr></thead><tbody></tbody></table>
</div>

<h3>🧾 快照（定格发行序号）</h3>
<div class="card">
 <div class="row">
  <input id="snapnote" placeholder="快照备注（可选）" size="30">
  <button onclick="createSnapshot()">新建快照（定格当前序号）</button>
  <button class="sec" onclick="refreshSnapshots()">刷新</button>
 </div>
 <table id="snap-table" style="margin-top:8px"><thead><tr><th>快照</th><th>定格序号</th><th>状态</th><th>条目</th><th>创建时间</th><th>操作</th></tr></thead><tbody></tbody></table>
</div>

<h3>🚚 整批发行 / 下架（幂等号 + 递增序号）</h3>
<div class="card">
 <div class="row">
  幂等号：<input id="batchkey" size="42" placeholder="同号同参回原序号，异参 409">
  <button class="sec" onclick="document.getElementById('batchkey').value=crypto.randomUUID?crypto.randomUUID():('k-'+Date.now()+'-'+Math.random().toString(16).slice(2))">生成幂等号</button>
 </div>
 <textarea id="batchjson" spellcheck="false">{"idem_key":"","bindings":[{"path":"components/demo/app.bin","artifact_no":1}]}</textarea>
 <div class="row"><button onclick="submitBatch()">提交整批</button><span class="mut">支持 bindings[{path,artifact_no}]、unlinks[路径]、prefixes[目录前缀(以/结尾)]、items[{action,...}] 等形态</span></div>
 <div class="row" style="margin-top:8px">
  快速绑定：<input id="qbpath" placeholder="相对路径 如 a/b.bin" size="26"> → 制品号 <input id="qbart" style="width:90px">
  <button onclick="quickBind()">绑定</button>
  精确下架：<input id="qdelpath" placeholder="路径" size="22"><button class="danger" onclick="quickUnlink()">下架路径</button>
  前缀下架：<input id="qpfx" placeholder="目录前缀 如 old/" size="20"><button class="danger" onclick="quickPrefix()">清前缀</button>
 </div>
 <pre id="batchresult" style="margin-top:8px">（尚未提交）</pre>
</div>

<h2>最近单据</h2>
<table id="orders"><thead><tr><th>上传单号</th><th>状态</th><th>已收块/总块</th><th>制品号</th><th>SHA-256</th></tr></thead><tbody></tbody></table>
<h2>事件日志</h2><pre id="events"></pre>
<script>
let cutBusy=false, treeCursor=null, treeNext=null;
async function doCutover(){cutBusy=true;try{await fetch('/api/cutover',{method:'POST'});}finally{cutBusy=false;tick();}}
function esc(s){return String(s==null?'':s).replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]))}
function fmt(ts){return ts?new Date(ts*1000).toLocaleTimeString():'-'}
function fmtBytes(n){if(n==null)return '—';if(n<1024)return n+' B';const u=['KiB','MiB','GiB'];let v=n/1024,i=0;while(v>=1024&&i<2){v/=1024;i++;}return v.toFixed(2)+' '+u[i];}
async function apiJson(url,opts){const r=await fetch(url,opts);let j=null;try{j=await r.json();}catch(e){}return {st:r.status,j};}
async function tick(){
 try{
  const [s,r,o]=await Promise.all([
    fetch('/api/status').then(x=>x.json()),
    fetch('/api/reconcile').then(x=>x.json()),
    fetch('/api/orders/recent').then(x=>x.json())]);
  render(s,r,o);
 }catch(e){document.getElementById('primary').textContent='连接失败…';}
}
function render(s,r,o){
 if(!s)return;
 document.getElementById('primary').innerHTML=s.primary==='new'
   ?'<span class="pill p-new">新库 db-new</span>':'<span class="pill p-old">旧库 db-old</span>';
 const c=s.cutover||{};
 const cs=document.getElementById('cutstate');
 cs.textContent={idle:'未切流',copying:'全量拷贝中…',replaying:'增量回放中…',done:'切流完成 ✓',error:'切流失败'}[c.state]||c.state;
 cs.className='big '+(c.state==='done'?'ok':(c.state==='error'?'bad':'warn'));
 document.getElementById('cutinfo').textContent=c.state==='idle'
   ?'压测进行中可随时点击切流'
   :'开始 '+fmt(c.started_at)+' · 完成 '+fmt(c.finished_at)+' · 切流耗时 '+(c.duration_ms==null?'…':c.duration_ms+' ms')+' · 拷贝 '+c.copied_rows+' 行 · 回放 '+c.replayed_ops+' 操作'+(c.error?(' · 错误:'+c.error):'');
 document.getElementById('cutbtn').disabled=cutBusy||c.state!=='idle';
 const k=s.counters||{};
 document.getElementById('counters').innerHTML='上传 #'+(k.next_upload_no-1)+' · 制品 #'+(k.next_artifact_no-1);
 document.getElementById('counterssub').textContent='下一单号 '+k.next_upload_no+' · 下一制品 '+k.next_artifact_no+' · 下一发行序号 '+k.next_tree_seq+' · 下一快照 '+k.next_snapshot_no+'（切库/重启不清零）';
 document.getElementById('realseq').innerHTML='发行序号 <span class="ok">#'+s.seq+'</span>';
 document.getElementById('snapline').innerHTML='快照共 '+s.snapshot_count+' 个（未关 '+s.open_snapshot_count+'）；关快照拒新读、在途流读完';
 const st=s.storage||{};
 document.getElementById('bytesline').innerHTML='未退役制品字节 <b class="ok">'+fmtBytes(st.live_artifact_bytes)+'</b><br>主库目录字节 <b class="'+(st.space_ok?'ok':'bad')+'">'+fmtBytes(st.dir_bytes)+'</b>';
 const pct=(st.dir_bytes&&st.bound_bytes)?Math.min(100,Math.round(st.dir_bytes/st.bound_bytes*100)):0;
 document.getElementById('spacebar').style.width=pct+'%';
 document.getElementById('spaceinfo').textContent='压实上限 1.2×制品 + 2MiB = '+fmtBytes(st.bound_bytes)+' · '+(st.space_ok?'达标 ✓':'未达标（可点压实）')+(s.last_compact?(' · 上次压实 '+fmt(s.last_compact.compacted_at/1000)):'');
 document.getElementById('compactbtn').disabled=compactBusy;
 const cc=s.counts||{};
 document.getElementById('counts').innerHTML='开单 <b>'+(cc.orders||0)+'</b>（在途 '+(cc.open||0)+' / 作废 '+(cc.voided||0)+' / 定稿 '+(cc.finalized||0)+'）<br>分块 <b>'+(cc.chunks||0)+'</b> · 制品 <b>'+(cc.artifacts||0)+'</b><br>树路径 <b>'+(cc.tree_entries||0)+'</b> · 批 <b>'+(cc.batches||0)+'</b>';
 const od=document.getElementById('olddb');
 if(s.old_db_reachable===true){od.innerHTML='<span class="warn">运行中</span>';}
 else if(s.old_db_reachable===false){od.innerHTML='<span class="ok">已停止</span>';}
 else{od.textContent='探测中…';}
 document.getElementById('olddbsub').textContent=s.old_db_note||(s.primary==='new'?'切流完成后可安全停止':'');
 const rc=document.getElementById('recon');
 if(r&&r.state==='done'){
   rc.innerHTML=r.ok?'<span class="ok">逐笔一致 ✓</span>':'<span class="bad">不一致 ✗</span>';
   let t='逐笔核对 '+r.checked+' 单 · 不匹配 '+r.mismatches.length+' 笔 · 最大单号 #'+r.totals.max_upload_no+' · 最大制品号 #'+r.totals.max_artifact_no;
   if(r.mismatches.length){t+=' ｜ '+r.mismatches.slice(0,3).map(esc).join('；');}
   document.getElementById('reconsub').textContent=t;
 }else{rc.textContent='等待压测端回执…';rc.className='big mut';}
 if(o&&o.orders){
   document.querySelector('#orders tbody').innerHTML=o.orders.map(x=>
     '<tr><td>#'+x.upload_no+'</td><td>'+x.status+'</td><td>'+x.received_chunks+'/'+x.total_chunks+'</td><td>'+(x.artifact_no==null?'-':'#'+x.artifact_no)+'</td><td class="mut">'+esc((x.sha256||'').slice(0,18))+'…</td></tr>').join('');
 }
 document.getElementById('events').textContent=(s.events||[]).map(e=>'['+fmt(e[0])+'] '+e[1]).join('\n');
 renderSnapshots(s.snapshots||[]);
 // 同步来源下拉里的快照选项
 const sel=document.getElementById('treeSource');
 const cur=sel.value;
 let opts='<option value="tree">当前发行树（seq #'+s.seq+'）</option>';
 (s.snapshots||[]).forEach(z=>{opts+='<option value="snap-'+z.snapshot_no+'">快照 #'+z.snapshot_no+'（定格 seq #'+z.seq+(z.closed?' · 已关':' · 开')+'）</option>';});
 sel.innerHTML=opts; if([...sel.options].some(o=>o.value===cur))sel.value=cur;
}
function renderSnapshots(snaps){
 document.querySelector('#snap-table tbody').innerHTML=snaps.map(z=>
  '<tr><td>#'+z.snapshot_no+'</td><td>#'+z.seq+'</td>'+
  '<td><span class="pill '+(z.closed?'p-closed':'p-open')+'">'+(z.closed?'已关闭':'未关闭')+'</span></td>'+
  '<td>'+(z.entries==null?'—':z.entries)+'</td><td>'+fmt(z.created_at/1000)+'</td>'+
  '<td><button class="sec" onclick="browseSnap('+z.snapshot_no+')">浏览树</button> '+
  (z.closed?'<span class="mut">拒新读</span>':'<button class="danger" onclick="closeSnapshot('+z.snapshot_no+')">关闭</button>')+'</td></tr>').join('');
}
async function loadTree(){
 const src=document.getElementById('treeSource').value;
 const prefix=document.getElementById('prefix').value;
 const limit=document.getElementById('limit').value||'20';
 let url='/api/tree?limit='+encodeURIComponent(limit)+'&prefix='+encodeURIComponent(prefix);
 if(src.startsWith('snap-')){const no=src.slice(5);url='/api/snapshots/'+no+'/tree?limit='+encodeURIComponent(limit)+'&prefix='+encodeURIComponent(prefix);}
 if(treeCursor)url+='&cursor='+encodeURIComponent(treeCursor);
 const {st,j}=await apiJson(url);
 const tb=document.querySelector('#tree-table tbody');
 if(st!==200||!j.entries){tb.innerHTML='<tr><td colspan="5" class="bad">'+esc(j&&j.error?j.error:('查询失败 '+st))+'</td></tr>';treeNext=null;document.getElementById('nextpagebtn').disabled=true;document.getElementById('treeinfo').textContent='';return;}
 tb.innerHTML=j.entries.map(e=>{
   const base=src.startsWith('snap-')?'/api/snapshots/'+src.slice(5)+'/file?path=':'/api/tree/file?path=';
   return '<tr><td>'+esc(e.path)+'</td><td>#'+e.artifact_no+'</td><td>'+fmtBytes(e.size)+'</td><td class="mut">'+esc((e.sha256||'').slice(0,16))+'…</td>'+
    '<td><a href="'+base+encodeURIComponent(e.path)+'" target="_blank">取件</a></td></tr>';
 }).join('')||'<tr><td colspan="5" class="mut">（空）</td></tr>';
 treeNext=j.next_cursor||null;
 document.getElementById('nextpagebtn').disabled=!j.has_more;
 document.getElementById('treeinfo').textContent='源序号 #'+j.seq+' · 本页 '+j.count+' 条 · 共更多 '+(j.has_more?'是':'否');
}
function nextPage(){if(!treeNext)return;treeCursor=treeNext;loadTree();}
function browseSnap(no){document.getElementById('treeSource').value='snap-'+no;treeCursor=null;loadTree();window.scrollTo({top:document.getElementById('tree-table').getBoundingClientRect().top+window.scrollY-20,behavior:'smooth'});}
async function refreshSnapshots(){await tick();}
async function createSnapshot(){const note=document.getElementById('snapnote').value;const {st,j}=await apiJson('/api/snapshots',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({note})});alert(st===201?('快照 #'+j.snapshot_no+' 已定格序号 #'+j.seq):('创建失败 '+st+' '+(j.error||'')));tick();}
async function closeSnapshot(no){if(!confirm('关闭快照 #'+no+'？关闭后拒新读，在途取件读完。'))return;const {st,j}=await apiJson('/api/snapshots/'+no+'/close',{method:'POST'});alert(st===200?('快照 #'+no+' 已关闭'):('关闭失败 '+st+' '+(j.error||'')));tick();}
let compactBusy=false;
async function doCompact(){compactBusy=true;document.getElementById('compactbtn').disabled=true;try{const {st,j}=await apiJson('/api/admin/compact',{method:'POST'});if(st===200){alert('压实完成：目录 '+fmtBytes(j.dir_bytes)+' / 未退役制品 '+fmtBytes(j.live_artifact_bytes)+' / 上限 '+fmtBytes(j.bound_bytes)+' / '+(j.space_ok?'达标':'未达标'));}else{alert('压实失败 '+st+' '+(j.error||''));}}finally{compactBusy=false;document.getElementById('compactbtn').disabled=false;tick();}}
function batchKey(){let k=document.getElementById('batchkey').value.trim();if(!k){k=(crypto.randomUUID?crypto.randomUUID():'k-'+Date.now()+'-'+Math.random().toString(16).slice(2));document.getElementById('batchkey').value=k;}return k;}
async function submitBatch(){
 const key=batchKey();let body;
 try{body=JSON.parse(document.getElementById('batchjson').value||'{}');}catch(e){document.getElementById('batchresult').textContent='JSON 解析失败：'+e;return;}
 body.idem_key=key;
 const {st,j}=await apiJson('/api/tree/batches',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});
 document.getElementById('batchresult').textContent='HTTP '+st+'\n'+JSON.stringify(j,null,2);
 tick();loadTree();
}
function quickBind(){const p=document.getElementById('qbpath').value.trim(),a=parseInt(document.getElementById('qbart').value,10);if(!p||!a){alert('填路径与制品号');return;}const k=batchKey();document.getElementById('batchjson').value=JSON.stringify({idem_key:k,bindings:[{path:p,artifact_no:a}]},null,2);submitBatch();}
function quickUnlink(){const p=document.getElementById('qdelpath').value.trim();if(!p){alert('填路径');return;}const k=batchKey();document.getElementById('batchjson').value=JSON.stringify({idem_key:k,unlinks:[p]},null,2);submitBatch();}
function quickPrefix(){const p=document.getElementById('qpfx').value.trim();if(!p){alert('填前缀');return;}const d=p.endsWith('/')?p:p+'/';const k=batchKey();document.getElementById('batchjson').value=JSON.stringify({idem_key:k,prefixes:[d]},null,2);submitBatch();}
setInterval(tick,1000);tick();loadTree();
</script>
</body>
</html>
"""


# ---------------------------------------------------------------- HTTP 路由
BATCH_PATHS = {
    "/api/tree/batches", "/api/tree/batch", "/api/tree/commit", "/api/tree/apply",
    "/api/tree/update", "/api/tree/publish", "/api/tree/submit", "/api/tree/fill",
    "/api/tree", "/api/tree/fill-batch",
    "/api/release/batches", "/api/release/batch", "/api/release/commit",
    "/api/release/apply", "/api/release/submit", "/api/release/tree/batches",
    "/api/release-tree/batches", "/api/release-tree/batch",
    "/api/releases/batches", "/api/releases/batch", "/api/batches", "/api/batch",
    "/api/publish", "/api/distribution/batch", "/api/deploy/batch",
}
TREE_QUERY_PATHS = {
    "/api/tree", "/api/tree/entries", "/api/tree/list", "/api/tree/query",
    "/api/tree/page", "/api/release/tree", "/api/release-tree", "/api/release",
    "/api/releases/tree", "/api/paths",
}
FILE_QUERY_PATHS = {
    "/api/tree/file", "/api/tree/path", "/api/tree/get", "/api/tree/by-path",
    "/api/tree/fetch", "/api/files", "/api/file", "/api/by-path", "/api/path",
    "/api/component", "/api/components", "/api/components/file",
    "/api/release/file", "/api/release/path", "/api/release/by-path",
}
COMPACT_PATHS = {
    "/api/admin/compact", "/api/compact", "/api/compaction", "/api/repo/compact",
    "/api/storage/compact", "/api/storage/vacuum", "/api/maintenance/compact",
    "/api/db/compact", "/api/admin/vacuum", "/api/vacuum", "/api/tree/compact",
    "/api/tree/vacuum", "/api/release/compact",
    "/api/maintenance", "/api/admin/maintenance", "/api/repo/maintenance",
}
STORAGE_PATHS = {
    "/api/storage", "/api/storage/stats", "/api/admin/stats", "/api/repo/stats",
    "/api/disk", "/api/stats", "/api/admin/disk", "/api/tree/stats",
    "/api/release/stats", "/api/space",
}
SNAP_COLLECTION_PATHS = {"/api/snapshots", "/api/snapshot"}


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def _send_json(self, code, obj):
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_bytes(self, code, data, headers=None):
        self.send_response(code)
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Content-Length", str(len(data)))
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(data)

    def _read_json(self):
        n = int(self.headers.get("Content-Length") or 0)
        if n <= 0:
            return {}
        if n > 256 * 1024 * 1024:
            raise ApiError(413, "body too large")
        try:
            return json.loads(self.rfile.read(n))
        except Exception:
            raise ApiError(400, "invalid json body")

    def _idem_header(self):
        return (self.headers.get("Idempotency-Key")
                or self.headers.get("X-Idempotency-Key")
                or self.headers.get("X-Idem-Key"))

    def _route_snapshot_item(self, method, path, qs):
        m = re.fullmatch(r"/api/snapshots?(?:/(?:snap-)?(\d+))?(?:/(.*))?", path)
        if not m:
            return False
        no_s = m.group(1)
        rest = m.group(2)
        if no_s is None:
            if path in SNAP_COLLECTION_PATHS or path in ("/api/snapshots/", "/api/snapshot/"):
                if method == "GET":
                    code, obj = h_list_snapshots()
                    self._send_json(code, obj)
                elif method == "POST":
                    code, obj = h_create_snapshot(self._read_json())
                    self._send_json(code, obj)
                else:
                    self._send_json(405, {"error": "method not allowed"})
                return True
            return False
        no = int(no_s)
        rest = rest or ""
        rest_parts = [unquote(x) for x in rest.split("/") if x != ""] if rest else []
        sub = rest_parts[0] if rest_parts else ""
        # 路径式取件：/api/snapshots/{no}/path/<p...>
        if sub == "path" and len(rest_parts) >= 2:
            fpath = "/".join(rest_parts[1:])
            if method == "GET":
                data, headers = h_snapshot_file(no, {"path": [fpath]})
                self._send_bytes(200, data, headers)
            else:
                self._send_json(405, {"error": "method not allowed"})
            return True
        if sub in ("tree", "entries", "list", "query", "page"):
            if method == "GET":
                code, obj = h_snapshot_tree(no, qs)
                self._send_json(code, obj)
            else:
                self._send_json(405, {"error": "method not allowed"})
            return True
        if sub in ("file", "files", "get", "fetch", "by-path"):
            if method == "GET":
                code_or_data = h_snapshot_file(no, qs)
                if isinstance(code_or_data, tuple) and len(code_or_data) == 2 and isinstance(code_or_data[0], (bytes, bytearray)):
                    data, headers = code_or_data
                    self._send_bytes(200, data, headers)
                else:
                    code, obj = code_or_data
                    self._send_json(code, obj)
            else:
                self._send_json(405, {"error": "method not allowed"})
            return True
        if sub == "close":
            if method in ("POST",):
                code, obj = h_close_snapshot(no)
                self._send_json(code, obj)
            else:
                self._send_json(405, {"error": "method not allowed"})
            return True
        if sub == "":
            if method == "GET":
                # 带分页参数时等价于快照树查询
                if any(k in qs for k in ("prefix", "cursor", "limit", "page_size", "offset")):
                    code, obj = h_snapshot_tree(no, qs)
                else:
                    code, obj = h_snapshot_meta(no)
                self._send_json(code, obj)
            elif method in ("DELETE",):
                code, obj = h_close_snapshot(no)
                self._send_json(code, obj)
            else:
                self._send_json(405, {"error": "method not allowed"})
            return True
        # 未知子路径：若像路径则尝试快照取件
        if method == "GET":
            with S.lock:
                data, headers = _fetch_path(("snapshot", no), rest)
            self._send_bytes(200, data, headers)
            return True
        return False

    def _dispatch(self, method):
        parsed = urlparse(self.path)
        path = parsed.path
        qs = parse_qs(parsed.query)
        try:
            if method == "GET":
                if path == "/":
                    body = PAGE.encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "text/html; charset=utf-8")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                if path == "/healthz":
                    return self._send_json(200 if S.ready else 503, {"ok": S.ready})
                if path == "/api/status":
                    code, obj = h_status()
                    return self._send_json(code, obj)
                if path == "/api/reconcile":
                    return self._send_json(200, S.reconcile or {"state": "pending"})
                if path in STORAGE_PATHS:
                    code, obj = h_storage()
                    return self._send_json(code, obj)
                if path == "/api/orders/recent":
                    code, obj = h_recent_orders()
                    return self._send_json(code, obj)
                if path in TREE_QUERY_PATHS:
                    code, obj = h_tree_query(qs)
                    return self._send_json(code, obj)
                if path in FILE_QUERY_PATHS:
                    data, headers = h_path_fetch(qs)
                    return self._send_bytes(200, data, headers)
                # 路径式当前树取件
                m = re.fullmatch(r"/api/(?:tree/path|tree/by-path|paths|tree)/(?P<p>.+)", path)
                if m:
                    with S.lock:
                        data, headers = _fetch_path(("tree",), unquote(m.group("p")))
                    return self._send_bytes(200, data, headers)
                # /api/tree/<任意相对路径> 兜底按路径取件（已知子资源已在前面路由）
                m = re.fullmatch(r"/api/tree/(?P<p>.+)", path)
                if m and not m.group("p").startswith(("entries", "list", "query", "page",
                                                      "file", "path", "get", "fetch",
                                                      "by-path", "batches", "batch",
                                                      "commit", "apply", "update",
                                                      "publish", "submit", "fill",
                                                      "compact")):
                    with S.lock:
                        data, headers = _fetch_path(("tree",), unquote(m.group("p")))
                    return self._send_bytes(200, data, headers)
                # 快照系列
                if re.fullmatch(r"/api/snapshots?(?:/.*)?", path):
                    if self._route_snapshot_item(method, path, qs):
                        return
                m = re.fullmatch(r"/api/orders/(\d+)", path)
                if m:
                    code, obj = h_order_info(int(m.group(1)))
                    return self._send_json(code, obj)
                m = re.fullmatch(r"/api/artifacts/(\d+)/info", path)
                if m:
                    code, obj = h_artifact_info(int(m.group(1)))
                    return self._send_json(code, obj)
                m = re.fullmatch(r"/api/artifacts/(\d+)", path)
                if m:
                    data, headers = h_download(int(m.group(1)))
                    return self._send_bytes(200, data, headers)
                return self._send_json(404, {"error": "not found"})

            if method == "POST":
                if path == "/api/cutover":
                    code, obj = h_cutover()
                    return self._send_json(code, obj)
                if path == "/api/orders":
                    code, obj = h_create(self._read_json())
                    return self._send_json(code, obj)
                if path == "/api/reconcile":
                    code, obj = h_reconcile(self._read_json())
                    return self._send_json(code, obj)
                if path in BATCH_PATHS:
                    code, obj = h_tree_batch(self._read_json(), self._idem_header())
                    return self._send_json(code, obj)
                if path in COMPACT_PATHS:
                    code, obj = h_compact(self._read_json() if int(self.headers.get("Content-Length") or 0) else None)
                    return self._send_json(code, obj)
                if path in SNAP_COLLECTION_PATHS:
                    code, obj = h_create_snapshot(self._read_json())
                    return self._send_json(code, obj)
                if re.fullmatch(r"/api/snapshots?(?:/.*)?", path):
                    if self._route_snapshot_item(method, path, qs):
                        return
                m = re.fullmatch(r"/api/orders/(\d+)/chunks", path)
                if m:
                    code, obj = h_upload_chunk(int(m.group(1)), self._read_json())
                    return self._send_json(code, obj)
                m = re.fullmatch(r"/api/orders/(\d+)/void", path)
                if m:
                    code, obj = h_void(int(m.group(1)))
                    return self._send_json(code, obj)
                m = re.fullmatch(r"/api/orders/(\d+)/finalize", path)
                if m:
                    code, obj = h_finalize(int(m.group(1)))
                    return self._send_json(code, obj)
                m = re.fullmatch(r"/api/artifacts/(\d+)/retire", path)
                if m:
                    code, obj = h_retire_artifact(int(m.group(1)), self._read_json())
                    return self._send_json(code, obj)
                m = re.fullmatch(r"/api/artifact/(\d+)/retire", path)
                if m:
                    code, obj = h_retire_artifact(int(m.group(1)), self._read_json())
                    return self._send_json(code, obj)
                if path in ("/api/admin/retire", "/api/retire"):
                    body = self._read_json()
                    ano = body.get("artifact_no", body.get("artifact_id", body.get("no")))
                    if not isinstance(ano, int):
                        raise ApiError(400, "artifact_no required")
                    code, obj = h_retire_artifact(ano, body)
                    return self._send_json(code, obj)
                return self._send_json(404, {"error": "not found"})

            if method == "DELETE":
                m = re.fullmatch(r"/api/artifacts/(\d+)", path)
                if m:
                    code, obj = h_retire_artifact(int(m.group(1)), None)
                    return self._send_json(code, obj)
                if re.fullmatch(r"/api/snapshots?(?:/.*)?", path):
                    if self._route_snapshot_item(method, path, qs):
                        return
                return self._send_json(404, {"error": "not found"})

            if method == "PUT":
                if path in BATCH_PATHS:
                    code, obj = h_tree_batch(self._read_json(), self._idem_header())
                    return self._send_json(code, obj)
                return self._send_json(404, {"error": "not found"})

            return self._send_json(405, {"error": "method not allowed"})
        except ApiError as e:
            try:
                self._send_json(e.code, {"error": e.msg, **e.extra})
            except Exception:
                pass
        except (BrokenPipeError, ConnectionResetError):
            pass
        except Exception as e:
            import traceback
            traceback.print_exc()
            try:
                self._send_json(500, {"error": "%s: %s" % (type(e).__name__, e)})
            except Exception:
                pass

    def do_GET(self):
        self._dispatch("GET")

    def do_POST(self):
        self._dispatch("POST")

    def do_DELETE(self):
        self._dispatch("DELETE")

    def do_PUT(self):
        self._dispatch("PUT")


# ---------------------------------------------------------------- 启动与恢复
def init():
    # 新库是切流后的永久主库候选，必须就绪；旧库在 compose 中通常同时健康，
    # 但「切流停旧后只重启 web」时旧库可能已停，不能因旧库不可达而退出。
    new_ok = False
    for _ in range(60):
        if db_health(NEW_DB_URL):
            new_ok = True
            break
        time.sleep(1)
    if not new_ok:
        raise SystemExit("new db unreachable")
    old_ok = db_health(OLD_DB_URL)

    marker = None
    try:
        rows = db_one("new", "SELECT value FROM meta WHERE key='primary'")
        marker = rows[0][0] if rows else None
    except Exception:
        marker = None
    if marker == "new":
        S.primary = "new"
    else:
        S.primary = "old"
        if not old_ok:
            for _ in range(30):
                if db_health(OLD_DB_URL):
                    old_ok = True
                    break
                time.sleep(1)
            if not old_ok:
                raise SystemExit("primary=old but old db unreachable and no cutover marker in new db")

    p = S.primary
    with S.lock:
        m1 = db_one(p, "SELECT COALESCE(MAX(upload_no),0) FROM orders")[0][0]
        c1 = db_one(p, "SELECT value FROM counters WHERE name='upload_no'")
        S.next_upload_no = max(m1, c1[0][0] if c1 else 0) + 1
        m2 = db_one(p, "SELECT COALESCE(MAX(artifact_no),0) FROM artifacts")[0][0]
        c2 = db_one(p, "SELECT value FROM counters WHERE name='artifact_no'")
        S.next_artifact_no = max(m2, c2[0][0] if c2 else 0) + 1
        mt = db_one(p, "SELECT COALESCE(MAX(seq),0) FROM tree_batches")[0][0]
        ct = db_one(p, "SELECT value FROM counters WHERE name='tree_seq'")
        S.next_tree_seq = max(mt, ct[0][0] if ct else 0) + 1
        ms = db_one(p, "SELECT COALESCE(MAX(snapshot_no),0) FROM snapshots")[0][0]
        cs = db_one(p, "SELECT value FROM counters WHERE name='snapshot_no'")
        S.next_snapshot_no = max(ms, cs[0][0] if cs else 0) + 1
        if S.primary == "new" and marker == "new":
            # 切流已在持久标记中确认：重启后直接呈现 done，再次调用切流幂等返回
            S.cutover = {"state": "done", "started_at": None, "finished_at": time.time(),
                         "duration_ms": None, "copied_rows": 0, "replayed_ops": 0,
                         "error": None, "recovered": True}
        S.ready = True
    event("服务就绪：主库=%s（marker=%s），下一上传单号 #%d，下一制品号 #%d，"
          "下一发行序号 #%d，下一快照 #%d"
          % (S.primary, marker, S.next_upload_no, S.next_artifact_no,
             S.next_tree_seq, S.next_snapshot_no))


def main():
    init()
    threading.Thread(target=probe_loop, daemon=True).start()
    srv = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    srv.daemon_threads = True
    print("[web] console on :%d" % PORT, flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
