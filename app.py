"""Parqly: a tiny DuckDB + Flask query browser for parquet files. Made by Prashant Tiwari.

The parquet file is exposed as a view called `data`, so write e.g.
    SELECT * FROM data LIMIT 10
"""
import base64
import hmac
import json
import os
import re
import sqlite3
import tempfile
import threading
import time
import uuid
from contextlib import contextmanager
from pathlib import Path

import duckdb
from flask import Flask, Response, after_this_request, g, jsonify, render_template, request, send_file
from werkzeug.exceptions import RequestEntityTooLarge
from werkzeug.utils import secure_filename

HERE = Path(__file__).resolve().parent
CONFIG_FILE = HERE / "config.json"
DEFAULT_CONFIG = {
    "parquet_path": "../data/cbr.parquet",
    "codebook_path": "../data/codebook.json",  # optional: column descriptions; "" to turn off
    "display_limit": 500,
    "query_timeout_s": 300,  # 0 = no limit
    "upload_dir": "uploads",  # where files uploaded from the page are stored
    "max_upload_mb": 4096,
    "db_path": "parqly.db",  # SQLite file for saved queries, notebooks and history
    "session_idle_min": 120,  # notebook sessions (temp tables etc.) are dropped after this long unused
}

# Hosting settings come from the environment (see README / parqly.service):
#   HOST (default 0.0.0.0 = all interfaces, reachable from the network; 127.0.0.1 = this machine only), PORT (default 5055),
#   PARQLY_USER / PARQLY_PASSWORD (old names PARQ_READER_* also work): when the password is set, every request needs HTTP basic auth.
AUTH_USER = os.environ.get("PARQLY_USER") or os.environ.get("PARQ_READER_USER") or "admin"
AUTH_PASSWORD = os.environ.get("PARQLY_PASSWORD") or os.environ.get("PARQ_READER_PASSWORD") or ""
FORMATS = {"csv": "FORMAT csv, HEADER", "parquet": "FORMAT parquet", "json": "FORMAT json, ARRAY true"}

app = Flask(__name__)
app.config["TEMPLATES_AUTO_RELOAD"] = True  # page edits show up on browser refresh
app.config["MAX_CONTENT_LENGTH"] = int(DEFAULT_CONFIG["max_upload_mb"]) * 1024 * 1024  # updated from config at startup

RUNNING = {}  # query id -> duckdb connection, so /api/cancel can interrupt it
RUNNING_LOCK = threading.Lock()


def load_config():
    cfg = dict(DEFAULT_CONFIG)
    if CONFIG_FILE.exists():
        cfg.update(json.loads(CONFIG_FILE.read_text()))
    return cfg


def save_config(cfg):
    CONFIG_FILE.write_text(json.dumps(cfg, indent=2) + "\n")


def resolve_path(p):
    path = Path(os.path.expanduser(p))
    return path if path.is_absolute() else (HERE / path).resolve()


def upload_dir():
    d = resolve_path(load_config().get("upload_dir") or "uploads")
    d.mkdir(parents=True, exist_ok=True)
    return d


def sql_str(s):
    return "'" + str(s).replace("'", "''") + "'"


def uploaded_files():
    """Uploaded parquet files, newest first, each with the SQL view name it can be queried by."""
    d = upload_dir()
    files = sorted(d.glob("*.parquet"), key=lambda p: p.stat().st_mtime, reverse=True)
    taken, out = {"data"}, []
    for p in sorted(files, key=lambda p: p.name):  # names assigned in name order, so they don't shift with upload order
        base = re.sub(r"[^a-z0-9_]+", "_", p.stem.lower()).strip("_") or "file"
        if base[0].isdigit():
            base = "t_" + base
        view, n = base, 2
        while view in taken:
            view, n = f"{base}_{n}", n + 1
        taken.add(view)
        out.append((p, view))
    order = {p: i for i, p in enumerate(files)}
    out.sort(key=lambda t: order[t[0]])
    return out


def views_key():
    """Changes whenever the current file or the set of uploads changes, so sessions know to refresh their views."""
    path = resolve_path(load_config()["parquet_path"])
    return (str(path), path.stat().st_mtime if path.exists() else None,
            tuple((str(p), p.stat().st_mtime, v) for p, v in uploaded_files()))


def attach_views(con, strict=True):
    path = resolve_path(load_config()["parquet_path"])
    if path.exists():
        try:
            con.execute(f"CREATE OR REPLACE VIEW data AS SELECT * FROM read_parquet({sql_str(path)})")
        except Exception:
            if strict:
                raise
    elif strict:
        raise FileNotFoundError(f"Parquet file not found: {path}")
    for p, view in uploaded_files():  # every uploaded file is also queryable by its own name
        try:
            con.execute(f'CREATE OR REPLACE VIEW "{view}" AS SELECT * FROM read_parquet({sql_str(p)})')
        except Exception:
            pass  # unreadable file, or a table of that name made in a notebook: skip it


def new_connection():
    con = duckdb.connect()
    # relative paths in read_parquet('...') resolve from the repo root, then from this app's folder
    con.execute(f"SET file_search_path='{HERE.parent},{HERE}'")
    return con


def connect():
    con = new_connection()
    try:
        attach_views(con)
    except Exception:
        con.close()
        raise
    return con


# ---------- notebook sessions: one long-lived DuckDB connection per notebook, like a Jupyter kernel ----------

class Session:
    def __init__(self):
        self.con, self.lock, self.last, self.key = new_connection(), threading.Lock(), time.time(), None


SESSIONS = {}
SESSIONS_LOCK = threading.Lock()
MAX_SESSIONS = 50


def close_session(s):
    try:
        s.con.interrupt()
    except Exception:
        pass
    if s.lock.acquire(timeout=10):
        try:
            s.con.close()
        finally:
            s.lock.release()


def get_session(sid):
    """Returns (session, created_now). Drops sessions unused for session_idle_min."""
    idle = float(load_config().get("session_idle_min") or 120) * 60
    now, dead = time.time(), []
    with SESSIONS_LOCK:
        for k, s in list(SESSIONS.items()):
            if k != sid and now - s.last > idle and not s.lock.locked():
                dead.append(SESSIONS.pop(k))
        while len(SESSIONS) >= MAX_SESSIONS and sid not in SESSIONS:
            k = min((k for k, s in SESSIONS.items() if not s.lock.locked()), key=lambda k: SESSIONS[k].last, default=None)
            if k is None:
                break
            dead.append(SESSIONS.pop(k))
        s = SESSIONS.get(sid)
        created = s is None
        if created:
            s = SESSIONS[sid] = Session()
    for d in dead:
        close_session(d)
    return s, created


def end_session(sid):
    with SESSIONS_LOCK:
        s = SESSIONS.pop(sid, None)
    if s:
        close_session(s)
    return bool(s)


# ---------- SQLite store: saved queries, notebooks, history ----------

SCHEMA = """
CREATE TABLE IF NOT EXISTS queries (
  id TEXT PRIMARY KEY, name TEXT NOT NULL UNIQUE, sql TEXT NOT NULL, created REAL NOT NULL, updated REAL NOT NULL);
CREATE TABLE IF NOT EXISTS notebooks (
  id TEXT PRIMARY KEY, name TEXT NOT NULL, cells TEXT NOT NULL, created REAL NOT NULL, updated REAL NOT NULL);
CREATE TABLE IF NOT EXISTS history (
  id INTEGER PRIMARY KEY AUTOINCREMENT, at REAL NOT NULL, sql TEXT NOT NULL, source TEXT,
  ok INTEGER, rows INTEGER, more INTEGER, ms REAL, error TEXT);
CREATE INDEX IF NOT EXISTS history_sql ON history(sql);
"""
HISTORY_MAX = 2000
_db_ready = set()


@contextmanager
def store():
    path = resolve_path(load_config().get("db_path") or "parqly.db")
    fresh = not path.exists()
    con = sqlite3.connect(path, timeout=15)
    con.row_factory = sqlite3.Row
    try:
        if fresh or str(path) not in _db_ready:  # first use, or the file was deleted while running
            con.execute("PRAGMA journal_mode=WAL")
            con.executescript(SCHEMA)
            _db_ready.add(str(path))
        with con:  # commits, or rolls back on error
            yield con
    finally:
        con.close()


def record_history(sql, source, results):
    sql = (sql or "").strip()
    if not sql:
        return
    last = results[-1] if results else {}
    err = next((r["error"] for r in results if "error" in r), None)
    ms = round(sum(r.get("elapsed_ms", 0) for r in results), 1)
    try:
        with store() as c:
            c.execute("DELETE FROM history WHERE sql = ?", (sql,))
            c.execute("INSERT INTO history (at, sql, source, ok, rows, more, ms, error) VALUES (?,?,?,?,?,?,?,?)",
                      (time.time(), sql, source, err is None, None if err else len(last.get("rows", [])),
                       bool(last.get("truncated")), ms, err))
            c.execute("DELETE FROM history WHERE id NOT IN (SELECT id FROM history ORDER BY id DESC LIMIT ?)", (HISTORY_MAX,))
    except Exception as e:  # history is a convenience: never fail a query over it
        print(f"history not saved: {e}", flush=True)


FILE_CALL = re.compile(r"(?i)\b(?:read_parquet|parquet_scan)\s*\(([^()]*)\)")
FROM_FILE = re.compile(r"(?i)\b(FROM|JOIN)(\s+)'((?:[^']|'')*\.parquet)'")
LITERAL = re.compile(r"'((?:[^']|'')*)'")


def duckdb_can_find(p):
    """Roughly how DuckDB resolves a file path here: absolute, or relative to file_search_path / the working dir."""
    if any(c in p for c in "*?[") or "://" in p:
        return True  # globs and remote paths: leave to DuckDB
    path = Path(os.path.expanduser(p))
    if path.is_absolute():
        return path.exists()
    return any((base / path).exists() for base in (HERE.parent, HERE, Path.cwd()))


def remap_files(sql):
    """Points parquet paths that don't exist on this server (e.g. read_parquet('data/cbr.parquet') written on
    another machine) at the uploaded file of the same name. Returns the SQL to run and notes on what was changed."""
    uploads = {p.name: p for p, _ in uploaded_files()}
    if not uploads:
        return sql, []
    lower = {k.lower(): v for k, v in uploads.items()}
    notes = []

    def fix(lit):
        p = lit.replace("''", "'")
        if not p.lower().endswith(".parquet") or duckdb_can_find(p):
            return None
        name = Path(p).name
        hit = uploads.get(name) or uploads.get(secure_filename(name)) or lower.get(name.lower())
        if not hit:
            return None
        note = f"'{p}' is not on this server, so the uploaded {os.path.relpath(hit, HERE)} was read instead"
        if note not in notes:
            notes.append(note)
        return sql_str(hit)

    def in_call(m):
        args = LITERAL.sub(lambda lm: fix(lm.group(1)) or lm.group(0), m.group(1))
        return m.group(0)[: m.start(1) - m.start()] + args + ")"

    sql = FILE_CALL.sub(in_call, sql)
    sql = FROM_FILE.sub(lambda m: m.group(1) + m.group(2) + (fix(m.group(3)) or f"'{m.group(3)}'"), sql)
    return sql, notes


def missing_file_hint():
    ups = uploaded_files()
    if not ups:
        return "\n\nNo files have been uploaded yet. Upload the file, then query it as data."
    names = ", ".join(f"{view} ({os.path.relpath(p, HERE)})" for p, view in ups[:15])
    return f"\n\nQuery the current file as data, or an uploaded file by its name: {names}"


def clean_sql(sql):
    return (sql or "").strip().rstrip(";").strip()


def get_statements(body):
    stmts = body.get("statements")
    if stmts is None:
        stmts = [body.get("sql")]
    return [s for s in (clean_sql(s) for s in stmts) if s]


class Tracked:
    """A connection registered under a query id, interrupted on cancel or timeout."""

    def __init__(self, qid, session=None):
        self.qid, self.timer, self.timed_out = qid, None, False
        self.sess, self.new_session = None, False
        if session:
            self.sess, self.new_session = get_session(str(session))
            if not self.sess.lock.acquire(blocking=False):
                raise RuntimeError("This notebook is still running a query: wait for it, or press Stop.")
            try:
                key = views_key()
                if key != self.sess.key:  # file switched or new upload since last run
                    attach_views(self.sess.con, strict=False)
                    self.sess.key = key
            except Exception:
                self.sess.lock.release()
                raise
            self.con = self.sess.con
        else:
            self.con = connect()

    def __enter__(self):
        if self.qid:
            with RUNNING_LOCK:
                RUNNING[self.qid] = self.con
        timeout = float(load_config().get("query_timeout_s") or 0)
        if timeout > 0:
            self.timer = threading.Timer(timeout, self._timeout, args=(timeout,))
            self.timer.start()
        return self

    def _timeout(self, secs):
        self.timed_out = secs
        self.con.interrupt()

    def error(self, e):
        if self.timed_out:
            return f"Stopped: query ran longer than the {self.timed_out:g}s limit (query_timeout_s in config.json)"
        if "INTERRUPT" in str(e).upper():
            return "Cancelled"
        if "No files found that match" in str(e):
            return str(e) + missing_file_hint()
        if self.sess and re.search(r"Table with name data does not exist", str(e)):
            return str(e) + "\n\nNo current file is set: pick one in the uploads list or upload one."
        return str(e)

    def __exit__(self, *exc):
        if self.timer:
            self.timer.cancel()
        if self.qid:
            with RUNNING_LOCK:
                RUNNING.pop(self.qid, None)
        if self.sess:
            self.sess.last = time.time()
            self.sess.lock.release()
        else:
            self.con.close()


# Request log on the terminal (waitress prints none of its own). PARQLY_LOG=0 turns it off.
LOG_REQUESTS = os.environ.get("PARQLY_LOG", "1") != "0"


def log(msg):
    if LOG_REQUESTS:
        print(f"{time.strftime('%H:%M:%S')} {msg}", flush=True)


@app.before_request
def start_timer():
    g.t0 = time.perf_counter()


@app.after_request
def log_request(resp):
    if not request.path.startswith("/static/"):
        ms = (time.perf_counter() - g.get("t0", time.perf_counter())) * 1000
        log(f"{request.remote_addr} {request.method} {request.path} -> {resp.status_code} ({ms:.0f} ms)")
    return resp


@app.before_request
def require_auth():
    if not AUTH_PASSWORD:
        return None
    auth = request.headers.get("Authorization", "")
    if auth.startswith("Basic "):
        try:
            user, _, pw = base64.b64decode(auth[6:]).decode().partition(":")
        except Exception:
            user, pw = "", ""
        if hmac.compare_digest(user, AUTH_USER) and hmac.compare_digest(pw, AUTH_PASSWORD):
            return None
    return Response("Login required", 401, {"WWW-Authenticate": 'Basic realm="Parqly"'})


@app.errorhandler(RequestEntityTooLarge)
def too_large(_e):
    return jsonify(error=f"File is larger than the {load_config()['max_upload_mb']} MB limit (max_upload_mb in config.json)"), 413


@app.get("/")
def index():
    return render_template("index.html")


@app.route("/api/config", methods=["GET", "POST"])
def config():
    cfg = load_config()
    if request.method == "POST":
        body = request.get_json(force=True)
        if "parquet_path" in body:
            p = str(body["parquet_path"]).strip()
            if not resolve_path(p).exists():
                return jsonify(error=f"File not found: {resolve_path(p)}"), 400
            cfg["parquet_path"] = p
        if "display_limit" in body:
            cfg["display_limit"] = max(1, int(body["display_limit"]))
        save_config(cfg)
    return config_response(cfg)


def config_response(cfg):
    rel = os.path.relpath(upload_dir(), HERE)
    uploads = [{"path": f"{rel}/{p.name}", "name": p.name, "view": view,
                "uploaded": p.stat().st_mtime, "size": p.stat().st_size} for p, view in uploaded_files()]
    return jsonify(cfg | {"resolved_path": str(resolve_path(cfg["parquet_path"])), "uploads": uploads})


@app.post("/api/upload")
def upload():
    """Saves an uploaded parquet file into upload_dir, checks that DuckDB can read it, and makes it the current file."""
    f = request.files.get("file")
    if not f or not f.filename:
        return jsonify(error="No file uploaded"), 400
    name = secure_filename(f.filename)
    if not name.lower().endswith(".parquet"):
        return jsonify(error="Only .parquet files can be uploaded"), 400
    d = upload_dir()
    fd, tmp = tempfile.mkstemp(dir=d, suffix=".part")
    os.close(fd)
    try:
        f.save(tmp)
        con = duckdb.connect()
        try:
            con.execute(f"DESCRIBE SELECT * FROM read_parquet({sql_str(tmp)})")
        finally:
            con.close()
        os.replace(tmp, d / name)
    except Exception as e:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        return jsonify(error=f"Not a readable parquet file: {e}"), 400
    cfg = load_config()
    cfg["parquet_path"] = f"{os.path.relpath(d, HERE)}/{name}"
    save_config(cfg)
    return config_response(cfg)


@app.get("/api/schema")
def schema():
    try:
        con = connect()
        cols = con.execute("DESCRIBE data").fetchall()
        n = con.execute("SELECT count(*) FROM data").fetchone()[0]
        return jsonify(row_count=n, columns=[{"name": c[0], "type": c[1]} for c in cols])
    except Exception as e:
        log(f"  error: {str(e).splitlines()[0][:300]}")
        return jsonify(error=str(e)), 400


_codebook_cache = {}


@app.get("/api/codebook")
def codebook():
    """Column label -> {d: description, s: dataset}, from the codebook's `variables` list."""
    p = load_config().get("codebook_path") or ""
    path = resolve_path(p) if p else None
    if not path or not path.exists():
        return jsonify({})
    key = (str(path), path.stat().st_mtime)
    if key not in _codebook_cache:
        try:
            raw = json.loads(path.read_text())
            out = {}
            for v in raw.get("variables", []) if isinstance(raw, dict) else []:
                if v.get("label"):
                    out.setdefault(v["label"], {"d": v.get("description") or "", "s": v.get("dataset") or ""})
            _codebook_cache.clear()
            _codebook_cache[key] = out
        except Exception:
            return jsonify({})
    return jsonify(_codebook_cache[key])


@app.post("/api/query")
def query():
    """Runs each statement on one connection (so temp tables carry over) and returns one result per statement."""
    body = request.get_json(force=True)
    stmts = get_statements(body)
    limit = int(body.get("limit") or load_config()["display_limit"])
    if not stmts:
        return jsonify(error="Empty query"), 400
    results, new_session = [], False
    try:
        with Tracked(body.get("qid"), body.get("session")) as t:
            new_session = t.new_session
            for sql in stmts:
                t0 = time.perf_counter()
                run_sql, notes = remap_files(sql)
                try:
                    cur = t.con.execute(run_sql)
                    if cur.description is None:
                        res = dict(columns=[], rows=[], truncated=False)
                    else:
                        rows = cur.fetchmany(limit + 1)
                        res = dict(columns=[d[0] for d in cur.description], rows=rows[:limit], truncated=len(rows) > limit)
                except Exception as e:
                    results.append(dict(sql=sql, error=t.error(e)))
                    break  # later statements may depend on this one
                res.update(sql=sql, notes=notes, elapsed_ms=round((time.perf_counter() - t0) * 1000, 1))
                results.append(res)
    except Exception as e:  # e.g. parquet file missing
        log(f"  error: {str(e).splitlines()[0][:300]}")
        return jsonify(error=str(e)), 400
    for r in results:
        if "error" in r:
            log(f"  query failed: {r['error'].splitlines()[0][:300]}")
        else:
            log(f"  {len(r['rows'])} row(s) in {r['elapsed_ms']} ms: {' '.join(r['sql'].split())[:120]}")
    record_history(body.get("sql") or ";\n".join(stmts), "notebook" if body.get("session") else "editor", results)
    return app.response_class(json.dumps({"results": results, "session_new": new_session}, default=str),
                              mimetype="application/json")


@app.post("/api/cancel/<qid>")
def cancel(qid):
    with RUNNING_LOCK:
        con = RUNNING.get(qid)
    if con:
        con.interrupt()
    return jsonify(cancelled=bool(con))


@app.post("/api/download")
def download():
    """Runs all statements but the last (setup), then exports the last one in full."""
    body = request.get_json(force=True)
    stmts = get_statements(body)
    fmt = body.get("format", "csv")
    if not stmts or fmt not in FORMATS:
        return jsonify(error="Nothing to download"), 400
    fd, out = tempfile.mkstemp(suffix=f".{fmt}")
    os.close(fd)
    try:
        with Tracked(body.get("qid"), body.get("session")) as t:
            try:
                for sql in ([] if body.get("session") else stmts[:-1]):
                    t.con.execute(remap_files(sql)[0])
                t.con.execute(f"COPY ({remap_files(stmts[-1])[0]}) TO '{out}' ({FORMATS[fmt]})")
            except Exception as e:
                raise RuntimeError(t.error(e)) from e
    except Exception as e:
        os.unlink(out)
        log(f"  error: {str(e).splitlines()[0][:300]}")
        return jsonify(error=str(e)), 400

    @after_this_request
    def cleanup(resp):
        try:
            os.unlink(out)
        except OSError:
            pass
        return resp

    name = f"query_{time.strftime('%Y%m%d_%H%M%S')}.{fmt}"
    return send_file(out, as_attachment=True, download_name=name)


def _lan_ip():
    """Best guess at this machine's LAN address (no packets are sent)."""
    import socket
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.connect(("10.255.255.255", 1))
            return s.getsockname()[0]
    except OSError:
        return None


@app.post("/api/session/<sid>/restart")
def restart_session(sid):
    return jsonify(restarted=end_session(sid))


@app.get("/api/queries")
def list_queries():
    with store() as c:
        rows = c.execute("SELECT id, name, sql, created, updated FROM queries ORDER BY updated DESC").fetchall()
    return jsonify([dict(r) for r in rows])


@app.post("/api/queries")
def save_query():
    body = request.get_json(force=True)
    name, sql = str(body.get("name") or "").strip(), str(body.get("sql") or "")
    if not name or not sql.strip():
        return jsonify(error="A saved query needs a name and some SQL"), 400
    now = time.time()
    with store() as c:
        row = c.execute("SELECT id FROM queries WHERE name = ?", (name,)).fetchone()
        if row:
            qid = row["id"]
            c.execute("UPDATE queries SET sql = ?, updated = ? WHERE id = ?", (sql, now, qid))
        else:
            qid = uuid.uuid4().hex
            c.execute("INSERT INTO queries VALUES (?,?,?,?,?)", (qid, name, sql, now, now))
    return jsonify(id=qid, name=name, updated=now, replaced=bool(row))


@app.delete("/api/queries/<qid>")
def delete_query(qid):
    with store() as c:
        c.execute("DELETE FROM queries WHERE id = ?", (qid,))
    return jsonify(ok=True)


@app.get("/api/notebooks")
def list_notebooks():
    with store() as c:
        rows = c.execute("SELECT id, name, created, updated, json_array_length(cells) AS n_cells "
                         "FROM notebooks ORDER BY updated DESC").fetchall()
    return jsonify([dict(r) for r in rows])


@app.get("/api/notebooks/<nid>")
def get_notebook(nid):
    with store() as c:
        row = c.execute("SELECT * FROM notebooks WHERE id = ?", (nid,)).fetchone()
    if not row:
        return jsonify(error="Notebook not found"), 404
    return jsonify(dict(row) | {"cells": json.loads(row["cells"])})


@app.post("/api/notebooks/<nid>")
def save_notebook(nid):
    """Creates or updates a notebook (the page autosaves). POST rather than PUT so sendBeacon can flush on close."""
    body = request.get_json(force=True)
    cells = body.get("cells")
    if not re.fullmatch(r"[A-Za-z0-9-]{8,64}", nid) or not isinstance(cells, list):
        return jsonify(error="Bad notebook"), 400
    name = str(body.get("name") or "").strip() or "Untitled notebook"
    now = time.time()
    with store() as c:
        c.execute("INSERT INTO notebooks VALUES (?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET "
                  "name = excluded.name, cells = excluded.cells, updated = excluded.updated",
                  (nid, name, json.dumps(cells, default=str), now, now))
    return jsonify(id=nid, name=name, updated=now)


@app.delete("/api/notebooks/<nid>")
def delete_notebook(nid):
    with store() as c:
        c.execute("DELETE FROM notebooks WHERE id = ?", (nid,))
    end_session(nid)
    return jsonify(ok=True)


@app.get("/api/history")
def list_history():
    limit = min(int(request.args.get("limit", 300)), HISTORY_MAX)
    with store() as c:
        rows = c.execute("SELECT at, sql, source, ok, rows, more, ms, error FROM history ORDER BY id DESC LIMIT ?",
                         (limit,)).fetchall()
    return jsonify([dict(r) for r in rows])


@app.delete("/api/history")
def clear_history():
    with store() as c:
        c.execute("DELETE FROM history")
    return jsonify(ok=True)


@app.post("/api/history/import")
def import_history():
    """One-off import of the history a browser kept in localStorage before history moved to the server."""
    items = request.get_json(force=True)
    if not isinstance(items, list):
        return jsonify(error="Expected a list"), 400
    with store() as c:
        have = {r[0] for r in c.execute("SELECT sql FROM history")}
        for e in sorted(items, key=lambda e: e.get("at") or 0):  # oldest first, so ids keep the order
            sql = str(e.get("sql") or "").strip()
            if sql and sql not in have:
                rows = e.get("rows")
                c.execute("INSERT INTO history (at, sql, source, ok, rows, more, ms) VALUES (?,?,?,?,?,?,?)",
                          ((e.get("at") or 0) / 1000, sql, "editor", rows is not None, rows, bool(e.get("more")), e.get("ms")))
                have.add(sql)
    return jsonify(ok=True)


def main():
    if not CONFIG_FILE.exists():
        save_config(DEFAULT_CONFIG)
    max_bytes = int(load_config().get("max_upload_mb") or DEFAULT_CONFIG["max_upload_mb"]) * 1024 * 1024
    app.config["MAX_CONTENT_LENGTH"] = max_bytes
    host = os.environ.get("HOST", "0.0.0.0")
    port = int(os.environ.get("PORT", 5055))
    if host not in ("127.0.0.1", "localhost", "::1") and not AUTH_PASSWORD:
        print("WARNING: listening on a public interface without PARQLY_PASSWORD set. "
              "Anyone who can reach this port can run SQL that reads files on this machine.", flush=True)
    login = f" (login: {AUTH_USER})" if AUTH_PASSWORD else ""
    if host in ("0.0.0.0", "::", ""):
        print(f"Parqly listening on all interfaces, port {port}{login}:", flush=True)
        print(f"  http://127.0.0.1:{port}", flush=True)
        lan_ip = _lan_ip()
        if lan_ip:
            print(f"  http://{lan_ip}:{port}   (from other machines on the network)", flush=True)
    else:
        print(f"Parqly on http://{host}:{port}{login}", flush=True)
    try:
        from waitress import serve
    except ImportError:  # dev fallback
        app.run(host=host, port=port, debug=False, threaded=True)
        return
    serve(app, host=host, port=port, threads=int(os.environ.get("THREADS", 8)),
          max_request_body_size=max_bytes + 1024 * 1024, channel_timeout=600)


if __name__ == "__main__":
    main()
