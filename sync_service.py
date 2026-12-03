#!/usr/bin/env python3
# ZCode 会话同步服务 v2（NAS 中心化）——PC 端零预装脚本
# 架构: NAS 是唯一的控制面与数据面。
#   对任意受管 PC 只有两个要求: ①sshd(NAS 公钥已授权) ②python3。
#   所有同步逻辑由 NAS 经 `ssh <pc> "python -"` 随指令下发执行:
#     源机:   SNAP_SCRIPT  = backup 快照 + tar.gz 落源机临时目录, 返回 size/md5/文件名
#     NAS:    分块拉快照到本地, 注册一次性 HTTP 数据端点 /data/snap/<token>
#     目标机: MERGE_SCRIPT = 从 NAS HTTP 拉快照 → ATTACH 幂等合并(目录映射) → 回填任务索引 → 回报
# 同步方向语义: sync(target) = 把对端最新内容合并进 target。
import os, sys, json, time, sqlite3, subprocess, threading, datetime, urllib.parse, uuid, tarfile
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass

BASE = os.path.dirname(os.path.abspath(__file__))
SDB = os.path.join(BASE, "service.sqlite")
SNAP_DIR = os.path.join(BASE, "snapshots")
CONFIG_PATH = os.environ.get("ZSYNC_CONFIG", os.path.join(BASE, "config.json"))
PORT = 7777
BIND = "0.0.0.0"
DETECT_INTERVAL = 300
IDLE_MS = 15 * 60000
SYNC_TIMEOUT = 2400
CHUNK = 24 << 20
NODES = {}  # 由 load_config() 在启动时填充


class ConfigError(Exception):
    pass


def load_config(path):
    """加载双节点配置。

    节点键固定为 homepc / workpc（逻辑角色）；显示名、hostname、SSH 目标、
    NAS 可达地址与目录映射全部由 config.json 提供，代码不内置任何主机信息。
    """
    global NODES, PORT, BIND, DETECT_INTERVAL, IDLE_MS, SYNC_TIMEOUT, CHUNK, STATE
    if not os.path.exists(path):
        raise ConfigError(
            f"配置文件不存在: {path}\n"
            "请复制 config.example.json 为 config.json，并按你的环境填写。"
        )
    with open(path, encoding="utf-8") as f:
        cfg = json.load(f)
    nodes = cfg.get("nodes")
    if not isinstance(nodes, dict) or set(nodes) != {"homepc", "workpc"}:
        raise ConfigError("配置错误: nodes 必须恰好包含 homepc 与 workpc 两个键")
    for key, n in nodes.items():
        if not isinstance(n, dict):
            raise ConfigError(f"配置错误: nodes.{key} 必须是对象")
        missing = [f for f in ("name", "hostname", "ssh", "nas_url", "mappings") if f not in n]
        if missing:
            raise ConfigError(f"配置错误: nodes.{key} 缺少字段 {', '.join(missing)}")
        if not isinstance(n["ssh"], list) or not n["ssh"]:
            raise ConfigError(f"配置错误: nodes.{key}.ssh 必须是非空数组")
        if not isinstance(n["mappings"], list):
            raise ConfigError(f"配置错误: nodes.{key}.mappings 必须是数组")
        for pair in n["mappings"]:
            if not (isinstance(pair, list) and len(pair) == 2):
                raise ConfigError(f"配置错误: nodes.{key}.mappings 的每项必须是 [源路径, 目标路径]")
    NODES = nodes
    PORT = int(cfg.get("port", 7777))
    BIND = str(cfg.get("bind", "0.0.0.0"))
    DETECT_INTERVAL = int(cfg.get("detect_interval_sec", 300))
    IDLE_MS = int(cfg.get("idle_minutes", 15)) * 60000
    SYNC_TIMEOUT = int(cfg.get("sync_timeout_sec", 2400))
    CHUNK = int(cfg.get("chunk_mb", 24)) << 20
    STATE = {k: {} for k in NODES}
    STATE.update({"last_detect": 0, "auto_last": None, "auto_count": 0})

STATUSES = ("session", "message", "part", "todo", "session_entry",
            "model_usage", "turn_usage", "tool_usage", "input_history")

# ── 下发脚本（目标无关，db 路径用 ~ 展开）──
QUERY_STATS = (
    "import sqlite3, os, json\n"
    "con = sqlite3.connect(os.path.expanduser(r'~\\.zcode\\cli\\db\\db.sqlite'))\n"
    "n = con.execute('SELECT COUNT(*) FROM session').fetchone()[0]\n"
    "nm = con.execute('SELECT COUNT(*) FROM message').fetchone()[0]\n"
    "mx = con.execute('SELECT MAX(time_updated) FROM session').fetchone()[0]\n"
    "# 消息水位：合并后两机必然对齐（INSERT OR IGNORE 全量对齐），触发判定用它而非 session max\n"
    "# （session 行 time_updated 含元数据更新且合并不覆盖已存在行，用作判定会无限空转，09-17 实测）\n"
    "mm = con.execute('SELECT MAX(time_created) FROM message').fetchone()[0]\n"
    "print(json.dumps({'sessions': n, 'messages': nm, 'max_time_updated': mx, 'message_watermark': mm}))\n"
)
QUERY_SESSIONS = (
    "import sqlite3, os, json\n"
    "con = sqlite3.connect(os.path.expanduser(r'~\\.zcode\\cli\\db\\db.sqlite'))\n"
    "rows = con.execute('SELECT s.id, s.title, s.task_type, s.time_updated,"
    " (SELECT COUNT(*) FROM message m WHERE m.session_id = s.id) FROM session s').fetchall()\n"
    "print(json.dumps([{'id': r[0], 'title': r[1] or '', 'type': r[2] or '',"
    " 'updated': r[3] or 0, 'messages': r[4] or 0} for r in rows]))\n"
)
QUERY_MAXROWIDS = (
    "import sqlite3, os, json\n"
    "con = sqlite3.connect(os.path.expanduser(r'~\\.zcode\\cli\\db\\db.sqlite'))\n"
    "wm = {t: con.execute(f'SELECT COALESCE(MAX(rowid), 0) FROM {t}').fetchone()[0]\n"
    "      for t in ('message', 'part', 'tool_usage', 'model_usage', 'turn_usage')}\n"
    "print(json.dumps(wm))\n"
)
SNAP_SCRIPT = (
    "import os, sys, tarfile, hashlib, json, sqlite3, datetime\n"
    "cli = os.path.join(os.path.expanduser('~'), '.zcode', 'cli')\n"
    "tmp = os.path.join(os.path.expanduser('~'), '.zcode', '_sync_snap')\n"
    "os.makedirs(tmp, exist_ok=True)\n"
    "stamp = datetime.datetime.now().strftime('%Y%m%d-%H%M%S')\n"
    "snap = os.path.join(tmp, f'snap-{stamp}.sqlite')\n"
    "pkg = os.path.join(tmp, f'snap-{stamp}.tar.gz')\n"
    "try:\n"
    "    src = sqlite3.connect(os.path.join(cli, 'db', 'db.sqlite'))\n"
    "    dst = sqlite3.connect(snap)\n"
    "    for _ in range(3):\n"
    "        try:\n"
    "            src.backup(dst); break\n"
    "        except sqlite3.OperationalError as e:\n"
    "            err = str(e)\n"
    "    else:\n"
    "        print(json.dumps({'error': 'snapshot busy: ' + err})); sys.exit(0)\n"
    "    chk = dst.execute('PRAGMA quick_check').fetchone()[0]\n"
    "    wm = {t: dst.execute(f'SELECT COALESCE(MAX(rowid), 0) FROM {t}').fetchone()[0]\n"
    "          for t in ('message', 'part', 'tool_usage', 'model_usage', 'turn_usage')}\n"
    "    dst.close(); src.close()\n"
    "    if chk != 'ok':\n"
    "        print(json.dumps({'error': 'quick_check: ' + chk})); sys.exit(0)\n"
    "    with tarfile.open(pkg, 'w:gz', compresslevel=5) as tf:\n"
    "        tf.add(snap, arcname='db/db.sqlite')\n"
    "    try: os.remove(snap)\n"
    "    except OSError: pass\n"
    "    h = hashlib.md5()\n"
    "    with open(pkg, 'rb') as f:\n"
    "        for c in iter(lambda: f.read(4 << 20), b''):\n"
    "            h.update(c)\n"
    "    print(json.dumps({'size': os.path.getsize(pkg), 'md5': h.hexdigest(),"
    " 'file': os.path.basename(pkg), 'wm': wm}))\n"
    "except Exception as e:\n"
    "    print(json.dumps({'error': repr(e)}))\n"
)

# 合并导入脚本：argv[1]=快照下载 URL。ATTACH 源库幂等合并 + 映射 + 回填任务索引。
def build_merge_script(mappings, base_url):
    map_pairs = json.dumps([[m[0], m[1]] for m in mappings])
    return (
        "import os, sys, json, sqlite3, urllib.request, tarfile, tempfile, shutil\n"
        "url = sys.argv[1]\n"
        "MAP = " + map_pairs + "\n"
        "def map_dir(d):\n"
        "    if not d: return d\n"
        "    low = d.lower()\n"
        "    for src, dstm in MAP:\n"
        "        if low.startswith(src.lower()):\n"
        "            return dstm + d[len(src):]\n"
        "    return d\n"
        "tmpd = tempfile.mkdtemp(prefix='zsync_')\n"
        "try:\n"
        "    pkg = os.path.join(tmpd, 'snap.tar.gz')\n"
        "    urllib.request.urlretrieve(url, pkg)\n"
        "    ex = os.path.join(tmpd, 'x')\n"
        "    with tarfile.open(pkg, 'r:gz') as tf: tf.extractall(ex)\n"
        "    snap_path = os.path.join(ex, 'db', 'db.sqlite')\n"
        "    cli = os.path.join(os.path.expanduser('~'), '.zcode', 'cli')\n"
        "    local = os.path.join(cli, 'db', 'db.sqlite')\n"
        "    con = sqlite3.connect(local, timeout=30)\n"
        "    con.execute(\"ATTACH DATABASE ? AS snap\", (snap_path,))\n"
        "    before = {t: con.execute(f'SELECT COUNT(*) FROM main.{t}').fetchone()[0] for t in ('session','message','part','todo','tool_usage')}\n"
        "    for t in ('message','part','todo','session_entry','model_usage','turn_usage','tool_usage'):\n"
        "        con.execute(f'INSERT OR IGNORE INTO main.{t} SELECT * FROM snap.{t}')\n"
        "    cols = 'id, project_id, workspace_id, parent_id, slug, directory, path, title, version, share_url,'\n"
        "    cols += ' summary_additions, summary_deletions, summary_files, summary_diffs, revert, permission,'\n"
        "    cols += ' time_created, time_updated, time_compacting, time_archived, task_type, title_source,'\n"
        "    cols += ' title_message_id, time_title_updated, trace_id'\n"
        "    ins = 'INSERT OR IGNORE INTO main.session (' + cols + ') SELECT ' + cols + ' FROM snap.session'\n"
        "    known = {r[0] for r in con.execute('SELECT id FROM main.session')}\n"
        "    con.execute(ins)\n"
        "    rows = con.execute('SELECT id, directory, project_id FROM snap.session').fetchall()\n"
        "    for sid, directory, pid in rows:\n"
        "        if sid in known:\n"
        "            # 已存在会话保留本机目录归属（映射会把拍平目录反向改写，造成 tasks 索引双归属，09-22 实测）\n"
        "            con.execute('UPDATE main.session SET time_updated=MAX(time_updated, COALESCE((SELECT time_updated FROM snap.session WHERE id=?), 0))'\n"
        "                        ' WHERE id=?', (sid, sid))\n"
        "            continue\n"
        "        nd = map_dir(directory)\n"
        "        npid = 'proj_' + nd.lower().replace(':', '').replace('\\\\', '-')\n"
        "        con.execute('UPDATE main.session SET directory=?, path=?, project_id=?,'\n"
        "                    ' time_updated=MAX(time_updated, COALESCE((SELECT time_updated FROM snap.session WHERE id=?), 0))'\n"
        "                    ' WHERE id=?', (nd, nd, npid, sid, sid))\n"
        "    con.execute('INSERT OR IGNORE INTO main.input_history SELECT * FROM snap.input_history')\n"
        "    con.execute(\"DELETE FROM main.session_input WHERE status='admitted'\")\n"
        "    con.commit()\n"
        "    after = {t: con.execute(f'SELECT COUNT(*) FROM main.{t}').fetchone()[0] for t in before}\n"
        "    con.close()\n"
        "    added = {t: after[t] - before[t] for t in before if after[t] != before[t]}\n"
        "    print(json.dumps({'ok': True, 'added': added}))\n"
        "except Exception as e:\n"
        "    try: con.close()\n"
        "    except Exception: pass\n"
        "    print(json.dumps({'ok': False, 'error': repr(e)}))\n"
        "finally:\n"
        "    shutil.rmtree(tmpd, ignore_errors=True)\n"
    )


LOCK = threading.RLock()
SYNC_LOCK = threading.Lock()
STATE = {k: {} for k in NODES}
STATE.update({"last_detect": 0, "auto_last": None, "auto_count": 0})
SNAP_TOKENS = {}   # token -> (文件路径, 过期时间)


def now_s():
    return datetime.datetime.now().strftime("%m-%d %H:%M:%S")


# ── 增量同步（默认模式）：大表按 rowid 水位只传新增，session/todo 元数据每轮全量（KB 级）──
INC_TABLES = ("message", "part", "tool_usage", "model_usage", "turn_usage")


def build_export_inc_script(wm_b64):
    """源机增量导出脚本（v3 落文件版）：argv[1]=base64(水位 JSON)。base64 防 cmd 剥引号。
    🔴 输出落源机 gz 文件而非 stdout：大增量（一个月水位差 = 数百MB JSON）经 stdout 被
    NAS capture 进内存会撑爆服务进程（11-12 实测死亡循环根因）；改由 NAS 分块拉取，24MB 内存峰值。"""
    return (
        "import sqlite3, os, json, sys, base64, gzip, hashlib, datetime\n"
        "sys.stdout.reconfigure(encoding='utf-8', errors='replace')\n"
        "con = sqlite3.connect(os.path.expanduser(r'~\\.zcode\\cli\\db\\db.sqlite'))\n"
        "con.row_factory = sqlite3.Row\n"
        "wm = json.loads(base64.b64decode(sys.argv[1]))\n"
        "tmp = os.path.join(os.path.expanduser('~'), '.zcode', '_sync_snap')\n"
        "os.makedirs(tmp, exist_ok=True)\n"
        "stamp = datetime.datetime.now().strftime('%Y%m%d-%H%M%S')\n"
        "out_path = os.path.join(tmp, f'inc-{stamp}.json.gz')\n"
        "wm_new = {}\n"
        "with gzip.open(out_path, 'wt', encoding='utf-8') as f:\n"
        "    f.write('{\"wm_new\":{')\n"
        "    first = True\n"
        "    for t, w in wm.items():\n"
        "        wm_new[t] = con.execute(f'SELECT COALESCE(MAX(rowid), 0) FROM {t}').fetchone()[0]\n"
        "        f.write(('' if first else ',') + json.dumps(t) + ':' + str(wm_new[t]))\n"
        "        first = False\n"
        "    f.write('},\"tables\":{')\n"
        "    first = True\n"
        "    for t, w in wm.items():\n"
        "        rows = [dict(r) for r in con.execute(f'SELECT * FROM {t} WHERE rowid > ?', (w,))]\n"
        "        f.write(('' if first else ',') + json.dumps(t) + ':' + json.dumps(rows, ensure_ascii=False, default=str))\n"
        "        first = False\n"
        "    f.write('},\"sessions\":')\n"
        "    f.write(json.dumps([dict(r) for r in con.execute('SELECT * FROM session')], ensure_ascii=False, default=str))\n"
        "    f.write(',\"todo\":')\n"
        "    f.write(json.dumps([dict(r) for r in con.execute('SELECT * FROM todo')], ensure_ascii=False, default=str))\n"
        "    f.write('}')\n"
        "h = hashlib.md5()\n"
        "with open(out_path, 'rb') as f:\n"
        "    for c in iter(lambda: f.read(4 << 20), b''):\n"
        "        h.update(c)\n"
        "print(json.dumps({'size': os.path.getsize(out_path), 'md5': h.hexdigest(), 'file': os.path.basename(out_path)}))\n"
    )


def build_merge_inc_script(mappings):
    """目标机增量合并脚本：argv[1]=NAS 数据端点 URL。按 id 幂等插入，session 元数据更新，todo 按会话 REPLACE，回填任务索引。"""
    map_pairs = json.dumps([[m[0], m[1]] for m in mappings])
    return (
        "import os, sys, json, sqlite3, urllib.request, tempfile, shutil, uuid, gzip\n"
        "sys.stdout.reconfigure(encoding='utf-8', errors='replace')\n"
        "url = sys.argv[1]\n"
        "MAP = " + map_pairs + "\n"
        "def map_dir(d):\n"
        "    if not d: return d\n"
        "    low = d.lower()\n"
        "    for src, dstm in MAP:\n"
        "        if low.startswith(src.lower()):\n"
        "            return dstm + d[len(src):]\n"
        "    return d\n"
        "tmpd = tempfile.mkdtemp(prefix='zsync_')\n"
        "con = None\n"
        "try:\n"
        "    pkg = os.path.join(tmpd, 'inc.json.gz')\n"
        "    # 分块 Range 续传下载（relay 大文件单发必超时；24MB/块 + 每块重试，11-12 改造）\n"
        "    r0 = urllib.request.urlopen(urllib.request.Request(url, headers={'Range': 'bytes=0-0'}), timeout=60)\n"
        "    total = int(r0.headers['Content-Range'].split('/')[1])\n"
        "    got = 0\n"
        "    with open(pkg, 'wb') as f:\n"
        "        while got < total:\n"
        "            end = min(got + (" + str(CHUNK) + ") - 1, total - 1)\n"
        "            d = b''\n"
        "            for att in range(8):\n"
        "                try:\n"
        "                    rq = urllib.request.Request(url, headers={'Range': f'bytes={got}-{end}'})\n"
        "                    d = urllib.request.urlopen(rq, timeout=300).read()\n"
        "                    if len(d) == end - got + 1:\n"
        "                        break\n"
        "                    d = b''\n"
        "                except Exception:\n"
        "                    d = b''\n"
        "                import time as _t; _t.sleep(3)\n"
        "            if not d:\n"
        "                raise RuntimeError(f'download failed at {got}/{total}')\n"
        "            f.write(d)\n"
        "            got += len(d)\n"
        "    data = json.load(gzip.open(pkg, 'rt', encoding='utf-8'))\n"
        "    local = os.path.join(os.path.expanduser('~'), '.zcode', 'cli', 'db', 'db.sqlite')\n"
        "    con = sqlite3.connect(local, timeout=30)\n"
        "    added = {}\n"
        "    def legal_cols(t, row):\n"
        "        # 两机 ZCode 版本可能不同（新版 27 列 vs 旧版 25 列），按目标表实际列取交集（09-20 升级实测）\n"
        "        valid = {r[1] for r in con.execute(f'PRAGMA main.table_info({t})').fetchall()}\n"
        "        return [c for c in row.keys() if c in valid]\n"
        "    for t, rows in data['tables'].items():\n"
        "        before = con.execute(f'SELECT COUNT(*) FROM main.{t}').fetchone()[0]\n"
        "        for row in rows:\n"
        "            cols = legal_cols(t, row)\n"
        "            ph = ','.join('?' * len(cols))\n"
        "            con.execute(f'INSERT OR IGNORE INTO main.{t} ({\",\".join(cols)}) VALUES ({ph})',\n"
        "                        [row[c] for c in cols])\n"
        "        after = con.execute(f'SELECT COUNT(*) FROM main.{t}').fetchone()[0]\n"
        "        added[t] = after - before\n"
        "    new_ids = []\n"
        "    for s in data['sessions']:\n"
        "        exists = con.execute('SELECT 1 FROM main.session WHERE id=?', (s['id'],)).fetchone()\n"
        "        if exists:\n"
        "            con.execute('UPDATE main.session SET title=?, time_updated=MAX(time_updated, ?) WHERE id=?',\n"
        "                        (s['title'], s['time_updated'] or 0, s['id']))\n"
        "        else:\n"
        "            row = dict(s)\n"
        "            nd = map_dir(row.get('directory'))\n"
        "            row['directory'] = nd; row['path'] = nd\n"
        "            row['project_id'] = 'proj_' + nd.lower().replace(':', '').replace('\\\\', '-')\n"
        "            cols = legal_cols('session', row)\n"
        "            ph = ','.join('?' * len(cols))\n"
        "            con.execute(f'INSERT OR IGNORE INTO main.session ({\",\".join(cols)}) VALUES ({ph})',\n"
        "                        [row[c] for c in cols])\n"
        "            if (s.get('task_type') or 'interactive') == 'interactive':\n"
        "                new_ids.append(s['id'])\n"
        "    sids = [s['id'] for s in data['sessions']]\n"
        "    if sids:\n"
        "        ph = ','.join('?' * len(sids))\n"
        "        con.execute(f'DELETE FROM main.todo WHERE session_id IN ({ph})', sids)\n"
        "    for row in data['todo']:\n"
        "        cols = legal_cols('todo', row)\n"
        "        ph = ','.join('?' * len(cols))\n"
        "        con.execute(f'INSERT OR REPLACE INTO main.todo ({\",\".join(cols)}) VALUES ({ph})',\n"
        "                    [row[c] for c in cols])\n"
        "    con.commit()\n"
        "    # 回填任务索引（新增会话）+ touch\n"
        "    tpath = os.path.join(os.path.expanduser('~'), '.zcode', 'v2', 'tasks-index.sqlite')\n"
        "    nb = 0\n"
        "    if os.path.exists(tpath) and new_ids:\n"
        "        tdb = sqlite3.connect(tpath, timeout=30)\n"
        "        tdb.execute('PRAGMA busy_timeout=30000')\n"
        "        ph = ','.join('?' * len(new_ids))\n"
        "        have = {r[0] for r in tdb.execute(f'SELECT task_id FROM tasks WHERE task_id IN ({ph})', new_ids)}\n"
        "        for sid in new_ids:\n"
        "            if sid in have: continue\n"
        "            s = con.execute('SELECT title, directory, time_created, time_updated FROM session WHERE id=?', (sid,)).fetchone()\n"
        "            if not s: continue\n"
        "            meta = {'taskId': sid, 'traceId': str(uuid.uuid4()), 'title': s[0],\n"
        "                    'workspacePath': s[1], 'createdAt': s[2], 'updatedAt': s[3],\n"
        "                    'mode': 'build', 'model': 'unknown', 'thoughtLevel': 'max',\n"
        "                    'provider': 'glm', 'status': 'completed', 'target': None,\n"
        "                    'titleOverridden': False}\n"
        "            tdb.execute('INSERT OR IGNORE INTO tasks (workspace_key, workspace_path, workspace_identity, task_id,'\n"
        "                ' title, task_status, provider, mode, model, migration_source, forked_from_task_id,'\n"
        "                ' created_at, updated_at, unread_at, last_unread_at, pinned, archived, deleted,'\n"
        "                ' title_overridden, meta_json, searchable_text, cron_automation_id, off_peak_task_id)'\n"
        "                ' VALUES (?,?,NULL,?,?,?,?,?,?,NULL,NULL,?,?,NULL,0,0,0,0,0,?,?,NULL,NULL)',\n"
        "                (s[1], s[1], sid, s[0], 'completed', 'glm', 'build', 'unknown',\n"
        "                 s[2], s[3], json.dumps(meta, ensure_ascii=False), s[0]))\n"
        "            tdb.execute('UPDATE tasks SET meta_json=meta_json WHERE task_id=?', (sid,))\n"
        "            nb += 1\n"
        "        tdb.commit(); tdb.close()\n"
        "    print(json.dumps({'ok': True, 'added': added, 'new_sessions': len(new_ids), 'indexed': nb,\n"
        "                      'wm_new': data['wm_new']}))\n"
        "except Exception as e:\n"
        "    print(json.dumps({'ok': False, 'error': repr(e)}))\n"
        "finally:\n"
        "    shutil.rmtree(tmpd, ignore_errors=True)\n"
    )


def get_watermarks(src, dst):
    con = sdb_con()
    try:
        con.execute("CREATE TABLE IF NOT EXISTS watermarks(src TEXT, dst TEXT, table_name TEXT,"
                    " rowid_w INTEGER, updated_at TEXT, PRIMARY KEY (src, dst, table_name))")
        rows = con.execute("SELECT table_name, rowid_w FROM watermarks WHERE src=? AND dst=?",
                           (src, dst)).fetchall()
        return {t: w for t, w in rows} if len(rows) == len(INC_TABLES) else None
    finally:
        con.close()


def set_watermarks(src, dst, wm_new):
    con = sdb_con()
    try:
        con.execute("CREATE TABLE IF NOT EXISTS watermarks(src TEXT, dst TEXT, table_name TEXT,"
                    " rowid_w INTEGER, updated_at TEXT, PRIMARY KEY (src, dst, table_name))")
        for t, w in wm_new.items():
            con.execute("INSERT OR REPLACE INTO watermarks VALUES (?,?,?,?,?)",
                        (src, dst, t, w, datetime.datetime.now().isoformat(timespec="seconds")))
        con.commit()
    finally:
        con.close()


def now_s():
    return datetime.datetime.now().strftime("%m-%d %H:%M:%S")


def rel_time(ms):
    if not ms:
        return "?"
    d = (time.time() * 1000 - ms) / 1000
    if d < 90:
        return f"{int(d)}秒前"
    if d < 3600:
        return f"{int(d // 60)}分钟前"
    if d < 86400:
        return f"{int(d // 3600)}小时前"
    return f"{int(d // 86400)}天前"


def sdb_con():
    return sqlite3.connect(SDB, timeout=30)


def log_event(kind, detail):
    try:
        with LOCK:
            con = sdb_con()
            con.execute("CREATE TABLE IF NOT EXISTS events(ts TEXT, kind TEXT, detail TEXT)")
            con.execute("INSERT INTO events VALUES (?,?,?)",
                        (datetime.datetime.now().isoformat(timespec="seconds"), kind, detail))
            con.commit()
            con.close()
    except Exception as e:
        print(f"[{now_s()}] log_event 失败: {e}", flush=True)
    print(f"[{now_s()}] {kind}: {detail[:200]}", flush=True)


def run_on(node, script, timeout=60, args=None):
    """在受管 PC 上执行下发脚本（python - [args...] 读 stdin），返回 (ok, stdout文本, stderr文本)"""
    n = NODES[node]
    r = subprocess.run(n["ssh"] + ["python -"] + (args or []), input=script.encode("utf-8"),
                       capture_output=True, timeout=timeout)
    out = (r.stdout or b"").decode("utf-8", "replace").strip()
    err = (r.stderr or b"").decode("utf-8", "replace")[-300:]
    return r.returncode == 0, out, err


def query_stats(node):
    n = NODES[node]
    ok, out, err = run_on(node, QUERY_STATS)
    if not ok or not out:
        return {"online": False, "error": err[:150], "name": n["name"], "hostname": n["hostname"]}
    try:
        d = json.loads(out.splitlines()[-1])
    except Exception:
        return {"online": False, "error": "bad json", "name": n["name"], "hostname": n["hostname"]}
    d.update({"online": True, "seen": time.time(), "latest_rel": rel_time(d.get("max_time_updated")),
              "name": n["name"], "hostname": n["hostname"]})
    return d


def query_sessions(node):
    ok, out, err = run_on(node, QUERY_SESSIONS, timeout=90)
    if not ok or not out:
        raise RuntimeError(err[:150] or "no output")
    return json.loads(out.splitlines()[-1])


def chunk_pull(node, remote_file, size, md5, dst):
    """从源机分块拉快照（断点续传）"""
    chunk_script = (
        "import os, sys\n"
        "p = os.path.join(os.path.expanduser(r'~\\.zcode\\_sync_snap'), sys.argv[3])\n"
        "off, size = int(sys.argv[1]), int(sys.argv[2])\n"
        "with open(p, 'rb') as f:\n"
        "    f.seek(off)\n"
        "    sys.stdout.buffer.write(f.read(size))\n"
    )
    offset, retries = 0, 0
    with open(dst, "wb") as local:
        while offset < size:
            want = min(CHUNK, size - offset)
            try:
                r = subprocess.run(
                    NODES[node]["ssh"] + [f"python - {offset} {want} {remote_file}"],
                    input=chunk_script.encode("utf-8"), capture_output=True, timeout=600)
                data = r.stdout or b""
                ok = r.returncode == 0 and len(data) == want
            except subprocess.TimeoutExpired:
                ok = False
            if not ok:
                retries += 1
                if retries > 8:
                    raise RuntimeError(f"分块拉取连续失败（offset={offset}）")
                log_event("同步", f"块 @{offset} 失败，重试 {retries}/8")
                time.sleep(3)
                continue
            local.write(data)
            offset += want
            retries = 0
            print(f"  拉取 {offset / 1e6:.0f}/{size / 1e6:.0f}MB", flush=True)
    h = __import__("hashlib").md5()
    with open(dst, "rb") as f:
        for c in iter(lambda: f.read(4 << 20), b""):
            h.update(c)
    if h.hexdigest() != md5:
        os.remove(dst)
        raise RuntimeError(f"md5 不符（{h.hexdigest()} != {md5}）")


def sync_pair(target, trigger, force_full=False):
    """增量优先；无水位（首次/缺口修复）时走全量基线兜底并重建水位。
    不可用播种替代基线——水位缺失意味着增量已不可信（09-20 实测缺口被播种掩盖）。"""
    src = [n for n in NODES if n != target][0]
    wm = get_watermarks(src, target)
    if wm and not force_full:
        return sync_pair_inc(target, src, trigger, wm)
    return sync_pair_full(target, src, trigger)


def sync_pair_inc(target, src, trigger, wm):
    """增量同步：源机 rowid 水位导出 → NAS 一次性端点 → 目标机按 id 幂等合并。"""
    if not SYNC_LOCK.acquire(blocking=False):
        return {"ok": False, "msg": "已有同步任务在跑"}
    t0 = time.time()
    try:
        log_event("同步", f"{NODES[target]['name']}←{NODES[src]['name']} 开始·增量（{trigger}）")
        ok, out, err = run_on(src, build_export_inc_script(wm), timeout=900,
                              args=[__import__("base64").b64encode(json.dumps(wm).encode()).decode()])
        if not ok or not out:
            raise RuntimeError(f"源机增量导出失败: {err[:200]}")
        meta = json.loads(out.splitlines()[-1])
        if meta.get("error"):
            raise RuntimeError(f"源机增量导出失败: {meta['error']}")
        log_event("同步", f"源机增量 {meta['size']/1e6:.1f}MB，分块拉取中…")
        os.makedirs(SNAP_DIR, exist_ok=True)
        inc_file = os.path.join(SNAP_DIR, f"inc-{uuid.uuid4().hex[:8]}.json.gz")
        chunk_pull(src, meta["file"], meta["size"], meta["md5"], inc_file)
        try:
            run_on(src, "import os\nos.remove(os.path.join(os.path.expanduser(r'~\\.zcode\\_sync_snap'), '"
                        + meta["file"] + "'))\n", timeout=60)
        except Exception:
            pass
        token = uuid.uuid4().hex
        SNAP_TOKENS[token] = {"path": inc_file, "exp": time.time() + 1800}
        url = f"{NODES[target]['nas_url'].rstrip('/')}/data/snap/{token}"
        ok, out, err = run_on(target, build_merge_inc_script(NODES[target]["mappings"]),
                              timeout=SYNC_TIMEOUT, args=[url])
        result = json.loads(out.splitlines()[-1]) if ok and out else {"ok": False, "error": err[:200]}
        SNAP_TOKENS.pop(token, None)
        try:
            os.remove(inc_file)
        except OSError:
            pass
        if not result.get("ok"):
            raise RuntimeError(result.get("error", "unknown"))
        set_watermarks(src, target, result["wm_new"])
        dt = int(time.time() - t0)
        msg = (f"{NODES[target]['name']}←{NODES[src]['name']} 完成·增量 用时{dt}s "
               f"新增 {result['added']} 新会话 {result['new_sessions']} 回填索引 {result['indexed']}")
        log_event("同步", msg)
        return {"ok": True, "msg": msg}
    except Exception as e:
        log_event("同步", f"{NODES[target]['name']}←{NODES[src]['name']} 增量失败: {str(e)[:300]}")
        return {"ok": False, "msg": str(e)[:300]}
    finally:
        SYNC_LOCK.release()


def sync_pair_full(target, src, trigger):
    """全量快照基线（首次接入或显式强制）。成功后记录各表 rowid 水位。"""
    if not SYNC_LOCK.acquire(blocking=False):
        return {"ok": False, "msg": "已有同步任务在跑"}
    src = [n for n in NODES if n != target][0]
    t0 = time.time()
    snap_file = None
    try:
        log_event("同步", f"{NODES[target]['name']}←{NODES[src]['name']} 开始（{trigger}）")
        # 1) 源机快照
        ok, out, err = run_on(src, SNAP_SCRIPT, timeout=300)
        meta = json.loads(out.splitlines()[-1]) if ok and out else {"error": err[:200]}
        if meta.get("error"):
            raise RuntimeError(f"源机快照失败: {meta['error']}")
        snap_file, total, md5 = meta["file"], meta["size"], meta["md5"]
        log_event("同步", f"源机快照 {snap_file} {total/1e6:.1f}MB，拉取中…")
        # 2) 分块拉到 NAS
        os.makedirs(SNAP_DIR, exist_ok=True)
        local_snap = os.path.join(SNAP_DIR, f"snap-{uuid.uuid4().hex[:8]}.tar.gz")
        chunk_pull(src, snap_file, total, md5, local_snap)
        # 3) 注册一次性数据端点
        token = uuid.uuid4().hex
        SNAP_TOKENS[token] = {"path": local_snap, "exp": time.time() + 1800}
        url = f"{NODES[target]['nas_url'].rstrip('/')}/data/snap/{token}"
        # 4) 目标机合并导入（逻辑随指令下发）
        merge_script = build_merge_script(NODES[target]["mappings"], url)
        ok, out, err = run_on(target, merge_script, timeout=SYNC_TIMEOUT, args=[url])
        result = json.loads(out.splitlines()[-1]) if ok and out else {"ok": False, "error": err[:200]}
        # 5) 清理源机临时快照
        try:
            run_on(src, f"import os\nos.remove(os.path.join(os.path.expanduser(r'~\\.zcode\\_sync_snap'), '{snap_file}'))\n")
        except Exception:
            pass
        SNAP_TOKENS.pop(token, None)
        try:
            os.remove(local_snap)
        except OSError:
            pass
        if not result.get("ok"):
            raise RuntimeError(result.get("error", "unknown"))
        if meta.get("wm"):
            set_watermarks(src, target, meta["wm"])
        dt = int(time.time() - t0)
        msg = f"{NODES[target]['name']}←{NODES[src]['name']} 完成 rc=0 用时{dt}s 增量 {result.get('added')}"
        log_event("同步", msg)
        return {"ok": True, "msg": msg}
    except Exception as e:
        log_event("同步", f"{NODES[target]['name']}←{NODES[src]['name']} 失败: {str(e)[:300]}")
        return {"ok": False, "msg": str(e)[:300]}
    finally:
        SYNC_LOCK.release()


def detect(reason="定时"):
    snap = {n: query_stats(n) for n in NODES}
    changed = None
    with LOCK:
        prev = STATE["homepc"]
        if snap["homepc"].get("online") and prev.get("online") and \
                (snap["homepc"].get("sessions") != prev.get("sessions") or
                 snap["homepc"].get("messages") != prev.get("messages")):
            hp_name = NODES["homepc"]["name"]
            changed = (f"{hp_name}: {prev.get('sessions')}→{snap['homepc'].get('sessions')} 会话, "
                       f"{prev.get('messages')}→{snap['homepc'].get('messages')} 消息")
        for n in NODES:
            STATE[n] = snap[n]
        STATE["last_detect"] = time.time()
    if changed:
        log_event("检测", changed)


def auto_should(src_node, dst_node):
    """对端当前消息水位 > 上次从对端同步时记录的水位 → 对端有真增量。
    不可用两机各自库内 max 直接比较：两边原生会话交错增长会互相压住信号（09-20 实测）。"""
    a = STATE[src_node]
    wm = get_watermarks(src_node, dst_node)
    if not wm:
        return True  # 无水位 = 需要基线补差
    return (a.get("message_watermark") or 0) > (wm.get("message") or 0)


def auto_sync_loop():
    time.sleep(10)
    while True:
        try:
            detect("定时")
            with LOCK:
                hp, wp = dict(STATE["homepc"]), dict(STATE["workpc"])
            # PC A 空闲且 PC B 有新 → 拉进 PC A
            if hp.get("online") and wp.get("online") and \
                    (time.time() * 1000 - (hp.get("max_time_updated") or 0)) > IDLE_MS and \
                    auto_should("workpc", "homepc"):
                log_event("闲时", f"{NODES['homepc']['name']}空闲且{NODES['workpc']['name']}有新进展 → 自动同步")
                STATE["auto_last"], STATE["auto_count"] = now_s(), STATE.get("auto_count", 0) + 1
                sync_pair("homepc", "闲时自动")
            # PC B 空闲且 PC A 有新 → 拉进 PC B
            if wp.get("online") and hp.get("online") and \
                    (time.time() * 1000 - (wp.get("max_time_updated") or 0)) > IDLE_MS and \
                    auto_should("homepc", "workpc"):
                log_event("闲时", f"{NODES['workpc']['name']}空闲且{NODES['homepc']['name']}有新进展 → 自动同步")
                STATE["auto_last"], STATE["auto_count"] = now_s(), STATE.get("auto_count", 0) + 1
                sync_pair("workpc", "闲时自动")
        except Exception as e:
            log_event("错误", f"调度循环: {e}")
        time.sleep(DETECT_INTERVAL)


class Handler(BaseHTTPRequestHandler):
    def _send(self, code, body, ctype="application/json; charset=utf-8"):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_file(self, path):
        """大文件流式发送 + HTTP Range 支持（目标机分块续传用；整读会撑爆 NAS 内存，11-12 教训）"""
        size = os.path.getsize(path)
        start, end, code = 0, size - 1, 200
        rng = self.headers.get("Range")
        if rng and rng.startswith("bytes="):
            try:
                s, e = rng[6:].split("-", 1)
                start = int(s) if s else 0
                end = int(e) if e else size - 1
                end = min(end, size - 1)
                code = 206
            except Exception:
                start, end = 0, size - 1
        length = end - start + 1
        self.send_response(code)
        self.send_header("Content-Type", "application/gzip")
        self.send_header("Content-Length", str(length))
        self.send_header("Accept-Ranges", "bytes")
        if code == 206:
            self.send_header("Content-Range", f"bytes {start}-{end}/{size}")
        self.end_headers()
        with open(path, "rb") as f:
            f.seek(start)
            remain = length
            while remain > 0:
                chunk = f.read(min(256 * 1024, remain))
                if not chunk:
                    break
                try:
                    self.wfile.write(chunk)
                except (BrokenPipeError, ConnectionResetError):
                    return
                remain -= len(chunk)

    def do_GET(self):
        if self.path == "/api/ping":
            self._send(200, b'{"pong":true}')
        elif self.path.startswith("/data/snap/"):
            token = self.path.rsplit("/", 1)[-1]
            ent = SNAP_TOKENS.get(token)
            if not ent or time.time() > ent["exp"]:
                self._send(404, b'{"err":"token expired"}')
                return
            with open(ent["path"], "rb") as f:
                self._send_file(ent["path"])
        elif self.path == "/api/sessions":
            try:
                lists = {n: query_sessions(n) for n in NODES}
                hp, wp = lists["homepc"], lists["workpc"]
                hp_map = {s["id"]: s for s in hp}
                wp_map = {s["id"]: s for s in wp}
                merged = []
                for sid in {**wp_map, **hp_map}:
                    h, w = hp_map.get(sid), wp_map.get(sid)
                    if not w:
                        status, hmw, wmw = "only_hp", h["messages"], None
                    elif not h:
                        status, hmw, wmw = "only_wp", None, w["messages"]
                    elif w["messages"] > h["messages"]:
                        status, hmw, wmw = "hp_behind", h["messages"], w["messages"]
                    elif h["messages"] > w["messages"]:
                        status, hmw, wmw = "wp_behind", h["messages"], w["messages"]
                    else:
                        status, hmw, wmw = "synced", h["messages"], w["messages"]
                    merged.append({"id": sid, "title": (h or w).get("title") or "",
                                   "status": status, "hp_messages": hmw, "wp_messages": wmw,
                                   "latest": max((h or {}).get("updated") or 0,
                                                 (w or {}).get("updated") or 0)})
                merged.sort(key=lambda x: x["latest"], reverse=True)
                summary = {k: sum(1 for m in merged if m["status"] == k)
                           for k in ("synced", "hp_behind", "wp_behind", "only_hp", "only_wp")}
                self._send(200, json.dumps({
                    "fetched_at": now_s(),
                    "homepc": {"count": len(hp)}, "workpc": {"count": len(wp)},
                    "summary": summary, "merged": merged,
                }, ensure_ascii=False).encode("utf-8"))
            except Exception as e:
                self._send(500, json.dumps({"err": str(e)[:200]}).encode("utf-8"))
        elif self.path == "/api/status":
            with LOCK:
                nodes = {n: dict(STATE[n]) for n in NODES}
                last_detect = STATE.get("last_detect", 0)
            con = sdb_con()
            logs = con.execute("SELECT ts, kind, detail FROM events ORDER BY rowid DESC LIMIT 30").fetchall()
            con.close()
            self._send(200, json.dumps({
                "now": now_s(), "last_detect": rel_time(last_detect * 1000) if last_detect else "-",
                "nodes": nodes, "homepc": nodes["homepc"], "workpc": nodes["workpc"],
                "auto_last": STATE.get("auto_last"), "auto_count": STATE.get("auto_count", 0),
                "logs": [{"ts": a, "kind": b, "detail": c} for a, b, c in logs],
            }, ensure_ascii=False).encode("utf-8"))
        elif self.path in ("/", "/index.html"):
            with open(os.path.join(BASE, "index.html"), "rb") as f:
                self._send(200, f.read(), "text/html; charset=utf-8")
        else:
            self._send(404, b'{"err":"not found"}')

    def do_POST(self):
        if self.path == "/api/detect":
            threading.Thread(target=detect, args=("手动",), daemon=True).start()
            self._send(200, b'{"ok":true}')
        elif self.path == "/api/sync":
            ln = int(self.headers.get("Content-Length", 0) or 0)
            body = json.loads(self.rfile.read(ln) or b"{}") if ln else {}
            target = body.get("target")
            if target not in NODES:
                self._send(400, json.dumps({"err": "target must be " + "|".join(NODES)}).encode("utf-8"))
                return
            threading.Thread(target=sync_pair, args=(target, "手动", bool(body.get("force_full"))),
                             daemon=True).start()
            self._send(200, json.dumps({"ok": True, "msg": f"已触发（{NODES[target]['name']}←对端），结果看事件流"}).encode("utf-8"))
        else:
            self._send(404, b'{"err":"not found"}')

    def log_message(self, *a):
        pass


def main():
    import argparse
    ap = argparse.ArgumentParser(description="ZCode 会话跨机同步服务")
    ap.add_argument("port", nargs="?", type=int, help="监听端口（默认取 config.json 的 port）")
    ap.add_argument("--config", default=CONFIG_PATH,
                    help="配置文件路径（默认 ./config.json，也可用 ZSYNC_CONFIG 环境变量）")
    args = ap.parse_args()
    try:
        load_config(args.config)
    except ConfigError as e:
        print(f"配置错误: {e}", file=sys.stderr)
        sys.exit(2)
    con = sdb_con()
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("CREATE TABLE IF NOT EXISTS events(ts TEXT, kind TEXT, detail TEXT)")
    con.close()
    os.makedirs(SNAP_DIR, exist_ok=True)
    threading.Thread(target=auto_sync_loop, daemon=True).start()
    port = args.port or PORT
    log_event("服务", f"启动 v2 bind={BIND} port={port} 节点={','.join(NODES)}")
    ThreadingHTTPServer((BIND, port), Handler).serve_forever()


if __name__ == "__main__":
    main()
