#!/usr/bin/env python3
"""WeChat ClawBot bridge for an AI assistant.

Protocol basis (official Tencent sources only, verified 2026-12-13):
- Repo: https://github.com/Tencent/openclaw-weixin (main @ ffc7ae1686e84da944579af37f4fbef522183688)
- Protocol: https://github.com/Tencent/openclaw-weixin/blob/main/docs/protocol.md
  * API base https://ilinkai.weixin.qq.com, JSON over HTTPS; QR status is GET, bot APIs are POST.
  * Headers: AuthorizationType=ilink_bot_token, Authorization=Bearer <bot_token>,
    X-WECHAT-UIN=base64(decimal random uint32), iLink-App-Id=bot,
    iLink-App-ClientVersion = plugin version encoded 0x00MMNNPP as decimal string.
  * base_info.channel_version: first three numbers are the openclaw-weixin
    version; another host puts its own version in the suffix.
  * Self-bind login: POST /ilink/bot/get_bot_qrcode?bot_type=3 {"local_token_list": []}
    -> {qrcode, qrcode_img_content}; long-poll GET /ilink/bot/get_qrcode_status?qrcode=...
    (35s/request; timeout/network error treated as "wait"). Statuses: wait, scaned,
    confirmed (store bot_token, ilink_bot_id, baseurl, ilink_user_id), expired,
    *need_verifycode* (read PIN, send verify_code on next poll), verify_code_blocked,
    scaned_but_redirect (poll redirect_host), binded_redirect. Refresh on
    expired/blocked, stop when refresh count > 3.
  * getUpdates: POST /ilink/bot/getupdates {"get_updates_buf": <cursor>, base_info}
    -> {ret, errcode, errmsg, msgs, get_updates_buf, longpolling_timeout_ms}.
    ret/errcode == -14 => pause account session for one hour (official monitor behavior).
  * sendMessage: POST /ilink/bot/sendmessage {"msg": {from_user_id:"", to_user_id,
    client_id, message_type:2, message_state:2, context_token,
    item_list:[{type:1, text_item:{text}}]}, base_info}; non-zero ret is a failure.
  * notifyStart/notifyStop: POST /ilink/bot/msg/notifystart|notifystop {base_info}.
  * Message model: message_type 1=user 2=bot; group_id present for group messages;
    item type 1=text_item; context_token must be passed back when replying.
- npm @tencent-weixin/openclaw-weixin latest=2.4.10 (maintainers @tencent.com),
  beta=3.0.0-beta-1. This bridge declares channel_version "2.4.10/wechat-ai-bridge-0.1.0"
  (stable plugin generation + own suffix, per protocol guidance). UNVERIFIED until
  a real scan/login: server acceptance of this version string and of a non-OpenClaw host.

Safety: only the scan-bound ilink_user_id, private (no group_id), message_type=1.
Credentials live in state/credentials.json (0600, dir 0700), never logged.
This program never generates answers; it only queues tasks for an external AI worker.
"""
import argparse, base64, fcntl, hashlib, json, os, random, signal, sqlite3
import sys, time, urllib.error, urllib.parse, urllib.request, uuid
from pathlib import Path

ROOT = Path(os.environ.get("WECHAT_BRIDGE_ROOT", Path(__file__).resolve().parent))
STATE, LOGS, RUN = ROOT / "state", ROOT / "logs", ROOT / "run"
DB_PATH = STATE / "bridge.db"
CRED_PATH = STATE / "credentials.json"
PENDING_LOGIN = STATE / "pending_login.json"
API_BASE = "https://ilinkai.weixin.qq.com"
PLUGIN_VERSION = "2.4.10"
CHANNEL_VERSION = f"{PLUGIN_VERSION}/wechat-ai-bridge-0.1.0"
BOT_AGENT = "WechatAiBridge/0.1.0"
UNSUPPORTED_TEXT = "这条通道暂时没有配置这类内容处理，请先用文字描述。"

def now(): return int(time.time())
def iso(ts): return time.strftime("%Y-%m-%dT%H:%M:%S%z", time.localtime(ts)) if ts else None

def ensure_dirs():
    for d in (STATE, LOGS, RUN):
        d.mkdir(parents=True, exist_ok=True)
    os.chmod(STATE, 0o700); os.chmod(RUN, 0o700)

def atomic_write(path: Path, data: bytes, mode=0o600):
    tmp = path.with_suffix(path.suffix + f".tmp{os.getpid()}")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
    with os.fdopen(fd, "wb") as f:
        f.write(data); f.flush(); os.fsync(f.fileno())
    os.chmod(tmp, mode); os.replace(tmp, path)

def db():
    ensure_dirs()
    conn = sqlite3.connect(DB_PATH, timeout=10)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.executescript("""
    CREATE TABLE IF NOT EXISTS tasks(
      id TEXT PRIMARY KEY, dedup_key TEXT UNIQUE NOT NULL, sender_id TEXT NOT NULL,
      context_token TEXT, kind TEXT NOT NULL DEFAULT 'text', text TEXT NOT NULL,
      status TEXT NOT NULL DEFAULT 'pending', simulated INTEGER NOT NULL DEFAULT 0,
      created_at INTEGER NOT NULL, claimed_at INTEGER, completed_at INTEGER,
      send_attempts INTEGER NOT NULL DEFAULT 0, last_error TEXT, reply_text TEXT);
    CREATE TABLE IF NOT EXISTS kv(k TEXT PRIMARY KEY, v TEXT);
    """)
    conn.commit()
    if DB_PATH.exists(): os.chmod(DB_PATH, 0o600)
    return conn

def kv_get(conn, k, default=None):
    r = conn.execute("SELECT v FROM kv WHERE k=?", (k,)).fetchone()
    return r["v"] if r else default
def kv_set(conn, k, v):
    conn.execute("INSERT INTO kv(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v", (k, str(v)))

def log(msg):
    ensure_dirs()
    line = f"{iso(now())} {msg}\n"  # never pass tokens/message bodies here
    with open(LOGS / "bridge.log", "a", encoding="utf-8") as f: f.write(line)

# ---------- credentials ----------
def load_credentials():
    if not CRED_PATH.exists(): return None
    return json.loads(CRED_PATH.read_text(encoding="utf-8"))
def save_credentials(cred):
    ensure_dirs(); atomic_write(CRED_PATH, json.dumps(cred).encode(), 0o600)

# ---------- HTTP (official protocol) ----------
def client_version_int():
    m, n, p = (int(x) for x in PLUGIN_VERSION.split("."))
    return str((m << 16) | (n << 8) | p)  # 0x00MMNNPP

def headers(auth_token=None, json_post=True):
    h = {"iLink-App-Id": "bot", "iLink-App-ClientVersion": client_version_int()}
    if json_post:
        h["Content-Type"] = "application/json"
        h["AuthorizationType"] = "ilink_bot_token"
        h["X-WECHAT-UIN"] = base64.b64encode(str(random.getrandbits(32)).encode()).decode()
    if auth_token: h["Authorization"] = f"Bearer {auth_token}"
    return h

def base_info(): return {"channel_version": CHANNEL_VERSION, "bot_agent": BOT_AGENT}

class HttpError(Exception):
    def __init__(self, status, body=""): super().__init__(f"HTTP {status}"); self.status = status

def http_json(method, url, body=None, auth_token=None, timeout=40):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method,
                                 headers=headers(auth_token, json_post=(method == "POST")))
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", "replace")
            return json.loads(raw) if raw.strip() else {}
    except urllib.error.HTTPError as e:
        raise HttpError(e.code) from None

# ---------- task queue ----------
def enqueue(conn, *, message_id, sender_id, context_token, kind, text, simulated=False):
    dedup = hashlib.sha256(f"{sender_id}|{message_id}".encode()).hexdigest() if message_id \
        else hashlib.sha256(f"{sender_id}|{text}|{now()}|{uuid.uuid4()}".encode()).hexdigest()
    tid = uuid.uuid4().hex[:16]
    cur = conn.execute(
        "INSERT OR IGNORE INTO tasks(id,dedup_key,sender_id,context_token,kind,text,simulated,created_at)"
        " VALUES(?,?,?,?,?,?,?,?)",
        (tid, dedup, sender_id, context_token, kind, text, 1 if simulated else 0, now()))
    return (tid, True) if cur.rowcount else (None, False)

def task_row(conn, tid):
    return conn.execute("SELECT * FROM tasks WHERE id=?", (tid,)).fetchone()

# ---------- commands ----------
def cmd_init(_a):
    conn = db(); kv_set(conn, "initialized_at", now()); conn.commit()
    print(json.dumps({"ok": True, "root": str(ROOT), "credentials_present": CRED_PATH.exists()}))

def cmd_login(a):
    """Prepare only by default. --confirm-scan actually requests a QR code (scan stage)."""
    if not a.confirm_scan:
        print(json.dumps({"ok": True, "stage": "prepared_not_scanning",
            "next": "用户在主聊天回复“好了”后，再运行 login --confirm-scan 生成二维码"}, ensure_ascii=False))
        return
    ensure_dirs()
    cred = load_credentials()
    local_tokens = [cred["bot_token"]] if cred and cred.get("bot_token") else []
    resp = http_json("POST", f"{API_BASE}/ilink/bot/get_bot_qrcode?bot_type=3",
                     {"local_token_list": local_tokens[-10:]}, timeout=15)
    if not resp.get("qrcode"):
        print(json.dumps({"ok": False, "error": "no qrcode in response"})); sys.exit(1)
    atomic_write(PENDING_LOGIN, json.dumps(
        {"qrcode": resp["qrcode"], "host": API_BASE, "refresh": 1, "created_at": now()}).encode(), 0o600)
    # qrcode_img_content is meant to be displayed to the operator as the QR code.
    print(json.dumps({"ok": True, "qrcode_img_content": resp.get("qrcode_img_content", "")}, ensure_ascii=False))

def cmd_wait_login(a):
    if not PENDING_LOGIN.exists():
        print(json.dumps({"ok": False, "error": "no pending login; run login --confirm-scan first"})); sys.exit(1)
    pend = json.loads(PENDING_LOGIN.read_text())
    host, refresh, verify_code = pend.get("host", API_BASE), pend.get("refresh", 1), None
    deadline = now() + a.timeout
    while now() < deadline:
        q = {"qrcode": pend["qrcode"]}
        if verify_code: q["verify_code"] = verify_code
        url = f"{host}/ilink/bot/get_qrcode_status?{urllib.parse.urlencode(q)}"
        try:
            resp = http_json("GET", url, timeout=40)  # official client waits 35s/request
        except Exception:
            resp = {"status": "wait"}  # timeout/network error treated as wait
        status = str(resp.get("status", "wait"))
        if "need_verifycode" in status:
            verify_code = input("请输入手机微信上显示的数字 PIN: ").strip(); continue
        if status == "scaned":
            verify_code = None; print(json.dumps({"status": "scaned"})); continue
        if status == "scaned_but_redirect" and resp.get("redirect_host"):
            host = f"https://{resp['redirect_host']}"; continue
        if status == "confirmed":
            cred = {k: resp.get(k) for k in ("bot_token", "ilink_bot_id", "baseurl", "ilink_user_id")}
            if not all(cred.values()):
                print(json.dumps({"ok": False, "error": "confirmed but credential fields missing"})); sys.exit(1)
            cred["saved_at"] = now(); save_credentials(cred)
            PENDING_LOGIN.unlink(missing_ok=True)
            print(json.dumps({"ok": True, "status": "confirmed",
                "bound_user_masked": hashlib.sha256(cred["ilink_user_id"].encode()).hexdigest()[:8]}))
            return
        if status in ("expired", "verify_code_blocked"):
            refresh += 1; verify_code = None
            if refresh > 3:
                print(json.dumps({"ok": False, "error": "qr refresh limit exceeded; start over"})); sys.exit(1)
            resp2 = http_json("POST", f"{API_BASE}/ilink/bot/get_bot_qrcode?bot_type=3",
                              {"local_token_list": []}, timeout=15)
            pend["qrcode"] = resp2["qrcode"]; host = API_BASE
            atomic_write(PENDING_LOGIN, json.dumps(
                {"qrcode": pend["qrcode"], "host": host, "refresh": refresh, "created_at": now()}).encode(), 0o600)
            print(json.dumps({"status": "qr_refreshed", "qrcode_img_content": resp2.get("qrcode_img_content", "")},
                             ensure_ascii=False)); continue
        if status == "binded_redirect":
            print(json.dumps({"ok": False, "error": "already bound; no new credentials issued"})); sys.exit(1)
        # wait: loop (long poll already paced the request)
    print(json.dumps({"ok": False, "error": "wait-login timeout"})); sys.exit(1)

def extract_text(msg):
    texts = [it.get("text_item", {}).get("text", "") for it in msg.get("item_list") or []
             if it.get("type") == 1]
    return "\n".join(t for t in texts if t)

def handle_msgs(conn, msgs, bound_user):
    accepted = ignored = 0
    for msg in msgs or []:
        sender = msg.get("from_user_id")
        if sender != bound_user or msg.get("group_id") or msg.get("message_type") != 1:
            ignored += 1; continue
        text = extract_text(msg)
        kind = "text" if text else "unsupported"
        _tid, inserted = enqueue(conn, message_id=msg.get("message_id"), sender_id=sender,
            context_token=msg.get("context_token"), kind=kind,
            text=text if text else UNSUPPORTED_TEXT)
        accepted += 1 if inserted else 0
    return accepted, ignored

def cmd_serve(a):
    cred = load_credentials()
    if not cred:
        print(json.dumps({"ok": False, "error": "no credentials; complete scan login first"})); sys.exit(1)
    ensure_dirs()
    lock_fd = os.open(RUN / "serve.lock", os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        print(json.dumps({"ok": False, "error": "serve already running (single consumer)"})); sys.exit(1)
    atomic_write(RUN / "serve.pid", str(os.getpid()).encode(), 0o600)
    stop = {"flag": False}
    signal.signal(signal.SIGTERM, lambda *_: stop.update(flag=True))
    signal.signal(signal.SIGINT, lambda *_: stop.update(flag=True))
    base = (cred.get("baseurl") or API_BASE).rstrip("/")
    conn = db()
    def notify(path):
        try: http_json("POST", f"{base}{path}", {"base_info": base_info()}, cred["bot_token"], timeout=10)
        except Exception as e: log(f"notify {path} failed: {type(e).__name__}")
    notify("/ilink/bot/msg/notifystart")
    backoff, pause_until = 2, 0
    log("serve started")
    try:
        while not stop["flag"]:
            if now() < pause_until:
                time.sleep(min(30, pause_until - now())); continue
            cursor = kv_get(conn, "get_updates_buf", "") or ""
            try:
                resp = http_json("POST", f"{base}/ilink/bot/getupdates",
                    {"get_updates_buf": cursor, "base_info": base_info()},
                    cred["bot_token"], timeout=45)
            except (TimeoutError, urllib.error.URLError, HttpError, json.JSONDecodeError,
                    ConnectionError, OSError) as e:
                log(f"getupdates error {type(e).__name__}; backoff {backoff}s")
                kv_set(conn, "last_error", f"{type(e).__name__}@{now()}"); conn.commit()
                time.sleep(backoff); backoff = min(backoff * 2, 60); continue
            ret, errcode = resp.get("ret"), resp.get("errcode")
            if ret == -14 or errcode == -14:  # official: pause session one hour
                pause_until = now() + 3600; log("session paused 1h (ret/errcode -14)")
                kv_set(conn, "paused_until", pause_until); conn.commit(); continue
            if ret not in (0, None) or (errcode not in (0, None)):
                log(f"getupdates business error ret={ret} errcode={errcode}; backoff {backoff}s")
                time.sleep(backoff); backoff = min(backoff * 2, 60); continue
            backoff = 2
            # Persist messages and cursor in one transaction: no cursor advance on failure.
            accepted, ignored = handle_msgs(conn, resp.get("msgs"), cred["ilink_user_id"])
            if resp.get("get_updates_buf"):
                kv_set(conn, "get_updates_buf", resp["get_updates_buf"])
            kv_set(conn, "last_poll_ok_at", now())
            if accepted: kv_set(conn, "last_message_at", now())
            conn.commit()
            if accepted or ignored: log(f"msgs accepted={accepted} ignored={ignored}")
            if a.once: break
    finally:
        notify("/ilink/bot/msg/notifystop"); log("serve stopped")
        (RUN / "serve.pid").unlink(missing_ok=True)

def send_text(cred, to_user, context_token, text, client_id):
    """Returns (outcome, detail): sent | rejected (definite) | unknown (ambiguous)."""
    base = (cred.get("baseurl") or API_BASE).rstrip("/")
    body = {"msg": {"from_user_id": "", "to_user_id": to_user, "client_id": client_id,
                    "message_type": 2, "message_state": 2, "context_token": context_token,
                    "item_list": [{"type": 1, "text_item": {"text": text}}]},
            "base_info": base_info()}
    try:
        resp = http_json("POST", f"{base}/ilink/bot/sendmessage", body, cred["bot_token"], timeout=30)
    except HttpError as e:
        return ("rejected", f"http_{e.status}") if 400 <= e.status < 500 else ("unknown", f"http_{e.status}")
    except Exception as e:
        return ("unknown", type(e).__name__)  # may have been delivered; do not blind-retry
    if resp.get("ret") not in (0, None):
        return ("rejected", f"ret={resp.get('ret')} errcode={resp.get('errcode')}")
    return ("sent", "ok")

def deliver(conn, task, reply):
    if task["simulated"]:
        conn.execute("UPDATE tasks SET status='sent',reply_text=?,completed_at=? WHERE id=?",
                     (reply, now(), task["id"])); conn.commit()
        return {"ok": True, "outcome": "sent_simulated"}
    cred = load_credentials()
    if not cred: return {"ok": False, "outcome": "no_credentials"}
    outcome, detail = "rejected", ""
    for attempt in range(1, 4):  # limited retry only on definite rejection
        client_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"wechat-bridge:{task['id']}:{attempt}"))
        outcome, detail = send_text(cred, task["sender_id"], task["context_token"], reply, client_id)
        conn.execute("UPDATE tasks SET send_attempts=send_attempts+1 WHERE id=?", (task["id"],))
        if outcome != "rejected": break
        time.sleep(attempt * 2)
    status = {"sent": "sent", "unknown": "send_unknown"}.get(outcome, "failed")
    conn.execute("UPDATE tasks SET status=?,reply_text=?,completed_at=?,last_error=? WHERE id=?",
                 (status, reply, now(), None if outcome == "sent" else detail, task["id"]))
    conn.commit()
    return {"ok": outcome == "sent", "outcome": outcome, "detail": detail}

def cmd_claim(a):
    conn = db()
    if a.task_id:
        cur = conn.execute("UPDATE tasks SET status='processing',claimed_at=? WHERE id=? AND status='pending'",
                           (now(), a.task_id))
    else:
        row = conn.execute("SELECT id FROM tasks WHERE status='pending' ORDER BY created_at LIMIT 1").fetchone()
        if not row: print(json.dumps({"ok": True, "task": None})); return
        cur = conn.execute("UPDATE tasks SET status='processing',claimed_at=? WHERE id=? AND status='pending'",
                           (now(), row["id"])); a.task_id = row["id"]
    conn.commit()
    if not cur.rowcount:
        print(json.dumps({"ok": False, "error": "task not pending (already claimed/done)"})); sys.exit(1)
    t = task_row(conn, a.task_id)
    print(json.dumps({"ok": True, "task": {"id": t["id"], "kind": t["kind"], "text": t["text"],
        "simulated": bool(t["simulated"]), "created_at": iso(t["created_at"])}}, ensure_ascii=False))

def cmd_complete(a):
    reply = Path(a.text_file).read_text(encoding="utf-8") if a.text_file else a.text
    if not reply: print(json.dumps({"ok": False, "error": "empty reply"})); sys.exit(1)
    conn = db(); t = task_row(conn, a.task_id)
    if not t or t["status"] != "processing":
        print(json.dumps({"ok": False, "error": "task not in processing state"})); sys.exit(1)
    print(json.dumps(deliver(conn, t, reply), ensure_ascii=False))

def cmd_fail(a):
    conn = db()
    cur = conn.execute("UPDATE tasks SET status='failed',last_error=?,completed_at=? WHERE id=? AND status='processing'",
                       (a.reason[:200], now(), a.task_id)); conn.commit()
    print(json.dumps({"ok": bool(cur.rowcount)}))

def cmd_requeue(a):
    conn = db()
    cur = conn.execute("UPDATE tasks SET status='pending',claimed_at=NULL WHERE id=? AND status IN ('processing','send_unknown','failed')",
                       (a.task_id,)); conn.commit()
    print(json.dumps({"ok": bool(cur.rowcount), "note": "manual requeue; verify no duplicate side effects first"}))

def cmd_send(a):
    """Direct send to bound user (operator use, e.g. acceptance test)."""
    cred = load_credentials()
    if not cred: print(json.dumps({"ok": False, "error": "no credentials"})); sys.exit(1)
    outcome, detail = send_text(cred, cred["ilink_user_id"], a.context_token, a.text, str(uuid.uuid4()))
    print(json.dumps({"ok": outcome == "sent", "outcome": outcome, "detail": detail}))

def cmd_status(_a):
    conn = db(); cred = load_credentials()
    counts = {r["status"]: r["c"] for r in conn.execute("SELECT status,COUNT(*) c FROM tasks GROUP BY status")}
    pid_file = RUN / "serve.pid"; serving = False
    if pid_file.exists():
        try: os.kill(int(pid_file.read_text()), 0); serving = True
        except Exception: serving = False
    print(json.dumps({"ok": True, "credentials_present": bool(cred),
        "bound_user_masked": hashlib.sha256(cred["ilink_user_id"].encode()).hexdigest()[:8] if cred else None,
        "serve_running": serving, "task_counts": counts,
        "last_poll_ok_at": iso(int(kv_get(conn, "last_poll_ok_at", 0) or 0)),
        "last_message_at": iso(int(kv_get(conn, "last_message_at", 0) or 0)),
        "paused_until": iso(int(kv_get(conn, "paused_until", 0) or 0)),
        "cursor_present": bool(kv_get(conn, "get_updates_buf"))}, ensure_ascii=False, indent=2))

def cmd_stop(_a):
    pid_file = RUN / "serve.pid"
    if not pid_file.exists(): print(json.dumps({"ok": True, "note": "serve not running"})); return
    pid = int(pid_file.read_text())
    try: os.kill(pid, signal.SIGTERM); print(json.dumps({"ok": True, "signalled_pid": pid}))
    except ProcessLookupError: print(json.dumps({"ok": True, "note": "stale pid file"}))

def cmd_simulate(a):
    conn = db()
    tid, inserted = enqueue(conn, message_id=a.message_id, sender_id="local-test",
        context_token="local-test", kind="text", text=a.text, simulated=True)
    conn.commit()
    print(json.dumps({"ok": True, "task_id": tid, "inserted": inserted,
                      "note": "simulated local task; complete() will not touch the network"}, ensure_ascii=False))

def cmd_hook_check(_a):
    conn = db()
    row = conn.execute("SELECT id FROM tasks WHERE status='pending' ORDER BY created_at LIMIT 1").fetchone()
    print(row["id"] if row else "")

def main():
    p = argparse.ArgumentParser(description="WeChat ClawBot AI bridge")
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("init").set_defaults(fn=cmd_init)
    lp = sub.add_parser("login"); lp.add_argument("--confirm-scan", action="store_true"); lp.set_defaults(fn=cmd_login)
    wp = sub.add_parser("wait-login"); wp.add_argument("--timeout", type=int, default=600); wp.set_defaults(fn=cmd_wait_login)
    sp = sub.add_parser("serve"); sp.add_argument("--once", action="store_true"); sp.set_defaults(fn=cmd_serve)
    sub.add_parser("status").set_defaults(fn=cmd_status)
    sub.add_parser("stop").set_defaults(fn=cmd_stop)
    cp = sub.add_parser("claim"); cp.add_argument("--task-id"); cp.set_defaults(fn=cmd_claim)
    fp = sub.add_parser("complete"); fp.add_argument("--task-id", required=True)
    fp.add_argument("--text"); fp.add_argument("--text-file"); fp.set_defaults(fn=cmd_complete)
    xp = sub.add_parser("fail"); xp.add_argument("--task-id", required=True); xp.add_argument("--reason", default=""); xp.set_defaults(fn=cmd_fail)
    rp = sub.add_parser("requeue"); rp.add_argument("--task-id", required=True); rp.set_defaults(fn=cmd_requeue)
    dp = sub.add_parser("send"); dp.add_argument("--text", required=True); dp.add_argument("--context-token"); dp.set_defaults(fn=cmd_send)
    mp = sub.add_parser("simulate"); mp.add_argument("--text", required=True); mp.add_argument("--message-id", required=True); mp.set_defaults(fn=cmd_simulate)
    sub.add_parser("hook-check").set_defaults(fn=cmd_hook_check)
    a = p.parse_args(); a.fn(a)

if __name__ == "__main__":
    main()
