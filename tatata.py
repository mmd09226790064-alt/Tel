import asyncio
import importlib
import json
import os
import re
import time
from collections import deque
from datetime import datetime
from threading import Thread
from urllib.parse import urlparse

from flask import Flask, jsonify, make_response, request

PORT = int(os.environ.get("PORT", 8080))

DEVICE_MODEL = "Server on"
SYSTEM_VERSION = "Linux 64bit"
APP_VERSION = "3.9.2 A"


def _load_spluspy_primitives():
    mod = importlib.import_module("spluspy")
    client_cls = getattr(mod, "SplusClient", None) or getattr(mod, "SoroushClient", None)
    session_cls = getattr(mod, "StringSession", None)

    if session_cls is None:
        for sub_name in ("spluspy.sessions", "spluspy.session"):
            try:
                sub = importlib.import_module(sub_name)
                session_cls = getattr(sub, "StringSession", None)
                if session_cls is not None:
                    break
            except Exception:
                pass

    if client_cls is None:
        for sub_name in ("spluspy.client", "spluspy.core"):
            try:
                sub = importlib.import_module(sub_name)
                client_cls = getattr(sub, "SplusClient", None) or getattr(sub, "SoroushClient", None)
                if client_cls is not None:
                    break
            except Exception:
                pass

    if client_cls is None:
        raise ImportError("کلاس کلاینت در پکیج spluspy پیدا نشد.")
    return client_cls, session_cls


SplusClientCls, StringSessionCls = _load_spluspy_primitives()


def make_session_obj(sess_str=""):
    s = str(sess_str or "").strip()
    if StringSessionCls is not None:
        try:
            return StringSessionCls(s) if s else StringSessionCls()
        except Exception:
            pass
    return s


def extract_session_string(client, fallback=""):
    for attr in ("session", "_session", "string_session"):
        sess_obj = getattr(client, attr, None)
        if sess_obj is None:
            continue
        if isinstance(sess_obj, str) and sess_obj.strip():
            return sess_obj.strip()
        for meth in ("save", "export_string", "to_string"):
            fn = getattr(sess_obj, meth, None)
            if callable(fn):
                try:
                    val = fn()
                    if isinstance(val, str) and val.strip():
                        return val.strip()
                except Exception:
                    pass
    for meth in ("export_session_string", "save_session"):
        fn = getattr(client, meth, None)
        if callable(fn):
            try:
                val = fn()
                if isinstance(val, str) and val.strip():
                    return val.strip()
            except Exception:
                pass
    return str(fallback or "").strip()


def make_splus_client(sess_str=""):
    sess_arg = make_session_obj(sess_str)
    kwargs_variants = [
        {"device_model": DEVICE_MODEL, "system_version": SYSTEM_VERSION, "app_version": APP_VERSION},
        {"device_model": DEVICE_MODEL},
        {},
    ]
    for kw in kwargs_variants:
        try:
            return SplusClientCls(sess_arg, **kw)
        except TypeError:
            continue
    return SplusClientCls()


def _resolve_state_dir():
    preferred = (os.environ.get("SOROUSH_STATE_DIR") or os.environ.get("FONEX_STATE_DIR") or "").strip()
    for d in (preferred, "/tmp/soroush_state", "."):
        if not d:
            continue
        try:
            os.makedirs(d, exist_ok=True)
            test_file = os.path.join(d, ".write_test")
            with open(test_file, "w", encoding="utf-8") as f:
                f.write("ok")
            os.remove(test_file)
            return d
        except Exception:
            continue
    return "."


STATE_DIR = _resolve_state_dir()
SESSIONS_FILE = os.path.join(STATE_DIR, "soroush_sessions.json")
JOBS_FILE = os.path.join(STATE_DIR, "soroush_jobs.json")
GROUPS_CACHE_FILE = os.path.join(STATE_DIR, "soroush_groups_cache.json")

MAX_TARGETS_PER_JOB = 10
SERVER_LOG_LIMIT = 250

KICK_KEYWORDS = (
    "session_revoked",
    "auth_key_unregistered",
    "session expired",
    "session_expired",
    "user_deactivated",
    "logged out",
    "log out",
    "revoke",
    "unauthorized",
    "invalid session",
)

app = Flask(__name__)

accounts = []
active_acc_key = ""
groups_by_acc = {}
jobs = []
clients_by_acc = {}
pending_auth_by_acc = {}
conn_locks = {}
send_locks = {}

server_logs = deque(maxlen=SERVER_LOG_LIMIT)
job_seq = 100
event_seq = 1
bot_loop = None

state = {
    "ping": "12 ms",
    "auth_msg": "آماده ورود شماره",
    "phone": "",
    "soroush_connected": False,
    "kicked_out": False,
    "event_notice": "",
}


@app.after_request
def add_cors(resp):
    resp.headers["Access-Control-Allow-Origin"] = "*"
    resp.headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS"
    resp.headers["Access-Control-Allow-Headers"] = "Content-Type, Authorization"
    resp.headers["Cache-Control"] = "no-store"
    return resp


@app.route("/<path:subpath>", methods=["OPTIONS"])
def handle_options(subpath):
    return make_response("", 204)


def now_str():
    return datetime.now().strftime("%H:%M:%S")


def bump_event(notice=""):
    global event_seq
    event_seq += 1
    if notice:
        state["event_notice"] = notice


def push_server_log(level, msg):
    server_logs.append(f"[{now_str()}] [{level}] {msg}")


def add_job_log(job, text):
    logs = job.get("logs")
    if not isinstance(logs, list):
        logs = []
    line = f"[{now_str()}] {text}"
    logs.append(line)
    job["logs"] = logs[-25:]
    push_server_log("JOB#" + str(job.get("id", "")), text)


def get_conn_lock(acc_key):
    if acc_key not in conn_locks:
        conn_locks[acc_key] = asyncio.Lock()
    return conn_locks[acc_key]


def get_send_lock(acc_key):
    if acc_key not in send_locks:
        send_locks[acc_key] = asyncio.Lock()
    return send_locks[acc_key]


def norm_acc_key(val):
    s = str(val or "").strip().replace("\u200f", "").replace("\u200e", "")
    return re.sub(r"[^\d+A-Za-z_-]", "", s)


def get_active_account():
    global active_acc_key
    if active_acc_key:
        for a in accounts:
            if a.get("key") == active_acc_key:
                return a
    if accounts:
        active_acc_key = accounts[0]["key"]
        return accounts[0]
    return None


def resolve_acc_key(raw_key=""):
    k = norm_acc_key(raw_key)
    if k:
        for a in accounts:
            if a.get("key") == k or norm_acc_key(a.get("phone")) == k:
                return a["key"]
        return k
    act = get_active_account()
    return act["key"] if act else "default"


def get_acc_label(acc_key):
    for a in accounts:
        if a.get("key") == acc_key:
            return a.get("name") or a.get("phone") or acc_key
    return acc_key or "اکانت"


def parse_multi_texts(raw_val):
    if isinstance(raw_val, list):
        return [str(x).strip() for x in raw_val if str(x).strip()]
    s = str(raw_val or "").strip()
    if not s:
        return []
    if s.startswith("["):
        try:
            arr = json.loads(s)
            if isinstance(arr, list):
                return [str(x).strip() for x in arr if str(x).strip()]
        except Exception:
            pass
    parts = [p.strip() for p in re.split(r"\n?\|\|\|\n?", s) if p.strip()]
    return parts if parts else [s]


def parse_delay_seconds(raw_sec, raw_ms=None):
    if raw_sec is not None and str(raw_sec).strip() != "":
        try:
            val = float(str(raw_sec).strip())
            if val > 0:
                return max(0.05, min(3600.0, val))
        except Exception:
            pass
    if raw_ms is not None and str(raw_ms).strip() != "":
        try:
            ms_val = float(str(raw_ms).strip())
            if ms_val > 0:
                return max(0.05, min(3600.0, ms_val / 1000.0))
        except Exception:
            pass
    return 2.0


def _write_json(path, data):
    tmp = path + ".tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        os.replace(tmp, path)
    except Exception:
        try:
            with open(path, "w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False, indent=2)
        except Exception:
            pass


def _read_json(path, default):
    if os.path.exists(path):
        try:
            with open(path, "r", encoding="utf-8") as f:
                parsed = json.load(f)
                if parsed is not None:
                    return parsed
        except Exception:
            pass
    return default


def save_sessions():
    _write_json(
        SESSIONS_FILE,
        {
            "active_acc_key": active_acc_key,
            "accounts": [
                {
                    "key": a.get("key", ""),
                    "phone": a.get("phone", ""),
                    "name": a.get("name", ""),
                    "session": a.get("session", ""),
                    "kicked": bool(a.get("kicked")),
                    "kick_reason": str(a.get("kick_reason") or ""),
                }
                for a in accounts
                if a.get("key") and (a.get("session") or a.get("kicked"))
            ],
        },
    )


def load_sessions():
    global active_acc_key
    out = []
    data = _read_json(SESSIONS_FILE, {})
    if isinstance(data, dict):
        active_acc_key = norm_acc_key(data.get("active_acc_key") or "")
        for item in data.get("accounts") or []:
            if not isinstance(item, dict):
                continue
            sess = str(item.get("session") or "").strip()
            phone = str(item.get("phone") or "").strip()
            key = norm_acc_key(item.get("key") or phone)
            kicked = bool(item.get("kicked")) and not sess
            if key and (sess or kicked):
                out.append({
                    "key": key,
                    "phone": phone or key,
                    "name": str(item.get("name") or phone or key),
                    "session": sess,
                    "connected": False,
                    "kicked": kicked,
                    "kick_reason": str(item.get("kick_reason") or ("سشن منقضی یا از نشست‌ها قطع شد" if kicked else "")),
                    "last_ok_ts": 0.0,
                })
    if not active_acc_key and out:
        active_acc_key = out[0]["key"]
    return out


def save_jobs():
    _write_json(JOBS_FILE, jobs)


def load_jobs():
    global job_seq
    cleaned = []
    max_num = 100
    default_key = resolve_acc_key("")
    arr = _read_json(JOBS_FILE, [])
    if isinstance(arr, list):
        for j in arr:
            if not isinstance(j, dict):
                continue
            jid_str = str(j.get("id") or "").strip()
            if jid_str.isdigit() and int(jid_str) > max_num:
                max_num = int(jid_str)
            mode = j.get("mode") if j.get("mode") in ("spam", "forward", "reply") else "spam"
            j["mode"] = mode
            j["acc_key"] = norm_acc_key(j.get("acc_key") or "") or default_key
            j["targets"] = (j.get("targets") or [])[:MAX_TARGETS_PER_JOB]
            texts = parse_multi_texts(j.get("texts") or j.get("payload") or "")
            j["texts"] = texts
            j["payload"] = texts[0] if texts else str(j.get("payload") or "")
            j.setdefault("text_idx", 0)
            j.setdefault("t_idx", 0)

            delay_sec = parse_delay_seconds(j.get("delay_sec"), j.get("speed_ms"))
            j["delay_sec"] = delay_sec
            j["speed_ms"] = int(round(delay_sec * 1000))

            max_c = max(0, int(j.get("max_count") or 0))
            ok_c = max(0, int(j.get("ok") or 0))
            j["max_count"] = max_c
            j["ok"] = ok_c
            j["fail"] = max(0, int(j.get("fail") or 0))
            j["remaining_count"] = max(0, max_c - ok_c) if max_c > 0 else 0
            j.setdefault("heal_state", f"هر {delay_sec:g} ثانیه" if j.get("running") else "paused")
            j.setdefault("last_error", "")
            j.setdefault("logs", [])
            cleaned.append(j)
    job_seq = max(max_num, 100 + len(cleaned))
    return cleaned


def normalize_numeric_id(raw_num):
    s = str(raw_num or "").strip().replace("\u200f", "").replace("\u200e", "")
    if s.endswith("-") and s[:-1].isdigit():
        s = "-" + s[:-1]
    digits = s.lstrip("-")
    if not digits.isdigit():
        return s
    if digits.startswith("100") and len(digits) > 5:
        return f"-100{digits[3:]}"
    return f"-100{digits}" if s.startswith("-") else digits


def clean_target(raw):
    if isinstance(raw, (list, tuple, dict)):
        raw = raw[0] if isinstance(raw, (list, tuple)) and raw else ""
    s = str(raw or "").strip().replace("\u200f", "").replace("\u200e", "")
    if not s:
        return ""
    if s.endswith("-") and s[:-1].isdigit():
        s = "-" + s[:-1]
    if "splus.ir" in s or s.startswith("http://") or s.startswith("https://"):
        url = s if s.startswith("http") else "https://" + s
        try:
            parts = [p for p in urlparse(url).path.split("/") if p]
            if parts:
                if parts[0] == "c" and len(parts) >= 2:
                    return normalize_numeric_id(parts[1].strip())
                if len(parts) >= 2 and parts[-1].isdigit():
                    return parts[-2].strip()
                return parts[0].strip()
        except Exception:
            pass
    m = re.search(r"(?:https?://)?(?:www\.)?splus\.ir/([^/\s?#]+)", s)
    if m:
        return m.group(1).strip()
    if s.startswith("@"):
        return s[1:].strip()
    if s.lstrip("-").isdigit():
        return normalize_numeric_id(s)
    return s


def parse_splus_link(link_raw):
    s = str(link_raw or "").strip().replace("\u200f", "").replace("\u200e", "")
    m_c = re.search(r"(?:https?://)?(?:www\.)?splus\.ir/c/([^/\s?#]+)/(\d+)", s)
    if m_c:
        return normalize_numeric_id(m_c.group(1).strip()), int(m_c.group(2)), s
    m_any = re.search(r"(?:https?://)?(?:www\.)?splus\.ir/([^/\s?#]+)/(\d+)", s)
    if m_any:
        return m_any.group(1).lstrip("@").strip(), int(m_any.group(2)), s
    if s:
        url = s if s.startswith("http") else "https://" + s
        parts = [p for p in urlparse(url).path.split("/") if p]
        if len(parts) >= 2 and parts[-1].isdigit():
            return parts[-2].lstrip("@").strip(), int(parts[-1]), s
        if s.isdigit():
            return "unknown_chat", int(s), s
    return "unknown_chat", 1, s


def peer_candidates(raw):
    base = clean_target(raw)
    if not base:
        return []
    out = []
    if base.lstrip("-").isdigit():
        digits = base.lstrip("-")
        core = digits[3:] if (digits.startswith("100") and len(digits) > 5) else digits
        for cand_s in (base, f"-100{core}", f"-{core}", core, f"-100{digits}", f"-{digits}", digits):
            if cand_s.lstrip("-").isdigit():
                val = int(cand_s)
                if val not in out:
                    out.append(val)
    else:
        out.append(base)
    return out


def extract_msg_text(obj):
    if obj is None:
        return ""
    if isinstance(obj, str):
        return obj.strip()
    if isinstance(obj, (list, tuple)):
        for item in obj:
            t = extract_msg_text(item)
            if t:
                return t
        return ""
    for attr in ("text", "message", "caption", "body", "content", "raw_text"):
        val = getattr(obj, attr, None)
        if isinstance(val, str) and val.strip():
            return val.strip()
    for inner in ("message_obj", "msg", "media"):
        sub = getattr(obj, inner, None)
        if sub is not None and sub is not obj and not isinstance(sub, list):
            t = extract_msg_text(sub)
            if t:
                return t
    return ""


async def maybe_await(res, timeout=10):
    if asyncio.iscoroutine(res):
        return await asyncio.wait_for(res, timeout=timeout)
    return res


def is_kicked_error(err):
    txt = str(err or "").lower()
    return any(k in txt for k in KICK_KEYWORDS)


def mark_account_kicked(acc_key, reason="سشن منقضی شد یا از نشست‌های فعال قطع شد."):
    acc_label = acc_key
    acc_phone = acc_key
    for a in accounts:
        if a.get("key") == acc_key:
            acc_label = a.get("name") or a.get("phone") or acc_key
            acc_phone = a.get("phone") or acc_key
            a["connected"] = False
            a["kicked"] = True
            a["kick_reason"] = reason
            a["session"] = ""
    clients_by_acc.pop(acc_key, None)
    save_sessions()
    notice = f"اکانت {acc_label} ({acc_phone}) از اکانت پرت شد بیرون: {reason} — دوباره وارد شوید."
    push_server_log("KICK", notice)
    bump_event(notice)
    if acc_key == active_acc_key:
        state["soroush_connected"] = False
        state["kicked_out"] = True
        state["auth_msg"] = notice


def is_acc_ready(acc_key):
    info = clients_by_acc.get(acc_key)
    if not info or not info.get("ready") or info.get("client") is None:
        return False
    for a in accounts:
        if a.get("key") == acc_key and a.get("kicked"):
            return False
    return True


def get_acc_client(acc_key):
    info = clients_by_acc.get(acc_key)
    return info.get("client") if info else None


async def reset_acc_client(acc_key):
    info = clients_by_acc.pop(acc_key, None)
    prev = info.get("client") if info else None
    if prev is not None:
        for mname in ("disconnect", "close", "stop"):
            fn = getattr(prev, mname, None)
            if callable(fn):
                try:
                    await maybe_await(fn(), timeout=3)
                    break
                except Exception:
                    pass


def run_async(coro):
    if bot_loop and not bot_loop.is_closed():
        try:
            return asyncio.run_coroutine_threadsafe(coro, bot_loop)
        except Exception:
            return None
    return None


def schedule_bg(coro):
    return run_async(coro)


def pick_next_job_text(job):
    texts = parse_multi_texts(job.get("texts") or job.get("payload") or "")
    if not texts:
        return str(job.get("payload") or "")
    idx = int(job.get("text_idx") or 0) % len(texts)
    chosen = texts[idx]
    job["text_idx"] = (idx + 1) % len(texts)
    job["payload"] = chosen
    return chosen


def classify_dialog(d, entity):
    if getattr(d, "is_group", False) or getattr(d, "is_channel", False):
        return "group"
    if getattr(entity, "megagroup", False) or getattr(entity, "broadcast", False):
        return "group"
    did_s = str(getattr(d, "id", None) or getattr(entity, "id", None) or "").strip()
    if did_s.startswith("-"):
        return "group"
    return "private"


async def connect_single_account(acc_obj, force_new=False):
    acc_key = acc_obj["key"]
    sess = (acc_obj.get("session") or "").strip()
    if not sess and not force_new:
        return False

    lock = get_conn_lock(acc_key)
    async with lock:
        if not force_new and is_acc_ready(acc_key):
            info = clients_by_acc.get(acc_key) or {}
            if time.monotonic() - float(info.get("last_ping", 0)) < 90:
                return True

        await reset_acc_client(acc_key)

        for attempt in range(3):
            try:
                c = make_splus_client(sess)
                t0 = time.perf_counter()
                for conn_name in ("connect", "start"):
                    fn = getattr(c, conn_name, None)
                    if callable(fn):
                        await maybe_await(fn(), timeout=12)
                        break

                new_sess = extract_session_string(c, sess)
                if new_sess and new_sess != sess:
                    sess = new_sess
                    acc_obj["session"] = new_sess

                if sess:
                    me = None
                    for me_name in ("get_me", "me"):
                        fn = getattr(c, me_name, None)
                        if callable(fn):
                            me = await maybe_await(fn(), timeout=9)
                            break
                    if me is None:
                        if attempt < 2:
                            await asyncio.sleep(0.6)
                            continue
                        mark_account_kicked(acc_key, "نشست فعال معتبر نیست یا از حساب خارج شده است.")
                        return False
                    fname = getattr(me, "first_name", None) or ""
                    lname = getattr(me, "last_name", None) or ""
                    acc_obj["name"] = f"{fname} {lname}".strip() or acc_obj.get("name") or acc_obj.get("phone") or acc_key

                acc_obj["connected"] = True
                acc_obj["kicked"] = False
                acc_obj["kick_reason"] = ""
                acc_obj["last_ok_ts"] = time.time()
                clients_by_acc[acc_key] = {
                    "client": c,
                    "ready": bool(sess),
                    "last_ping": time.monotonic(),
                }
                if acc_key == active_acc_key:
                    state["ping"] = f"{int((time.perf_counter() - t0) * 1000)} ms"
                    state["kicked_out"] = False
                    state["soroush_connected"] = bool(sess)
                    if sess:
                        state["auth_msg"] = f"اکانت {acc_obj.get('name') or acc_key} متصل است."
                if sess:
                    save_sessions()
                    push_server_log("CONN", f"اتصال پایدار {acc_obj.get('name') or acc_key} با spluspy برقرار شد")
                    if not groups_by_acc.get(acc_key):
                        asyncio.create_task(refresh_groups(acc_key, force_alive=False))
                return True
            except Exception as e:
                if is_kicked_error(e):
                    mark_account_kicked(acc_key, str(e)[:80])
                    return False
                await reset_acc_client(acc_key)
                if attempt < 2:
                    await asyncio.sleep(0.8 * (attempt + 1))
                    continue
                return False
        return False


async def ensure_accounts_connected(force_health=False):
    for a in list(accounts):
        if not a.get("session") or a.get("kicked"):
            continue
        k = a["key"]
        info = clients_by_acc.get(k)
        stale = (not info) or (time.monotonic() - float(info.get("last_ping", 0)) > 120)

        if not is_acc_ready(k) or (force_health and stale):
            await connect_single_account(a, force_new=force_health and stale)
        elif force_health:
            c = get_acc_client(k)
            me_fn = getattr(c, "get_me", None) if c else None
            if callable(me_fn):
                try:
                    me = await maybe_await(me_fn(), timeout=8)
                    if me is None:
                        await connect_single_account(a, force_new=True)
                    else:
                        if info is not None:
                            info["last_ping"] = time.monotonic()
                        a["last_ok_ts"] = time.time()
                except Exception as e:
                    if is_kicked_error(e):
                        mark_account_kicked(k, str(e)[:80])
                    else:
                        push_server_log("HEAL", f"تازه‌سازی سوکت {get_acc_label(k)} ({type(e).__name__})")
                        await connect_single_account(a, force_new=True)


async def refresh_groups(acc_key="", force_alive=True, kind="all"):
    target_key = resolve_acc_key(acc_key)
    if force_alive and not is_acc_ready(target_key):
        acc_obj = next((a for a in accounts if a.get("key") == target_key), None)
        if acc_obj and acc_obj.get("session") and not acc_obj.get("kicked"):
            await connect_single_account(acc_obj)

    c = get_acc_client(target_key)
    dlg_fn = getattr(c, "get_dialogs", None) if c else None
    if callable(dlg_fn):
        try:
            dlgs = await maybe_await(dlg_fn(limit=150), timeout=9)
            items = []
            seen = set()
            for d in list(dlgs or []):
                ent = getattr(d, "entity", None) or d
                did = str(getattr(d, "id", None) or getattr(ent, "id", None) or "").strip()
                if not did or did in seen:
                    continue
                seen.add(did)
                name = getattr(d, "name", None) or getattr(d, "title", None) or getattr(ent, "title", None) or getattr(ent, "first_name", None) or did
                items.append({"id": did, "name": str(name), "kind": classify_dialog(d, ent)})
            if items:
                groups_by_acc[target_key] = items
                _write_json(GROUPS_CACHE_FILE, groups_by_acc)
        except Exception as e:
            if is_kicked_error(e):
                mark_account_kicked(target_key, str(e)[:80])

    cached = groups_by_acc.get(target_key, [])
    if kind == "group":
        return [x for x in cached if x.get("kind") == "group"]
    if kind == "private":
        return [x for x in cached if x.get("kind") == "private"]
    return cached


async def do_send_code(phone):
    global active_acc_key
    phone = str(phone or "").strip()
    if not phone:
        state["auth_msg"] = "شماره تلفن را وارد کنید."
        return

    acc_key = norm_acc_key(phone) or f"acc_{len(accounts)+1}"
    active_acc_key = acc_key
    state["phone"] = phone
    state["kicked_out"] = False
    state["auth_msg"] = f"در حال ارسال کد برای {phone}..."
    push_server_log("AUTH", f"درخواست ارسال کد برای {phone} (spluspy)")

    acc_obj = next((a for a in accounts if a.get("key") == acc_key), None)
    if not acc_obj:
        accounts.append({
            "key": acc_key,
            "phone": phone,
            "name": phone,
            "session": "",
            "connected": False,
            "kicked": False,
            "kick_reason": "",
            "last_ok_ts": 0.0,
        })
    else:
        acc_obj["phone"] = phone
        acc_obj["kicked"] = False
        acc_obj["kick_reason"] = ""

    try:
        await reset_acc_client(acc_key)
        auth_client = make_splus_client("")
        clients_by_acc[acc_key] = {"client": auth_client, "ready": False, "last_ping": time.monotonic()}
        for conn_name in ("connect", "start"):
            fn = getattr(auth_client, conn_name, None)
            if callable(fn):
                await maybe_await(fn(), timeout=12)
                break

        res = None
        sent = False
        last_err = None

        candidates = [
            lambda: auth_client.send_code_request(phone) if hasattr(auth_client, "send_code_request") else None,
            lambda: auth_client.send_code(phone) if hasattr(auth_client, "send_code") else None,
            lambda: auth_client.sign_in(phone=phone) if hasattr(auth_client, "sign_in") else None,
        ]
        for fn in candidates:
            coro = fn()
            if coro is None:
                continue
            try:
                res = await maybe_await(coro, timeout=12)
                sent = True
                break
            except TypeError as te:
                last_err = te
                continue
            except Exception as ex:
                last_err = ex
                break

        if not sent:
            raise RuntimeError(str(last_err) if last_err else "ارسال کد از سمت سرور سروش پاسخ نداد.")

        code_hash = getattr(res, "phone_code_hash", None) or (res.get("phone_code_hash") if isinstance(res, dict) else None)
        pending_auth_by_acc[acc_key] = {
            "phone": phone,
            "phone_code_hash": code_hash,
            "client": auth_client,
            "ts": time.time(),
        }
        state["auth_msg"] = f"کد ارسال شد؛ کد تایید را برای {phone} وارد کنید."
        push_server_log("AUTH", f"کد تایید برای {phone} ارسال شد")
    except asyncio.TimeoutError:
        pending_auth_by_acc.pop(acc_key, None)
        await reset_acc_client(acc_key)
        state["auth_msg"] = f"پاسخی از سروش برای {phone} نیامد (تایم‌اوت)؛ دوباره دکمه ارسال کد را بزنید."
        push_server_log("ERR", f"تایم‌اوت ارسال کد برای {phone}")
    except Exception as e:
        pending_auth_by_acc.pop(acc_key, None)
        await reset_acc_client(acc_key)
        err_short = (str(e) or type(e).__name__)[:95]
        state["auth_msg"] = f"خطا در ارسال کد ({phone}): {err_short}"
        push_server_log("ERR", f"ارسال کد {phone}: {err_short}")


async def do_verify_code(code):
    global active_acc_key
    code = str(code or "").strip()
    if not code:
        state["auth_msg"] = "کد تایید را وارد کنید."
        return

    acc_key = active_acc_key or norm_acc_key(state.get("phone"))
    pend = pending_auth_by_acc.get(acc_key) or {}
    phone = (pend.get("phone") or state.get("phone") or "").strip()
    code_hash = pend.get("phone_code_hash")
    c = pend.get("client") or get_acc_client(acc_key)
    state["auth_msg"] = f"در حال تایید کد برای {phone}..."

    try:
        if not c:
            c = make_splus_client("")
            clients_by_acc[acc_key] = {"client": c, "ready": False, "last_ping": time.monotonic()}
            for conn_name in ("connect", "start"):
                fn = getattr(c, conn_name, None)
                if callable(fn):
                    await maybe_await(fn(), timeout=12)
                    break

        calls = []
        if code_hash:
            calls.extend([
                lambda: c.sign_in(phone=phone, code=code, phone_code_hash=code_hash),
                lambda: c.sign_in(phone, code, code_hash),
            ])
        calls.extend([
            lambda: c.sign_in(phone=phone, code=code),
            lambda: c.sign_in(phone, code),
        ])

        signed_in = False
        last_err = None
        for fn in calls:
            try:
                await maybe_await(fn(), timeout=12)
                signed_in = True
                break
            except TypeError as te:
                last_err = te
                continue
            except Exception as ex:
                last_err = ex
                break

        if not signed_in:
            raise RuntimeError(str(last_err) if last_err else "کد واردشده تایید نشد.")

        sess = extract_session_string(c, "")
        if not sess:
            raise RuntimeError("سشن معتبر ساخته نشد.")

        clients_by_acc[acc_key] = {"client": c, "ready": True, "last_ping": time.monotonic()}
        pending_auth_by_acc.pop(acc_key, None)

        name = phone
        me_fn = getattr(c, "get_me", None)
        if callable(me_fn):
            try:
                me = await maybe_await(me_fn(), timeout=8)
                if me:
                    name = f"{getattr(me, 'first_name', '') or ''} {getattr(me, 'last_name', '') or ''}".strip() or name
            except Exception:
                pass

        for a in accounts:
            if a.get("key") == acc_key:
                a["phone"] = phone
                a["name"] = name
                a["session"] = sess
                a["connected"] = True
                a["kicked"] = False
                a["kick_reason"] = ""
                a["last_ok_ts"] = time.time()
                break

        active_acc_key = acc_key
        save_sessions()
        state["kicked_out"] = False
        state["soroush_connected"] = True
        state["auth_msg"] = f"اکانت {name} ({phone}) با موفقیت متصل شد."
        push_server_log("AUTH", f"اکانت {name} ({phone}) وارد شد")
        await refresh_groups(acc_key, force_alive=False)
    except Exception as e:
        err_short = (str(e) or type(e).__name__)[:95]
        state["auth_msg"] = f"خطا در تایید کد: {err_short}"
        push_server_log("ERR", f"تایید کد {phone}: {err_short}")


async def lookup_message_in_account(acc_key, link_raw):
    if not is_acc_ready(acc_key):
        acc_obj = next((a for a in accounts if a.get("key") == acc_key), None)
        if acc_obj and acc_obj.get("session") and not acc_obj.get("kicked"):
            await connect_single_account(acc_obj)

    raw_chat, msg_id, clean_link = parse_splus_link(link_raw)
    c = get_acc_client(acc_key)
    peer_cands = peer_candidates(raw_chat)
    resolved_chat = str(peer_cands[0]) if peer_cands else clean_target(raw_chat)
    channel_name = resolved_chat
    found_text = ""

    if is_acc_ready(acc_key) and c is not None:
        dlg_fn = getattr(c, "get_dialogs", None)
        if callable(dlg_fn):
            try:
                dlgs = await maybe_await(dlg_fn(limit=150), timeout=9)
                s_abs = raw_chat.lstrip("-")
                s_core = s_abs[3:] if (s_abs.startswith("100") and len(s_abs) > 5) else s_abs
                for d in list(dlgs or []):
                    ent = getattr(d, "entity", None) or d
                    did_str = str(getattr(d, "id", None) or getattr(ent, "id", None) or "").strip()
                    did_abs = did_str.lstrip("-")
                    did_core = did_abs[3:] if (did_abs.startswith("100") and len(did_abs) > 5) else did_abs
                    uname = str(getattr(ent, "username", None) or "").lstrip("@").strip()
                    title = str(getattr(d, "name", None) or getattr(d, "title", None) or getattr(ent, "title", None) or getattr(ent, "first_name", None) or "").strip()
                    if (s_abs and (s_abs == did_abs or (s_core and s_core == did_core))) or (uname and raw_chat.lstrip("@").lower() == uname.lower()):
                        if title:
                            channel_name = title
                        if did_str.lstrip("-").isdigit():
                            for pv in peer_candidates(did_str):
                                if pv not in peer_cands:
                                    peer_cands.insert(0, pv)
                            resolved_chat = str(peer_cands[0])
                        break
            except Exception:
                pass

        msg_fn = getattr(c, "get_messages", None)
        if callable(msg_fn):
            for peer in peer_cands:
                try:
                    res = await maybe_await(msg_fn(peer, ids=int(msg_id)), timeout=8)
                    if res is not None:
                        item = res[0] if isinstance(res, (list, tuple)) and res else res
                        found_text = extract_msg_text(item)
                        resolved_chat = str(peer)
                        if found_text:
                            break
                except Exception:
                    continue

    return {
        "ok": True,
        "chat_id": resolved_chat,
        "channel_name": channel_name or resolved_chat,
        "msg_id": int(msg_id),
        "link": clean_link,
        "source_label": f"پیام #{msg_id} از «{channel_name or resolved_chat}» پیدا شد" if found_text else f"پیام #{msg_id} در «{channel_name or resolved_chat}» (متن را بررسی و تایید کنید)",
        "text": found_text,
        "note": "",
    }


async def execute_job_step(job, raw_target, text_payload):
    acc_key = job.get("acc_key") or resolve_acc_key("")
    lock = get_send_lock(acc_key)

    async with lock:
        acc_obj = next((a for a in accounts if a.get("key") == acc_key), None)
        if acc_obj and acc_obj.get("kicked"):
            raise RuntimeError("اکانت از سشن خارج شده است؛ دوباره وارد شوید.")

        c = get_acc_client(acc_key)
        if not is_acc_ready(acc_key) or c is None:
            if acc_obj and acc_obj.get("session") and not acc_obj.get("kicked"):
                await connect_single_account(acc_obj, force_new=True)
                c = get_acc_client(acc_key)
        if not is_acc_ready(acc_key) or c is None:
            raise RuntimeError("اتصال مجدد در حال انجام است")

        mode = job.get("mode") or "spam"
        dst_cands = peer_candidates(raw_target)
        if not dst_cands:
            raise ValueError("مقصد نامعتبر است")

        try:
            if mode == "reply":
                reply_id = int(job.get("msg_id") or 0)
                if reply_id <= 0:
                    raise ValueError("شناسه پیام ریپلای نامعتبر است")
                last_err = None
                for peer in dst_cands:
                    for kw in ("reply_to", "reply_to_msg_id"):
                        try:
                            await maybe_await(c.send_message(peer, text_payload, **{kw: reply_id}), timeout=10)
                            if acc_key in clients_by_acc:
                                clients_by_acc[acc_key]["last_ping"] = time.monotonic()
                            add_job_log(job, f"REPLY OK -> {clean_target(raw_target)} (#{reply_id})")
                            return
                        except TypeError as te:
                            last_err = te
                        except Exception as e:
                            last_err = e
                            if is_kicked_error(e):
                                raise
                            break
                    try:
                        await maybe_await(c.send_message(peer, text_payload), timeout=10)
                        if acc_key in clients_by_acc:
                            clients_by_acc[acc_key]["last_ping"] = time.monotonic()
                        add_job_log(job, f"REPLY OK -> {clean_target(raw_target)} (#{reply_id})")
                        return
                    except Exception as e2:
                        last_err = e2
                        if is_kicked_error(e2):
                            raise
                raise last_err or RuntimeError("ریپلای ارسال نشد")

            if mode == "forward":
                src_cands = peer_candidates(job.get("source_chat")) if job.get("source_chat") else []
                msg_id = int(job.get("msg_id") or 0)
                last_err = None
                if src_cands and msg_id > 0:
                    for fn_name in ("forward_messages", "forward_message"):
                        fn = getattr(c, fn_name, None)
                        if not callable(fn):
                            continue
                        for dst_p in dst_cands:
                            for src_p in src_cands:
                                for call_fn in (
                                    lambda: fn(dst_p, msg_id, from_peer=src_p),
                                    lambda: fn(dst_p, [msg_id], from_peer=src_p),
                                ):
                                    try:
                                        await maybe_await(call_fn(), timeout=10)
                                        if acc_key in clients_by_acc:
                                            clients_by_acc[acc_key]["last_ping"] = time.monotonic()
                                        add_job_log(job, f"FWD OK -> {clean_target(raw_target)} (#{msg_id})")
                                        return
                                    except TypeError:
                                        continue
                                    except Exception as e:
                                        last_err = e
                                        if is_kicked_error(e):
                                            raise
                if str(text_payload or "").strip():
                    for dst_p in dst_cands:
                        try:
                            await maybe_await(c.send_message(dst_p, text_payload), timeout=10)
                            if acc_key in clients_by_acc:
                                clients_by_acc[acc_key]["last_ping"] = time.monotonic()
                            add_job_log(job, f"FWD OK -> {clean_target(raw_target)} (#{msg_id})")
                            return
                        except Exception as e:
                            last_err = e
                            if is_kicked_error(e):
                                raise
                raise last_err or RuntimeError("فوروارد انجام نشد")

            last_err = None
            for peer in dst_cands:
                try:
                    await maybe_await(c.send_message(peer, text_payload), timeout=10)
                    if acc_key in clients_by_acc:
                        clients_by_acc[acc_key]["last_ping"] = time.monotonic()
                    add_job_log(job, f"SEND OK -> {clean_target(raw_target)}")
                    return
                except Exception as e:
                    last_err = e
                    if is_kicked_error(e):
                        raise
            raise last_err or RuntimeError("ارسال پیام ناموفق بود")
        except Exception as send_err:
            if not is_kicked_error(send_err) and acc_obj and acc_obj.get("session") and not acc_obj.get("kicked"):
                await connect_single_account(acc_obj, force_new=True)
            raise


async def run_job_worker(job):
    next_due = time.monotonic()

    while job in jobs:
        if not job.get("running"):
            next_due = time.monotonic()
            await asyncio.sleep(0.05)
            continue

        delay_sec = parse_delay_seconds(job.get("delay_sec"), job.get("speed_ms"))
        job["delay_sec"] = delay_sec
        job["speed_ms"] = int(round(delay_sec * 1000))

        max_c = max(0, int(job.get("max_count") or 0))
        ok_c = max(0, int(job.get("ok") or 0))
        if max_c > 0 and ok_c >= max_c:
            job["running"] = False
            job["remaining_count"] = 0
            job["heal_state"] = "completed"
            save_jobs()
            continue

        now_m = time.monotonic()
        if now_m < next_due:
            await asyncio.sleep(min(0.05, next_due - now_m))
            continue

        next_due = max(time.monotonic() + delay_sec, next_due + delay_sec)

        acc_key = job.get("acc_key") or resolve_acc_key("")
        acc_obj = next((a for a in accounts if a.get("key") == acc_key), None)
        if acc_obj and acc_obj.get("kicked"):
            job["running"] = False
            job["heal_state"] = "logged_out"
            job["last_error"] = "از اکانت پرت شد بیرون؛ نیاز به ورود مجدد"
            save_jobs()
            continue

        if not is_acc_ready(acc_key):
            if acc_obj and acc_obj.get("session") and not acc_obj.get("kicked"):
                await connect_single_account(acc_obj, force_new=True)
            if not is_acc_ready(acc_key):
                job["heal_state"] = "reconnecting"
                job["last_error"] = "در حال اتصال مجدد..."
                continue

        targets = [clean_target(x) for x in (job.get("targets") or [])[:MAX_TARGETS_PER_JOB] if clean_target(x)]
        if not targets:
            job["running"] = False
            save_jobs()
            continue

        idx = int(job.get("t_idx") or 0) % len(targets)
        target = targets[idx]
        chosen_text = pick_next_job_text(job)

        try:
            await execute_job_step(job, target, chosen_text)
            ok_c = int(job.get("ok") or 0) + 1
            rem_c = max(0, max_c - ok_c) if max_c > 0 else 0
            job["ok"] = ok_c
            job["remaining_count"] = rem_c
            job["t_idx"] = (idx + 1) % len(targets)
            job["last_error"] = ""
            job["heal_state"] = f"هر {delay_sec:g} ثانیه" + (f" | باقی‌مانده: {rem_c}" if max_c > 0 else "")
            if max_c > 0 and ok_c >= max_c:
                job["running"] = False
                job["remaining_count"] = 0
                job["heal_state"] = "completed"
                add_job_log(job, f"DONE -> {max_c} پیام ارسال شد")
            save_jobs()
        except Exception as e:
            err_txt = str(e) or type(e).__name__
            if is_kicked_error(err_txt):
                mark_account_kicked(acc_key, err_txt[:80])
                continue
            job["fail"] = int(job.get("fail") or 0) + 1
            job["last_error"] = err_txt[:90]
            job["t_idx"] = (idx + 1) % len(targets)
            add_job_log(job, f"RETRY -> {err_txt[:70]}")
            save_jobs()


async def supervisor():
    active_tasks = {}
    tick = 0
    try:
        await ensure_accounts_connected(force_health=True)
    except Exception:
        pass

    while True:
        try:
            current_ids = {j["id"] for j in jobs}
            for jid in list(active_tasks.keys()):
                if jid not in current_ids or active_tasks[jid].done():
                    active_tasks.pop(jid, None)
            for j in list(jobs):
                if j["id"] not in active_tasks:
                    active_tasks[j["id"]] = asyncio.create_task(run_job_worker(j))

            tick += 1
            if tick % 120 == 0:
                await ensure_accounts_connected(force_health=True)
            if tick % 240 == 0:
                save_sessions()
                save_jobs()
        except Exception as ex:
            push_server_log("ERR", f"supervisor: {ex}")
        await asyncio.sleep(0.25)


def start_bot_thread():
    global bot_loop
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    bot_loop = loop
    push_server_log("SYS", "موتور پایدار 5 روزه سروش روی spluspy فعال شد")
    while True:
        try:
            loop.run_until_complete(supervisor())
        except Exception as ex:
            push_server_log("ERR", f"ریست حلقه: {ex}")
            time.sleep(0.5)


@app.route("/")
@app.route("/health")
def health():
    return jsonify({"ok": True, "engine": "Flask+spluspy", "accounts": len(accounts), "jobs": len(jobs)}), 200


@app.route("/api/send_phone")
def api_send_phone():
    phone = (request.args.get("phone") or "").strip()
    if phone:
        state["phone"] = phone
        state["kicked_out"] = False
        state["auth_msg"] = f"در حال ارسال کد برای {phone}..."
        schedule_bg(do_send_code(phone))
    return jsonify({"ok": True, "auth_msg": state["auth_msg"], "active_acc_key": active_acc_key, "event_seq": event_seq})


@app.route("/api/verify_code")
def api_verify_code():
    code = (request.args.get("code") or "").strip()
    if code:
        state["auth_msg"] = "در حال تایید کد..."
        schedule_bg(do_verify_code(code))
    return jsonify({"ok": True, "auth_msg": state["auth_msg"], "active_acc_key": active_acc_key, "event_seq": event_seq, "event_notice": state["event_notice"]})


@app.route("/api/switch_account")
def api_switch_account():
    global active_acc_key
    key = norm_acc_key(request.args.get("key") or "")
    for a in accounts:
        if a.get("key") == key:
            active_acc_key = key
            state["phone"] = a.get("phone", "")
            state["kicked_out"] = bool(a.get("kicked"))
            state["soroush_connected"] = is_acc_ready(key)
            if a.get("kicked"):
                state["auth_msg"] = f"اکانت {a.get('name') or a.get('phone')} از اکانت پرت شد بیرون؛ دوباره وارد شوید."
            else:
                state["auth_msg"] = f"اکانت فعال: {a.get('name') or a.get('phone')}"
            push_server_log("ACC", f"تغییر اکانت به {a.get('name') or a.get('phone')}")
            save_sessions()
            if not groups_by_acc.get(key) and not a.get("kicked"):
                schedule_bg(refresh_groups(key))
            return jsonify({"ok": True, "active_acc_key": active_acc_key, "groups": groups_by_acc.get(key, []), "event_seq": event_seq})
    return jsonify({"ok": False, "msg": "اکانت پیدا نشد."})


@app.route("/api/del_account")
def api_del_account():
    global active_acc_key
    idx = int(request.args.get("index", -1))
    removed = accounts.pop(idx) if 0 <= idx < len(accounts) else None
    if removed:
        rkey = removed["key"]
        pending_auth_by_acc.pop(rkey, None)
        schedule_bg(reset_acc_client(rkey))
        groups_by_acc.pop(rkey, None)
        _write_json(GROUPS_CACHE_FILE, groups_by_acc)
        jobs[:] = [j for j in jobs if j.get("acc_key") != rkey]
        save_jobs()
        push_server_log("ACC", f"اکانت {removed.get('name') or rkey} حذف شد")
    active_acc_key = accounts[0]["key"] if accounts else ""
    save_sessions()
    state["soroush_connected"] = is_acc_ready(active_acc_key) if active_acc_key else False
    if not accounts:
        state["auth_msg"] = "آماده ورود شماره"
    return jsonify({"ok": True, "active_acc_key": active_acc_key, "event_seq": event_seq})


@app.route("/api/groups")
def api_groups():
    acc_key = resolve_acc_key(request.args.get("acc_key") or "")
    kind = (request.args.get("kind") or "all").strip().lower()
    if kind not in ("all", "group", "private"):
        kind = "all"
    schedule_bg(refresh_groups(acc_key, kind=kind))
    cached = groups_by_acc.get(acc_key, [])
    return jsonify([x for x in cached if kind == "all" or x.get("kind") == kind])


@app.route("/api/fetch_msg")
def api_fetch_msg():
    link = (request.args.get("link") or "").strip()
    acc_key = resolve_acc_key(request.args.get("acc_key") or "")
    if not link:
        return jsonify({"ok": False, "msg": "لینک پیام را وارد کنید."})
    fut = run_async(lookup_message_in_account(acc_key, link))
    if fut:
        try:
            return jsonify(fut.result(timeout=9))
        except Exception:
            pass
    raw_chat, msg_id, clean_link = parse_splus_link(link)
    return jsonify({
        "ok": True,
        "chat_id": clean_target(raw_chat),
        "channel_name": clean_target(raw_chat),
        "msg_id": msg_id,
        "link": clean_link,
        "source_label": f"پیام #{msg_id} از {clean_target(raw_chat)}",
        "text": "",
        "note": "",
    })


@app.route("/api/add_job")
def api_add_job():
    global job_seq
    acc_key = resolve_acc_key(request.args.get("acc_key") or "")
    acc_obj = next((a for a in accounts if a.get("key") == acc_key), None)
    if acc_obj and acc_obj.get("kicked"):
        return jsonify({"ok": False, "msg": "اکانت از سشن خارج شده است؛ دوباره وارد شوید."})

    if not is_acc_ready(acc_key):
        if acc_obj and acc_obj.get("session") and not acc_obj.get("kicked"):
            fut = run_async(connect_single_account(acc_obj, force_new=True))
            if fut:
                try:
                    fut.result(timeout=8)
                except Exception:
                    pass
    if not is_acc_ready(acc_key):
        return jsonify({"ok": False, "msg": "اتصال اکانت در حال برقراری است؛ یک ثانیه دیگر بزن."})

    mode = (request.args.get("mode") or "spam").strip().lower()
    if mode not in ("spam", "forward", "reply"):
        mode = "spam"

    texts = parse_multi_texts(request.args.get("texts") or request.args.get("payload") or "")
    payload = texts[0] if texts else (request.args.get("payload") or "")
    raw_link = (request.args.get("link") or "").strip()
    raw_targets = (request.args.get("targets") or "").strip()

    parsed_chat, parsed_msg_id = ("", 0)
    if raw_link:
        parsed_chat, parsed_msg_id, _ = parse_splus_link(raw_link)

    msg_id = int(request.args.get("msg_id") or parsed_msg_id or 0)
    src_chat = clean_target(request.args.get("source_chat") or parsed_chat or "")
    target_source = raw_targets or (src_chat if mode == "reply" else "")
    targets = [clean_target(x) for x in re.split(r"[,\n]+", target_source) if clean_target(x)][:MAX_TARGETS_PER_JOB]

    if not targets:
        return jsonify({"ok": False, "msg": "مقصد را وارد کنید."})
    if mode == "reply" and msg_id <= 0:
        return jsonify({"ok": False, "msg": "شناسه پیام برای ریپلای نامعتبر است."})
    if mode in ("spam", "reply") and not payload.strip():
        return jsonify({"ok": False, "msg": "متن پیام خالی است."})
    if mode == "forward" and not payload.strip() and msg_id <= 0:
        return jsonify({"ok": False, "msg": "ابتدا لینک پیام را تایید کنید."})

    job_seq += 1
    delay_sec = parse_delay_seconds(request.args.get("delay_sec"), request.args.get("speed_ms"))
    max_c = max(0, int(request.args.get("max_count") or 0))

    job = {
        "id": str(job_seq),
        "acc_key": acc_key,
        "acc_label": get_acc_label(acc_key),
        "mode": mode,
        "source_chat": src_chat,
        "msg_id": msg_id,
        "link": raw_link,
        "texts": texts if texts else ([payload] if payload else []),
        "payload": payload,
        "text_idx": 0,
        "targets": targets,
        "t_idx": 0,
        "delay_sec": delay_sec,
        "speed_ms": int(round(delay_sec * 1000)),
        "max_count": max_c,
        "remaining_count": max_c,
        "running": True,
        "heal_state": f"هر {delay_sec:g} ثانیه" + (f" | باقی‌مانده: {max_c}" if max_c > 0 else ""),
        "last_error": "",
        "ok": 0,
        "fail": 0,
        "logs": [f"[{now_str()}] start ({mode}) | {delay_sec:g}s | count={max_c or '∞'}"],
    }
    jobs.append(job)
    save_jobs()
    push_server_log("JOB", f"تسک #{job['id']} ({mode}) با فاصله {delay_sec:g}s شروع شد")
    return jsonify({"ok": True, "msg": f"تسک #{job['id']} روی سرور شروع شد."})


@app.route("/api/job_ctrl")
def api_job_ctrl():
    jid = (request.args.get("id") or "").strip()
    act = (request.args.get("act") or "").strip()
    for j in jobs:
        if j["id"] == jid:
            if act == "toggle":
                if not j.get("running"):
                    max_c = max(0, int(j.get("max_count") or 0))
                    ok_c = max(0, int(j.get("ok") or 0))
                    if max_c > 0 and ok_c >= max_c:
                        j["max_count"] = ok_c + max_c
                        j["remaining_count"] = max_c
                    j_acc = j.get("acc_key") or resolve_acc_key("")
                    if not is_acc_ready(j_acc):
                        acc_obj = next((a for a in accounts if a.get("key") == j_acc), None)
                        if acc_obj and acc_obj.get("session") and not acc_obj.get("kicked"):
                            schedule_bg(connect_single_account(acc_obj, force_new=True))
                j["running"] = not j.get("running", False)
                d_sec = parse_delay_seconds(j.get("delay_sec"), j.get("speed_ms"))
                rem = max(0, int(j.get("max_count") or 0) - int(j.get("ok") or 0)) if int(j.get("max_count") or 0) > 0 else 0
                j["heal_state"] = (f"هر {d_sec:g} ثانیه" + (f" | باقی‌مانده: {rem}" if int(j.get("max_count") or 0) > 0 else "")) if j["running"] else "paused"
                push_server_log("JOB", f"تسک #{jid}: {'فعال' if j['running'] else 'متوقف'}")
            elif act == "delete":
                jobs.remove(j)
                push_server_log("JOB", f"تسک #{jid} حذف شد")
            break
    save_jobs()
    return jsonify({"ok": True})


@app.route("/api/clear_logs")
def api_clear_logs():
    server_logs.clear()
    push_server_log("SYS", "ترمینال پاک شد")
    return jsonify({"ok": True})


@app.route("/api/state")
def api_state():
    cur_acc = get_active_account()
    cur_key = cur_acc["key"] if cur_acc else ""
    cur_ready = is_acc_ready(cur_key) if cur_key else False
    cur_kicked = bool(cur_acc.get("kicked")) if cur_acc else False
    cur_groups = groups_by_acc.get(cur_key, [])

    if cur_kicked and state["auth_msg"].startswith("در حال ارسال کد"):
        state["auth_msg"] = f"اکانت {cur_acc.get('name') or cur_acc.get('phone')} از اکانت پرت شد بیرون؛ دوباره وارد شوید."

    if cur_key and not cur_ready and not cur_kicked and cur_acc.get("session") and (cur_key not in pending_auth_by_acc):
        schedule_bg(ensure_accounts_connected(force_health=False))
    if cur_key and not cur_groups and cur_ready:
        schedule_bg(refresh_groups(cur_key, force_alive=False))

    acc_out = [
        {
            "key": a["key"],
            "name": a["name"],
            "phone": a["phone"],
            "connected": is_acc_ready(a["key"]),
            "kicked": bool(a.get("kicked")),
            "kick_reason": str(a.get("kick_reason") or ""),
            "active": a["key"] == cur_key,
        }
        for a in accounts
    ]

    jobs_out = []
    for j in jobs:
        item = dict(j)
        max_c = max(0, int(item.get("max_count") or 0))
        ok_c = max(0, int(item.get("ok") or 0))
        d_sec = parse_delay_seconds(item.get("delay_sec"), item.get("speed_ms"))
        item["delay_sec"] = d_sec
        item["remaining_count"] = max(0, max_c - ok_c) if max_c > 0 else 0
        jobs_out.append(item)

    return jsonify({
        "ping": state["ping"],
        "soroush_connected": cur_ready,
        "kicked_out": cur_kicked,
        "auth_msg": state["auth_msg"],
        "event_seq": event_seq,
        "event_notice": state["event_notice"],
        "active_acc_key": cur_key,
        "accounts": acc_out,
        "groups": cur_groups,
        "jobs": jobs_out,
        "server_logs": list(server_logs),
    })


accounts[:] = load_sessions()
g_cache = _read_json(GROUPS_CACHE_FILE, {})
if isinstance(g_cache, dict):
    groups_by_acc.update(g_cache)
jobs[:] = load_jobs()

if accounts:
    act0 = get_active_account()
    if act0 and act0.get("kicked"):
        state["kicked_out"] = True
        state["phone"] = act0.get("phone", "")
        state["auth_msg"] = f"اکانت {act0.get('name') or act0.get('phone')} از اکانت پرت شد بیرون؛ دوباره وارد شوید."

push_server_log("SYS", f"سرور آماده با spluspy | اکانت: {len(accounts)} | تسک: {len(jobs)}")

Thread(target=start_bot_thread, daemon=True).start()

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=PORT, threaded=True)
