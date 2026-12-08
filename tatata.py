import asyncio
import json
import os
import re
import time
from threading import Thread
from urllib.parse import urlparse

from flask import Flask, jsonify, make_response, request
from telethon import TelegramClient, functions
from telethon.errors import (
    FloodWaitError,
    InviteHashExpiredError,
    InviteHashInvalidError,
    PhoneCodeEmptyError,
    PhoneCodeExpiredError,
    PhoneCodeInvalidError,
    PhoneNumberInvalidError,
    SessionPasswordNeededError,
    UserAlreadyParticipantError,
)
from telethon.sessions import StringSession

API_ID = int(os.environ.get("TG_API_ID") or 28039994)
API_HASH = (os.environ.get("TG_API_HASH") or "00877cdcd706564a4de6abf7f7d64349").strip()
PORT = int(os.environ.get("PORT") or 8080)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
SESSIONS_FILE = os.path.join(BASE_DIR, "tg_accounts.json")
STATE_FILE = os.path.join(BASE_DIR, "tg_state.json")

app = Flask(__name__)

loop = None
accounts = []          # [{"key", "phone", "name", "session", "kicked"}]
active_acc_key = ""
clients = {}           # acc_key -> TelegramClient
pending_auth = {}      # acc_key -> {"phone", "phone_code_hash", "client"}
need_2fa = False
auth_status = "آماده ورود شماره تلگرام"

jobs = []
job_seq = 1
server_logs = []


def add_log(msg: str) -> None:
    server_logs.append(str(msg))
    if len(server_logs) > 150:
        del server_logs[: len(server_logs) - 150]


def norm_key(val: str) -> str:
    s = str(val or "").strip().replace("\u200f", "").replace("\u200e", "")
    return re.sub(r"[^\d+A-Za-z_-]", "", s)


def normalize_phone(p: str) -> str:
    s = re.sub(r"[\s\-\u200f\u200e]+", "", (p or "").strip())
    if not s:
        return ""
    if s.startswith("00"):
        s = "+" + s[2:]
    elif s.startswith("09") and len(s) == 11:
        s = "+98" + s[1:]
    elif not s.startswith("+") and re.fullmatch(r"\d{5,16}", s):
        s = "+" + s
    return s


def get_active_acc():
    global active_acc_key
    if active_acc_key:
        for a in accounts:
            if a.get("key") == active_acc_key:
                return a
    if accounts:
        active_acc_key = accounts[0]["key"]
        return accounts[0]
    return None


def resolve_acc_key(raw: str = "") -> str:
    k = norm_key(raw)
    if k:
        for a in accounts:
            if a.get("key") == k or norm_key(a.get("phone")) == k:
                return a["key"]
        return k
    act = get_active_acc()
    return act["key"] if act else ""


def acc_label(acc_key: str) -> str:
    for a in accounts:
        if a.get("key") == acc_key:
            return a.get("name") or a.get("phone") or acc_key
    return acc_key or "اکانت"


def save_accounts_disk() -> None:
    try:
        data = {
            "active_acc_key": active_acc_key,
            "accounts": [
                {
                    "key": a.get("key", ""),
                    "phone": a.get("phone", ""),
                    "name": a.get("name", ""),
                    "session": a.get("session", ""),
                    "kicked": bool(a.get("kicked", False)),
                }
                for a in accounts
                if a.get("session")
            ],
        }
        with open(SESSIONS_FILE, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
    except OSError:
        pass


def load_accounts_disk() -> None:
    global active_acc_key
    if not os.path.exists(SESSIONS_FILE):
        return
    try:
        with open(SESSIONS_FILE, "r", encoding="utf-8") as f:
            d = json.load(f)
        if isinstance(d, dict):
            active_acc_key = norm_key(d.get("active_acc_key") or "")
            for item in d.get("accounts") or []:
                if isinstance(item, dict) and item.get("session"):
                    k = norm_key(item.get("key") or item.get("phone") or "")
                    if k and not any(x.get("key") == k for x in accounts):
                        accounts.append({
                            "key": k,
                            "phone": str(item.get("phone") or k),
                            "name": str(item.get("name") or item.get("phone") or k),
                            "session": str(item.get("session") or ""),
                            "kicked": bool(item.get("kicked", False)),
                        })
        if not active_acc_key and accounts:
            active_acc_key = accounts[0]["key"]
    except Exception:
        pass


def save_jobs_disk() -> None:
    try:
        with open(STATE_FILE, "w", encoding="utf-8") as f:
            json.dump({"job_seq": job_seq, "jobs": jobs}, f, ensure_ascii=False, indent=2)
    except OSError:
        pass


def load_jobs_disk() -> None:
    global job_seq
    if not os.path.exists(STATE_FILE):
        return
    try:
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            d = json.load(f)
        if isinstance(d, dict):
            job_seq = int(d.get("job_seq") or 1)
            for item in d.get("jobs") or []:
                if isinstance(item, dict):
                    item["running"] = False
                    item["heal_state"] = "متوقف"
                    jobs.append(item)
    except Exception:
        pass


def parse_target(raw: str):
    s = (raw or "").strip().replace("\u200f", "").replace("\u200e", "")
    if not s:
        return ""
    if s.lstrip("-").isdigit():
        return int(s)
    if s.startswith("@"):
        return s[1:].strip()
    if "t.me/" in s or "telegram.me/" in s or "telegram.dog/" in s:
        u = s if s.startswith("http") else "https://" + s
        parts = [p for p in urlparse(u).path.split("/") if p]
        if parts:
            if parts[0] == "s" and len(parts) >= 2:
                parts = parts[1:]
            if parts[0] == "c" and len(parts) >= 2 and parts[1].isdigit():
                return int(f"-100{parts[1]}")
            if not parts[0].startswith("+"):
                return parts[0]
    return s


def parse_msg_link(link_raw: str):
    s = (link_raw or "").strip().replace("\u200f", "").replace("\u200e", "")
    u = s if s.startswith("http") else "https://" + s
    parts = [p for p in urlparse(u).path.split("/") if p]
    if parts and parts[0] == "s":
        parts = parts[1:]
    if len(parts) >= 3 and parts[0] == "c" and parts[1].isdigit() and parts[2].isdigit():
        return int(f"-100{parts[1]}"), int(parts[2])
    if len(parts) >= 2 and parts[-1].isdigit():
        return parts[0].lstrip("@"), int(parts[-1])
    return "", 0


def parse_invite_link(link_raw: str):
    s = (link_raw or "").strip().replace("\u200f", "").replace("\u200e", "")
    if not s:
        return "", ""
    if s.startswith("@"):
        return "username", s[1:].strip()
    u = s if s.startswith("http") else "https://" + s
    parts = [p for p in urlparse(u).path.split("/") if p]
    if parts:
        if parts[0] == "s" and len(parts) >= 2:
            parts = parts[1:]
        if parts[0].startswith("+"):
            return "hash", parts[0][1:].strip()
        if parts[0] == "joinchat" and len(parts) >= 2:
            return "hash", parts[1].strip()
        if parts[0] not in ("c", "addstickers", "proxy", "socks"):
            return "username", parts[0].lstrip("@").strip()
    if re.fullmatch(r"[A-Za-z0-9_]{4,64}", s):
        return "username", s
    return "", ""


def run_coro(coro, timeout=35):
    if not loop or loop.is_closed():
        return {"ok": False, "msg": "حلقه سرور در حال راه‌اندازی است."}
    fut = asyncio.run_coroutine_threadsafe(coro, loop)
    try:
        return fut.result(timeout=timeout)
    except Exception as e:
        return {"ok": False, "msg": f"خطا: {e}"}


async def get_or_connect_client(acc_key: str, session_str: str = "", force_reconnect: bool = False):
    global clients
    cur = clients.get(acc_key)
    if cur is not None and not force_reconnect:
        try:
            if not cur.is_connected():
                await cur.connect()
            return cur
        except Exception:
            pass

    if cur is not None:
        try:
            await cur.disconnect()
        except Exception:
            pass

    c = TelegramClient(StringSession(session_str), API_ID, API_HASH)
    await c.connect()
    clients[acc_key] = c
    return c


async def is_acc_logged_in(acc_key: str) -> bool:
    if not acc_key:
        return False
    acc_obj = next((a for a in accounts if a.get("key") == acc_key), None)
    sess = (acc_obj.get("session") if acc_obj else "") or ""
    if not sess:
        return False
    try:
        c = await get_or_connect_client(acc_key, sess)
        ok = bool(await c.is_user_authorized())
        if ok and acc_obj:
            acc_obj["kicked"] = False
            if not acc_obj.get("name") or acc_obj.get("name") == acc_obj.get("phone"):
                me = await c.get_me()
                if me:
                    acc_obj["name"] = f"{me.first_name or ''} {me.last_name or ''}".strip() or acc_obj.get("phone") or acc_key
                    save_accounts_disk()
        return ok
    except Exception:
        return False


async def restore_all_sessions():
    global auth_status
    for a in list(accounts):
        k = a.get("key", "")
        sess = (a.get("session") or "").strip()
        if k and sess:
            try:
                c = await get_or_connect_client(k, sess)
                if await c.is_user_authorized():
                    me = await c.get_me()
                    if me:
                        a["name"] = f"{me.first_name or ''} {me.last_name or ''}".strip() or a.get("phone") or k
                    a["kicked"] = False
                    add_log(f"Restored account: {a.get('name')} ({a.get('phone')})")
            except Exception as e:
                add_log(f"Restore failed for {k}: {e}")
    save_accounts_disk()
    act = get_active_acc()
    if act:
        auth_status = f"اکانت فعال: {act.get('name') or act.get('phone')}"


async def do_send_code(raw_phone: str):
    global active_acc_key, need_2fa, auth_status
    phone = normalize_phone(raw_phone)
    if not phone:
        auth_status = "شماره تلفن معتبر نیست."
        return {"ok": False, "msg": auth_status}

    acc_key = norm_key(phone)
    active_acc_key = acc_key
    need_2fa = False
    auth_status = f"در حال ارسال کد به {phone}..."
    add_log(auth_status)

    acc_obj = next((a for a in accounts if a.get("key") == acc_key), None)
    if not acc_obj:
        acc_obj = {
            "key": acc_key,
            "phone": phone,
            "name": phone,
            "session": "",
            "kicked": False,
        }
        accounts.append(acc_obj)
    else:
        acc_obj["phone"] = phone
        acc_obj["kicked"] = False

    try:
        c = await get_or_connect_client(acc_key, "", force_reconnect=True)
        sent = await c.send_code_request(phone)
        code_type = type(getattr(sent, "type", None)).__name__
        pending_auth[acc_key] = {
            "phone": phone,
            "phone_code_hash": sent.phone_code_hash,
            "client": c,
        }
        auth_status = f"کد ({code_type}) به {phone} ارسال شد؛ کد را وارد کنید."
        add_log(auth_status)
        return {"ok": True, "msg": auth_status, "phone": phone, "active_acc_key": acc_key}
    except PhoneNumberInvalidError:
        auth_status = f"شماره {phone} نامعتبر است."
        add_log(auth_status)
        return {"ok": False, "msg": auth_status}
    except FloodWaitError as fw:
        auth_status = f"محدودیت زمانی تلگرام: {fw.seconds} ثانیه صبر کنید."
        add_log(auth_status)
        return {"ok": False, "msg": auth_status}
    except Exception as e:
        auth_status = f"خطا در ارسال کد: {e}"
        add_log(auth_status)
        return {"ok": False, "msg": auth_status}


async def do_verify_code(code: str, password: str = ""):
    global active_acc_key, need_2fa, auth_status
    code = (code or "").strip()
    password = (password or "").strip()

    act = get_active_acc()
    acc_key = act["key"] if act else ""
    pend = pending_auth.get(acc_key)
    c = (pend.get("client") if pend else None) or clients.get(acc_key)

    if not acc_key or c is None:
        auth_status = "ابتدا شماره را وارد کرده و «ارسال کد» را بزنید."
        return {"ok": False, "msg": auth_status}
    if not code and not password:
        auth_status = "کد تایید یا رمز دومرحله‌ای را وارد کنید."
        return {"ok": False, "msg": auth_status}

    phone = (pend.get("phone") if pend else "") or (act.get("phone") if act else "")
    phone_code_hash = pend.get("phone_code_hash") if pend else ""

    try:
        if not c.is_connected():
            await c.connect()
        try:
            if code:
                await c.sign_in(phone=phone, code=code, phone_code_hash=phone_code_hash)
            elif password:
                await c.sign_in(password=password)
        except SessionPasswordNeededError:
            need_2fa = True
            if password:
                await c.sign_in(password=password)
            else:
                auth_status = "رمز دومرحله‌ای (2FA) را وارد کنید."
                return {"ok": True, "need_2fa": True, "msg": auth_status}

        need_2fa = False
        sess_str = c.session.save()
        me = await c.get_me()
        disp_name = (
            f"{getattr(me, 'first_name', '') or ''} {getattr(me, 'last_name', '') or ''}".strip()
            or getattr(me, "username", "")
            or phone
        )

        for a in accounts:
            if a.get("key") == acc_key:
                a["phone"] = phone or a.get("phone", "")
                a["name"] = disp_name
                a["session"] = sess_str
                a["kicked"] = False
                break

        clients[acc_key] = c
        pending_auth.pop(acc_key, None)
        active_acc_key = acc_key
        save_accounts_disk()

        auth_status = f"متصل به حساب: {disp_name}"
        add_log(f"Connected account: {disp_name} ({phone})")
        return {"ok": True, "msg": auth_status, "active_acc_key": acc_key}
    except (PhoneCodeInvalidError, PhoneCodeExpiredError, PhoneCodeEmptyError):
        auth_status = "کد واردشده اشتباه یا منقضی شده است."
        return {"ok": False, "msg": auth_status}
    except Exception as e:
        auth_status = f"خطا در تایید کد: {e}"
        return {"ok": False, "msg": auth_status}


async def do_get_groups(kind: str, acc_key: str = ""):
    target_key = resolve_acc_key(acc_key)
    if not target_key or not await is_acc_logged_in(target_key):
        return []
    c = clients.get(target_key)
    if not c:
        return []

    dialogs = await c.get_dialogs(limit=150)
    out = []
    seen = set()

    for d in dialogs:
        ent = d.entity
        if ent is None:
            continue
        cid = str(d.id)
        if cid in seen:
            continue
        title = str(d.name or d.title or cid).strip()

        if kind == "group":
            if d.is_group and not bool(getattr(ent, "broadcast", False)):
                seen.add(cid)
                out.append({"id": cid, "name": title, "kind": "group"})
        elif kind == "private":
            if d.is_user and not bool(getattr(ent, "bot", False)):
                seen.add(cid)
                out.append({"id": cid, "name": title, "kind": "private"})

    return out


async def do_remote_inspect(link_raw: str):
    kind, val = parse_invite_link(link_raw)
    if not kind or not val:
        return {"ok": False, "msg": "لینک یا یوزرنیم گروه معتبر نیست."}

    inspector_key = ""
    for a in accounts:
        if await is_acc_logged_in(a.get("key", "")):
            inspector_key = a["key"]
            break

    if not inspector_key or inspector_key not in clients:
        return {"ok": False, "msg": "حداقل یک اکانت متصل لازم است."}

    c = clients[inspector_key]
    try:
        if kind == "hash":
            res = await c(functions.messages.CheckChatInviteRequest(hash=val))
            chat_obj = getattr(res, "chat", None)
            title = getattr(res, "title", None) or getattr(chat_obj, "title", None) or "گروه خصوصی"
            p_count = getattr(res, "participants_count", None) or getattr(chat_obj, "participants_count", 0)
            return {
                "ok": True,
                "title": str(title),
                "type_label": "گروه خصوصی",
                "members_count": int(p_count or 0),
                "msg": f"اسم گروه: {title} (اعضا: {p_count or 0})",
            }
        ent = await c.get_entity(val)
        title = getattr(ent, "title", None) or getattr(ent, "first_name", None) or val
        p_count = getattr(ent, "participants_count", 0) or 0
        is_grp = bool(getattr(ent, "megagroup", False) or getattr(ent, "gigagroup", False) or not getattr(ent, "broadcast", False))
        return {
            "ok": True,
            "title": str(title),
            "type_label": "گروه عمومی" if is_grp else "کانال عمومی",
            "members_count": int(p_count),
            "msg": f"اسم گروه: {title} (اعضا: {p_count})",
        }
    except (InviteHashExpiredError, InviteHashInvalidError):
        return {"ok": False, "msg": "لینک دعوت نامعتبر یا منقضی است."}
    except Exception as e:
        return {"ok": False, "msg": f"خطا در بررسی لینک: {e}"}


async def _join_one_account(acc_obj, kind: str, val: str):
    k = acc_obj.get("key", "")
    label = acc_obj.get("name") or acc_obj.get("phone") or k
    t0 = time.perf_counter()
    if not await is_acc_logged_in(k) or k not in clients:
        return {"key": k, "name": label, "ok": False, "status": "متصل نیست", "ms": int((time.perf_counter() - t0) * 1000)}
    c = clients[k]
    try:
        if kind == "hash":
            await c(functions.messages.ImportChatInviteRequest(hash=val))
        else:
            await c(functions.channels.JoinChannelRequest(channel=val))
        return {"key": k, "name": label, "ok": True, "status": "عضو شد ✓", "ms": int((time.perf_counter() - t0) * 1000)}
    except UserAlreadyParticipantError:
        return {"key": k, "name": label, "ok": True, "status": "قبلاً عضو بود ✓", "ms": int((time.perf_counter() - t0) * 1000)}
    except FloodWaitError as fw:
        return {"key": k, "name": label, "ok": False, "status": f"محدودیت {fw.seconds}s", "ms": int((time.perf_counter() - t0) * 1000)}
    except Exception as e:
        return {"key": k, "name": label, "ok": False, "status": str(e)[:60], "ms": int((time.perf_counter() - t0) * 1000)}


async def do_remote_join_all(link_raw: str):
    kind, val = parse_invite_link(link_raw)
    if not kind or not val:
        return {"ok": False, "msg": "لینک گروه معتبر نیست.", "results": []}
    if not accounts:
        return {"ok": False, "msg": "هیچ اکانتی ثبت نشده است.", "results": []}

    t0 = time.perf_counter()
    results = await asyncio.gather(*(_join_one_account(a, kind, val) for a in list(accounts)))
    ok_cnt = sum(1 for r in results if r.get("ok"))
    add_log(f"Remote join {val}: {ok_cnt}/{len(results)} succeeded")
    return {
        "ok": True,
        "ok_count": ok_cnt,
        "total": len(results),
        "total_ms": int((time.perf_counter() - t0) * 1000),
        "results": results,
    }


async def job_worker(job):
    acc_key = job.get("acc_key") or ""
    while job in jobs:
        if not job.get("running"):
            await asyncio.sleep(0.25)
            continue

        max_c = int(job.get("max_count") or 0)
        if max_c > 0 and int(job.get("ok") or 0) >= max_c:
            job["running"] = False
            job["heal_state"] = "تمام شد"
            save_jobs_disk()
            continue

        try:
            if not await is_acc_logged_in(acc_key) or acc_key not in clients:
                job["running"] = False
                job["heal_state"] = "اکانت متصل نیست"
                continue

            c = clients[acc_key]
            targets = job.get("targets") or []
            if not targets:
                job["running"] = False
                continue

            dst = parse_target(targets[job.get("t_idx", 0) % len(targets)])
            if dst == "":
                job["running"] = False
                job["last_error"] = "مقصد نامعتبر است"
                continue

            mode = job.get("mode") or "spam"
            if mode == "forward":
                src_chat, msg_id = parse_msg_link(job.get("link") or "")
                if not src_chat or msg_id <= 0:
                    job["running"] = False
                    job["last_error"] = "لینک پیام نامعتبر است"
                    continue
                await c.forward_messages(dst, msg_id, from_peer=parse_target(src_chat))

            elif mode == "reply":
                _, msg_id = parse_msg_link(job.get("link") or "")
                reply_id = int(job.get("reply_msg_id") or msg_id or 0)
                if reply_id <= 0:
                    job["running"] = False
                    job["last_error"] = "شناسه پیام ریپلای نامعتبر است"
                    continue
                texts = job.get("texts") or []
                txt = texts[job.get("m_idx", 0) % len(texts)]
                job["m_idx"] = job.get("m_idx", 0) + 1
                await c.send_message(dst, txt, reply_to=reply_id)

            else:
                texts = job.get("texts") or []
                txt = texts[job.get("m_idx", 0) % len(texts)]
                job["m_idx"] = job.get("m_idx", 0) + 1
                await c.send_message(dst, txt)

            job["ok"] = int(job.get("ok") or 0) + 1
            job["t_idx"] = job.get("t_idx", 0) + 1
            job["last_error"] = ""
            job["heal_state"] = "در حال اجرا"
            await asyncio.sleep(max(0.5, float(job.get("delay_sec") or 1.5)))
        except FloodWaitError as fw:
            job["fail"] = int(job.get("fail") or 0) + 1
            job["last_error"] = f"FloodWait {fw.seconds}s"
            await asyncio.sleep(min(fw.seconds, 30))
        except Exception as e:
            job["fail"] = int(job.get("fail") or 0) + 1
            job["t_idx"] = job.get("t_idx", 0) + 1
            job["last_error"] = str(e)[:80]
            await asyncio.sleep(max(1.0, float(job.get("delay_sec") or 1.5)))


def start_loop():
    global loop
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    loop.run_until_complete(restore_all_sessions())
    loop.run_forever()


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


@app.route("/")
@app.route("/health")
def health():
    return jsonify({"ok": True, "accounts": len(accounts)}), 200


@app.route("/api/send_phone")
def api_send_phone():
    phone = (request.args.get("phone") or "").strip()
    if not phone:
        msg = "شماره تلفن معتبر نیست."
        return jsonify({"ok": False, "msg": msg, "auth_msg": msg})
    res = run_coro(do_send_code(phone), timeout=35)
    return jsonify({**res, "auth_msg": auth_status})


@app.route("/api/verify_code")
def api_verify_code():
    code = (request.args.get("code") or "").strip()
    pw = (request.args.get("password") or "").strip()
    res = run_coro(do_verify_code(code, pw), timeout=35)
    return jsonify({**res, "auth_msg": auth_status, "need_2fa": need_2fa})


@app.route("/api/switch_account")
def api_switch_account():
    global active_acc_key, auth_status
    key = norm_key(request.args.get("key") or "")
    for a in accounts:
        if a.get("key") == key:
            active_acc_key = key
            auth_status = f"اکانت فعال: {a.get('name') or a.get('phone')}"
            save_accounts_disk()
            add_log(f"Switched active account to: {a.get('name')} ({a.get('phone')})")
            return jsonify({"ok": True, "active_acc_key": active_acc_key, "auth_msg": auth_status})
    return jsonify({"ok": False, "msg": "اکانت پیدا نشد."})


@app.route("/api/del_account")
def api_del_account():
    global active_acc_key, auth_status
    idx = int(request.args.get("index", -1))
    if 0 <= idx < len(accounts):
        removed = accounts.pop(idx)
        rkey = removed.get("key", "")
        clients.pop(rkey, None)
        pending_auth.pop(rkey, None)
        # تسک‌های اکانت‌های دیگر حذف نمی‌شوند؛ فقط تسک‌های همان اکانت حذف شده جمع می‌شوند
        jobs[:] = [j for j in jobs if j.get("acc_key") != rkey]
        save_jobs_disk()
    active_acc_key = accounts[0]["key"] if accounts else ""
    auth_status = f"اکانت فعال: {accounts[0].get('name') or accounts[0].get('phone')}" if accounts else "آماده ورود شماره تلگرام"
    save_accounts_disk()
    return jsonify({"ok": True, "active_acc_key": active_acc_key, "auth_msg": auth_status})


@app.route("/api/groups")
def api_groups():
    kind = (request.args.get("kind") or "group").strip().lower()
    if kind not in ("group", "private"):
        kind = "group"
    acc_key = resolve_acc_key(request.args.get("acc_key") or "")
    return jsonify(run_coro(do_get_groups(kind, acc_key=acc_key), timeout=25))


@app.route("/api/remote_inspect")
def api_remote_inspect():
    return jsonify(run_coro(do_remote_inspect(request.args.get("link") or ""), timeout=20))


@app.route("/api/remote_join_all")
def api_remote_join_all():
    return jsonify(run_coro(do_remote_join_all(request.args.get("link") or ""), timeout=45))


@app.route("/api/add_job")
def api_add_job():
    global job_seq
    acc_key = resolve_acc_key(request.args.get("acc_key") or "")
    if not acc_key or not run_coro(is_acc_logged_in(acc_key), timeout=20):
        return jsonify({"ok": False, "msg": "اکانت انتخاب‌شده متصل نیست."})

    mode = (request.args.get("mode") or "spam").strip().lower()
    if mode not in ("spam", "forward", "reply"):
        mode = "spam"

    targets = [t.strip() for t in re.split(r"[,\n]+", request.args.get("targets") or "") if t.strip()]
    texts = [t.strip() for t in re.split(r"\n?\|\|\|\n?", request.args.get("texts") or request.args.get("payload") or "") if t.strip()]
    link = (request.args.get("link") or "").strip()
    delay = float(request.args.get("delay_sec") or 1.5)
    max_count = int(request.args.get("max_count") or 0)

    if not targets:
        return jsonify({"ok": False, "msg": "مقصد را وارد کنید."})

    _, parsed_msg_id = parse_msg_link(link)
    if mode == "forward" and parsed_msg_id <= 0:
        return jsonify({"ok": False, "msg": "لینک پیام معتبر وارد کنید."})
    if mode == "reply" and (not texts or parsed_msg_id <= 0):
        return jsonify({"ok": False, "msg": "برای ریپلای هم لینک پیام و هم متن را وارد کنید."})
    if mode == "spam" and not texts:
        return jsonify({"ok": False, "msg": "متن پیام را وارد کنید."})

    label = acc_label(acc_key)
    job = {
        "id": str(job_seq),
        "acc_key": acc_key,
        "acc_label": label,
        "mode": mode,
        "targets": targets,
        "texts": texts,
        "link": link,
        "reply_msg_id": parsed_msg_id,
        "delay_sec": max(0.5, delay),
        "max_count": max(0, max_count),
        "t_idx": 0,
        "m_idx": 0,
        "ok": 0,
        "fail": 0,
        "last_error": "",
        "running": True,
        "heal_state": "در حال اجرا",
    }
    job_seq += 1
    jobs.append(job)
    save_jobs_disk()
    asyncio.run_coroutine_threadsafe(job_worker(job), loop)
    add_log(f"Started job #{job['id']} ({mode}) on {label}")
    return jsonify({"ok": True, "msg": f"تسک #{job['id']} روی اکانت «{label}» شروع شد."})


@app.route("/api/job_ctrl")
def api_job_ctrl():
    jid = (request.args.get("id") or "").strip()
    act = (request.args.get("act") or "").strip()
    for j in jobs:
        if j["id"] == jid:
            if act == "toggle":
                j["running"] = not j.get("running", False)
                j["heal_state"] = "در حال اجرا" if j["running"] else "متوقف"
                if j["running"]:
                    asyncio.run_coroutine_threadsafe(job_worker(j), loop)
            elif act == "delete":
                jobs.remove(j)
            break
    save_jobs_disk()
    return jsonify({"ok": True})


@app.route("/api/clear_logs")
def api_clear_logs():
    server_logs.clear()
    return jsonify({"ok": True})


@app.route("/api/state")
def api_state():
    act = get_active_acc()
    cur_key = act["key"] if act else ""
    acc_out = [
        {
            "key": a.get("key", ""),
            "name": a.get("name") or a.get("phone") or a.get("key", ""),
            "phone": a.get("phone", ""),
            "connected": bool(a.get("session")) and not bool(a.get("kicked")),
            "active": a.get("key") == cur_key,
        }
        for a in accounts
    ]
    return jsonify({
        "ping": "12 ms",
        "cpu": "4",
        "ram": "22",
        "tg_connected": bool(cur_key and any(x.get("key") == cur_key and x.get("session") and not x.get("kicked") for x in accounts)),
        "need_2fa": need_2fa,
        "auth_msg": auth_status,
        "active_acc_key": cur_key,
        "accounts": acc_out,
        "jobs": jobs,
        "server_logs": server_logs,
    })


load_accounts_disk()
load_jobs_disk()
Thread(target=start_loop, daemon=True).start()

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=PORT, threaded=True)
