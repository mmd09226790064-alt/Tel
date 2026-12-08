import asyncio
import json
import os
import random
import re
import tempfile
import time
from threading import Thread
from urllib.parse import urlparse

from flask import Flask, jsonify, make_response, request
from telethon import TelegramClient, events, functions
from telethon.errors import (
    AuthKeyNotRegisteredError,
    AuthKeyUnregisteredError,
    FloodWaitError,
    InviteHashExpiredError,
    InviteHashInvalidError,
    PhoneCodeEmptyError,
    PhoneCodeExpiredError,
    PhoneCodeInvalidError,
    PhoneNumberInvalidError,
    SessionPasswordNeededError,
    UserAlreadyParticipantError,
    UserDeactivatedError,
)
from telethon.sessions import StringSession
from telethon.tl.functions.account import UpdateStatusRequest
from telethon.tl.functions.messages import SendReactionRequest
from telethon.tl.functions.users import GetUsersRequest
from telethon.tl.types import InputPeerUser, ReactionEmoji

API_ID = int(os.environ.get("TG_API_ID") or 28039994)
API_HASH = (os.environ.get("TG_API_HASH") or "00877cdcd706564a4de6abf7f7d64349").strip()
PORT = int(os.environ.get("PORT") or 8080)


def _resolve_state_dir() -> str:
    preferred = (
        os.environ.get("TG_STATE_DIR")
        or os.environ.get("SOROUSH_STATE_DIR")
        or os.environ.get("FONEX_STATE_DIR")
        or ""
    ).strip()
    base_fallback = os.path.dirname(os.path.abspath(__file__))
    for d in (preferred, "/tmp/tg_state", base_fallback, "."):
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
SESSIONS_FILE = os.path.join(STATE_DIR, "tg_accounts.json")
STATE_FILE = os.path.join(STATE_DIR, "tg_state.json")
USERBOT_FILE = os.path.join(STATE_DIR, "userbot_state.json")

INVALID_KEY_PHRASES = (
    "the key is not registered in the system",
    "auth key unregistered",
    "auth_key_unregistered",
    "session_revoked",
    "user_deactivated",
    "session expired",
)

app = Flask(__name__)

loop = None
accounts = []
active_acc_key = ""
clients = {}
pending_auth = {}
need_2fa = False
auth_status = "آماده ورود شماره تلگرام"

jobs = []
job_seq = 1
responders = []
resp_seq = 1
server_logs = []
hooked_clients = set()
active_job_tasks = {}

DEFAULT_TARGET_TEXTS = [
    "You are absolute trash, nobody likes you.",
    "Keep talking, your stupidity is entertaining.",
]

userbot_data = {
    "enabled_accounts": [],
    "account_owners": {},
    "owners": [],
    "spam_texts": [],
    "spam_delay": 0.2,
    "target_texts": list(DEFAULT_TARGET_TEXTS),
    "targets": [],
    "friends": [],
    "enemy_targets": [],
    "enemy_texts": ["Get lost!", "Leave me alone, idiot."],
    "friend_texts": [
        "You're an amazing friend, stay awesome!",
        "Proud to have a loyal friend like you",
    ],
    "current_emoji": "🎯",
    "reaction_users": [],
    "target_reaction": "🔥",
    "reply_texts": ["Hello", "Welcome"],
}
ub_active_spams = {}
ub_active_tofans = {}
ub_active_replies = {}

HELP_TEXT = """𝙈𝙀𝙉𝙐 / 𝙃𝙀𝙇𝙋 🔥
━━━━━━━━━━━━━━━━━━━━━━━━━━

𝙎𝙥𝙖𝙢 : 📤
`addspam` [text]
`delspam` [number]
`listspam`
`settimespam` [seconds]
`start` [count] [delay]
`stopspam`

𝙏𝙖𝙧𝙜𝙚𝙩 : 🎯
`targed`
`deltarged` [number]
`listtarged`
`adtext`
`cleartargettexts`
`setemoji` [emoji]
`tofan` [count] [delay]
`stoptofan`

𝙍𝙚𝙥𝙡𝙮 : ⚠️
`reply` [count] [delay]
`stopreply`
`textreply` [text]
`listtextreply`
`deltextreply` [number]

𝙀𝙣𝙚𝙢𝙮 : 🧌
`enemy`
`listenemy`
`textenemy` [text]
`enemyremove`
`clearenemytexts`

𝙁𝙧𝙞𝙚𝙣𝙙 : 💞
`friend`
`listfriend`
`textfriend` [text]
`friendremove`
`clearfriendtexts`

𝙍𝙚𝙖𝙘𝙩𝙞𝙤𝙣 : ✍
`listreaction`
`addreaction` [emoji]
`addname`
`stopreaction`

𝙊𝙬𝙣𝙚𝙧 : 👨‍💻
`addowner`
`listowner`
`ownerremove`

𝙂𝙚𝙣𝙚𝙧𝙖𝙡 : 📊
`stats`
`ping`
`help` / `منو`"""


def add_log(msg: str) -> None:
    server_logs.append(str(msg))
    if len(server_logs) > 150:
        del server_logs[: len(server_logs) - 150]


def _is_unregistered_key_error(err: Exception) -> bool:
    if isinstance(err, (AuthKeyUnregisteredError, AuthKeyNotRegisteredError, UserDeactivatedError)):
        return True
    txt = str(err or "").lower()
    return any(p in txt for p in INVALID_KEY_PHRASES)


def _write_json_atomic(path: str, payload) -> None:
    tmp = path + ".tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, indent=2)
        os.replace(tmp, path)
    except Exception as e:
        add_log(f"Save error ({os.path.basename(path)}): {e}")


def _read_json_safe(path: str, default):
    if not os.path.exists(path):
        return default
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
        return data if data is not None else default
    except Exception as e:
        add_log(f"Load error ({os.path.basename(path)}): {e}")
        return default


def norm_key(val: str) -> str:
    s = str(val or "").strip().replace("\u200f", "").replace("\u200e", "")
    return re.sub(r"[^\d+A-Za-z_-]", "", s)


def is_userbot_on(acc_key: str) -> bool:
    k = norm_key(acc_key)
    if not k:
        return False
    enabled_list = [norm_key(x) for x in (userbot_data.get("enabled_accounts") or [])]
    return k in enabled_list


def set_userbot_for_acc(acc_key: str, state: bool) -> None:
    k = norm_key(acc_key)
    if not k:
        return
    cur = [norm_key(x) for x in (userbot_data.get("enabled_accounts") or []) if norm_key(x)]
    if state:
        if k not in cur:
            cur.append(k)
    else:
        cur = [x for x in cur if x != k]
    userbot_data["enabled_accounts"] = cur


def get_acc_owners_list(acc_key: str) -> list[int]:
    k = norm_key(acc_key)
    acc_owners_map = userbot_data.get("account_owners")
    if not isinstance(acc_owners_map, dict):
        acc_owners_map = {}
        userbot_data["account_owners"] = acc_owners_map
    raw = acc_owners_map.get(k)
    if not isinstance(raw, list):
        raw = []
        acc_owners_map[k] = raw
    cleaned = []
    for x in raw:
        try:
            uid = int(x)
            if uid > 0 and uid not in cleaned:
                cleaned.append(uid)
        except (ValueError, TypeError):
            pass
    acc_owners_map[k] = cleaned
    return cleaned


def add_acc_owner(acc_key: str, uid: int) -> None:
    k = norm_key(acc_key)
    if not k or int(uid or 0) <= 0:
        return
    lst = get_acc_owners_list(k)
    if int(uid) not in lst:
        lst.append(int(uid))


def remove_acc_owner(acc_key: str, uid: int) -> bool:
    k = norm_key(acc_key)
    if not k or int(uid or 0) <= 0:
        return False
    lst = get_acc_owners_list(k)
    if int(uid) in lst:
        lst.remove(int(uid))
        return True
    return False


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


def build_tg_client(session_str: str = "") -> TelegramClient:
    return TelegramClient(
        StringSession(session_str or ""),
        API_ID,
        API_HASH,
        device_model="Android Phone",
        system_version="Android 14",
        app_version="11.2.1",
        lang_code="en",
        system_lang_code="en-US",
        connection_retries=5,
        retry_delay=1,
    )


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
        ],
    }
    _write_json_atomic(SESSIONS_FILE, data)


def load_accounts_disk() -> None:
    global active_acc_key
    d = _read_json_safe(SESSIONS_FILE, {})
    if isinstance(d, dict):
        active_acc_key = norm_key(d.get("active_acc_key") or "")
        for item in d.get("accounts") or []:
            if isinstance(item, dict):
                k = norm_key(item.get("key") or item.get("phone") or "")
                sess = str(item.get("session") or "")
                kicked = bool(item.get("kicked", False)) or (not sess)
                if k and not any(x.get("key") == k for x in accounts):
                    accounts.append({
                        "key": k,
                        "phone": str(item.get("phone") or k),
                        "name": str(item.get("name") or item.get("phone") or k),
                        "session": sess,
                        "kicked": kicked,
                    })
    if not active_acc_key and accounts:
        active_acc_key = accounts[0]["key"]


def save_state_disk() -> None:
    _write_json_atomic(
        STATE_FILE,
        {
            "job_seq": job_seq,
            "jobs": jobs,
            "resp_seq": resp_seq,
            "responders": responders,
        },
    )


def load_state_disk() -> None:
    global job_seq, resp_seq
    d = _read_json_safe(STATE_FILE, {})
    if isinstance(d, dict):
        job_seq = int(d.get("job_seq") or 1)
        resp_seq = int(d.get("resp_seq") or 1)
        for item in d.get("jobs") or []:
            if isinstance(item, dict):
                was_running = bool(item.get("running", False))
                item["running"] = was_running
                item["heal_state"] = "در حال بازیابی..." if was_running else "متوقف"
                jobs.append(item)
        for item in d.get("responders") or []:
            if isinstance(item, dict):
                responders.append(item)


def save_userbot_disk() -> None:
    _write_json_atomic(USERBOT_FILE, userbot_data)


def load_userbot_disk() -> None:
    d = _read_json_safe(USERBOT_FILE, {})
    if isinstance(d, dict):
        for k, v in d.items():
            if k in userbot_data:
                userbot_data[k] = v
        if not isinstance(userbot_data.get("target_texts"), list):
            userbot_data["target_texts"] = list(DEFAULT_TARGET_TEXTS)
        if not isinstance(userbot_data.get("account_owners"), dict):
            userbot_data["account_owners"] = {}


def split_multi_texts(raw: str):
    s = str(raw or "").strip()
    if not s:
        return []
    parts = [p.strip() for p in re.split(r"\n?\|\|\|\n?", s) if p.strip()]
    return parts if parts else [s]


def parse_target(raw):
    if isinstance(raw, int):
        return raw
    s = str(raw or "").strip().replace("\u200f", "").replace("\u200e", "")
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


def parse_msg_link(link_raw):
    s = str(link_raw or "").strip().replace("\u200f", "").replace("\u200e", "")
    if not s:
        return "", 0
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


async def _chat_matches_target(c: TelegramClient, event_chat_id, raw_target) -> bool:
    if event_chat_id is None:
        return False
    parsed = parse_target(raw_target)
    if parsed == "":
        return False
    if str(event_chat_id) == str(parsed):
        return True
    try:
        ent = await c.get_entity(parsed)
        ent_id = getattr(ent, "id", None)
        if ent_id is not None:
            if (
                str(event_chat_id) == str(ent_id)
                or str(event_chat_id) == f"-100{ent_id}"
                or str(event_chat_id) == f"-{ent_id}"
            ):
                return True
    except Exception:
        pass
    return False


async def _extract_txt_lines_from_reply(c: TelegramClient, event) -> list[str]:
    if not event.is_reply:
        return []
    rm = await event.get_reply_message()
    if rm is None:
        return []

    tmp_path = None
    try:
        if getattr(rm, "document", None) or getattr(rm, "media", None):
            fd, tmp_path = tempfile.mkstemp(suffix=".txt")
            os.close(fd)
            downloaded = await rm.download_media(file=tmp_path)
            target_file = downloaded or tmp_path
            if target_file and os.path.exists(target_file):
                with open(target_file, "r", encoding="utf-8", errors="ignore") as f:
                    lines = [line.strip() for line in f.read().splitlines() if line.strip()]
                return lines

        raw_t = (getattr(rm, "raw_text", None) or "").strip()
        if raw_t:
            return [line.strip() for line in raw_t.splitlines() if line.strip()]
    finally:
        if tmp_path and os.path.exists(tmp_path):
            try:
                os.remove(tmp_path)
            except OSError:
                pass
    return []


async def attach_event_handlers(c: TelegramClient, acc_key: str):
    if acc_key in hooked_clients:
        return
    hooked_clients.add(acc_key)

    @c.on(events.NewMessage)
    async def on_new_msg(event):
        if not event.raw_text and not event.media:
            return

        sender_id = event.sender_id
        chat_id = event.chat_id
        is_out = bool(event.out)
        text = (event.raw_text or "").strip()
        lower = text.lower()
        ub_on_for_this_acc = is_userbot_on(acc_key)

        if not ub_on_for_this_acc and not is_out and chat_id is not None:
            should_read = False
            for j in list(jobs):
                if not j.get("running"):
                    continue
                if norm_key(j.get("acc_key") or "") != norm_key(acc_key):
                    continue
                j_mode = (j.get("mode") or "").strip().lower()
                if j_mode not in ("spam", "reply"):
                    continue
                for raw_dst in (j.get("targets") or []):
                    if await _chat_matches_target(c, chat_id, raw_dst):
                        should_read = True
                        break
                if should_read:
                    break

            if should_read:
                try:
                    await c.send_read_acknowledge(chat_id, max_id=event.id)
                except Exception:
                    pass

        if not ub_on_for_this_acc and not is_out and sender_id is not None:
            for r in list(responders):
                if not r.get("active"):
                    continue
                if norm_key(r.get("acc_key") or "") != norm_key(acc_key):
                    continue
                if int(r.get("target_user_id") or 0) != int(sender_id):
                    continue
                dest_peer = r.get("dest_peer")
                if dest_peer is None or str(chat_id) != str(dest_peer):
                    continue

                r_texts = r.get("texts") or []
                if not r_texts:
                    continue

                burst_cnt = min(5, max(1, int(r.get("burst_count") or 1)))
                delay_sec = max(0.001, float(r.get("delay_sec") or 0.001))

                async def fire_responder_burst(resp_obj, msg_obj, d_sec, t_list, b_cnt):
                    await asyncio.sleep(d_sec)
                    if not resp_obj.get("active"):
                        return
                    for _ in range(b_cnt):
                        if not resp_obj.get("active"):
                            break
                        idx = int(resp_obj.get("m_idx") or 0) % len(t_list)
                        resp_obj["m_idx"] = int(resp_obj.get("m_idx") or 0) + 1
                        resp_obj["sent_count"] = int(resp_obj.get("sent_count") or 0) + 1
                        try:
                            await c.send_message(msg_obj.chat_id, str(t_list[idx]), reply_to=msg_obj.id)
                        except Exception as e:
                            add_log(f"Responder send error on {acc_key}: {e}")
                    save_state_disk()

                asyncio.create_task(fire_responder_burst(r, event, delay_sec, r_texts, burst_cnt))

        if not ub_on_for_this_acc:
            return

        try:
            me = await c.get_me()
            my_id = int(me.id) if me else None
        except Exception:
            my_id = None

        acc_owners = set(get_acc_owners_list(acc_key))
        authorized_ids = set(acc_owners)
        if my_id is not None:
            authorized_ids.add(my_id)

        is_cmd_authorized = (sender_id is not None and int(sender_id) in authorized_ids)

        if sender_id is not None and int(sender_id) not in authorized_ids:
            if int(sender_id) in userbot_data.get("friends", []) and userbot_data.get("friend_texts"):
                try:
                    await event.reply(random.choice(userbot_data["friend_texts"]))
                except Exception:
                    pass
            if int(sender_id) in userbot_data.get("enemy_targets", []) and userbot_data.get("enemy_texts"):
                try:
                    await event.reply(random.choice(userbot_data["enemy_texts"]))
                except Exception:
                    pass
            if int(sender_id) in userbot_data.get("reaction_users", []) and userbot_data.get("target_reaction"):
                try:
                    peer = await event.get_input_chat()
                    await c(
                        SendReactionRequest(
                            peer=peer,
                            msg_id=event.id,
                            reaction=[ReactionEmoji(emoticon=userbot_data["target_reaction"])],
                        )
                    )
                except Exception:
                    pass

        if not is_cmd_authorized or not text:
            return

        async def get_replied_uid():
            if not event.is_reply:
                return None
            rm = await event.get_reply_message()
            return rm.sender_id if rm else None

        if lower in ["help", "panel", ".help", "منو", "manu"]:
            await event.reply(HELP_TEXT)
            return

        if lower == "ping":
            t0 = time.perf_counter()
            m = await event.reply("🌐 **Pinging...**")
            ms = round((time.perf_counter() - t0) * 1000, 2)
            await m.edit(f"🌐 **Ping:** `{ms}ms`")
            return

        if lower == "stats":
            await event.reply(
                f"📊 **STATS**\n"
                f"👑 **Owners:** {len(acc_owners)}\n"
                f"🎯 **Targets:** {len(userbot_data['targets'])}\n"
                f"📝 **Target Texts:** {len(userbot_data['target_texts'])}\n"
                f"💞 **Friends:** {len(userbot_data['friends'])}\n"
                f"🧌 **Enemies:** {len(userbot_data['enemy_targets'])}\n"
                f"✍️ **Reactions:** {len(userbot_data['reaction_users'])}\n"
                f"📤 **Spams:** {len(userbot_data['spam_texts'])}"
            )
            return

        if lower == "adtext":
            if not event.is_reply:
                await event.reply("⚠️ **Reply to a `.txt` file and send `adtext`.**")
                return
            lines = await _extract_txt_lines_from_reply(c, event)
            if not lines:
                await event.reply("⚠️ **No lines found in the text file.**")
                return
            if not isinstance(userbot_data.get("target_texts"), list):
                userbot_data["target_texts"] = []
            userbot_data["target_texts"].extend(lines)
            save_userbot_disk()
            add_log(f"adtext added {len(lines)} lines on {acc_label(acc_key)}")
            await event.reply(f"✅ **Added {len(lines)} target lines.** (Total: {len(userbot_data['target_texts'])})")
            return

        if lower == "cleartargettexts":
            userbot_data["target_texts"] = []
            save_userbot_disk()
            add_log(f"Cleared all target texts on {acc_label(acc_key)}")
            await event.reply("🧹 **All target texts (including `.txt` lines) have been cleared.**")
            return

        if lower.startswith("addspam"):
            payload = text.partition(" ")[2].strip()
            if payload:
                userbot_data["spam_texts"].append(payload)
                save_userbot_disk()
                await event.reply(f"✅ **Added.** Total: {len(userbot_data['spam_texts'])}")
            return

        if lower.startswith("delspam"):
            parts = text.split()
            if len(parts) == 2 and parts[1].isdigit():
                idx = int(parts[1]) - 1
                if 0 <= idx < len(userbot_data["spam_texts"]):
                    userbot_data["spam_texts"].pop(idx)
                    save_userbot_disk()
                    await event.reply("🗑️ **Deleted.**")
            return

        if lower == "listspam":
            body = "\n".join(f"{i}. {t}" for i, t in enumerate(userbot_data["spam_texts"], 1)) or "Empty"
            await event.reply(f"📋 **Spam List:**\n{body}")
            return

        if lower.startswith("settimespam"):
            parts = text.split()
            if len(parts) == 2:
                try:
                    userbot_data["spam_delay"] = float(parts[1])
                    save_userbot_disk()
                    await event.reply(f"⏱️ **Delay set to {userbot_data['spam_delay']}s.**")
                except ValueError:
                    pass
            return

        if lower.startswith("start") and not lower.startswith("starttofan"):
            if not userbot_data["spam_texts"]:
                await event.reply("⚠️ **No spam texts.**")
                return
            parts = text.split()
            cnt = int(parts[1]) if len(parts) >= 2 and parts[1].isdigit() else 10
            dly = float(parts[2]) if len(parts) >= 3 and parts[2].replace(".", "", 1).isdigit() else userbot_data["spam_delay"]
            ub_active_spams[(acc_key, chat_id)] = True
            await event.reply(f"🚀 **Started!** Count: {cnt} | Delay: {dly}s")

            async def ub_spam():
                s_cnt = 0
                while s_cnt < cnt and ub_active_spams.get((acc_key, chat_id), False):
                    try:
                        await c.send_message(chat_id, random.choice(userbot_data["spam_texts"]))
                        s_cnt += 1
                        if dly > 0:
                            await asyncio.sleep(dly)
                    except Exception:
                        await asyncio.sleep(0.05)
                ub_active_spams[(acc_key, chat_id)] = False

            asyncio.create_task(ub_spam())
            return

        if lower in ["stopspam", "stop"]:
            ub_active_spams[(acc_key, chat_id)] = False
            ub_active_tofans[(acc_key, chat_id)] = False
            ub_active_replies[(acc_key, chat_id)] = False
            await event.reply("⛔ **Stopped.**")
            return

        if lower.startswith("textreply"):
            payload = text.partition(" ")[2].strip()
            if payload:
                userbot_data["reply_texts"].append(payload)
                save_userbot_disk()
                await event.reply(f"✅ **Reply text added.** Total: {len(userbot_data['reply_texts'])}")
            return

        if lower == "listtextreply":
            body = "\n".join(f"{i}. {t}" for i, t in enumerate(userbot_data["reply_texts"], 1)) or "Empty"
            await event.reply(f"💬 **Reply Texts:**\n{body}")
            return

        if lower.startswith("deltextreply"):
            parts = text.split()
            if len(parts) == 2 and parts[1].isdigit():
                idx = int(parts[1]) - 1
                if 0 <= idx < len(userbot_data["reply_texts"]):
                    userbot_data["reply_texts"].pop(idx)
                    save_userbot_disk()
                    await event.reply("🗑️ **Deleted.**")
            return

        if lower.startswith("reply") and event.is_reply:
            rm = await event.get_reply_message()
            parts = text.split()
            cnt = int(parts[1]) if len(parts) >= 2 and parts[1].isdigit() else 10
            dly = float(parts[2]) if len(parts) >= 3 and parts[2].replace(".", "", 1).isdigit() else 1.0
            ub_active_replies[(acc_key, chat_id)] = True
            await event.reply(f"🔄 **Reply started!** Count: {cnt} | Delay: {dly}s")

            async def ub_rep():
                r_cnt = 0
                while r_cnt < cnt and ub_active_replies.get((acc_key, chat_id), False):
                    try:
                        txt = random.choice(userbot_data["reply_texts"]) if userbot_data["reply_texts"] else "Auto Reply"
                        await c.send_message(chat_id, txt, reply_to=rm.id)
                        r_cnt += 1
                        if dly > 0:
                            await asyncio.sleep(dly)
                    except Exception:
                        await asyncio.sleep(0.05)
                ub_active_replies[(acc_key, chat_id)] = False

            asyncio.create_task(ub_rep())
            return

        if lower == "stopreply":
            ub_active_replies[(acc_key, chat_id)] = False
            await event.reply("⛔ **Reply stopped.**")
            return

        if lower in ["targed", "target"]:
            tid = await get_replied_uid()
            if tid and int(tid) not in userbot_data["targets"]:
                userbot_data["targets"].append(int(tid))
                save_userbot_disk()
                await event.reply(f"🎯 **Target added:** `{tid}`")
            elif tid:
                await event.reply("🎯 **Target already in list.**")
            else:
                await event.reply("⚠️ **Reply to a user's message.**")
            return

        if lower.startswith("deltarged"):
            parts = text.split()
            if len(parts) == 2 and parts[1].isdigit():
                idx = int(parts[1]) - 1
                if 0 <= idx < len(userbot_data["targets"]):
                    removed_id = userbot_data["targets"].pop(idx)
                    save_userbot_disk()
                    await event.reply(f"🗑️ **Target removed:** `{removed_id}`")
            return

        if lower == "listtarged":
            body = "\n".join(f"{i}. `{tid}`" for i, tid in enumerate(userbot_data["targets"], 1)) or "Empty"
            await event.reply(f"🎯 **Targets:**\n{body}")
            return

        if lower.startswith("setemoji"):
            parts = text.split(maxsplit=1)
            if len(parts) >= 2 and parts[1].strip():
                userbot_data["current_emoji"] = parts[1].strip()
                save_userbot_disk()
                await event.reply(f"✅ **Emoji set to:** {userbot_data['current_emoji']}")
            return

        if lower.startswith("tofan"):
            if not userbot_data.get("targets"):
                await event.reply("⚠️ **Add a target first using `targed` on a reply.**")
                return
            t_texts = userbot_data.get("target_texts") or []
            if not t_texts:
                await event.reply("⚠️ **Target text list is empty. Add texts with `adtext`.**")
                return
            parts = text.split()
            cnt = int(parts[1]) if len(parts) >= 2 and parts[1].isdigit() else 10
            dly = float(parts[2]) if len(parts) >= 3 and parts[2].replace(".", "", 1).isdigit() else 0.1
            ub_active_tofans[(acc_key, chat_id)] = True
            emj = userbot_data.get("current_emoji") or "🎯"
            await event.reply(f"🎯 **Tofan started!** Count: {cnt} | Delay: {dly}s")

            async def ub_tof():
                t_cnt = 0
                while t_cnt < cnt and ub_active_tofans.get((acc_key, chat_id), False):
                    try:
                        txt = random.choice(t_texts)
                        mentions = "".join(f"[{emj}](tg://user?id={int(tid)})" for tid in userbot_data["targets"])
                        await c.send_message(chat_id, f"{txt}\n\n{mentions}", parse_mode="md")
                        t_cnt += 1
                        if dly > 0:
                            await asyncio.sleep(dly)
                    except Exception as e:
                        add_log(f"tofan error on {acc_key}: {e}")
                        await asyncio.sleep(0.15)
                ub_active_tofans[(acc_key, chat_id)] = False

            asyncio.create_task(ub_tof())
            return

        if lower == "stoptofan":
            ub_active_tofans[(acc_key, chat_id)] = False
            await event.reply("⛔ **Tofan stopped.**")
            return

        if lower == "enemy":
            tid = await get_replied_uid()
            if tid and tid not in userbot_data["enemy_targets"]:
                userbot_data["enemy_targets"].append(tid)
                save_userbot_disk()
                await event.reply("🧌 **Enemy added.**")
            return

        if lower == "listenemy":
            await event.reply("🧌 **Enemies:**\n" + ("\n".join(map(str, userbot_data["enemy_targets"])) or "Empty"))
            return

        if lower.startswith("textenemy"):
            p = text.partition(" ")[2].strip()
            if p:
                userbot_data["enemy_texts"].append(p)
                save_userbot_disk()
                await event.reply("✅ **Enemy text added.**")
            return

        if lower == "clearenemytexts":
            userbot_data["enemy_texts"] = []
            save_userbot_disk()
            await event.reply("🧹 **Enemy texts cleared.**")
            return

        if lower == "enemyremove":
            tid = await get_replied_uid()
            if tid in userbot_data["enemy_targets"]:
                userbot_data["enemy_targets"].remove(tid)
                save_userbot_disk()
                await event.reply("🗑️ **Enemy removed.**")
            return

        if lower == "friend":
            tid = await get_replied_uid()
            if tid and tid not in userbot_data["friends"]:
                userbot_data["friends"].append(tid)
                save_userbot_disk()
                await event.reply("💞 **Friend added.**")
            return

        if lower == "listfriend":
            await event.reply("💞 **Friends:**\n" + ("\n".join(map(str, userbot_data["friends"])) or "Empty"))
            return

        if lower.startswith("textfriend"):
            p = text.partition(" ")[2].strip()
            if p:
                userbot_data["friend_texts"].append(p)
                save_userbot_disk()
                await event.reply("✅ **Friend text added.**")
            return

        if lower == "clearfriendtexts":
            userbot_data["friend_texts"] = []
            save_userbot_disk()
            await event.reply("🧹 **Friend texts cleared.**")
            return

        if lower == "friendremove":
            tid = await get_replied_uid()
            if tid in userbot_data["friends"]:
                userbot_data["friends"].remove(tid)
                save_userbot_disk()
                await event.reply("🗑️ **Friend removed.**")
            return

        if lower == "listreaction":
            await event.reply(f"✍️ **Current:** {userbot_data['target_reaction']}")
            return

        if lower.startswith("addreaction"):
            parts = text.split(maxsplit=1)
            if len(parts) >= 2:
                userbot_data["target_reaction"] = parts[1].strip()
                save_userbot_disk()
                await event.reply(f"✅ **Reaction:** {userbot_data['target_reaction']}")
            return

        if lower == "addname":
            tid = await get_replied_uid()
            if tid and tid not in userbot_data["reaction_users"]:
                userbot_data["reaction_users"].append(tid)
                save_userbot_disk()
                await event.reply("✍️ **Reaction user added.**")
            return

        if lower == "stopreaction":
            userbot_data["reaction_users"] = []
            save_userbot_disk()
            await event.reply("⛔ **Reactions cleared.**")
            return

        if lower in ["addowner", "addowmer"]:
            tid = await get_replied_uid()
            if tid:
                add_acc_owner(acc_key, int(tid))
                save_userbot_disk()
                await event.reply(f"👑 **Owner added for this account:** `{tid}`")
            else:
                await event.reply("⚠️ **Reply to a user's message to add as owner.**")
            return

        if lower == "ownerremove":
            tid = await get_replied_uid()
            if tid and remove_acc_owner(acc_key, int(tid)):
                save_userbot_disk()
                await event.reply(f"🗑️ **Owner removed:** `{tid}`")
            else:
                await event.reply("⚠️ **Reply to an owner's message to remove.**")
            return

        if lower == "listowner":
            cur_owners = get_acc_owners_list(acc_key)
            await event.reply("👨‍💻 **Account Owners:**\n" + ("\n".join(map(str, cur_owners)) or "Empty"))
            return


async def _disconnect_client_safe(c: TelegramClient):
    if c is None:
        return
    try:
        if c.is_connected():
            await asyncio.wait_for(c.disconnect(), timeout=4)
    except Exception:
        pass


def _mark_kicked(acc_key: str, reason: str):
    for a in accounts:
        if a.get("key") == acc_key:
            a["kicked"] = True
            a["session"] = ""
    clients.pop(acc_key, None)
    pending_auth.pop(acc_key, None)
    hooked_clients.discard(acc_key)
    save_accounts_disk()
    add_log(f"Account kicked/logged out ({acc_key}): {reason}")


async def get_or_connect_client(acc_key: str, session_str: str = "", force_reconnect: bool = False):
    global clients
    cur = clients.get(acc_key)
    if cur is not None and not force_reconnect:
        try:
            if not cur.is_connected():
                await asyncio.wait_for(cur.connect(), timeout=12)
            await attach_event_handlers(cur, acc_key)
            return cur
        except Exception as e:
            if _is_unregistered_key_error(e):
                _mark_kicked(acc_key, str(e))
                raise
            add_log(f"Reconnect check failed on {acc_key}: {e}")
            force_reconnect = True

    if cur is not None:
        await _disconnect_client_safe(cur)
        clients.pop(acc_key, None)
        hooked_clients.discard(acc_key)

    c = build_tg_client(session_str)
    await asyncio.wait_for(c.connect(), timeout=12)
    await attach_event_handlers(c, acc_key)
    clients[acc_key] = c
    return c


async def is_acc_logged_in(acc_key: str) -> bool:
    if not acc_key:
        return False
    acc_obj = next((a for a in accounts if a.get("key") == acc_key), None)
    if not acc_obj or acc_obj.get("kicked"):
        return False
    sess = (acc_obj.get("session") or "").strip()
    if not sess:
        return False
    try:
        c = await get_or_connect_client(acc_key, sess)
        ok = bool(await asyncio.wait_for(c.is_user_authorized(), timeout=10))
        if ok:
            acc_obj["kicked"] = False
            if not acc_obj.get("name") or acc_obj.get("name") == acc_obj.get("phone"):
                me = await asyncio.wait_for(c.get_me(), timeout=10)
                if me:
                    acc_obj["name"] = f"{me.first_name or ''} {me.last_name or ''}".strip() or acc_obj.get("phone") or acc_key
                    save_accounts_disk()
        else:
            _mark_kicked(acc_key, "session not authorized")
        return ok
    except Exception as e:
        if _is_unregistered_key_error(e):
            _mark_kicked(acc_key, str(e))
            return False
        add_log(f"Auth check error on {acc_key}: {e}")
        return False


def _ensure_job_worker_started(job):
    jid = str(job.get("id") or "")
    if not jid or not loop or loop.is_closed():
        return
    prev = active_job_tasks.get(jid)
    if prev is None or prev.done():
        active_job_tasks[jid] = asyncio.run_coroutine_threadsafe(job_worker(job), loop)


async def keep_accounts_alive_loop():
    tick = 0
    while True:
        try:
            tick += 1
            for a in list(accounts):
                k = a.get("key", "")
                sess = (a.get("session") or "").strip()
                if not k or not sess or a.get("kicked"):
                    continue
                c = clients.get(k)
                needs_ping = any(
                    (j.get("running") and norm_key(j.get("acc_key") or "") == k)
                    for j in list(jobs)
                ) or any(
                    (r.get("active") and norm_key(r.get("acc_key") or "") == k)
                    for r in list(responders)
                )

                if c is None or not c.is_connected():
                    try:
                        await get_or_connect_client(k, sess, force_reconnect=True)
                        add_log(f"Auto-reconnected account {acc_label(k)}")
                    except Exception as e:
                        if not _is_unregistered_key_error(e):
                            add_log(f"Auto-reconnect failed for {acc_label(k)}: {e}")
                elif needs_ping:
                    try:
                        await asyncio.wait_for(c(UpdateStatusRequest(offline=False)), timeout=8)
                    except Exception as pe:
                        if _is_unregistered_key_error(pe):
                            _mark_kicked(k, str(pe))

            for j in list(jobs):
                if j.get("running"):
                    _ensure_job_worker_started(j)

            if tick % 8 == 0:
                save_accounts_disk()
                save_state_disk()
        except Exception as e:
            add_log(f"Keepalive loop error: {e}")
        await asyncio.sleep(15)


async def restore_all_sessions():
    global auth_status
    for a in list(accounts):
        k = a.get("key", "")
        sess = (a.get("session") or "").strip()
        if a.get("kicked"):
            continue
        if k and sess:
            try:
                c = await get_or_connect_client(k, sess, force_reconnect=True)
                if await asyncio.wait_for(c.is_user_authorized(), timeout=10):
                    me = await asyncio.wait_for(c.get_me(), timeout=10)
                    if me:
                        a["name"] = f"{me.first_name or ''} {me.last_name or ''}".strip() or a.get("phone") or k
                    a["kicked"] = False
                    add_log(f"Restored account: {a.get('name')} ({a.get('phone')})")
                else:
                    _mark_kicked(k, "unauthorized on restore")
            except Exception as e:
                if _is_unregistered_key_error(e):
                    _mark_kicked(k, str(e))
                else:
                    add_log(f"Restore failed for {k}: {e}")

    save_accounts_disk()
    save_state_disk()
    save_userbot_disk()

    act = get_active_acc()
    if act:
        auth_status = f"اکانت فعال: {act.get('name') or act.get('phone')}"

    for j in list(jobs):
        if j.get("running"):
            j["heal_state"] = "در حال اجرا"
            _ensure_job_worker_started(j)
            add_log(f"Resumed active job #{j.get('id')} on {acc_label(j.get('acc_key') or '')}")

    asyncio.create_task(keep_accounts_alive_loop())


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

    prev_pend = pending_auth.pop(acc_key, None)
    if prev_pend and prev_pend.get("client"):
        await _disconnect_client_safe(prev_pend["client"])

    prev_client = clients.pop(acc_key, None)
    hooked_clients.discard(acc_key)
    if prev_client:
        await _disconnect_client_safe(prev_client)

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
        acc_obj["session"] = ""
        acc_obj["kicked"] = False

    save_accounts_disk()

    try:
        c = build_tg_client("")
        await asyncio.wait_for(c.connect(), timeout=12)
        sent = await asyncio.wait_for(c.send_code_request(phone), timeout=15)
        code_type = type(getattr(sent, "type", None)).__name__
        pending_auth[acc_key] = {
            "phone": phone,
            "phone_code_hash": sent.phone_code_hash,
            "client": c,
        }
        if code_type == "SentCodeTypeApp":
            auth_status = f"کد ({code_type}) به {phone} ارسال شد (در اپ تلگرام چک کنید)."
        else:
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
    code = str(code or "").strip()
    password = str(password or "").strip()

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
            await asyncio.wait_for(c.connect(), timeout=12)
        try:
            if code:
                await asyncio.wait_for(c.sign_in(phone=phone, code=code, phone_code_hash=phone_code_hash), timeout=15)
            elif password:
                await asyncio.wait_for(c.sign_in(password=password), timeout=15)
        except SessionPasswordNeededError:
            need_2fa = True
            if password:
                await asyncio.wait_for(c.sign_in(password=password), timeout=15)
            else:
                auth_status = "رمز دومرحله‌ای (2FA) را وارد کنید."
                return {"ok": True, "need_2fa": True, "msg": auth_status}

        need_2fa = False
        sess_str = c.session.save()
        me = await asyncio.wait_for(c.get_me(), timeout=10)
        disp_name = (
            f"{getattr(me, 'first_name', '') or ''} {getattr(me, 'last_name', '') or ''}".strip()
            or getattr(me, "username", "")
            or phone
        )

        hooked_clients.discard(acc_key)
        for a in accounts:
            if a.get("key") == acc_key:
                a["phone"] = phone or a.get("phone", "")
                a["name"] = disp_name
                a["session"] = sess_str
                a["kicked"] = False
                break

        clients[acc_key] = c
        await attach_event_handlers(c, acc_key)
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


async def _resolve_user_by_numeric_id(c: TelegramClient, uid: int):
    try:
        ent = await c.get_entity(uid)
        if ent is not None:
            return ent
    except Exception:
        pass

    try:
        dialogs = await c.get_dialogs(limit=100)
        for d in dialogs:
            if int(getattr(d, "id", 0) or 0) == uid and d.entity is not None:
                return d.entity
        for d in dialogs[:40]:
            async for m in c.iter_messages(d.entity, limit=25):
                if int(getattr(m, "sender_id", 0) or 0) == uid:
                    if getattr(m, "sender", None) is not None:
                        return m.sender
                    try:
                        return await c.get_entity(uid)
                    except Exception:
                        pass
    except Exception:
        pass

    try:
        res = await c(GetUsersRequest([InputPeerUser(uid, 0)]))
        if res:
            return res[0]
    except Exception:
        pass

    return None


async def do_identify_user(query_raw: str, acc_key: str = ""):
    target_key = resolve_acc_key(acc_key)
    if not target_key or not await is_acc_logged_in(target_key):
        return {"ok": False, "msg": "اکانت متصل نیست."}
    c = clients.get(target_key)
    raw = str(query_raw or "").strip().replace("\u200f", "").replace("\u200e", "")
    if not raw:
        return {"ok": False, "msg": "لینک پیام، نام کاربری یا آیدی عددی را وارد کنید."}

    try:
        src_chat, msg_id = parse_msg_link(raw)
        if src_chat and int(msg_id or 0) > 0:
            peer = parse_target(src_chat)
            if isinstance(peer, str):
                peer = peer.strip()
            ent_chat = await c.get_entity(peer)
            msg = await c.get_messages(ent_chat, ids=int(msg_id))
            if isinstance(msg, list):
                msg = msg[0] if msg else None
            if msg is None or not getattr(msg, "sender_id", None):
                return {"ok": False, "msg": "کاربر فرستنده پیام در این لینک پیدا نشد."}
            uid = int(msg.sender_id)
            u_ent = getattr(msg, "sender", None) or await _resolve_user_by_numeric_id(c, uid)
            uname = (
                f"{getattr(u_ent, 'first_name', '') or ''} {getattr(u_ent, 'last_name', '') or ''}".strip()
                or getattr(u_ent, "username", "")
                or str(uid)
            )
            return {"ok": True, "user_id": uid, "user_name": uname, "msg": f"کاربر شناسایی شد: {uname} ({uid})"}

        if raw.lstrip("-").isdigit():
            uid = int(raw)
            u_ent = await _resolve_user_by_numeric_id(c, uid)
            if u_ent is None:
                return {
                    "ok": False,
                    "msg": "تلگرام اجازه دسترسی مستقیم به این آیدی عددی را نداد؛ لینک یکی از پیام‌های کاربر یا @نام‌کاربری او را بدهید.",
                }
            real_id = int(getattr(u_ent, "id", uid) or uid)
            uname = (
                f"{getattr(u_ent, 'first_name', '') or ''} {getattr(u_ent, 'last_name', '') or ''}".strip()
                or getattr(u_ent, "username", "")
                or str(real_id)
            )
            return {"ok": True, "user_id": real_id, "user_name": uname, "msg": f"کاربر شناسایی شد: {uname} ({real_id})"}

        uname_q = raw[1:].strip() if raw.startswith("@") else raw
        u_ent = await c.get_entity(uname_q)
        uid = int(getattr(u_ent, "id", 0) or 0)
        if uid <= 0:
            return {"ok": False, "msg": "کاربر پیدا نشد."}
        uname = (
            f"{getattr(u_ent, 'first_name', '') or ''} {getattr(u_ent, 'last_name', '') or ''}".strip()
            or getattr(u_ent, "username", "")
            or str(uid)
        )
        return {"ok": True, "user_id": uid, "user_name": uname, "msg": f"کاربر شناسایی شد: {uname} ({uid})"}
    except Exception as e:
        return {"ok": False, "msg": f"خطا در شناسایی کاربر: {e}"}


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


async def fetch_source_message(c: TelegramClient, link_raw: str):
    src_chat, msg_id = parse_msg_link(link_raw)
    if not src_chat or int(msg_id or 0) <= 0:
        raise ValueError("لینک پیام معتبر نیست")
    peer = parse_target(src_chat)
    if isinstance(peer, str):
        peer = peer.strip()
    entity = await c.get_entity(peer)
    msg = await c.get_messages(entity, ids=int(msg_id))
    if isinstance(msg, list):
        msg = msg[0] if msg else None
    if msg is None:
        raise ValueError("پیام در لینک موردنظر یافت نشد")
    return entity, msg


async def do_fetch_msg(link_raw: str, acc_key: str = ""):
    target_key = resolve_acc_key(acc_key)
    if not target_key or not await is_acc_logged_in(target_key):
        return {"ok": False, "msg": "اکانت متصل نیست."}
    c = clients.get(target_key)
    try:
        entity, msg = await fetch_source_message(c, link_raw)
        txt = (getattr(msg, "raw_text", None) or getattr(msg, "message", None) or "").strip()
        if not txt and getattr(msg, "media", None):
            txt = "[رسانه / فایل]"
        title = getattr(entity, "title", None) or getattr(entity, "first_name", None) or str(getattr(entity, "id", ""))
        return {"ok": True, "text": txt, "source_label": f"دریافت شد از {title} (#{msg.id})"}
    except Exception as e:
        return {"ok": False, "msg": f"خطا در دریافت پیام: {e}"}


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
                "type_label": "لینک دعوت گروه",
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


async def _join_one_account(acc_obj, kind: str, val: str, group_title: str = "گروه"):
    k = acc_obj.get("key", "")
    label = acc_obj.get("name") or acc_obj.get("phone") or k
    t0 = time.perf_counter()
    if not await is_acc_logged_in(k) or k not in clients:
        return {"key": k, "name": label, "ok": False, "status": "متصل نیست", "ms": int((time.perf_counter() - t0) * 1000)}
    c = clients[k]
    try:
        if kind == "hash":
            await c(functions.messages.ImportChatInviteRequest(hash=val))
            status_txt = f"از طریق لینک دعوت به «{group_title}» پیوست ✓"
        else:
            await c(functions.channels.JoinChannelRequest(channel=val))
            status_txt = f"از طریق لینک به «{group_title}» پیوست ✓"
        return {"key": k, "name": label, "ok": True, "status": status_txt, "ms": int((time.perf_counter() - t0) * 1000)}
    except UserAlreadyParticipantError:
        return {"key": k, "name": label, "ok": True, "status": f"از قبل در «{group_title}» عضو بود ✓", "ms": int((time.perf_counter() - t0) * 1000)}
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

    group_title = "گروه"
    inspector_key = next((a["key"] for a in accounts if a.get("key") in clients), "")
    if inspector_key:
        try:
            c_insp = clients[inspector_key]
            if kind == "hash":
                inv = await c_insp(functions.messages.CheckChatInviteRequest(hash=val))
                chat_obj = getattr(inv, "chat", None)
                group_title = str(getattr(inv, "title", None) or getattr(chat_obj, "title", None) or "گروه")
            else:
                ent = await c_insp.get_entity(val)
                group_title = str(getattr(ent, "title", None) or getattr(ent, "first_name", None) or val)
        except Exception:
            pass

    t0 = time.perf_counter()
    results = await asyncio.gather(*(_join_one_account(a, kind, val, group_title) for a in list(accounts)))
    ok_cnt = sum(1 for r in results if r.get("ok"))
    joined_names = [r.get("name") for r in results if r.get("ok")]
    summary_line = (
        f"از طریق لینک دعوت به «{group_title}» پیوستند ({ok_cnt}/{len(results)}): "
        + ("، ".join(joined_names) if joined_names else "هیچ اکانتی")
    )
    add_log(summary_line)
    return {
        "ok": True,
        "group_title": group_title,
        "summary_line": summary_line,
        "ok_count": ok_cnt,
        "total": len(results),
        "total_ms": int((time.perf_counter() - t0) * 1000),
        "results": results,
    }


async def job_worker(job):
    acc_key = norm_key(job.get("acc_key") or "")
    jid = str(job.get("id") or "")
    while job in jobs:
        if is_userbot_on(acc_key):
            job["running"] = False
            job["heal_state"] = "متوقف (ربات این اکانت روشن است)"
            await asyncio.sleep(0.5)
            continue

        if not job.get("running"):
            await asyncio.sleep(0.25)
            continue

        max_c = int(job.get("max_count") or 0)
        if max_c > 0 and int(job.get("ok") or 0) >= max_c:
            job["running"] = False
            job["heal_state"] = "تمام شد"
            save_state_disk()
            continue

        acc_obj = next((a for a in accounts if a.get("key") == acc_key), None)
        if not acc_obj or acc_obj.get("kicked") or not (acc_obj.get("session") or "").strip():
            job["running"] = False
            job["heal_state"] = "از اکانت خارج شده"
            job["last_error"] = "نشست اکانت معتبر نیست یا کلید ثبت نشده است."
            save_state_disk()
            break

        try:
            if not await is_acc_logged_in(acc_key) or acc_key not in clients:
                if acc_obj.get("kicked"):
                    job["running"] = False
                    job["heal_state"] = "از اکانت خارج شده"
                    job["last_error"] = "نشست اکانت معتبر نیست؛ دوباره وارد شوید."
                    save_state_disk()
                    break
                job["heal_state"] = "در حال اتصال مجدد..."
                await asyncio.sleep(1.5)
                continue

            c = clients[acc_key]
            try:
                await asyncio.wait_for(c(UpdateStatusRequest(offline=False)), timeout=8)
            except Exception as st_err:
                if _is_unregistered_key_error(st_err):
                    _mark_kicked(acc_key, str(st_err))
                    job["running"] = False
                    job["heal_state"] = "از اکانت خارج شده"
                    job["last_error"] = str(st_err)[:90]
                    save_state_disk()
                    break

            targets = job.get("targets") or []
            if not targets:
                job["running"] = False
                job["heal_state"] = "بدون مقصد"
                save_state_disk()
                continue

            raw_dst = targets[job.get("t_idx", 0) % len(targets)]
            dst_peer = parse_target(raw_dst)
            if dst_peer == "":
                job["running"] = False
                job["last_error"] = "مقصد نامعتبر است"
                job["heal_state"] = "خطای مقصد"
                save_state_disk()
                continue
            dst_entity = await asyncio.wait_for(c.get_entity(dst_peer), timeout=12)

            mode = job.get("mode") or "spam"
            if mode == "forward":
                src_entity, src_msg = await fetch_source_message(c, job.get("link") or "")
                await asyncio.wait_for(c.forward_messages(dst_entity, src_msg.id, from_peer=src_entity), timeout=12)

            elif mode == "reply":
                _, msg_id = parse_msg_link(job.get("link") or "")
                reply_id = int(job.get("reply_msg_id") or msg_id or 0)
                if reply_id <= 0:
                    job["running"] = False
                    job["last_error"] = "شناسه پیام ریپلای نامعتبر است"
                    job["heal_state"] = "خطای ریپلای"
                    save_state_disk()
                    continue
                texts = job.get("texts") or []
                txt = str(texts[job.get("m_idx", 0) % len(texts)])
                job["m_idx"] = job.get("m_idx", 0) + 1
                await asyncio.wait_for(c.send_message(dst_entity, txt, reply_to=reply_id), timeout=12)

            else:
                texts = job.get("texts") or []
                txt = str(texts[job.get("m_idx", 0) % len(texts)])
                job["m_idx"] = job.get("m_idx", 0) + 1
                await asyncio.wait_for(c.send_message(dst_entity, txt), timeout=12)

            job["ok"] = int(job.get("ok") or 0) + 1
            job["t_idx"] = job.get("t_idx", 0) + 1
            job["last_error"] = ""
            job["heal_state"] = "در حال اجرا"
            await asyncio.sleep(max(0.5, float(job.get("delay_sec") or 1.5)))
        except FloodWaitError as fw:
            job["fail"] = int(job.get("fail") or 0) + 1
            job["last_error"] = f"FloodWait {fw.seconds}s"
            job["heal_state"] = f"انتظار {min(fw.seconds, 30)}s"
            add_log(f"Job #{jid} FloodWait {fw.seconds}s on {acc_label(acc_key)}")
            await asyncio.sleep(min(fw.seconds, 30))
        except Exception as e:
            if _is_unregistered_key_error(e):
                job["fail"] = int(job.get("fail") or 0) + 1
                job["last_error"] = str(e)[:90]
                job["running"] = False
                job["heal_state"] = "از اکانت خارج شده"
                _mark_kicked(acc_key, str(e))
                save_state_disk()
                break
            job["fail"] = int(job.get("fail") or 0) + 1
            job["t_idx"] = job.get("t_idx", 0) + 1
            job["last_error"] = str(e)[:90]
            job["heal_state"] = "تلاش مجدد پس از خطا"
            add_log(f"Job #{jid} error on {acc_label(acc_key)}: {e}")
            try:
                acc_sess = (acc_obj.get("session") or "").strip() if acc_obj else ""
                if acc_sess and not (acc_obj and acc_obj.get("kicked")):
                    await get_or_connect_client(acc_key, acc_sess, force_reconnect=True)
            except Exception as re_err:
                if _is_unregistered_key_error(re_err):
                    _mark_kicked(acc_key, str(re_err))
                    job["running"] = False
                    job["heal_state"] = "از اکانت خارج شده"
                    save_state_disk()
                    break
            await asyncio.sleep(max(1.0, float(job.get("delay_sec") or 1.5)))

    active_job_tasks.pop(jid, None)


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
    return jsonify({"ok": True, "accounts": len(accounts), "jobs": len(jobs)}), 200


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
            return jsonify({
                "ok": True,
                "active_acc_key": active_acc_key,
                "userbot_enabled": is_userbot_on(active_acc_key),
                "auth_msg": auth_status,
            })
    return jsonify({"ok": False, "msg": "اکانت پیدا نشد."})


@app.route("/api/del_account")
def api_del_account():
    global active_acc_key, auth_status
    idx = int(request.args.get("index", -1))
    if 0 <= idx < len(accounts):
        removed = accounts.pop(idx)
        rkey = removed.get("key", "")
        prev_c = clients.pop(rkey, None)
        pend = pending_auth.pop(rkey, None)
        if pend and pend.get("client"):
            run_coro(_disconnect_client_safe(pend["client"]), timeout=8)
        if prev_c:
            run_coro(_disconnect_client_safe(prev_c), timeout=8)
        hooked_clients.discard(rkey)
        set_userbot_for_acc(rkey, False)
        if isinstance(userbot_data.get("account_owners"), dict):
            userbot_data["account_owners"].pop(rkey, None)
        save_userbot_disk()
        jobs[:] = [j for j in jobs if norm_key(j.get("acc_key") or "") != norm_key(rkey)]
        save_state_disk()
    active_acc_key = accounts[0]["key"] if accounts else ""
    auth_status = (
        f"اکانت فعال: {accounts[0].get('name') or accounts[0].get('phone')}"
        if accounts
        else "آماده ورود شماره تلگرام"
    )
    save_accounts_disk()
    return jsonify({"ok": True, "active_acc_key": active_acc_key, "auth_msg": auth_status})


@app.route("/api/identify_user")
def api_identify_user():
    q = (request.args.get("query") or "").strip()
    acc_key = resolve_acc_key(request.args.get("acc_key") or "")
    return jsonify(run_coro(do_identify_user(q, acc_key=acc_key), timeout=30))


@app.route("/api/groups")
def api_groups():
    kind = (request.args.get("kind") or "group").strip().lower()
    if kind not in ("group", "private"):
        kind = "group"
    acc_key = resolve_acc_key(request.args.get("acc_key") or "")
    return jsonify(run_coro(do_get_groups(kind, acc_key=acc_key), timeout=25))


@app.route("/api/fetch_msg")
def api_fetch_msg():
    link = (request.args.get("link") or "").strip()
    acc_key = resolve_acc_key(request.args.get("acc_key") or "")
    return jsonify(run_coro(do_fetch_msg(link, acc_key=acc_key), timeout=25))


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

    if is_userbot_on(acc_key):
        return jsonify({"ok": False, "msg": "ربات روی این اکانت روشن است؛ ابتدا ربات این اکانت را خاموش کنید."})

    mode = (request.args.get("mode") or "spam").strip().lower()
    if mode not in ("spam", "forward", "reply"):
        mode = "spam"

    targets = [t.strip() for t in re.split(r"[,\n]+", request.args.get("targets") or "") if t.strip()]
    texts = split_multi_texts(request.args.get("texts") or request.args.get("payload") or "")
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
    save_state_disk()
    _ensure_job_worker_started(job)
    add_log(f"Started job #{job['id']} ({mode}) on {label}")
    return jsonify({"ok": True, "msg": f"تسک #{job['id']} روی اکانت «{label}» شروع شد."})


@app.route("/api/add_responder")
def api_add_responder():
    global resp_seq
    acc_key = resolve_acc_key(request.args.get("acc_key") or "")
    if not acc_key or not run_coro(is_acc_logged_in(acc_key), timeout=20):
        return jsonify({"ok": False, "msg": "اکانت متصل نیست."})

    if is_userbot_on(acc_key):
        return jsonify({"ok": False, "msg": "ربات روی این اکانت روشن است؛ ابتدا ربات این اکانت را خاموش کنید."})

    uid = int(request.args.get("user_id") or 0)
    uname = (request.args.get("user_name") or str(uid)).strip()
    dest_raw = (request.args.get("dest") or "").strip()
    texts = split_multi_texts(request.args.get("texts") or "")
    delay_sec = max(0.001, float(request.args.get("delay_sec") or 0.001))
    burst_count = int(request.args.get("burst_count") or 1)
    if burst_count > 5:
        return jsonify({"ok": False, "msg": "تعداد ارسال همزمان حداکثر ۵ می‌تواند باشد."})
    burst_count = max(1, burst_count)

    if uid <= 0:
        return jsonify({"ok": False, "msg": "ابتدا کاربر را شناسایی و تایید کنید."})
    if not dest_raw:
        return jsonify({"ok": False, "msg": "مقصد (گروه یا شخصی) را انتخاب کنید."})
    if not texts:
        return jsonify({"ok": False, "msg": "حداقل یک متن پاسخگو وارد کنید."})

    dest_peer = parse_target(dest_raw)
    r = {
        "id": str(resp_seq),
        "acc_key": acc_key,
        "acc_label": acc_label(acc_key),
        "target_user_id": uid,
        "target_user_name": uname,
        "dest_raw": dest_raw,
        "dest_peer": dest_peer,
        "texts": texts,
        "delay_sec": delay_sec,
        "burst_count": burst_count,
        "sent_count": 0,
        "m_idx": 0,
        "active": True,
    }
    resp_seq += 1
    responders.append(r)
    save_state_disk()
    add_log(f"Responder #{r['id']} (burst={burst_count}, infinite) active for {uname} ({uid})")
    return jsonify({"ok": True, "msg": f"پاسخگو #{r['id']} برای «{uname}» (ارسال همزمان: {burst_count}) فعال شد."})


@app.route("/api/responder_ctrl")
def api_responder_ctrl():
    rid = (request.args.get("id") or "").strip()
    act = (request.args.get("act") or "").strip()
    for r in responders:
        if r["id"] == rid:
            if act == "toggle":
                r["active"] = not bool(r.get("active"))
            elif act == "delete":
                responders.remove(r)
            break
    save_state_disk()
    return jsonify({"ok": True})


@app.route("/api/userbot_toggle")
def api_userbot_toggle():
    state_str = (request.args.get("state") or "").strip().lower()
    enable = state_str in ("1", "true", "on")
    acc_key = resolve_acc_key(request.args.get("acc_key") or "")
    if not acc_key:
        return jsonify({"ok": False, "enabled": False, "msg": "هیچ اکانت فعالی انتخاب نشده است."})

    label = acc_label(acc_key)
    if enable:
        logged = run_coro(is_acc_logged_in(acc_key), timeout=25)
        if not logged:
            return jsonify({"ok": False, "enabled": False, "msg": f"اکانت «{label}» متصل نیست؛ ابتدا متصل کنید."})
        jobs[:] = [j for j in jobs if not (j.get("running") and norm_key(j.get("acc_key") or "") == norm_key(acc_key))]
        save_state_disk()
        set_userbot_for_acc(acc_key, True)
        save_userbot_disk()
        add_log(f"Userbot mode turned ON for {label} ({acc_key}).")
        return jsonify({
            "ok": True,
            "enabled": True,
            "acc_key": acc_key,
            "msg": f"ربات فقط روی اکانت «{label}» روشن شد؛ دستور help یا منو را در تلگرام بفرستید.",
        })

    set_userbot_for_acc(acc_key, False)
    for k_pair in list(ub_active_spams.keys()):
        if norm_key(k_pair[0]) == norm_key(acc_key):
            ub_active_spams.pop(k_pair, None)
    for k_pair in list(ub_active_tofans.keys()):
        if norm_key(k_pair[0]) == norm_key(acc_key):
            ub_active_tofans.pop(k_pair, None)
    for k_pair in list(ub_active_replies.keys()):
        if norm_key(k_pair[0]) == norm_key(acc_key):
            ub_active_replies.pop(k_pair, None)
    save_userbot_disk()
    add_log(f"Userbot mode turned OFF for {label} ({acc_key}).")
    return jsonify({
        "ok": True,
        "enabled": False,
        "acc_key": acc_key,
        "msg": f"ربات روی اکانت «{label}» خاموش شد و بخش‌ها باز شدند.",
    })


@app.route("/api/job_ctrl")
def api_job_ctrl():
    jid = (request.args.get("id") or "").strip()
    act = (request.args.get("act") or "").strip()
    for j in jobs:
        if j["id"] == jid:
            if act == "toggle":
                if not j.get("running", False) and is_userbot_on(j.get("acc_key") or ""):
                    return jsonify({"ok": False, "msg": "ربات این اکانت روشن است."})
                j["running"] = not j.get("running", False)
                j["heal_state"] = "در حال اجرا" if j["running"] else "متوقف"
                if j["running"]:
                    _ensure_job_worker_started(j)
            elif act == "delete":
                jobs.remove(j)
            break
    save_state_disk()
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
            "userbot_on": is_userbot_on(a.get("key", "")),
        }
        for a in accounts
    ]
    return jsonify({
        "ping": "12 ms",
        "cpu": "4",
        "ram": "22",
        "tg_connected": bool(
            cur_key and any(x.get("key") == cur_key and x.get("session") and not x.get("kicked") for x in accounts)
        ),
        "need_2fa": need_2fa,
        "auth_msg": auth_status,
        "active_acc_key": cur_key,
        "userbot_enabled": is_userbot_on(cur_key),
        "userbot_accounts": [norm_key(x) for x in (userbot_data.get("enabled_accounts") or [])],
        "accounts": acc_out,
        "jobs": jobs,
        "responders": responders,
        "server_logs": server_logs,
    })


load_accounts_disk()
load_state_disk()
load_userbot_disk()
Thread(target=start_loop, daemon=True).start()

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=PORT, threaded=True)
