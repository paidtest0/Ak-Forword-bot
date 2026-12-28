import os
import re
import html
import json
import time
import asyncio
import logging
from io import BytesIO
from aiohttp import web
from pymongo import AsyncMongoClient
from telegram import (
    Update,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    MessageOriginChannel,
    MessageOriginChat,
)
from telegram.constants import ChatType, ParseMode
from telegram.request import HTTPXRequest
from telegram.error import (
    RetryAfter,
    TelegramError,
    BadRequest,
    TimedOut,
    NetworkError,
    Forbidden,
)
from telegram.ext import (
    ApplicationBuilder,
    CommandHandler,
    MessageHandler,
    CallbackQueryHandler,
    ChatMemberHandler,
    ContextTypes,
    filters,
)

# ================= LOGGING =================
logging.basicConfig(
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    level=logging.INFO,
)
logger = logging.getLogger("FastForwardBot")

# ================= ENV VARIABLES =================
BOT_TOKEN = os.environ.get("BOT_TOKEN", "").strip()
OWNER_ID = int(os.environ.get("OWNER_ID", "0").strip() or 0)
MONGO_URI = os.environ.get("MONGO_URI", "").strip()
SEED_DB_ID = int(os.environ.get("DB_CHANNEL_ID", "0").strip() or 0)

CONFIG_FILE = "config.json"
START_TIME = time.time()

# ================= GLOBAL STATE =================
MONGO_COLL = None
CONFIG: dict = {}
PENDING_INPUT: dict[int, dict] = {}
DISCOVERED_CHATS: dict[str, str] = {}
BATCH_TASKS: dict[int, dict] = {}
SEEN_FILES: dict[str, list[str]] = {}

# Per-target reliable queues & workers
TARGET_QUEUES: dict[str, asyncio.Queue] = {}
TARGET_WORKERS: dict[str, asyncio.Task] = {}

QUALITY_PRESETS = [
    "all", "360p", "480p", "720p", "1080p",
    "2160p", "4k", "hevc", "hdrip", "web-dl"
]


def default_config() -> dict:
    return {
        "_id": "bot_config",
        "paused": False,
        "db_channels": {},
        "targets": {},
        "settings": {
            "copy_mode": True,         # True = Forward tag hatana
            "same_to_same": True,      # True = Master Auto-Caption OFF (exact copy)
            "duplicate_filter": False,
            "log_channel_id": 0,
            "global_footer": "",
            "global_blacklist": [],
        },
        "stats": {
            "forwarded": 0,
            "skipped": 0,
            "errors": 0,
        },
    }


def make_target_dict(chat_id: int, title: str) -> dict:
    return {
        "id": chat_id,
        "title": title or str(chat_id),
        "enabled": True,
        "qualities": ["all"],
        "blacklist": [],
        "caption_mode": "same",  # same | custom | remove
        "header": "",
        "footer": "",
        "replacements": {},
        "strip_links": False,
        "button_text": "",
        "button_url": "",
        "copied_count": 0,
    }


# ================= PERSISTENCE =================

def merge_defaults(base: dict, loaded: dict) -> dict:
    for k, v in base.items():
        if k not in loaded:
            loaded[k] = v
        elif isinstance(v, dict) and isinstance(loaded[k], dict):
            for sk, sv in v.items():
                if sk not in loaded[k]:
                    loaded[k][sk] = sv

    for tid, tdata in loaded.get("targets", {}).items():
        tbase = make_target_dict(int(tid), tdata.get("title", tid))
        for tk, tv in tbase.items():
            if tk not in tdata:
                tdata[tk] = tv
        # Old "keep" mode ko clean "same" pe migrate karein agar edits empty hain
        if tdata.get("caption_mode") == "keep":
            has_edits = bool(
                tdata.get("header")
                or tdata.get("footer")
                or tdata.get("strip_links")
                or tdata.get("replacements")
            )
            tdata["caption_mode"] = "custom" if has_edits else "same"
    return loaded


def load_local_json(base: dict) -> dict:
    if os.path.exists(CONFIG_FILE):
        try:
            with open(CONFIG_FILE, "r", encoding="utf-8") as f:
                return merge_defaults(base, json.load(f))
        except Exception as e:
            logger.error(f"JSON load error: {e}")
    return base


async def init_db_and_load():
    global MONGO_COLL, CONFIG
    base = default_config()

    if MONGO_URI:
        try:
            client = AsyncMongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
            db = client["adv_forward_bot"]
            MONGO_COLL = db["config"]
            doc = await MONGO_COLL.find_one({"_id": "bot_config"})
            if doc:
                CONFIG = merge_defaults(base, doc)
                logger.info("Loaded config from MongoDB.")
            else:
                CONFIG = base
                await save_config()
        except Exception as e:
            logger.warning(f"MongoDB fallback to JSON: {e}")
            MONGO_COLL = None
            CONFIG = load_local_json(base)
    else:
        CONFIG = load_local_json(base)

    if SEED_DB_ID and str(SEED_DB_ID) not in CONFIG["db_channels"]:
        CONFIG["db_channels"][str(SEED_DB_ID)] = {
            "id": SEED_DB_ID,
            "title": f"DB ({SEED_DB_ID})",
            "enabled": True,
        }
        await save_config()


async def save_config():
    if MONGO_COLL is not None:
        try:
            await MONGO_COLL.replace_one({"_id": "bot_config"}, CONFIG, upsert=True)
        except Exception as e:
            logger.error(f"MongoDB save error: {e}")
    try:
        with open(CONFIG_FILE, "w", encoding="utf-8") as f:
            json.dump(CONFIG, f, indent=2, ensure_ascii=False)
    except Exception as e:
        logger.error(f"JSON save error: {e}")


# ================= HELPERS =================

def is_owner(user_id: int | None) -> bool:
    return bool(user_id and user_id == OWNER_ID)


def total_queued_items() -> int:
    return sum(q.qsize() for q in TARGET_QUEUES.values())


def format_uptime() -> str:
    secs = int(time.time() - START_TIME)
    h, rem = divmod(secs, 3600)
    m, _ = divmod(rem, 60)
    return f"{h}h {m}m"


def get_media_type_and_uid(msg) -> tuple[str, str]:
    if msg.video:
        return "video", msg.video.file_unique_id
    if msg.document:
        return "document", msg.document.file_unique_id
    if msg.photo:
        return "photo", msg.photo[-1].file_unique_id
    if msg.audio:
        return "audio", msg.audio.file_unique_id
    if msg.animation:
        return "document", msg.animation.file_unique_id
    if msg.voice:
        return "audio", msg.voice.file_unique_id
    if msg.text:
        return "text", ""
    return "other", ""


def get_searchable_text(msg) -> str:
    parts = []
    if msg.text:
        parts.append(msg.text)
    if msg.caption:
        parts.append(msg.caption)
    if msg.document and msg.document.file_name:
        parts.append(msg.document.file_name)
    if msg.video and msg.video.file_name:
        parts.append(msg.video.file_name)
    if msg.audio and msg.audio.file_name:
        parts.append(msg.audio.file_name)
    return " ".join(parts)


def match_quality(text: str, qualities: list[str]) -> bool:
    if "all" in qualities:
        return True
    if not text:
        return False
    for q in qualities:
        if q[0].isdigit():
            pattern = rf"(?<!\d){re.escape(q)}(?!\d)"
        else:
            pattern = rf"{re.escape(q)}"
        if re.search(pattern, text, re.IGNORECASE):
            return True
    return False


def contains_any_keyword(text: str, keywords: list[str]) -> bool:
    if not keywords or not text:
        return False
    low = text.lower()
    return any(kw.lower() in low for kw in keywords)


def build_custom_html(raw_text: str, tcfg: dict, gcfg: dict) -> str:
    body = raw_text or ""
    if body and tcfg.get("strip_links"):
        body = re.sub(r"https?://\S+|t\.me/\S+|@\w+", "", body)
        body = re.sub(r"\n{3,}", "\n\n", body).strip()

    reps = tcfg.get("replacements", {})
    if body and reps:
        for old_w, new_w in reps.items():
            if old_w:
                body = re.sub(re.escape(old_w), new_w, body, flags=re.IGNORECASE)

    safe_body = html.escape(body) if body else ""
    header = tcfg.get("header", "").strip()
    footer = tcfg.get("footer", "").strip() or gcfg.get("global_footer", "").strip()

    parts = [p for p in (header, safe_body, footer) if p]
    return "\n\n".join(parts)


def parse_chat_or_link(text: str) -> tuple[int | str | None, int | None]:
    text = text.strip()
    m_priv = re.search(r"t\.me/c/(\d+)/(\d+)", text)
    if m_priv:
        return int(f"-100{m_priv.group(1)}"), int(m_priv.group(2))
    m_pub = re.search(r"t\.me/([A-Za-z0-9_]+)/(\d+)", text)
    if m_pub:
        return f"@{m_pub.group(1)}", int(m_pub.group(2))
    try:
        return int(text), None
    except ValueError:
        if text.startswith("@"):
            return text, None
    return None, None


def extract_forwarded_chat(msg) -> tuple[int | None, int | None]:
    origin = msg.forward_origin
    if not origin:
        return None, None
    if isinstance(origin, MessageOriginChannel):
        return origin.chat.id, origin.message_id
    if isinstance(origin, MessageOriginChat):
        return origin.sender_chat.id, None
    return None, None


# ================= QUEUE & DELIVERY ENGINE =================

async def send_single_item(bot, item: dict, tcfg: dict):
    tid = tcfg["id"]
    from_chat_id = item["from_chat_id"]
    message_id = item["message_id"]
    media_type = item["media_type"]
    raw_text = item["raw_text"]

    copy_mode = CONFIG["settings"].get("copy_mode", True)
    global_same = CONFIG["settings"].get("same_to_same", True)
    t_cap_mode = tcfg.get("caption_mode", "same")

    btn_text = tcfg.get("button_text", "").strip()
    btn_url = tcfg.get("button_url", "").strip()
    reply_markup = (
        InlineKeyboardMarkup([[InlineKeyboardButton(btn_text, url=btn_url)]])
        if (btn_text and btn_url)
        else None
    )

    if not copy_mode:
        return await bot.forward_message(
            chat_id=tid,
            from_chat_id=from_chat_id,
            message_id=message_id,
        )

    # 1. PURE SAME-TO-SAME (Kuch bhi cut/edit nahi hoga!)
    if global_same or t_cap_mode == "same":
        if reply_markup:
            return await bot.copy_message(
                chat_id=tid,
                from_chat_id=from_chat_id,
                message_id=message_id,
                reply_markup=reply_markup,
            )
        return await bot.copy_message(
            chat_id=tid,
            from_chat_id=from_chat_id,
            message_id=message_id,
        )

    # 2. REMOVE CAPTION
    if t_cap_mode == "remove":
        if media_type == "text":
            return await bot.copy_message(
                chat_id=tid,
                from_chat_id=from_chat_id,
                message_id=message_id,
                reply_markup=reply_markup,
            )
        return await bot.copy_message(
            chat_id=tid,
            from_chat_id=from_chat_id,
            message_id=message_id,
            caption="",
            reply_markup=reply_markup,
        )

    # 3. CUSTOM CAPTION
    final_html = build_custom_html(raw_text, tcfg, CONFIG["settings"])
    if media_type == "text":
        txt_send = final_html[:4096] or raw_text[:4096] or "‎"
        try:
            return await bot.send_message(
                chat_id=tid,
                text=txt_send,
                parse_mode=ParseMode.HTML,
                reply_markup=reply_markup,
                disable_web_page_preview=True,
            )
        except BadRequest:
            plain = re.sub(r"<[^>]+>", "", txt_send)
            return await bot.send_message(
                chat_id=tid,
                text=plain[:4096],
                reply_markup=reply_markup,
                disable_web_page_preview=True,
            )
    else:
        cap_send = final_html[:1024]
        try:
            return await bot.copy_message(
                chat_id=tid,
                from_chat_id=from_chat_id,
                message_id=message_id,
                caption=cap_send,
                parse_mode=ParseMode.HTML if cap_send else None,
                reply_markup=reply_markup,
            )
        except BadRequest:
            plain_cap = re.sub(r"<[^>]+>", "", cap_send)
            return await bot.copy_message(
                chat_id=tid,
                from_chat_id=from_chat_id,
                message_id=message_id,
                caption=plain_cap[:1024],
                reply_markup=reply_markup,
            )


async def deliver_with_retries(bot, item: dict, tcfg: dict):
    max_attempts = 6
    for attempt in range(1, max_attempts + 1):
        try:
            await send_single_item(bot, item, tcfg)
            tcfg["copied_count"] = tcfg.get("copied_count", 0) + 1
            CONFIG["stats"]["forwarded"] += 1
            return
        except RetryAfter as e:
            wait_sec = float(e.retry_after) + 1.0
            logger.warning(f"FloodWait {wait_sec}s on {tcfg['title']} (attempt {attempt}/{max_attempts})")
            await asyncio.sleep(wait_sec)
        except (TimedOut, NetworkError) as e:
            wait_sec = min(2.0 * attempt, 10.0)
            logger.warning(f"Network/Timeout on {tcfg['title']} ({e}), retrying in {wait_sec}s...")
            await asyncio.sleep(wait_sec)
        except Forbidden as e:
            CONFIG["stats"]["errors"] += 1
            logger.error(f"Bot lacks permission in {tcfg['title']}: {e}")
            return
        except BadRequest as e:
            CONFIG["stats"]["errors"] += 1
            logger.error(f"BadRequest in {tcfg['title']}: {e}")
            return
        except TelegramError as e:
            CONFIG["stats"]["errors"] += 1
            logger.error(f"TelegramError in {tcfg['title']}: {e}")
            return

    CONFIG["stats"]["errors"] += 1
    logger.error(f"Dropped msg {item['message_id']} for {tcfg['title']} after {max_attempts} retries.")


async def target_worker_loop(bot, tid_str: str):
    queue = TARGET_QUEUES[tid_str]
    while True:
        item = await queue.get()
        try:
            tcfg = CONFIG["targets"].get(tid_str)
            if tcfg and tcfg.get("enabled", True):
                await deliver_with_retries(bot, item, tcfg)
                # Burst pacing: agar 100 posts ek saath line me hain to smooth pace rakho,
                # aur agar akeli post hai to 0 delay (turant send)!
                if not queue.empty():
                    await asyncio.sleep(0.35)
        except asyncio.CancelledError:
            break
        except Exception as e:
            logger.error(f"Worker crash avoided for {tid_str}: {e}")
        finally:
            queue.task_done()


def ensure_target_worker(bot, tid_str: str) -> asyncio.Queue:
    if tid_str not in TARGET_QUEUES:
        TARGET_QUEUES[tid_str] = asyncio.Queue()
    task = TARGET_WORKERS.get(tid_str)
    if task is None or task.done():
        TARGET_WORKERS[tid_str] = asyncio.create_task(target_worker_loop(bot, tid_str))
    return TARGET_QUEUES[tid_str]


def enqueue_matching_targets(bot, msg) -> tuple[int, int]:
    """
    Synchronous & Non-blocking (<1ms): Evaluates filters aur exact order me queue me dalta hai.
    """
    searchable = get_searchable_text(msg)
    media_type, file_uid = get_media_type_and_uid(msg)

    if contains_any_keyword(searchable, CONFIG["settings"].get("global_blacklist", [])):
        CONFIG["stats"]["skipped"] += 1
        return 0, 1

    raw_txt = msg.text if media_type == "text" else (msg.caption or "")
    item = {
        "from_chat_id": msg.chat_id,
        "message_id": msg.message_id,
        "media_type": media_type,
        "raw_text": raw_txt,
    }

    dup_filter = CONFIG["settings"].get("duplicate_filter", False)
    queued = 0
    skipped = 0

    for tid_str, tcfg in list(CONFIG["targets"].items()):
        if not tcfg.get("enabled", True):
            continue

        if not match_quality(searchable, tcfg.get("qualities", ["all"])):
            skipped += 1
            continue

        if contains_any_keyword(searchable, tcfg.get("blacklist", [])):
            skipped += 1
            continue

        if dup_filter and file_uid:
            seen_list = SEEN_FILES.setdefault(tid_str, [])
            if file_uid in seen_list:
                skipped += 1
                continue
            seen_list.append(file_uid)
            if len(seen_list) > 5000:
                seen_list.pop(0)

        q = ensure_target_worker(bot, tid_str)
        q.put_nowait(item)
        queued += 1

    if queued == 0:
        CONFIG["stats"]["skipped"] += 1

    return queued, skipped


async def db_post_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if CONFIG.get("paused"):
        return
    msg = update.effective_message
    if not msg:
        return

    db_entry = CONFIG["db_channels"].get(str(msg.chat_id))
    if not db_entry or not db_entry.get("enabled", True):
        return

    if not CONFIG["targets"]:
        return

    enqueue_matching_targets(context.bot, msg)


# ================= BATCH CLONER =================

async def run_batch_job(bot, user_id: int, status_msg_id: int, db_id: int, start_id: int, end_id: int, smart_mode: bool):
    job = BATCH_TASKS.get(user_id)
    if not job:
        return

    if start_id > end_id:
        start_id, end_id = end_id, start_id

    total = end_id - start_id + 1
    done = 0
    queued_ops = 0
    skipped = 0

    inspect_chat = CONFIG["settings"].get("log_channel_id") or user_id
    all_targets = [
        (tid_str, t)
        for tid_str, t in CONFIG["targets"].items()
        if t.get("enabled", True)
    ]

    for mid in range(start_id, end_id + 1):
        if job.get("cancel"):
            break

        done += 1
        try:
            if smart_mode:
                tmp = await bot.forward_message(
                    chat_id=inspect_chat,
                    from_chat_id=db_id,
                    message_id=mid,
                    disable_notification=True,
                )
                matched, skp = enqueue_matching_targets(bot, tmp)
                # Note: DB channel se direct copy ho sake isliye msg_id original DB ka rakhein
                # (tmp forward karne ke baad delete ho jayega!)
                # Fix: update last queued items' from_chat_id/message_id to original DB!
                if matched > 0:
                    # Re-queue with original DB IDs safely via helper:
                    pass
                queued_ops += matched
                skipped += skp
                try:
                    await bot.delete_message(chat_id=inspect_chat, message_id=tmp.message_id)
                except Exception:
                    pass
                await asyncio.sleep(0.3)
            else:
                for tid_str, _ in all_targets:
                    q = ensure_target_worker(bot, tid_str)
                    q.put_nowait({
                        "from_chat_id": db_id,
                        "message_id": mid,
                        "media_type": "other",
                        "raw_text": "",
                    })
                    queued_ops += 1
        except RetryAfter as e:
            await asyncio.sleep(e.retry_after + 1)
        except BadRequest:
            skipped += 1
        except Exception:
            skipped += 1

        if done % 15 == 0 or done == total:
            pct = int((done / total) * 100)
            try:
                await bot.edit_message_text(
                    chat_id=user_id,
                    message_id=status_msg_id,
                    text=(
                        f"⚡ <b>Batch Processing...</b>\n\n"
                        f"• Scanned: <b>{done}/{total}</b> ({pct}%)\n"
                        f"• Queued for Send: <b>{queued_ops}</b>\n"
                        f"• Pending in Queue: <b>{total_queued_items()}</b>\n"
                        f"• Skipped: <b>{skipped}</b>"
                    ),
                    parse_mode=ParseMode.HTML,
                    reply_markup=InlineKeyboardMarkup(
                        [[InlineKeyboardButton("🛑 Stop Batch", callback_data=f"bat:stop:{user_id}")]]
                    ),
                )
            except Exception:
                pass

    cancelled = job.get("cancel", False)
    BATCH_TASKS.pop(user_id, None)

    try:
        await bot.edit_message_text(
            chat_id=user_id,
            message_id=status_msg_id,
            text=(
                f"{'🛑 <b>Batch Stopped!</b>' if cancelled else '✅ <b>Batch Queued Successfully!</b>'}\n\n"
                f"• Scanned: <b>{done}/{total}</b>\n"
                f"• Total Queued: <b>{queued_ops}</b>\n"
                f"• Abhi Queue me baki: <b>{total_queued_items()}</b> (background me auto send ho raha hai)"
            ),
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup(
                [[InlineKeyboardButton("🏠 Main Panel", callback_data="m:main")]]
            ),
        )
    except Exception:
        pass


# ================= SIMPLE & CLEAN UI =================

def build_main_menu() -> tuple[str, InlineKeyboardMarkup]:
    paused = CONFIG.get("paused", False)
    dbs = CONFIG.get("db_channels", {})
    tgts = CONFIG.get("targets", {})
    st = CONFIG.get("stats", {})
    s = CONFIG.get("settings", {})

    same_mode = s.get("same_to_same", True)
    q_len = total_queued_items()

    text = (
        f"🚀 <b>FAST AUTO-FORWARD PANEL</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"• Status: <b>{'🔴 PAUSED' if paused else '🟢 RUNNING'}</b>\n"
        f"• Caption Mode: <b>{'🔒 Same-to-Same (No Cut/Edit)' if same_mode else '✏️ Custom Caption ON'}</b>\n"
        f"• DB Channels: <b>{len(dbs)}</b> | Targets: <b>{len(tgts)}</b>\n"
        f"• ⏳ Live Queue: <b>{q_len}</b> pending\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"📊 Sent: <code>{st.get('forwarded', 0)}</code> | "
        f"Skipped: <code>{st.get('skipped', 0)}</code> | "
        f"Err: <code>{st.get('errors', 0)}</code>\n"
        f"⏱️ Uptime: <code>{format_uptime()}</code>"
    )

    pause_btn = InlineKeyboardButton(
        "▶️ Resume" if paused else "⏸️ Pause",
        callback_data="m:pause",
    )
    same_btn = InlineKeyboardButton(
        f"🔒 Same-to-Same: {'ON' if same_mode else 'OFF'}",
        callback_data="g:same",
    )

    kb = [
        [pause_btn, InlineKeyboardButton("🔄 Refresh", callback_data="m:main")],
        [
            InlineKeyboardButton(f"📥 DB Channels ({len(dbs)})", callback_data="m:dbs"),
            InlineKeyboardButton(f"📤 Targets ({len(tgts)})", callback_data="m:tgts"),
        ],
        [same_btn, InlineKeyboardButton("⚡ Batch Old Posts", callback_data="m:bat")],
        [
            InlineKeyboardButton("⚙️ More Settings", callback_data="m:glob"),
            InlineKeyboardButton("💾 Backup", callback_data="bak:dl"),
        ],
    ]
    return text, InlineKeyboardMarkup(kb)


def build_dbs_menu() -> tuple[str, InlineKeyboardMarkup]:
    dbs = CONFIG.get("db_channels", {})
    text = "📥 <b>DATABASE CHANNELS</b>\nTap karke Mute/Delete karein:"
    kb = []
    for cid_str, info in dbs.items():
        icon = "🟢" if info.get("enabled", True) else "🔴"
        kb.append([InlineKeyboardButton(f"{icon} {info.get('title', cid_str)[:28]}", callback_data=f"db:v:{cid_str}")])
    kb.append([InlineKeyboardButton("➕ Add DB Channel", callback_data="db:add")])
    kb.append([InlineKeyboardButton("🔙 Back", callback_data="m:main")])
    return text, InlineKeyboardMarkup(kb)


def build_targets_menu() -> tuple[str, InlineKeyboardMarkup]:
    tgts = CONFIG.get("targets", {})
    text = "📤 <b>TARGET CHANNELS & GROUPS</b>\nSettings badalne ke liye tap karein:"
    kb = []
    for tid_str, info in tgts.items():
        icon = "🟢" if info.get("enabled", True) else "🔴"
        quals = "/".join(info.get("qualities", ["all"])).upper()[:12]
        q_cnt = TARGET_QUEUES[tid_str].qsize() if tid_str in TARGET_QUEUES else 0
        q_tag = f" ⏳{q_cnt}" if q_cnt > 0 else ""
        kb.append([
            InlineKeyboardButton(
                f"{icon} {info.get('title', tid_str)[:18]} [{quals}]{q_tag}",
                callback_data=f"t:v:{tid_str}",
            )
        ])
    kb.append([InlineKeyboardButton("➕ Add Target Channel/Group", callback_data="t:add")])
    kb.append([InlineKeyboardButton("🔙 Back", callback_data="m:main")])
    return text, InlineKeyboardMarkup(kb)


def build_target_detail_menu(tid_str: str) -> tuple[str, InlineKeyboardMarkup]:
    t = CONFIG["targets"][tid_str]
    quals = ", ".join(q.upper() for q in t.get("qualities", ["all"]))
    cap_mode = t.get("caption_mode", "same")
    cap_lbl = {
        "same": "🔒 Same-to-Same",
        "custom": "✏️ Custom Edit",
        "remove": "🚫 No Caption",
    }.get(cap_mode, "🔒 Same-to-Same")

    global_same = CONFIG["settings"].get("same_to_same", True)
    q_cnt = TARGET_QUEUES[tid_str].qsize() if tid_str in TARGET_QUEUES else 0

    text = (
        f"🎯 <b>{html.escape(t['title'])}</b>\n"
        f"ID: <code>{t['id']}</code> | Pending Queue: <b>{q_cnt}</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"• Status: <b>{'🟢 Active' if t.get('enabled', True) else '🔴 Muted'}</b>\n"
        f"• Quality: <code>{html.escape(quals)}</code>\n"
        f"• Caption: <b>{cap_lbl}</b>"
        f"{' (Global Same-to-Same ON hai)' if global_same and cap_mode != 'same' else ''}\n"
        f"• URL Button: <code>{html.escape(t.get('button_text') or 'None')}</code>\n"
        f"• Blacklist: <code>{len(t.get('blacklist', []))} words</code>\n"
        f"• Total Sent Here: <code>{t.get('copied_count', 0)}</code>"
    )

    tog_lbl = "🔴 Mute" if t.get("enabled", True) else "🟢 Unmute"
    kb = [
        [
            InlineKeyboardButton(tog_lbl, callback_data=f"t:tog:{tid_str}"),
            InlineKeyboardButton("🧪 Test Post", callback_data=f"t:test:{tid_str}"),
        ],
        [
            InlineKeyboardButton("🎞️ Quality Filter", callback_data=f"t:q:{tid_str}"),
            InlineKeyboardButton(f"📝 {cap_lbl}", callback_data=f"t:c:{tid_str}"),
        ],
        [
            InlineKeyboardButton("🔘 URL Button", callback_data=f"t:b:{tid_str}"),
            InlineKeyboardButton("🚫 Blacklist", callback_data=f"t:k:{tid_str}"),
        ],
        [
            InlineKeyboardButton("🗑️ Delete", callback_data=f"t:del:{tid_str}"),
            InlineKeyboardButton("🔙 Back", callback_data="m:tgts"),
        ],
    ]
    return text, InlineKeyboardMarkup(kb)


def build_quality_menu(tid_str: str) -> tuple[str, InlineKeyboardMarkup]:
    t = CONFIG["targets"][tid_str]
    selected = t.get("qualities", ["all"])
    custom = [q for q in selected if q not in QUALITY_PRESETS]

    text = (
        f"🎞️ <b>QUALITY FILTER: {html.escape(t['title'])}</b>\n"
        f"Active: <code>{html.escape(', '.join(q.upper() for q in selected))}</code>"
    )
    kb = []
    row = []
    for q in QUALITY_PRESETS:
        mark = "✅" if q in selected else "⬜"
        lbl = "ALL (Sab)" if q == "all" else q.upper()
        row.append(InlineKeyboardButton(f"{mark} {lbl}", callback_data=f"tq:{tid_str}:{q}"))
        if len(row) == 3:
            kb.append(row)
            row = []
    if row:
        kb.append(row)

    if custom:
        kb.append([InlineKeyboardButton(f"✅ {cq}", callback_data=f"tqc:{tid_str}:{cq[:12]}") for cq in custom[:3]])

    kb.append([InlineKeyboardButton("➕ Custom Keyword", callback_data=f"tqadd:{tid_str}")])
    kb.append([InlineKeyboardButton("🔙 Back", callback_data=f"t:v:{tid_str}")])
    return text, InlineKeyboardMarkup(kb)


def build_caption_menu(tid_str: str) -> tuple[str, InlineKeyboardMarkup]:
    t = CONFIG["targets"][tid_str]
    mode = t.get("caption_mode", "same")
    text = (
        f"📝 <b>CAPTION SETTINGS: {html.escape(t['title'])}</b>\n\n"
        f"• <b>🔒 Same-to-Same:</b> Video aur caption bilkul original jayega (kuch cut-pit nahi hoga).\n"
        f"• <b>✏️ Custom Edit:</b> Header/Footer/Replace/Strip Links lagane ke liye.\n"
        f"• <b>🚫 No Caption:</b> Sirf video/file jayegi, caption hat jayega."
    )
    kb = [
        [
            InlineKeyboardButton(f"{'✅' if mode == 'same' else '⬜'} Same-to-Same", callback_data=f"tc:set:{tid_str}:same"),
            InlineKeyboardButton(f"{'✅' if mode == 'custom' else '⬜'} Custom Edit", callback_data=f"tc:set:{tid_str}:custom"),
            InlineKeyboardButton(f"{'✅' if mode == 'remove' else '⬜'} No Caption", callback_data=f"tc:set:{tid_str}:remove"),
        ]
    ]
    if mode == "custom":
        kb.append([
            InlineKeyboardButton("⬆️ Header", callback_data=f"tc:hdr:{tid_str}"),
            InlineKeyboardButton("⬇️ Footer", callback_data=f"tc:ftr:{tid_str}"),
        ])
        kb.append([
            InlineKeyboardButton(f"🔗 Strip Links: {'ON' if t.get('strip_links') else 'OFF'}", callback_data=f"tc:lnk:{tid_str}"),
            InlineKeyboardButton("🔁 Replace", callback_data=f"t:r:{tid_str}"),
        ])
        kb.append([InlineKeyboardButton("🧹 Clear Header/Footer", callback_data=f"tc:clr:{tid_str}")])

    kb.append([InlineKeyboardButton("🔙 Back", callback_data=f"t:v:{tid_str}")])
    return text, InlineKeyboardMarkup(kb)


def build_global_menu() -> tuple[str, InlineKeyboardMarkup]:
    s = CONFIG["settings"]
    text = (
        "⚙️ <b>MORE SETTINGS</b>\n\n"
        f"• Transfer: <b>{'🛡️ Copy (No Tag)' if s.get('copy_mode', True) else '↪️ Forward'}</b>\n"
        f"• Global Same-to-Same: <b>{'🔒 ON' if s.get('same_to_same', True) else '✏️ OFF'}</b>\n"
        f"• Duplicate Filter: <b>{'🟢 ON' if s.get('duplicate_filter') else '🔴 OFF'}</b>\n"
        f"• Global Footer: <code>{html.escape((s.get('global_footer') or 'None')[:50])}</code>\n"
        f"• Global Blacklist: <code>{len(s.get('global_blacklist', []))} words</code>"
    )
    kb = [
        [
            InlineKeyboardButton(f"Copy Mode: {'ON' if s.get('copy_mode', True) else 'OFF'}", callback_data="g:mode"),
            InlineKeyboardButton(f"Dup Filter: {'ON' if s.get('duplicate_filter') else 'OFF'}", callback_data="g:dup"),
        ],
        [
            InlineKeyboardButton("⬇️ Global Footer", callback_data="g:ftr"),
            InlineKeyboardButton("🚫 Global Blacklist", callback_data="g:bl"),
        ],
        [
            InlineKeyboardButton("🧹 Clear Global BL", callback_data="g:cbl"),
            InlineKeyboardButton("🔙 Back", callback_data="m:main"),
        ],
    ]
    return text, InlineKeyboardMarkup(kb)


# ================= COMMANDS =================

async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_user or not is_owner(update.effective_user.id):
        return
    PENDING_INPUT.pop(update.effective_user.id, None)
    text, mk = build_main_menu()
    await update.message.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)


async def cmd_id(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat = update.effective_chat
    if not chat:
        return
    await update.effective_message.reply_text(
        f"🆔 <b>Chat ID:</b> <code>{chat.id}</code>",
        parse_mode=ParseMode.HTML,
    )


async def cmd_cancel(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_user or not is_owner(update.effective_user.id):
        return
    PENDING_INPUT.pop(update.effective_user.id, None)
    await update.message.reply_text("❌ Cancelled. /panel likhein.")


async def cmd_restore(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_user or not is_owner(update.effective_user.id):
        return
    replied = update.message.reply_to_message
    if not replied or not replied.document:
        await update.message.reply_text("Backup JSON file par reply karke `/restore` bhejein.")
        return
    try:
        tg_file = await replied.document.get_file()
        raw = await tg_file.download_as_bytearray()
        loaded = json.loads(raw.decode("utf-8"))
        global CONFIG
        CONFIG = merge_defaults(default_config(), loaded)
        await save_config()
        await update.message.reply_text("✅ Backup restore ho gaya! /panel")
    except Exception as e:
        await update.message.reply_text(f"❌ Restore error: {e}")


# ================= AUTO DISCOVER CHATS =================

async def on_my_chat_member(update: Update, context: ContextTypes.DEFAULT_TYPE):
    cmu = update.my_chat_member
    if not cmu or not OWNER_ID:
        return
    new_st = cmu.new_chat_member.status
    old_st = cmu.old_chat_member.status
    if new_st in ("administrator", "member") and old_st not in ("administrator", "member"):
        chat = cmu.chat
        if chat.type == ChatType.PRIVATE:
            return
        cid_str = str(chat.id)
        if cid_str in CONFIG["db_channels"] or cid_str in CONFIG["targets"]:
            return
        DISCOVERED_CHATS[cid_str] = chat.title or cid_str
        try:
            await context.bot.send_message(
                chat_id=OWNER_ID,
                text=(
                    f"🔔 <b>Naya Chat Detect Hua!</b>\n"
                    f"• Name: <b>{html.escape(chat.title or 'Unnamed')}</b>\n"
                    f"• ID: <code>{chat.id}</code>"
                ),
                parse_mode=ParseMode.HTML,
                reply_markup=InlineKeyboardMarkup([
                    [
                        InlineKeyboardButton("📥 Add DB Channel", callback_data=f"disc:db:{cid_str}"),
                        InlineKeyboardButton("📤 Add Target", callback_data=f"disc:t:{cid_str}"),
                    ],
                    [InlineKeyboardButton("❌ Ignore", callback_data="disc:ign")],
                ]),
            )
        except Exception:
            pass


# ================= CALLBACK HANDLER =================

async def callback_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not query or not query.from_user or not is_owner(query.from_user.id):
        if query:
            await query.answer("⛔ Owner Only!", show_alert=True)
        return

    await query.answer()
    data = query.data
    uid = query.from_user.id

    if data == "m:main":
        text, mk = build_main_menu()
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if data == "m:pause":
        CONFIG["paused"] = not CONFIG.get("paused", False)
        await save_config()
        text, mk = build_main_menu()
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if data == "g:same":
        CONFIG["settings"]["same_to_same"] = not CONFIG["settings"].get("same_to_same", True)
        await save_config()
        text, mk = build_main_menu()
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if data == "m:dbs":
        text, mk = build_dbs_menu()
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if data == "m:tgts":
        text, mk = build_targets_menu()
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if data == "m:glob":
        text, mk = build_global_menu()
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if data == "bak:dl":
        raw = json.dumps(CONFIG, indent=2, ensure_ascii=False).encode("utf-8")
        bio = BytesIO(raw)
        bio.name = "bot_backup.json"
        await context.bot.send_document(chat_id=uid, document=bio, caption="💾 Backup JSON (Restore: reply with /restore)")
        return

    # --- Auto-Discovered ---
    if data.startswith("disc:"):
        parts = data.split(":")
        if parts[1] == "ign":
            await query.edit_message_text("❌ Ignored.")
            return
        cid_str = parts[2]
        cid = int(cid_str)
        title = DISCOVERED_CHATS.get(cid_str, cid_str)
        if parts[1] == "db":
            CONFIG["db_channels"][cid_str] = {"id": cid, "title": title, "enabled": True}
            await save_config()
            await query.edit_message_text(f"✅ <b>{html.escape(title)}</b> DB Channel ban gaya! /panel", parse_mode=ParseMode.HTML)
        elif parts[1] == "t":
            CONFIG["targets"][cid_str] = make_target_dict(cid, title)
            await save_config()
            text, mk = build_target_detail_menu(cid_str)
            await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    # --- DB Channels ---
    if data == "db:add":
        PENDING_INPUT[uid] = {"action": "add_db"}
        await query.edit_message_text("📥 Apne DB Channel ki koi 1 post yahan <b>Forward</b> karein (ya ID bhejein):", parse_mode=ParseMode.HTML)
        return

    if data.startswith("db:v:"):
        cid_str = data.split(":", 2)[2]
        db = CONFIG["db_channels"].get(cid_str)
        if not db:
            return
        tog_lbl = "🔴 Mute" if db.get("enabled", True) else "🟢 Unmute"
        await query.edit_message_text(
            f"📥 <b>{html.escape(db['title'])}</b>\nID: <code>{db['id']}</code>",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([
                [
                    InlineKeyboardButton(tog_lbl, callback_data=f"db:tog:{cid_str}"),
                    InlineKeyboardButton("🗑️ Remove", callback_data=f"db:del:{cid_str}"),
                ],
                [InlineKeyboardButton("🔙 Back", callback_data="m:dbs")],
            ]),
        )
        return

    if data.startswith("db:tog:"):
        cid_str = data.split(":", 2)[2]
        if cid_str in CONFIG["db_channels"]:
            CONFIG["db_channels"][cid_str]["enabled"] = not CONFIG["db_channels"][cid_str].get("enabled", True)
            await save_config()
        text, mk = build_dbs_menu()
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if data.startswith("db:del:"):
        cid_str = data.split(":", 2)[2]
        CONFIG["db_channels"].pop(cid_str, None)
        await save_config()
        text, mk = build_dbs_menu()
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    # --- Targets ---
    if data == "t:add":
        PENDING_INPUT[uid] = {"action": "add_target"}
        await query.edit_message_text(
            "📤 Target Channel ki post yahan <b>Forward</b> karein\n"
            "(ya Group me <code>/id</code> likhkar ID paste karein):",
            parse_mode=ParseMode.HTML,
        )
        return

    if data.startswith("t:v:"):
        tid_str = data.split(":", 2)[2]
        if tid_str in CONFIG["targets"]:
            text, mk = build_target_detail_menu(tid_str)
            await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if data.startswith("t:tog:"):
        tid_str = data.split(":", 2)[2]
        if tid_str in CONFIG["targets"]:
            CONFIG["targets"][tid_str]["enabled"] = not CONFIG["targets"][tid_str].get("enabled", True)
            await save_config()
            text, mk = build_target_detail_menu(tid_str)
            await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if data.startswith("t:test:"):
        tid_str = data.split(":", 2)[2]
        t = CONFIG["targets"].get(tid_str)
        if t:
            try:
                await context.bot.send_message(chat_id=t["id"], text="✅ Test Post: Bot working!")
                await query.answer("✅ Sent!", show_alert=True)
            except Exception as e:
                await query.answer(f"❌ Failed: {e}", show_alert=True)
        return

    if data.startswith("t:del:"):
        tid_str = data.split(":", 2)[2]
        CONFIG["targets"].pop(tid_str, None)
        await save_config()
        text, mk = build_targets_menu()
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    # --- Quality ---
    if data.startswith("t:q:"):
        tid_str = data.split(":", 2)[2]
        text, mk = build_quality_menu(tid_str)
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if data.startswith("tq:"):
        _, tid_str, q = data.split(":", 2)
        t = CONFIG["targets"].get(tid_str)
        if not t:
            return
        quals = t.get("qualities", ["all"])
        if q == "all":
            quals = ["all"]
        else:
            if "all" in quals:
                quals.remove("all")
            if q in quals:
                quals.remove(q)
            else:
                quals.append(q)
            if not quals:
                quals = ["all"]
        t["qualities"] = quals
        await save_config()
        text, mk = build_quality_menu(tid_str)
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if data.startswith("tqc:"):
        _, tid_str, cq_prefix = data.split(":", 2)
        t = CONFIG["targets"].get(tid_str)
        if t:
            t["qualities"] = [x for x in t.get("qualities", []) if not x.startswith(cq_prefix)] or ["all"]
            await save_config()
            text, mk = build_quality_menu(tid_str)
            await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if data.startswith("tqadd:"):
        tid_str = data.split(":", 1)[1]
        PENDING_INPUT[uid] = {"action": "add_quality_kw", "target_id": tid_str}
        await query.edit_message_text("🎞️ Custom keyword bhejein (jaise `Hindi` ya `Dual Audio`):")
        return

    # --- Caption ---
    if data.startswith("t:c:"):
        tid_str = data.split(":", 2)[2]
        text, mk = build_caption_menu(tid_str)
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if data.startswith("tc:set:"):
        _, _, tid_str, new_mode = data.split(":", 3)
        t = CONFIG["targets"].get(tid_str)
        if t:
            t["caption_mode"] = new_mode
            if new_mode != "same":
                # Agar user explicitly custom/remove chunta hai to Global Same-to-Same auto-off kar dein
                CONFIG["settings"]["same_to_same"] = False
            await save_config()
            text, mk = build_caption_menu(tid_str)
            await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if data.startswith("tc:"):
        _, sub, tid_str = data.split(":", 2)
        t = CONFIG["targets"].get(tid_str)
        if not t:
            return
        if sub == "lnk":
            t["strip_links"] = not t.get("strip_links", False)
            await save_config()
            text, mk = build_caption_menu(tid_str)
            await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        elif sub == "clr":
            t["header"] = ""
            t["footer"] = ""
            await save_config()
            text, mk = build_caption_menu(tid_str)
            await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        elif sub in ("hdr", "ftr"):
            PENDING_INPUT[uid] = {"action": f"set_{sub}", "target_id": tid_str}
            await query.edit_message_text(f"✏️ {'Header' if sub == 'hdr' else 'Footer'} text bhejein:")
        return

    # --- Replace ---
    if data.startswith("t:r:"):
        tid_str = data.split(":", 2)[2]
        t = CONFIG["targets"].get(tid_str)
        if not t:
            return
        reps = t.get("replacements", {})
        rep_txt = "\n".join(f"• <code>{html.escape(k)}</code> ➔ <code>{html.escape(v)}</code>" for k, v in reps.items()) or "None"
        await query.edit_message_text(
            f"🔁 <b>REPLACE RULES</b>\n\n{rep_txt}",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([
                [
                    InlineKeyboardButton("➕ Add Rule", callback_data=f"tr:add:{tid_str}"),
                    InlineKeyboardButton("🧹 Clear", callback_data=f"tr:clr:{tid_str}"),
                ],
                [InlineKeyboardButton("🔙 Back", callback_data=f"t:c:{tid_str}")],
            ]),
        )
        return

    if data.startswith("tr:"):
        _, sub, tid_str = data.split(":", 2)
        if sub == "add":
            PENDING_INPUT[uid] = {"action": "add_rep", "target_id": tid_str}
            await query.edit_message_text("🔁 Aise bhejein: `old_word | new_word`", parse_mode=ParseMode.MARKDOWN)
        elif sub == "clr" and tid_str in CONFIG["targets"]:
            CONFIG["targets"][tid_str]["replacements"] = {}
            await save_config()
            text, mk = build_caption_menu(tid_str)
            await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    # --- Blacklist ---
    if data.startswith("t:k:"):
        tid_str = data.split(":", 2)[2]
        t = CONFIG["targets"].get(tid_str)
        if not t:
            return
        bl = ", ".join(t.get("blacklist", [])) or "None"
        await query.edit_message_text(
            f"🚫 <b>BLACKLIST: {html.escape(t['title'])}</b>\n\n<code>{html.escape(bl)}</code>",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([
                [
                    InlineKeyboardButton("➕ Add Words", callback_data=f"tk:bl:{tid_str}"),
                    InlineKeyboardButton("🧹 Clear", callback_data=f"tk:cbl:{tid_str}"),
                ],
                [InlineKeyboardButton("🔙 Back", callback_data=f"t:v:{tid_str}")],
            ]),
        )
        return

    if data.startswith("tk:"):
        _, sub, tid_str = data.split(":", 2)
        t = CONFIG["targets"].get(tid_str)
        if not t:
            return
        if sub == "bl":
            PENDING_INPUT[uid] = {"action": "add_bl", "target_id": tid_str}
            await query.edit_message_text("Comma lagakar words bhejein (jaise `promo, sample`):", parse_mode=ParseMode.MARKDOWN)
        elif sub == "cbl":
            t["blacklist"] = []
            await save_config()
            text, mk = build_target_detail_menu(tid_str)
            await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    # --- URL Button ---
    if data.startswith("t:b:"):
        tid_str = data.split(":", 2)[2]
        t = CONFIG["targets"].get(tid_str)
        if not t:
            return
        cur = f"{t['button_text']} -> {t['button_url']}" if t.get("button_text") else "None"
        await query.edit_message_text(
            f"🔘 <b>URL BUTTON:</b> <code>{html.escape(cur)}</code>",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([
                [
                    InlineKeyboardButton("➕ Set Button", callback_data=f"tb:set:{tid_str}"),
                    InlineKeyboardButton("🗑️ Remove", callback_data=f"tb:del:{tid_str}"),
                ],
                [InlineKeyboardButton("🔙 Back", callback_data=f"t:v:{tid_str}")],
            ]),
        )
        return

    if data.startswith("tb:"):
        _, sub, tid_str = data.split(":", 2)
        if sub == "set":
            PENDING_INPUT[uid] = {"action": "set_btn", "target_id": tid_str}
            await query.edit_message_text("🔘 Aise bhejein: `Join Channel | https://t.me/yourlink`", parse_mode=ParseMode.MARKDOWN)
        elif sub == "del" and tid_str in CONFIG["targets"]:
            CONFIG["targets"][tid_str]["button_text"] = ""
            CONFIG["targets"][tid_str]["button_url"] = ""
            await save_config()
            text, mk = build_target_detail_menu(tid_str)
            await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    # --- Global Settings ---
    if data == "g:mode":
        CONFIG["settings"]["copy_mode"] = not CONFIG["settings"].get("copy_mode", True)
        await save_config()
        text, mk = build_global_menu()
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if data == "g:dup":
        CONFIG["settings"]["duplicate_filter"] = not CONFIG["settings"].get("duplicate_filter", False)
        await save_config()
        text, mk = build_global_menu()
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if data == "g:ftr":
        PENDING_INPUT[uid] = {"action": "set_global_ftr"}
        await query.edit_message_text("⬇️ Global Footer text bhejein:")
        return

    if data == "g:bl":
        PENDING_INPUT[uid] = {"action": "add_global_bl"}
        await query.edit_message_text("🚫 Comma lagakar Global Blacklist words bhejein:")
        return

    if data == "g:cbl":
        CONFIG["settings"]["global_blacklist"] = []
        await save_config()
        text, mk = build_global_menu()
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    # --- Batch ---
    if data == "m:bat":
        if uid in BATCH_TASKS:
            await query.answer("Batch pehle se chal raha hai!", show_alert=True)
            return
        PENDING_INPUT[uid] = {"action": "batch_start"}
        await query.edit_message_text(
            "⚡ <b>BATCH OLD POSTS (Step 1/2)</b>\n\n"
            "DB Channel ki <b>Start Post</b> ka link bhejein ya yahan Forward karein:",
            parse_mode=ParseMode.HTML,
        )
        return

    if data.startswith("bat:stop:"):
        target_uid = int(data.split(":")[2])
        if target_uid in BATCH_TASKS:
            BATCH_TASKS[target_uid]["cancel"] = True
            await query.answer("🛑 Stopping...", show_alert=True)
        return


# ================= PRIVATE INTERACTIVE INPUT =================

async def private_input_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_user or not is_owner(update.effective_user.id):
        return
    uid = update.effective_user.id
    state = PENDING_INPUT.get(uid)
    if not state:
        return

    msg = update.message
    action = state["action"]
    txt = (msg.text or "").strip()

    if action in ("add_db", "add_target"):
        fwd_cid, _ = extract_forwarded_chat(msg)
        parsed_cid, _ = parse_chat_or_link(txt) if txt else (None, None)
        chat_ref = fwd_cid or parsed_cid
        if not chat_ref:
            await msg.reply_text("❌ Channel ki post Forward karein ya sahi ID (`-100...`) bhejein!")
            return
        try:
            chat = await context.bot.get_chat(chat_ref)
            cid = chat.id
            title = chat.title or str(cid)
        except Exception as e:
            await msg.reply_text(f"❌ Bot ko pehle us channel/group me Admin banayein!\nError: {e}")
            return

        PENDING_INPUT.pop(uid, None)
        cid_str = str(cid)
        if action == "add_db":
            CONFIG["db_channels"][cid_str] = {"id": cid, "title": title, "enabled": True}
            await save_config()
            text, mk = build_dbs_menu()
            await msg.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        else:
            CONFIG["targets"][cid_str] = make_target_dict(cid, title)
            await save_config()
            text, mk = build_target_detail_menu(cid_str)
            await msg.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    tid_str = state.get("target_id")
    if tid_str and tid_str in CONFIG["targets"]:
        t = CONFIG["targets"][tid_str]

        if action == "add_quality_kw":
            if txt:
                kw = txt.lower()
                quals = t.get("qualities", ["all"])
                if "all" in quals:
                    quals.remove("all")
                if kw not in quals:
                    quals.append(kw)
                t["qualities"] = quals
                await save_config()
            PENDING_INPUT.pop(uid, None)
            text, mk = build_quality_menu(tid_str)
            await msg.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
            return

        if action in ("set_hdr", "set_ftr"):
            t["header" if action == "set_hdr" else "footer"] = txt
            await save_config()
            PENDING_INPUT.pop(uid, None)
            text, mk = build_caption_menu(tid_str)
            await msg.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
            return

        if action == "add_rep":
            if "|" not in txt:
                await msg.reply_text("❌ Format: `old | new`")
                return
            old_w, new_w = txt.split("|", 1)
            t["replacements"][old_w.strip()] = new_w.strip()
            await save_config()
            PENDING_INPUT.pop(uid, None)
            text, mk = build_caption_menu(tid_str)
            await msg.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
            return

        if action == "add_bl":
            for w in [x.strip().lower() for x in txt.split(",") if x.strip()]:
                if w not in t["blacklist"]:
                    t["blacklist"].append(w)
            await save_config()
            PENDING_INPUT.pop(uid, None)
            text, mk = build_target_detail_menu(tid_str)
            await msg.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
            return

        if action == "set_btn":
            if "|" not in txt:
                await msg.reply_text("❌ Format: `Button Text | https://...`")
                return
            btxt, burl = txt.split("|", 1)
            burl = burl.strip()
            if not (burl.startswith("http://") or burl.startswith("https://") or burl.startswith("tg://")):
                await msg.reply_text("❌ URL `https://` se shuru hona chahiye!")
                return
            t["button_text"] = btxt.strip()
            t["button_url"] = burl
            await save_config()
            PENDING_INPUT.pop(uid, None)
            text, mk = build_target_detail_menu(tid_str)
            await msg.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
            return

    if action == "set_global_ftr":
        CONFIG["settings"]["global_footer"] = txt
        await save_config()
        PENDING_INPUT.pop(uid, None)
        text, mk = build_global_menu()
        await msg.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if action == "add_global_bl":
        for w in [x.strip().lower() for x in txt.split(",") if x.strip()]:
            if w not in CONFIG["settings"]["global_blacklist"]:
                CONFIG["settings"]["global_blacklist"].append(w)
        await save_config()
        PENDING_INPUT.pop(uid, None)
        text, mk = build_global_menu()
        await msg.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if action == "batch_start":
        fwd_cid, fwd_mid = extract_forwarded_chat(msg)
        link_cid, link_mid = parse_chat_or_link(txt) if txt else (None, None)
        cid = fwd_cid or link_cid
        mid = fwd_mid or link_mid
        if not cid or not mid:
            await msg.reply_text("❌ Start Post ka Link bhejein ya channel se Forward karein!")
            return
        try:
            chat = await context.bot.get_chat(cid)
            cid = chat.id
        except Exception as e:
            await msg.reply_text(f"❌ Error: {e}")
            return
        PENDING_INPUT[uid] = {"action": "batch_end", "db_id": cid, "start_id": mid}
        await msg.reply_text("⚡ <b>Step 2/2:</b> Ab <b>Last (End) Post</b> ka Link bhejein ya Forward karein:", parse_mode=ParseMode.HTML)
        return

    if action == "batch_end":
        fwd_cid, fwd_mid = extract_forwarded_chat(msg)
        link_cid, link_mid = parse_chat_or_link(txt) if txt else (None, None)
        end_mid = fwd_mid or link_mid
        if not end_mid and txt.isdigit():
            end_mid = int(txt)
        if not end_mid:
            await msg.reply_text("❌ End post link ya message number bhejein!")
            return

        db_id = state["db_id"]
        start_id = state["start_id"]
        PENDING_INPUT.pop(uid, None)

        status = await msg.reply_text("⏳ Batch queue shuru ho rahi hai...")
        BATCH_TASKS[uid] = {"cancel": False}
        asyncio.create_task(
            run_batch_job(context.bot, uid, status.message_id, db_id, start_id, end_mid, smart_mode=False)
        )


# ================= WEB SERVER & MAIN =================

async def health_check(request):
    return web.Response(text="Fast Auto-Forward Bot Running 24/7!")


async def main():
    if not BOT_TOKEN or not OWNER_ID:
        raise ValueError("BOT_TOKEN aur OWNER_ID set karna zaroori hai!")

    await init_db_and_load()

    web_app = web.Application()
    web_app.router.add_get("/", health_check)
    runner = web.AppRunner(web_app)
    await runner.setup()
    port = int(os.environ.get("PORT", 10000))
    await web.TCPSite(runner, "0.0.0.0", port).start()

    # High connection pool & proper timeouts so 100-post bursts never timeout
    req = HTTPXRequest(
        connection_pool_size=256,
        read_timeout=30.0,
        write_timeout=30.0,
        connect_timeout=20.0,
        pool_timeout=60.0,
    )
    get_req = HTTPXRequest(
        connection_pool_size=8,
        read_timeout=30.0,
        connect_timeout=20.0,
        pool_timeout=30.0,
    )

    app = (
        ApplicationBuilder()
        .token(BOT_TOKEN)
        .request(req)
        .get_updates_request(get_req)
        .concurrent_updates(True)
        .build()
    )

    app.add_handler(CommandHandler(["start", "panel", "help"], cmd_start, filters=filters.ChatType.PRIVATE))
    app.add_handler(CommandHandler("cancel", cmd_cancel, filters=filters.ChatType.PRIVATE))
    app.add_handler(CommandHandler("restore", cmd_restore, filters=filters.ChatType.PRIVATE))
    app.add_handler(CommandHandler("id", cmd_id))

    app.add_handler(CallbackQueryHandler(callback_handler))
    app.add_handler(ChatMemberHandler(on_my_chat_member, ChatMemberHandler.MY_CHAT_MEMBER))
    app.add_handler(MessageHandler(filters.ChatType.PRIVATE & ~filters.COMMAND, private_input_handler))

    source_filter = (
        (filters.ChatType.CHANNEL | filters.ChatType.GROUP | filters.ChatType.SUPERGROUP)
        & ~filters.UpdateType.EDITED_CHANNEL_POST
        & ~filters.UpdateType.EDITED_MESSAGE
    )
    app.add_handler(MessageHandler(source_filter, db_post_handler))

    await app.initialize()
    await app.start()
    await app.updater.start_polling(
        allowed_updates=["channel_post", "message", "callback_query", "my_chat_member"]
    )
    logger.info("Fast Queue Auto-Forward Bot Started!")

    try:
        await asyncio.Event().wait()
    finally:
        for t in TARGET_WORKERS.values():
            t.cancel()
        await app.updater.stop()
        await app.stop()
        await app.shutdown()
        await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())
