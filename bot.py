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
from telegram.error import RetryAfter, TelegramError, BadRequest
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
logger = logging.getLogger("AdvForwardBot")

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

QUALITY_PRESETS = [
    "all", "360p", "480p", "720p", "1080p",
    "2160p", "4k", "hevc", "hdrip", "web-dl", "cam"
]
MEDIA_PRESETS = ["all", "video", "document", "photo", "audio", "text"]


def default_config() -> dict:
    return {
        "_id": "bot_config",
        "paused": False,
        "db_channels": {},   # str(id): {"id": int, "title": str, "enabled": bool}
        "targets": {},       # str(id): target_dict
        "settings": {
            "copy_mode": True,
            "duplicate_filter": False,
            "log_channel_id": 0,
            "global_footer": "",
            "global_blacklist": [],
        },
        "admins": [],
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
        "media_types": ["all"],
        "blacklist": [],
        "whitelist": [],
        "caption_mode": "keep",  # keep | remove
        "header": "",
        "footer": "",
        "replacements": {},
        "strip_links": False,
        "button_text": "",
        "button_url": "",
        "auto_delete_min": 0,
        "auto_pin": False,
        "copied_count": 0,
    }


# ================= PERSISTENCE =================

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
                logger.info("Initialized fresh config in MongoDB.")
        except Exception as e:
            logger.error(f"MongoDB connection failed ({e}), falling back to local JSON.")
            MONGO_COLL = None
            CONFIG = load_local_json(base)
    else:
        CONFIG = load_local_json(base)

    # Seed DB channel if env provided & not already present
    if SEED_DB_ID and str(SEED_DB_ID) not in CONFIG["db_channels"]:
        CONFIG["db_channels"][str(SEED_DB_ID)] = {
            "id": SEED_DB_ID,
            "title": f"DB ({SEED_DB_ID})",
            "enabled": True,
        }
        await save_config()


def merge_defaults(base: dict, loaded: dict) -> dict:
    for k, v in base.items():
        if k not in loaded:
            loaded[k] = v
        elif isinstance(v, dict) and isinstance(loaded[k], dict):
            for sk, sv in v.items():
                if sk not in loaded[k]:
                    loaded[k][sk] = sv
    # Ensure every target has all keys
    for tid, tdata in loaded.get("targets", {}).items():
        tbase = make_target_dict(int(tid), tdata.get("title", tid))
        for tk, tv in tbase.items():
            if tk not in tdata:
                tdata[tk] = tv
    return loaded


def load_local_json(base: dict) -> dict:
    if os.path.exists(CONFIG_FILE):
        try:
            with open(CONFIG_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
            return merge_defaults(base, data)
        except Exception as e:
            logger.error(f"Failed loading JSON: {e}")
    return base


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

def is_authorized(user_id: int | None) -> bool:
    if not user_id:
        return False
    return user_id == OWNER_ID or user_id in CONFIG.get("admins", [])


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


def apply_text_transforms(raw_text: str, target_cfg: dict, global_cfg: dict) -> tuple[str, bool]:
    """
    Returns (transformed_html_text, was_modified)
    """
    caption_mode = target_cfg.get("caption_mode", "keep")
    strip_links = target_cfg.get("strip_links", False)
    replacements = target_cfg.get("replacements", {})
    header = target_cfg.get("header", "").strip()
    footer = target_cfg.get("footer", "").strip() or global_cfg.get("global_footer", "").strip()

    modified = bool(
        caption_mode == "remove"
        or strip_links
        or replacements
        or header
        or footer
    )

    if not modified:
        return raw_text, False

    body = "" if caption_mode == "remove" else (raw_text or "")

    if body and strip_links:
        body = re.sub(r"https?://\S+|t\.me/\S+|@\w+", "", body)
        body = re.sub(r"\n{3,}", "\n\n", body).strip()

    if body and replacements:
        for old_w, new_w in replacements.items():
            if old_w:
                body = re.sub(re.escape(old_w), new_w, body, flags=re.IGNORECASE)

    # Escape body safely for HTML parse mode while allowing HTML in header/footer
    safe_body = html.escape(body) if body else ""

    chunks = []
    if header:
        chunks.append(header)
    if safe_body:
        chunks.append(safe_body)
    if footer:
        chunks.append(footer)

    return "\n\n".join(chunks), True


def parse_chat_or_link(text: str) -> tuple[int | str | None, int | None]:
    """
    Parses:
    - t.me/c/1234567890/55 -> (-1001234567890, 55)
    - t.me/username/55 -> ("@username", 55)
    - -1001234567890 -> (-1001234567890, None)
    - @username -> ("@username", None)
    """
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


async def send_log(bot, text: str):
    log_id = CONFIG["settings"].get("log_channel_id", 0)
    if not log_id:
        return
    try:
        await bot.send_message(chat_id=log_id, text=text[:4000])
    except Exception:
        pass


# ================= DELIVERY ENGINE =================

async def auto_delete_worker(bot, chat_id: int, message_id: int, delay_sec: int):
    await asyncio.sleep(delay_sec)
    try:
        await bot.delete_message(chat_id=chat_id, message_id=message_id)
    except Exception:
        pass


async def deliver_to_target(bot, msg, target_cfg: dict, media_type: str):
    tid = target_cfg["id"]
    copy_mode = CONFIG["settings"].get("copy_mode", True)

    btn_text = target_cfg.get("button_text", "").strip()
    btn_url = target_cfg.get("button_url", "").strip()
    reply_markup = (
        InlineKeyboardMarkup([[InlineKeyboardButton(btn_text, url=btn_url)]])
        if (btn_text and btn_url)
        else None
    )

    async def _attempt_send():
        if not copy_mode:
            return await bot.forward_message(
                chat_id=tid,
                from_chat_id=msg.chat_id,
                message_id=msg.message_id,
            )

        raw_txt = msg.text if media_type == "text" else (msg.caption or "")
        final_html, modified = apply_text_transforms(raw_txt, target_cfg, CONFIG["settings"])

        if not modified and not reply_markup:
            return await bot.copy_message(
                chat_id=tid,
                from_chat_id=msg.chat_id,
                message_id=msg.message_id,
            )

        if not modified and reply_markup:
            return await bot.copy_message(
                chat_id=tid,
                from_chat_id=msg.chat_id,
                message_id=msg.message_id,
                reply_markup=reply_markup,
            )

        # Modified text/caption
        if media_type == "text":
            text_to_send = final_html[:4096] or "‎"
            try:
                return await bot.send_message(
                    chat_id=tid,
                    text=text_to_send,
                    parse_mode=ParseMode.HTML,
                    reply_markup=reply_markup,
                    disable_web_page_preview=True,
                )
            except BadRequest:
                plain = re.sub(r"<[^>]+>", "", text_to_send)
                return await bot.send_message(
                    chat_id=tid,
                    text=plain[:4096],
                    reply_markup=reply_markup,
                    disable_web_page_preview=True,
                )
        else:
            cap_to_send = final_html[:1024]
            try:
                return await bot.copy_message(
                    chat_id=tid,
                    from_chat_id=msg.chat_id,
                    message_id=msg.message_id,
                    caption=cap_to_send,
                    parse_mode=ParseMode.HTML if cap_to_send else None,
                    reply_markup=reply_markup,
                )
            except BadRequest:
                plain_cap = re.sub(r"<[^>]+>", "", cap_to_send)
                return await bot.copy_message(
                    chat_id=tid,
                    from_chat_id=msg.chat_id,
                    message_id=msg.message_id,
                    caption=plain_cap[:1024],
                    reply_markup=reply_markup,
                )

    sent = None
    try:
        sent = await _attempt_send()
    except RetryAfter as e:
        await asyncio.sleep(e.retry_after + 0.5)
        try:
            sent = await _attempt_send()
        except Exception as err:
            CONFIG["stats"]["errors"] += 1
            logger.error(f"Retry failed for {tid}: {err}")
            await send_log(bot, f"⚠️ Retry Failed ({target_cfg['title']}): {err}")
            return
    except TelegramError as e:
        CONFIG["stats"]["errors"] += 1
        logger.error(f"Send failed for {tid}: {e}")
        await send_log(bot, f"❌ Error ({target_cfg['title']}): {e}")
        return

    if sent:
        target_cfg["copied_count"] = target_cfg.get("copied_count", 0) + 1
        CONFIG["stats"]["forwarded"] += 1

        if target_cfg.get("auto_pin"):
            try:
                await bot.pin_chat_message(
                    chat_id=tid,
                    message_id=sent.message_id,
                    disable_notification=True,
                )
            except Exception:
                pass

        del_min = target_cfg.get("auto_delete_min", 0)
        if del_min > 0:
            asyncio.create_task(auto_delete_worker(bot, tid, sent.message_id, del_min * 60))


async def process_source_message(bot, msg) -> tuple[int, int]:
    """
    Processes a message against all targets.
    Returns (matched_count, skipped_count)
    """
    searchable = get_searchable_text(msg)
    media_type, file_uid = get_media_type_and_uid(msg)

    # Global blacklist check
    if contains_any_keyword(searchable, CONFIG["settings"].get("global_blacklist", [])):
        CONFIG["stats"]["skipped"] += 1
        return 0, 1

    dup_filter = CONFIG["settings"].get("duplicate_filter", False)
    tasks = []
    skipped = 0

    for tid_str, tcfg in list(CONFIG["targets"].items()):
        if not tcfg.get("enabled", True):
            continue

        # 1. Quality filter
        if not match_quality(searchable, tcfg.get("qualities", ["all"])):
            skipped += 1
            continue

        # 2. Media type filter
        mtypes = tcfg.get("media_types", ["all"])
        if "all" not in mtypes and media_type not in mtypes:
            skipped += 1
            continue

        # 3. Blacklist / Whitelist
        if contains_any_keyword(searchable, tcfg.get("blacklist", [])):
            skipped += 1
            continue

        wl = tcfg.get("whitelist", [])
        if wl and not contains_any_keyword(searchable, wl):
            skipped += 1
            continue

        # 4. Duplicate check
        if dup_filter and file_uid:
            seen_list = SEEN_FILES.setdefault(tid_str, [])
            if file_uid in seen_list:
                skipped += 1
                continue
            seen_list.append(file_uid)
            if len(seen_list) > 5000:
                seen_list.pop(0)

        tasks.append(deliver_to_target(bot, msg, tcfg, media_type))

    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)
    else:
        CONFIG["stats"]["skipped"] += 1

    return len(tasks), skipped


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

    await process_source_message(context.bot, msg)


# ================= BATCH CLONER =================

async def run_batch_job(bot, user_id: int, status_msg_id: int, db_id: int, start_id: int, end_id: int, smart_mode: bool):
    job = BATCH_TASKS.get(user_id)
    if not job:
        return

    if start_id > end_id:
        start_id, end_id = end_id, start_id

    total = end_id - start_id + 1
    done = 0
    sent_ops = 0
    skipped = 0

    inspect_chat = CONFIG["settings"].get("log_channel_id") or user_id
    all_targets = [t for t in CONFIG["targets"].values() if t.get("enabled", True)]

    for mid in range(start_id, end_id + 1):
        if job.get("cancel"):
            break

        done += 1
        try:
            if smart_mode:
                # Forward quietly to inspect metadata/quality/caption
                tmp = await bot.forward_message(
                    chat_id=inspect_chat,
                    from_chat_id=db_id,
                    message_id=mid,
                    disable_notification=True,
                )
                matched, skp = await process_source_message(bot, tmp)
                sent_ops += matched
                skipped += skp
                try:
                    await bot.delete_message(chat_id=inspect_chat, message_id=tmp.message_id)
                except Exception:
                    pass
                await asyncio.sleep(0.45)
            else:
                # Direct fast copy to all active targets
                tasks = []
                for tcfg in all_targets:
                    tasks.append(
                        bot.copy_message(
                            chat_id=tcfg["id"],
                            from_chat_id=db_id,
                            message_id=mid,
                        )
                    )
                if tasks:
                    results = await asyncio.gather(*tasks, return_exceptions=True)
                    sent_ops += sum(1 for r in results if not isinstance(r, Exception))
                await asyncio.sleep(0.35)

        except RetryAfter as e:
            await asyncio.sleep(e.retry_after + 1)
        except BadRequest:
            skipped += 1
        except Exception:
            skipped += 1

        if done % 10 == 0 or done == total:
            pct = int((done / total) * 100)
            try:
                await bot.edit_message_text(
                    chat_id=user_id,
                    message_id=status_msg_id,
                    text=(
                        f"⚡ <b>Batch Forwarding Running...</b>\n\n"
                        f"• Mode: <code>{'Smart Filtered' if smart_mode else 'Direct Fast'}</code>\n"
                        f"• Progress: <b>{done}/{total}</b> ({pct}%)\n"
                        f"• Delivered: <b>{sent_ops}</b> | Skipped: <b>{skipped}</b>"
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
    await save_config()

    try:
        await bot.edit_message_text(
            chat_id=user_id,
            message_id=status_msg_id,
            text=(
                f"{'🛑 <b>Batch Cancelled!</b>' if cancelled else '✅ <b>Batch Completed!</b>'}\n\n"
                f"• Scanned: <b>{done}/{total}</b>\n"
                f"• Total Delivered: <b>{sent_ops}</b>\n"
                f"• Skipped/Deleted: <b>{skipped}</b>"
            ),
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup(
                [[InlineKeyboardButton("🏠 Main Panel", callback_data="m:main")]]
            ),
        )
    except Exception:
        pass


# ================= UI BUILDERS =================

def build_main_menu() -> tuple[str, InlineKeyboardMarkup]:
    paused = CONFIG.get("paused", False)
    dbs = CONFIG.get("db_channels", {})
    tgts = CONFIG.get("targets", {})
    st = CONFIG.get("stats", {})
    s = CONFIG.get("settings", {})

    active_dbs = sum(1 for d in dbs.values() if d.get("enabled", True))
    active_tgts = sum(1 for t in tgts.values() if t.get("enabled", True))

    text = (
        f"🎛️ <b>ADVANCED AUTO-FORWARD PANEL</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"• Status: <b>{'🔴 PAUSED' if paused else '🟢 RUNNING'}</b>\n"
        f"• Mode: <b>{'🛡️ Copy (No Tag)' if s.get('copy_mode', True) else '↪️ Forward'}</b>\n"
        f"• Storage: <b>{'☁️ MongoDB Cloud' if MONGO_COLL is not None else '💾 Local JSON'}</b>\n"
        f"• DB Channels: <b>{active_dbs}/{len(dbs)}</b> | Targets: <b>{active_tgts}/{len(tgts)}</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"📊 <b>Stats:</b> Sent: <code>{st.get('forwarded', 0)}</code> | "
        f"Skipped: <code>{st.get('skipped', 0)}</code> | Err: <code>{st.get('errors', 0)}</code>\n"
        f"⏱️ Uptime: <code>{format_uptime()}</code>"
    )

    pause_btn = InlineKeyboardButton(
        "▶️ Resume Bot" if paused else "⏸️ Pause Bot",
        callback_data="m:pause",
    )
    kb = [
        [pause_btn, InlineKeyboardButton("🔄 Refresh", callback_data="m:main")],
        [
            InlineKeyboardButton(f"📥 DB Channels ({len(dbs)})", callback_data="m:dbs"),
            InlineKeyboardButton(f"📤 Targets ({len(tgts)})", callback_data="m:tgts"),
        ],
        [
            InlineKeyboardButton("⚡ Batch Forward", callback_data="m:bat"),
            InlineKeyboardButton("⚙️ Global Settings", callback_data="m:glob"),
        ],
        [
            InlineKeyboardButton("👥 Admins", callback_data="m:adm"),
            InlineKeyboardButton("💾 Backup / Restore", callback_data="m:bak"),
        ],
    ]
    return text, InlineKeyboardMarkup(kb)


def build_dbs_menu() -> tuple[str, InlineKeyboardMarkup]:
    dbs = CONFIG.get("db_channels", {})
    text = (
        "📥 <b>DATABASE CHANNELS</b>\n"
        "In channels me aane wali har nayi post auto-process hogi.\n"
        "Kisi bhi DB channel par tap karke Mute/Remove karein:"
    )
    kb = []
    for cid_str, info in dbs.items():
        icon = "🟢" if info.get("enabled", True) else "🔴"
        title = info.get("title", cid_str)[:28]
        kb.append([InlineKeyboardButton(f"{icon} {title}", callback_data=f"db:v:{cid_str}")])

    kb.append([InlineKeyboardButton("➕ Add DB Channel", callback_data="db:add")])
    kb.append([InlineKeyboardButton("🔙 Back", callback_data="m:main")])
    return text, InlineKeyboardMarkup(kb)


def build_targets_menu() -> tuple[str, InlineKeyboardMarkup]:
    tgts = CONFIG.get("targets", {})
    text = (
        "📤 <b>TARGET CHANNELS & GROUPS</b>\n"
        "Kisi bhi target par tap karke Quality, Caption, Media, Blacklist, Button wagairah set karein:"
    )
    kb = []
    for tid_str, info in tgts.items():
        icon = "🟢" if info.get("enabled", True) else "🔴"
        quals = "/".join(info.get("qualities", ["all"])).upper()
        if len(quals) > 12:
            quals = quals[:11] + "…"
        title = info.get("title", tid_str)[:20]
        kb.append([InlineKeyboardButton(f"{icon} {title} [{quals}]", callback_data=f"t:v:{tid_str}")])

    kb.append([InlineKeyboardButton("➕ Add Target Channel/Group", callback_data="t:add")])
    kb.append([InlineKeyboardButton("🔙 Back", callback_data="m:main")])
    return text, InlineKeyboardMarkup(kb)


def build_target_detail_menu(tid_str: str) -> tuple[str, InlineKeyboardMarkup]:
    t = CONFIG["targets"][tid_str]
    quals = ", ".join(q.upper() for q in t.get("qualities", ["all"]))
    mtypes = ", ".join(m.upper() for m in t.get("media_types", ["all"]))
    reps = len(t.get("replacements", {}))
    bl = len(t.get("blacklist", []))
    wl = len(t.get("whitelist", []))
    btn_stat = t["button_text"] if t.get("button_text") else "None"
    del_stat = f"{t['auto_delete_min']} min" if t.get("auto_delete_min", 0) > 0 else "Off"

    text = (
        f"🎯 <b>TARGET SETTINGS</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"• Name: <b>{html.escape(t['title'])}</b>\n"
        f"• ID: <code>{t['id']}</code>\n"
        f"• Status: <b>{'🟢 Active' if t.get('enabled', True) else '🔴 Muted'}</b>\n"
        f"• Quality: <code>{html.escape(quals)}</code>\n"
        f"• Media Types: <code>{html.escape(mtypes)}</code>\n"
        f"• Caption: <code>{t.get('caption_mode', 'keep').upper()}</code> | "
        f"Strip Links: <code>{'ON' if t.get('strip_links') else 'OFF'}</code>\n"
        f"• Header/Footer: <code>{'Set' if (t.get('header') or t.get('footer')) else 'None'}</code> | "
        f"Replace Rules: <code>{reps}</code>\n"
        f"• Blacklist: <code>{bl}</code> | Whitelist: <code>{wl}</code>\n"
        f"• URL Button: <code>{html.escape(btn_stat)}</code>\n"
        f"• Auto-Delete: <code>{del_stat}</code> | Auto-Pin: <code>{'ON' if t.get('auto_pin') else 'OFF'}</code>\n"
        f"• Delivered Here: <code>{t.get('copied_count', 0)}</code>"
    )

    tog_lbl = "🔴 Mute Target" if t.get("enabled", True) else "🟢 Unmute Target"
    pin_lbl = "📌 Auto-Pin: ON" if t.get("auto_pin") else "📌 Auto-Pin: OFF"

    kb = [
        [
            InlineKeyboardButton(tog_lbl, callback_data=f"t:tog:{tid_str}"),
            InlineKeyboardButton("🧪 Send Test", callback_data=f"t:test:{tid_str}"),
        ],
        [
            InlineKeyboardButton("🎞️ Quality Filter", callback_data=f"t:q:{tid_str}"),
            InlineKeyboardButton("📁 Media Types", callback_data=f"t:m:{tid_str}"),
        ],
        [
            InlineKeyboardButton("✏️ Caption & Footer", callback_data=f"t:c:{tid_str}"),
            InlineKeyboardButton("🔁 Find & Replace", callback_data=f"t:r:{tid_str}"),
        ],
        [
            InlineKeyboardButton("🚫 Blacklist/Whitelist", callback_data=f"t:k:{tid_str}"),
            InlineKeyboardButton("🔘 URL Button", callback_data=f"t:b:{tid_str}"),
        ],
        [
            InlineKeyboardButton("⏳ Auto-Delete", callback_data=f"t:ad:{tid_str}"),
            InlineKeyboardButton(pin_lbl, callback_data=f"t:pin:{tid_str}"),
        ],
        [
            InlineKeyboardButton("🗑️ Delete Target", callback_data=f"t:del:{tid_str}"),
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
        f"Active: <code>{html.escape(', '.join(q.upper() for q in selected))}</code>\n\n"
        f"Buttons par tap karke select/deselect karein:"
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
        c_row = []
        for cq in custom:
            c_row.append(InlineKeyboardButton(f"✅ {cq}", callback_data=f"tqc:{tid_str}:{cq[:12]}"))
            if len(c_row) == 2:
                kb.append(c_row)
                c_row = []
        if c_row:
            kb.append(c_row)

    kb.append([InlineKeyboardButton("➕ Add Custom Keyword", callback_data=f"tqadd:{tid_str}")])
    kb.append([InlineKeyboardButton("🔙 Back", callback_data=f"t:v:{tid_str}")])
    return text, InlineKeyboardMarkup(kb)


def build_media_menu(tid_str: str) -> tuple[str, InlineKeyboardMarkup]:
    t = CONFIG["targets"][tid_str]
    selected = t.get("media_types", ["all"])
    labels = {
        "all": "ALL Media",
        "video": "🎬 Video",
        "document": "📁 Document",
        "photo": "🖼️ Photo",
        "audio": "🎵 Audio",
        "text": "💬 Text",
    }
    text = f"📁 <b>MEDIA TYPE FILTER: {html.escape(t['title'])}</b>\nIs target me kaunse type ki posts jayengi:"
    kb = []
    row = []
    for m in MEDIA_PRESETS:
        mark = "✅" if m in selected else "⬜"
        row.append(InlineKeyboardButton(f"{mark} {labels[m]}", callback_data=f"tm:{tid_str}:{m}"))
        if len(row) == 2:
            kb.append(row)
            row = []
    if row:
        kb.append(row)
    kb.append([InlineKeyboardButton("🔙 Back", callback_data=f"t:v:{tid_str}")])
    return text, InlineKeyboardMarkup(kb)


def build_caption_menu(tid_str: str) -> tuple[str, InlineKeyboardMarkup]:
    t = CONFIG["targets"][tid_str]
    hdr = t.get("header") or "None"
    ftr = t.get("footer") or "None"
    text = (
        f"✏️ <b>CAPTION & FOOTER: {html.escape(t['title'])}</b>\n\n"
        f"• Caption Mode: <b>{t.get('caption_mode', 'keep').upper()}</b>\n"
        f"• Strip Links/@User: <b>{'ON' if t.get('strip_links') else 'OFF'}</b>\n"
        f"• Header: <code>{html.escape(hdr[:100])}</code>\n"
        f"• Footer: <code>{html.escape(ftr[:100])}</code>\n\n"
        f"<i>Tip: Header/Footer me HTML tags jaise &lt;b&gt;Join @Channel&lt;/b&gt; bhi chalega!</i>"
    )
    kb = [
        [
            InlineKeyboardButton(f"📝 Mode: {t.get('caption_mode', 'keep').upper()}", callback_data=f"tc:mode:{tid_str}"),
            InlineKeyboardButton(f"🔗 Strip Links: {'ON' if t.get('strip_links') else 'OFF'}", callback_data=f"tc:lnk:{tid_str}"),
        ],
        [
            InlineKeyboardButton("⬆️ Set Header", callback_data=f"tc:hdr:{tid_str}"),
            InlineKeyboardButton("⬇️ Set Footer", callback_data=f"tc:ftr:{tid_str}"),
        ],
        [InlineKeyboardButton("🧹 Clear Header & Footer", callback_data=f"tc:clr:{tid_str}")],
        [InlineKeyboardButton("🔙 Back", callback_data=f"t:v:{tid_str}")],
    ]
    return text, InlineKeyboardMarkup(kb)


def build_global_menu() -> tuple[str, InlineKeyboardMarkup]:
    s = CONFIG["settings"]
    log_id = s.get("log_channel_id", 0)
    gf = s.get("global_footer") or "None"
    gbl = ", ".join(s.get("global_blacklist", [])) or "None"
    text = (
        "⚙️ <b>GLOBAL SETTINGS</b>\n\n"
        f"• Transfer Mode: <b>{'🛡️ Copy (No Forward Tag)' if s.get('copy_mode', True) else '↪️ Forward (With Tag)'}</b>\n"
        f"• Duplicate Filter: <b>{'🟢 ON' if s.get('duplicate_filter') else '🔴 OFF'}</b>\n"
        f"• Log Channel: <code>{log_id if log_id else 'Not Set'}</code>\n"
        f"• Global Footer: <code>{html.escape(gf[:80])}</code>\n"
        f"• Global Blacklist: <code>{html.escape(gbl[:100])}</code>"
    )
    kb = [
        [
            InlineKeyboardButton(
                f"Mode: {'Copy' if s.get('copy_mode', True) else 'Forward'}",
                callback_data="g:mode",
            ),
            InlineKeyboardButton(
                f"Duplicate Filter: {'ON' if s.get('duplicate_filter') else 'OFF'}",
                callback_data="g:dup",
            ),
        ],
        [
            InlineKeyboardButton("📢 Set Log Channel", callback_data="g:log"),
            InlineKeyboardButton("⬇️ Set Global Footer", callback_data="g:ftr"),
        ],
        [
            InlineKeyboardButton("🚫 Add Global Blacklist", callback_data="g:bl"),
            InlineKeyboardButton("🧹 Clear Global BL", callback_data="g:cbl"),
        ],
        [InlineKeyboardButton("🔙 Back", callback_data="m:main")],
    ]
    return text, InlineKeyboardMarkup(kb)


# ================= COMMANDS =================

async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_user or not is_authorized(update.effective_user.id):
        return
    PENDING_INPUT.pop(update.effective_user.id, None)
    text, markup = build_main_menu()
    await update.message.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=markup)


async def cmd_id(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat = update.effective_chat
    user = update.effective_user
    if not chat:
        return
    msg_txt = f"🆔 <b>Chat ID:</b> <code>{chat.id}</code>\n"
    if chat.title:
        msg_txt += f"📛 <b>Title:</b> {html.escape(chat.title)}\n"
    if user:
        msg_txt += f"👤 <b>Your ID:</b> <code>{user.id}</code>"
    await update.effective_message.reply_text(msg_txt, parse_mode=ParseMode.HTML)


async def cmd_cancel(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_user or not is_authorized(update.effective_user.id):
        return
    if PENDING_INPUT.pop(update.effective_user.id, None):
        await update.message.reply_text("❌ Cancelled. /panel se wapas menu kholein.")
    else:
        await update.message.reply_text("Koi active process nahi hai.")


async def cmd_backup(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_user or not is_authorized(update.effective_user.id):
        return
    data_bytes = json.dumps(CONFIG, indent=2, ensure_ascii=False).encode("utf-8")
    bio = BytesIO(data_bytes)
    bio.name = "bot_backup.json"
    await update.message.reply_document(
        document=bio,
        caption="💾 Ye aapka complete backup hai. Restore karne ke liye is file par reply karke `/restore` bhejein.",
    )


async def cmd_restore(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_user or update.effective_user.id != OWNER_ID:
        return
    replied = update.message.reply_to_message
    if not replied or not replied.document:
        await update.message.reply_text("Backup file par reply karke `/restore` likhein.")
        return
    try:
        tg_file = await replied.document.get_file()
        raw = await tg_file.download_as_bytearray()
        loaded = json.loads(raw.decode("utf-8"))
        global CONFIG
        CONFIG = merge_defaults(default_config(), loaded)
        await save_config()
        await update.message.reply_text("✅ Backup successfully restore ho gaya! /panel kholein.")
    except Exception as e:
        await update.message.reply_text(f"❌ Restore failed: {e}")


# ================= AUTO DISCOVER CHATS =================

async def on_my_chat_member(update: Update, context: ContextTypes.DEFAULT_TYPE):
    cmu = update.my_chat_member
    if not cmu or not OWNER_ID:
        return
    new_status = cmu.new_chat_member.status
    old_status = cmu.old_chat_member.status
    if new_status in ("administrator", "member") and old_status not in ("administrator", "member"):
        chat = cmu.chat
        if chat.type == ChatType.PRIVATE:
            return
        cid_str = str(chat.id)
        if cid_str in CONFIG["db_channels"] or cid_str in CONFIG["targets"]:
            return
        DISCOVERED_CHATS[cid_str] = chat.title or cid_str
        kb = InlineKeyboardMarkup([
            [
                InlineKeyboardButton("📥 Add as DB Channel", callback_data=f"disc:db:{cid_str}"),
                InlineKeyboardButton("📤 Add as Target", callback_data=f"disc:t:{cid_str}"),
            ],
            [InlineKeyboardButton("❌ Ignore", callback_data="disc:ign")],
        ])
        try:
            await context.bot.send_message(
                chat_id=OWNER_ID,
                text=(
                    f"🔔 <b>Naya Chat Detect Hua!</b>\n\n"
                    f"• Name: <b>{html.escape(chat.title or 'Unnamed')}</b>\n"
                    f"• ID: <code>{chat.id}</code>\n"
                    f"• Status: <code>{new_status}</code>\n\n"
                    f"Isse kya banana hai?"
                ),
                parse_mode=ParseMode.HTML,
                reply_markup=kb,
            )
        except Exception:
            pass


# ================= CALLBACK HANDLER =================

async def callback_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not query or not query.from_user or not is_authorized(query.from_user.id):
        if query:
            await query.answer("⛔ Unauthorized!", show_alert=True)
        return

    await query.answer()
    data = query.data
    uid = query.from_user.id

    # --- Main Navigation ---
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

    if data == "m:bak":
        await query.edit_message_text(
            "💾 <b>BACKUP & RESTORE</b>\n\n"
            "• Niche button se live backup JSON download karein.\n"
            "• Restore karne ke liye us file par reply karke <code>/restore</code> bhejein.",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton("📤 Download Backup JSON", callback_data="bak:dl")],
                [InlineKeyboardButton("🔙 Back", callback_data="m:main")],
            ]),
        )
        return

    if data == "bak:dl":
        raw = json.dumps(CONFIG, indent=2, ensure_ascii=False).encode("utf-8")
        bio = BytesIO(raw)
        bio.name = "bot_backup.json"
        await context.bot.send_document(chat_id=uid, document=bio, caption="💾 Complete Bot Backup")
        return

    if data == "m:adm":
        if uid != OWNER_ID:
            await query.answer("Sirf Owner admins manage kar sakta hai!", show_alert=True)
            return
        adms = CONFIG.get("admins", [])
        adm_txt = "\n".join(f"• <code>{a}</code>" for a in adms) or "Koi extra admin nahi hai."
        await query.edit_message_text(
            f"👥 <b>BOT ADMINS</b>\n\nOwner: <code>{OWNER_ID}</code>\n\nExtra Admins:\n{adm_txt}",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([
                [
                    InlineKeyboardButton("➕ Add Admin", callback_data="adm:add"),
                    InlineKeyboardButton("➖ Remove Admin", callback_data="adm:rem"),
                ],
                [InlineKeyboardButton("🔙 Back", callback_data="m:main")],
            ]),
        )
        return

    if data in ("adm:add", "adm:rem"):
        PENDING_INPUT[uid] = {"action": data}
        await query.edit_message_text(
            "👤 User ID bhejein (ya /cancel karein):",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("❌ Cancel", callback_data="m:adm")]]),
        )
        return

    # --- Auto-Discovered Chat ---
    if data.startswith("disc:"):
        parts = data.split(":")
        if parts[1] == "ign":
            await query.edit_message_text("❌ Ignored.")
            return
        cid_str = parts[2]
        cid = int(cid_str)
        title = DISCOVERED_CHATS.get(cid_str)
        if not title:
            try:
                ch = await context.bot.get_chat(cid)
                title = ch.title or cid_str
            except Exception:
                title = cid_str

        if parts[1] == "db":
            CONFIG["db_channels"][cid_str] = {"id": cid, "title": title, "enabled": True}
            await save_config()
            await query.edit_message_text(f"✅ <b>{html.escape(title)}</b> ko Database Channel add kar diya gaya! /panel", parse_mode=ParseMode.HTML)
        elif parts[1] == "t":
            CONFIG["targets"][cid_str] = make_target_dict(cid, title)
            await save_config()
            text, mk = build_target_detail_menu(cid_str)
            await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    # --- DB Channels Actions ---
    if data == "db:add":
        PENDING_INPUT[uid] = {"action": "add_db"}
        await query.edit_message_text(
            "📥 <b>Add Database Channel</b>\n\n"
            "Apne DB Channel ka koi post yahan <b>Forward</b> karein, ya uska <code>@username</code> / <code>-100...</code> ID bhejein.\n"
            "<i>(Cancel karne ke liye /cancel)</i>",
            parse_mode=ParseMode.HTML,
        )
        return

    if data.startswith("db:v:"):
        cid_str = data.split(":", 2)[2]
        db = CONFIG["db_channels"].get(cid_str)
        if not db:
            return
        tog_lbl = "🔴 Disable" if db.get("enabled", True) else "🟢 Enable"
        await query.edit_message_text(
            f"📥 <b>DB Channel:</b> {html.escape(db['title'])}\nID: <code>{db['id']}</code>",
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

    # --- Target Actions ---
    if data == "t:add":
        PENDING_INPUT[uid] = {"action": "add_target"}
        await query.edit_message_text(
            "📤 <b>Add Target Channel / Group</b>\n\n"
            "• Channel ke liye: koi post yahan <b>Forward</b> karein ya ID/username bhejein.\n"
            "• Group ke liye: group me <code>/id</code> likhkar ID copy karein aur yahan bhejein (ya bot ko group me admin banate hi auto-detect ho jayega!).\n"
            "<i>(Cancel: /cancel)</i>",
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

    if data.startswith("t:pin:"):
        tid_str = data.split(":", 2)[2]
        if tid_str in CONFIG["targets"]:
            CONFIG["targets"][tid_str]["auto_pin"] = not CONFIG["targets"][tid_str].get("auto_pin", False)
            await save_config()
            text, mk = build_target_detail_menu(tid_str)
            await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if data.startswith("t:test:"):
        tid_str = data.split(":", 2)[2]
        t = CONFIG["targets"].get(tid_str)
        if t:
            try:
                await context.bot.send_message(chat_id=t["id"], text="✅ Test Post: Bot is connected & working!")
                await query.answer("✅ Test message sent!", show_alert=True)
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

    # --- Quality Menu ---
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
        await query.edit_message_text("🎞️ Custom quality/keyword bhejein (jaise `Dual Audio` ya `Hindi`):")
        return

    # --- Media Types ---
    if data.startswith("t:m:"):
        tid_str = data.split(":", 2)[2]
        text, mk = build_media_menu(tid_str)
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if data.startswith("tm:"):
        _, tid_str, m = data.split(":", 2)
        t = CONFIG["targets"].get(tid_str)
        if not t:
            return
        mtypes = t.get("media_types", ["all"])
        if m == "all":
            mtypes = ["all"]
        else:
            if "all" in mtypes:
                mtypes.remove("all")
            if m in mtypes:
                mtypes.remove(m)
            else:
                mtypes.append(m)
            if not mtypes:
                mtypes = ["all"]
        t["media_types"] = mtypes
        await save_config()
        text, mk = build_media_menu(tid_str)
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    # --- Caption & Footer ---
    if data.startswith("t:c:"):
        tid_str = data.split(":", 2)[2]
        text, mk = build_caption_menu(tid_str)
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if data.startswith("tc:"):
        _, sub, tid_str = data.split(":", 2)
        t = CONFIG["targets"].get(tid_str)
        if not t:
            return
        if sub == "mode":
            t["caption_mode"] = "remove" if t.get("caption_mode", "keep") == "keep" else "keep"
            await save_config()
            text, mk = build_caption_menu(tid_str)
            await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        elif sub == "lnk":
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
            await query.edit_message_text(f"✏️ Apna {'Header' if sub == 'hdr' else 'Footer'} text bhejein (/cancel to stop):")
        return

    # --- Find & Replace ---
    if data.startswith("t:r:"):
        tid_str = data.split(":", 2)[2]
        t = CONFIG["targets"].get(tid_str)
        if not t:
            return
        reps = t.get("replacements", {})
        rep_txt = "\n".join(f"• <code>{html.escape(k)}</code> ➔ <code>{html.escape(v)}</code>" for k, v in reps.items()) or "Koi rule nahi hai."
        await query.edit_message_text(
            f"🔁 <b>FIND & REPLACE: {html.escape(t['title'])}</b>\n\n{rep_txt}",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([
                [
                    InlineKeyboardButton("➕ Add Rule", callback_data=f"tr:add:{tid_str}"),
                    InlineKeyboardButton("🧹 Clear All", callback_data=f"tr:clr:{tid_str}"),
                ],
                [InlineKeyboardButton("🔙 Back", callback_data=f"t:v:{tid_str}")],
            ]),
        )
        return

    if data.startswith("tr:"):
        _, sub, tid_str = data.split(":", 2)
        if sub == "add":
            PENDING_INPUT[uid] = {"action": "add_rep", "target_id": tid_str}
            await query.edit_message_text("🔁 Format me bhejein: `old_word | new_word`\nExample: `@OldDB | @MyChannel`", parse_mode=ParseMode.MARKDOWN)
        elif sub == "clr" and tid_str in CONFIG["targets"]:
            CONFIG["targets"][tid_str]["replacements"] = {}
            await save_config()
            text, mk = build_target_detail_menu(tid_str)
            await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    # --- Blacklist / Whitelist ---
    if data.startswith("t:k:"):
        tid_str = data.split(":", 2)[2]
        t = CONFIG["targets"].get(tid_str)
        if not t:
            return
        bl = ", ".join(t.get("blacklist", [])) or "None"
        wl = ", ".join(t.get("whitelist", [])) or "None"
        await query.edit_message_text(
            f"🚫 <b>BLACKLIST / WHITELIST: {html.escape(t['title'])}</b>\n\n"
            f"• <b>Blacklist (Skip if found):</b> <code>{html.escape(bl)}</code>\n"
            f"• <b>Whitelist (Only if found):</b> <code>{html.escape(wl)}</code>",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([
                [
                    InlineKeyboardButton("➕ Add Blacklist", callback_data=f"tk:bl:{tid_str}"),
                    InlineKeyboardButton("➕ Add Whitelist", callback_data=f"tk:wl:{tid_str}"),
                ],
                [
                    InlineKeyboardButton("🧹 Clear BL", callback_data=f"tk:cbl:{tid_str}"),
                    InlineKeyboardButton("🧹 Clear WL", callback_data=f"tk:cwl:{tid_str}"),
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
        if sub in ("bl", "wl"):
            PENDING_INPUT[uid] = {"action": f"add_{sub}", "target_id": tid_str}
            await query.edit_message_text("Comma lagakar words bhejein (jaise `promo, trailer, sample`):", parse_mode=ParseMode.MARKDOWN)
        elif sub == "cbl":
            t["blacklist"] = []
            await save_config()
            text, mk = build_target_detail_menu(tid_str)
            await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        elif sub == "cwl":
            t["whitelist"] = []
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
            f"🔘 <b>URL BUTTON: {html.escape(t['title'])}</b>\nCurrent: <code>{html.escape(cur)}</code>",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([
                [
                    InlineKeyboardButton("➕ Set URL Button", callback_data=f"tb:set:{tid_str}"),
                    InlineKeyboardButton("🗑️ Remove Button", callback_data=f"tb:del:{tid_str}"),
                ],
                [InlineKeyboardButton("🔙 Back", callback_data=f"t:v:{tid_str}")],
            ]),
        )
        return

    if data.startswith("tb:"):
        _, sub, tid_str = data.split(":", 2)
        if sub == "set":
            PENDING_INPUT[uid] = {"action": "set_btn", "target_id": tid_str}
            await query.edit_message_text("🔘 Format me bhejein: `Button Text | https://t.me/yourchannel`", parse_mode=ParseMode.MARKDOWN)
        elif sub == "del" and tid_str in CONFIG["targets"]:
            CONFIG["targets"][tid_str]["button_text"] = ""
            CONFIG["targets"][tid_str]["button_url"] = ""
            await save_config()
            text, mk = build_target_detail_menu(tid_str)
            await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    # --- Auto Delete ---
    if data.startswith("t:ad:"):
        tid_str = data.split(":", 2)[2]
        t = CONFIG["targets"].get(tid_str)
        if not t:
            return
        cur = t.get("auto_delete_min", 0)
        await query.edit_message_text(
            f"⏳ <b>AUTO-DELETE TIMER: {html.escape(t['title'])}</b>\nCurrent: <code>{cur} min</code> (0 = Off)",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([
                [
                    InlineKeyboardButton("Off", callback_data=f"tad:{tid_str}:0"),
                    InlineKeyboardButton("5m", callback_data=f"tad:{tid_str}:5"),
                    InlineKeyboardButton("15m", callback_data=f"tad:{tid_str}:15"),
                    InlineKeyboardButton("30m", callback_data=f"tad:{tid_str}:30"),
                ],
                [
                    InlineKeyboardButton("1h", callback_data=f"tad:{tid_str}:60"),
                    InlineKeyboardButton("6h", callback_data=f"tad:{tid_str}:360"),
                    InlineKeyboardButton("24h", callback_data=f"tad:{tid_str}:1440"),
                ],
                [InlineKeyboardButton("🔙 Back", callback_data=f"t:v:{tid_str}")],
            ]),
        )
        return

    if data.startswith("tad:"):
        _, tid_str, mins_str = data.split(":", 2)
        if tid_str in CONFIG["targets"]:
            CONFIG["targets"][tid_str]["auto_delete_min"] = int(mins_str)
            await save_config()
            text, mk = build_target_detail_menu(tid_str)
            await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    # --- Global Settings Actions ---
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

    if data == "g:log":
        PENDING_INPUT[uid] = {"action": "set_log"}
        await query.edit_message_text("📢 Log Channel ka koi message Forward karein ya ID bhejein (0 bhejne par Off):")
        return

    if data == "g:ftr":
        PENDING_INPUT[uid] = {"action": "set_global_ftr"}
        await query.edit_message_text("⬇️ Global Footer text bhejein (sabhi targets par apply hoga jahan custom footer nahi hai):")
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

    # --- Batch Forward ---
    if data == "m:bat":
        if uid in BATCH_TASKS:
            await query.answer("Ek batch pehle se chal raha hai!", show_alert=True)
            return
        await query.edit_message_text(
            "⚡ <b>BATCH FORWARDER (PURANI POSTS)</b>\n\n"
            "• <b>Direct Fast:</b> Ultra-fast copy sabhi active targets me (no quality filter).\n"
            "• <b>Smart Filtered:</b> Quality, Media, Blacklist, Caption & Duplicate filters ke saath clone karega.",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([
                [
                    InlineKeyboardButton("⚡ Direct Fast", callback_data="bat:go:fast"),
                    InlineKeyboardButton("🧠 Smart Filtered", callback_data="bat:go:smart"),
                ],
                [InlineKeyboardButton("🔙 Back", callback_data="m:main")],
            ]),
        )
        return

    if data.startswith("bat:go:"):
        mode = data.split(":")[2]
        PENDING_INPUT[uid] = {"action": "batch_start", "smart": (mode == "smart")}
        await query.edit_message_text(
            "🔗 <b>Step 1/2:</b> DB Channel ki <b>First (Start) Post</b> ka Link bhejein ya yahan Forward karein.\n"
            "<i>Example: https://t.me/c/1234567890/10</i>",
            parse_mode=ParseMode.HTML,
        )
        return

    if data.startswith("bat:stop:"):
        target_uid = int(data.split(":")[2])
        if target_uid in BATCH_TASKS:
            BATCH_TASKS[target_uid]["cancel"] = True
            await query.answer("🛑 Stopping batch...", show_alert=True)
        return


# ================= PRIVATE INTERACTIVE INPUT =================

async def private_input_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_user or not is_authorized(update.effective_user.id):
        return
    uid = update.effective_user.id
    state = PENDING_INPUT.get(uid)
    if not state:
        return

    msg = update.message
    action = state["action"]
    txt = (msg.text or "").strip()

    # --- Add DB Channel ---
    if action in ("add_db", "add_target", "set_log"):
        fwd_cid, _ = extract_forwarded_chat(msg)
        parsed_cid, _ = parse_chat_or_link(txt) if txt else (None, None)
        chat_ref = fwd_cid or parsed_cid

        if action == "set_log" and txt == "0":
            CONFIG["settings"]["log_channel_id"] = 0
            await save_config()
            PENDING_INPUT.pop(uid, None)
            text, mk = build_global_menu()
            await msg.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
            return

        if not chat_ref:
            await msg.reply_text("❌ Samajh nahi aaya! Channel se koi post Forward karein ya sahi ID (`-100...`) bhejein.")
            return

        try:
            chat = await context.bot.get_chat(chat_ref)
            cid = chat.id
            title = chat.title or str(cid)
        except Exception as e:
            await msg.reply_text(f"❌ Bot is chat ko access nahi kar pa raha! Pehle bot ko wahan Admin banayein.\nError: {e}")
            return

        PENDING_INPUT.pop(uid, None)
        cid_str = str(cid)

        if action == "add_db":
            CONFIG["db_channels"][cid_str] = {"id": cid, "title": title, "enabled": True}
            await save_config()
            text, mk = build_dbs_menu()
            await msg.reply_text(f"✅ DB Channel Added: <b>{html.escape(title)}</b>", parse_mode=ParseMode.HTML)
            await msg.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        elif action == "add_target":
            CONFIG["targets"][cid_str] = make_target_dict(cid, title)
            await save_config()
            text, mk = build_target_detail_menu(cid_str)
            await msg.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        elif action == "set_log":
            CONFIG["settings"]["log_channel_id"] = cid
            await save_config()
            text, mk = build_global_menu()
            await msg.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    # --- Admins ---
    if action in ("adm:add", "adm:rem"):
        try:
            target_uid = int(txt)
        except ValueError:
            await msg.reply_text("❌ Numeric User ID bhejein.")
            return
        PENDING_INPUT.pop(uid, None)
        if action == "adm:add" and target_uid not in CONFIG["admins"] and target_uid != OWNER_ID:
            CONFIG["admins"].append(target_uid)
        elif action == "adm:rem" and target_uid in CONFIG["admins"]:
            CONFIG["admins"].remove(target_uid)
        await save_config()
        await msg.reply_text("✅ Admins updated! /panel kholein.")
        return

    # --- Target-Specific Inputs ---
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
                await msg.reply_text("❌ Format galat hai! Aise bhejein: `old | new`")
                return
            old_w, new_w = txt.split("|", 1)
            t["replacements"][old_w.strip()] = new_w.strip()
            await save_config()
            PENDING_INPUT.pop(uid, None)
            text, mk = build_target_detail_menu(tid_str)
            await msg.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
            return

        if action in ("add_bl", "add_wl"):
            words = [w.strip().lower() for w in txt.split(",") if w.strip()]
            key = "blacklist" if action == "add_bl" else "whitelist"
            for w in words:
                if w not in t[key]:
                    t[key].append(w)
            await save_config()
            PENDING_INPUT.pop(uid, None)
            text, mk = build_target_detail_menu(tid_str)
            await msg.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
            return

        if action == "set_btn":
            if "|" not in txt:
                await msg.reply_text("❌ Format galat hai! Aise bhejein: `Button Text | https://...`")
                return
            btxt, burl = txt.split("|", 1)
            burl = burl.strip()
            if not (burl.startswith("http://") or burl.startswith("https://") or burl.startswith("tg://")):
                await msg.reply_text("❌ URL `https://` ya `http://` se shuru hona chahiye!")
                return
            t["button_text"] = btxt.strip()
            t["button_url"] = burl
            await save_config()
            PENDING_INPUT.pop(uid, None)
            text, mk = build_target_detail_menu(tid_str)
            await msg.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
            return

    # --- Global Footer / Blacklist ---
    if action == "set_global_ftr":
        CONFIG["settings"]["global_footer"] = txt
        await save_config()
        PENDING_INPUT.pop(uid, None)
        text, mk = build_global_menu()
        await msg.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if action == "add_global_bl":
        words = [w.strip().lower() for w in txt.split(",") if w.strip()]
        for w in words:
            if w not in CONFIG["settings"]["global_blacklist"]:
                CONFIG["settings"]["global_blacklist"].append(w)
        await save_config()
        PENDING_INPUT.pop(uid, None)
        text, mk = build_global_menu()
        await msg.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    # --- Batch Wizard ---
    if action == "batch_start":
        fwd_cid, fwd_mid = extract_forwarded_chat(msg)
        link_cid, link_mid = parse_chat_or_link(txt) if txt else (None, None)
        cid = fwd_cid or link_cid
        mid = fwd_mid or link_mid
        if not cid or not mid:
            await msg.reply_text("❌ Post link bhejein (e.g. `https://t.me/c/12345/10`) ya channel se Forward karein!")
            return
        try:
            chat = await context.bot.get_chat(cid)
            cid = chat.id
        except Exception as e:
            await msg.reply_text(f"❌ Channel access error: {e}")
            return

        PENDING_INPUT[uid] = {
            "action": "batch_end",
            "smart": state["smart"],
            "db_id": cid,
            "start_id": mid,
        }
        await msg.reply_text("🔗 <b>Step 2/2:</b> Ab <b>Last (End) Post</b> ka Link bhejein, ya sirf Message ID number likhein:", parse_mode=ParseMode.HTML)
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

        smart_mode = state["smart"]
        db_id = state["db_id"]
        start_id = state["start_id"]
        PENDING_INPUT.pop(uid, None)

        status = await msg.reply_text("⏳ Batch shuru ho raha hai...")
        BATCH_TASKS[uid] = {"cancel": False}
        asyncio.create_task(
            run_batch_job(context.bot, uid, status.message_id, db_id, start_id, end_mid, smart_mode)
        )


# ================= WEB SERVER & MAIN =================

async def health_check(request):
    return web.Response(text="Advanced Auto-Forward Bot Running 24/7!")


async def main():
    if not BOT_TOKEN or not OWNER_ID:
        raise ValueError("BOT_TOKEN aur OWNER_ID Render Environment Variables me set karein!")

    await init_db_and_load()

    web_app = web.Application()
    web_app.router.add_get("/", health_check)
    runner = web.AppRunner(web_app)
    await runner.setup()
    port = int(os.environ.get("PORT", 10000))
    await web.TCPSite(runner, "0.0.0.0", port).start()
    logger.info(f"HTTP server listening on {port}")

    app = (
        ApplicationBuilder()
        .token(BOT_TOKEN)
        .concurrent_updates(True)
        .build()
    )

    # Commands
    app.add_handler(CommandHandler(["start", "panel", "help"], cmd_start, filters=filters.ChatType.PRIVATE))
    app.add_handler(CommandHandler("cancel", cmd_cancel, filters=filters.ChatType.PRIVATE))
    app.add_handler(CommandHandler("backup", cmd_backup, filters=filters.ChatType.PRIVATE))
    app.add_handler(CommandHandler("restore", cmd_restore, filters=filters.ChatType.PRIVATE))
    app.add_handler(CommandHandler("id", cmd_id))

    # Inline Buttons & Auto-Discovery
    app.add_handler(CallbackQueryHandler(callback_handler))
    app.add_handler(ChatMemberHandler(on_my_chat_member, ChatMemberHandler.MY_CHAT_MEMBER))

    # Private Interactive Input
    app.add_handler(MessageHandler(filters.ChatType.PRIVATE & ~filters.COMMAND, private_input_handler))

    # Live Database Channel / Group Listener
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
    logger.info("Advanced Auto-Forward Bot Started!")

    try:
        await asyncio.Event().wait()
    finally:
        await app.updater.stop()
        await app.stop()
        await app.shutdown()
        await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())
