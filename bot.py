import asyncio
import logging
import sqlite3
import aiohttp
import os
import sys
from itertools import cycle
from telegram import (
    Update, ReplyKeyboardMarkup,
    InlineKeyboardButton, InlineKeyboardMarkup
)
from telegram.ext import (
    Application, CommandHandler, MessageHandler,
    CallbackQueryHandler, ContextTypes, filters
)

# ───────── CONFIGURATION ─────────
BOT_TOKEN  = "AAHNBssRy1hLgMGI95ZHW72OaocLGdu38OA"
API_NAME   = "A14873082"
API_KEY    = "eXV5KzJmRmZuMWNwN21QelVqaXFxZz09"

PROJECT_ID  = "0257"
SERIAL      = "2"
NOBLACK     = "0"

BASE_URL = "https://api.durianrcs.com/out/ext_api"

PARALLEL_LIMIT = 1
OWNER_ID =8685209130
DB_PATH = os.path.join(os.path.expanduser("~"), "bot_settings.db")

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

user_state: dict = {}

# ─────────────────────────────────────────────
#  DATABASE
# ─────────────────────────────────────────────

def init_db():
    con = sqlite3.connect(DB_PATH)
    cur = con.cursor()
    cur.execute("CREATE TABLE IF NOT EXISTS allowed_users (user_id INTEGER PRIMARY KEY)")
    cur.execute("CREATE TABLE IF NOT EXISTS user_settings (user_id INTEGER PRIMARY KEY, selected_countries TEXT DEFAULT '')")
    try:
        cur.execute("ALTER TABLE user_settings ADD COLUMN delay_enabled INTEGER DEFAULT 0")
    except sqlite3.OperationalError:
        pass
    try:
        cur.execute("ALTER TABLE user_settings ADD COLUMN delay_seconds REAL DEFAULT 0.5")
    except sqlite3.OperationalError:
        pass
    try:
        cur.execute("ALTER TABLE user_settings ADD COLUMN parallel_limit INTEGER DEFAULT 1")
    except sqlite3.OperationalError:
        pass
    cur.execute("INSERT OR IGNORE INTO allowed_users (user_id) VALUES (?)", (OWNER_ID,))
    con.commit()
    con.close()

def db_is_allowed(uid):
    con = sqlite3.connect(DB_PATH)
    res = con.execute("SELECT 1 FROM allowed_users WHERE user_id = ?", (uid,)).fetchone()
    con.close()
    return res is not None

def db_add_user(uid):
    con = sqlite3.connect(DB_PATH)
    try:
        con.execute("INSERT INTO allowed_users (user_id) VALUES (?)", (uid,))
        con.commit()
        return True
    except sqlite3.IntegrityError:
        return False
    finally:
        con.close()

def db_remove_user(uid):
    con = sqlite3.connect(DB_PATH)
    cur = con.execute("DELETE FROM allowed_users WHERE user_id = ?", (uid,))
    con.commit()
    affected = cur.rowcount
    con.close()
    return affected > 0

def db_save_countries(uid, codes):
    con = sqlite3.connect(DB_PATH)
    con.execute("UPDATE user_settings SET selected_countries = ? WHERE user_id = ?",
                (",".join(sorted(codes)), uid))
    if con.total_changes == 0:
        con.execute("INSERT INTO user_settings (user_id, selected_countries) VALUES (?, ?)",
                    (uid, ",".join(sorted(codes))))
    con.commit()
    con.close()

def db_load_countries(uid):
    con = sqlite3.connect(DB_PATH)
    row = con.execute("SELECT selected_countries, delay_enabled, delay_seconds, parallel_limit FROM user_settings WHERE user_id = ?", (uid,)).fetchone()
    con.close()
    if row:
        countries = set(c for c in row[0].split(",") if len(c) == 2 and c.isalpha()) if row[0] else set()
        delay_enabled = bool(row[1])
        delay_seconds = row[2] if row[2] is not None else 0.5
        parallel_limit = row[3] if row[3] is not None else 1
        return countries, delay_enabled, delay_seconds, parallel_limit
    return set(), False, 0.5, 1

def db_save_workers(uid, parallel_limit):
    con = sqlite3.connect(DB_PATH)
    con.execute("UPDATE user_settings SET parallel_limit = ? WHERE user_id = ?", (parallel_limit, uid))
    if con.total_changes == 0:
        con.execute("INSERT INTO user_settings (user_id, parallel_limit) VALUES (?, ?)", (uid, parallel_limit))
    con.commit()
    con.close()

def db_save_delay(uid, enabled, seconds):
    con = sqlite3.connect(DB_PATH)
    con.execute("UPDATE user_settings SET delay_enabled = ?, delay_seconds = ? WHERE user_id = ?",
                (1 if enabled else 0, seconds, uid))
    if con.total_changes == 0:
        con.execute("INSERT INTO user_settings (user_id, delay_enabled, delay_seconds) VALUES (?, ?, ?)",
                    (uid, 1 if enabled else 0, seconds))
    con.commit()
    con.close()

# ─────────────────────────────────────────────
#  STATE HELPERS
# ─────────────────────────────────────────────

def get_state(uid):
    if uid not in user_state:
        countries, delay_enabled, delay_seconds, parallel_limit = db_load_countries(uid)
        user_state[uid] = {
            "selected_countries": countries,
            "stopped": True,
            "awaiting_codes": False,
            "awaiting_delay": False,
            "awaiting_workers": False,
            "chat_id": None,
            "coordinator_task": None,
            "delay_enabled": delay_enabled,
            "delay_seconds": delay_seconds,
            "parallel_limit": parallel_limit,
        }
    return user_state[uid]

def flag(cuy):
    # FIX 8: validate input before doing Unicode arithmetic
    if not cuy.isalpha() or len(cuy) != 2:
        return "🏳"
    return "".join(chr(0x1F1E0 + ord(c) - ord('a')) for c in cuy.lower())

async def api_get(session, endpoint, params):
    p = {"name": API_NAME, "ApiKey": API_KEY}
    p.update(params)
    try:
        async with session.get(f"{BASE_URL}/{endpoint}", params=p, timeout=10) as r:
            resp = await r.json(content_type=None)
            logger.info(f"API [{endpoint}] response: code={resp.get('code')}, msg={resp.get('msg')}, data={resp.get('data')}")
            return resp
    except Exception as e:
        logger.warning(f"API error {endpoint}: {e}")
        return {"code": 999, "msg": "Network error"}

# ─────────────────────────────────────────────
#  WORKER SYSTEM
# ─────────────────────────────────────────────

async def continuous_loop(uid, ctx):
    state = get_state(uid)
    countries = list(state["selected_countries"])
    if not countries:
        await ctx.bot.send_message(state["chat_id"], "❌ No countries selected!")
        # FIX 3: mark stopped so the user can start again without "already running" error
        state["stopped"] = True
        return

    workers = []
    async with aiohttp.ClientSession() as shared_session:
        for _ in range(state["parallel_limit"]):
            country_cycle = cycle(countries)
            task = asyncio.create_task(worker(uid, ctx, shared_session, country_cycle))
            workers.append(task)

        try:
            await asyncio.gather(*workers, return_exceptions=True)
        except asyncio.CancelledError:
            logger.info(f"Worker group cancelled for user {uid}")
        finally:
            for w in workers:
                if not w.done():
                    w.cancel()
            # FIX 3: always reset stopped and clear task reference when loop ends naturally
            state["stopped"] = True
            state["coordinator_task"] = None

async def worker(uid, ctx, session, country_cycle):
    state = get_state(uid)
    while not state["stopped"]:
        country = next(country_cycle)
        try:
            await find_number(uid, ctx, session, country)
        except Exception as e:
            logger.error(f"Worker error for {country}: {e}")
        if state["delay_enabled"]:
            await asyncio.sleep(state["delay_seconds"])

async def find_number(uid, ctx, session, country):
    state = get_state(uid)
    if state["stopped"]:
        return

    params = {
        "cuy": country,
        "pid": PROJECT_ID,
        "num": 1,
        "serial": SERIAL,
        "noblack": NOBLACK
    }
    res = await api_get(session, "getMobile", params)
    if res.get("code") != 200 or state["stopped"]:
        return

    number = str(res.get("data", ""))
    if not number:
        return

    keyboard = InlineKeyboardMarkup([
        [InlineKeyboardButton("📩 Get SMS", callback_data=f"gsms:{number}")],
        [InlineKeyboardButton("🚫 Blacklist", callback_data=f"bl:{number}")]
    ])

    await ctx.bot.send_message(
        state["chat_id"],
        f"{flag(country)} *Number Ready*\n`{number}`\n\n_Press 'Get SMS' once you have sent the code._",
        parse_mode="Markdown",
        reply_markup=keyboard
    )

# ─────────────────────────────────────────────
#  TELEGRAM HANDLERS
# ─────────────────────────────────────────────

async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    if not db_is_allowed(uid):
        return
    state = get_state(uid)
    state["awaiting_delay"] = False
    state["awaiting_workers"] = False
    state["awaiting_codes"] = False
    keyboard = ReplyKeyboardMarkup(
        [
            ["🔍 Search", "🛑 Stop"],
            ["🌍 Countries", "💰 Balance"],
            ["⏱ Delay", "👷 Workers"]
        ],
        resize_keyboard=True
    )
    await update.message.reply_text("👋 SMS Bot Ready", reply_markup=keyboard)

async def show_delay_menu(update: Update, context: ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    if not db_is_allowed(uid):
        return
    state = get_state(uid)
    status = "ON" if state["delay_enabled"] else "OFF"
    text = (
        f"⏱ *Delay Settings*\n"
        f"Status: `{status}`\n"
        f"Delay time: `{state['delay_seconds']} seconds`\n\n"
        f"Choose action:"
    )
    keyboard = InlineKeyboardMarkup([
        [InlineKeyboardButton("✅ Enable", callback_data="delay_on"),
         InlineKeyboardButton("❌ Disable", callback_data="delay_off")],
        [InlineKeyboardButton("⏱ Set Time (0.5s)", callback_data="delay_set_0.5"),
         InlineKeyboardButton("⏱ Set Time (1.0s)", callback_data="delay_set_1.0")],
        [InlineKeyboardButton("⏱ Set Time (2.0s)", callback_data="delay_set_2.0"),
         InlineKeyboardButton("⏱ Custom...", callback_data="delay_custom")]
    ])
    await update.message.reply_text(text, parse_mode="Markdown", reply_markup=keyboard)

async def show_workers_menu(update: Update, context: ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    if not db_is_allowed(uid):
        return
    state = get_state(uid)
    text = (
        f"👷 *Worker Settings*\n"
        f"Current workers: `{state['parallel_limit']}`\n\n"
        f"More workers = faster number hunting, but more API load.\n"
        f"Choose a preset or set a custom value:"
    )
    keyboard = InlineKeyboardMarkup([
        [
            InlineKeyboardButton("1 worker", callback_data="workers_set_1"),
            InlineKeyboardButton("2 workers", callback_data="workers_set_2"),
            InlineKeyboardButton("3 workers", callback_data="workers_set_3"),
        ],
        [
            InlineKeyboardButton("5 workers", callback_data="workers_set_5"),
            InlineKeyboardButton("10 workers", callback_data="workers_set_10"),
            InlineKeyboardButton("✏️ Custom", callback_data="workers_custom"),
        ]
    ])
    await update.message.reply_text(text, parse_mode="Markdown", reply_markup=keyboard)

async def add_user(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id != OWNER_ID:
        await update.message.reply_text("❌ Only the bot owner can add users.")
        return
    try:
        target_id = int(context.args[0])
    except (IndexError, ValueError):
        await update.message.reply_text("❌ Usage: `/adduser 123456789`", parse_mode="Markdown")
        return
    if db_add_user(target_id):
        await update.message.reply_text(f"✅ User `{target_id}` has been added.", parse_mode="Markdown")
    else:
        await update.message.reply_text(f"⚠️ User `{target_id}` is already allowed.", parse_mode="Markdown")

async def remove_user(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id != OWNER_ID:
        await update.message.reply_text("❌ Only the bot owner can remove users.")
        return
    try:
        target_id = int(context.args[0])
    except (IndexError, ValueError):
        await update.message.reply_text("❌ Usage: `/removeuser 123456789`", parse_mode="Markdown")
        return
    if target_id == OWNER_ID:
        await update.message.reply_text("❌ Cannot remove the owner.")
        return
    if db_remove_user(target_id):
        await update.message.reply_text(f"✅ User `{target_id}` has been removed.", parse_mode="Markdown")
    else:
        await update.message.reply_text(f"⚠️ User `{target_id}` was not in the allowed list.", parse_mode="Markdown")

async def handle_text(update: Update, context: ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    if not db_is_allowed(uid):
        return
    state = get_state(uid)
    text = update.message.text

    # Always let menu buttons through — clear any pending awaiting state first
    MENU_BUTTONS = {"🔍 Search", "🛑 Stop", "🌍 Countries", "💰 Balance", "⏱ Delay", "👷 Workers"}
    if text in MENU_BUTTONS:
        state["awaiting_delay"] = False
        state["awaiting_workers"] = False
        state["awaiting_codes"] = False

    # If waiting for custom delay input
    elif state.get("awaiting_delay"):
        try:
            seconds = float(text.strip())
            if seconds < 0:
                raise ValueError
            state["awaiting_delay"] = False
            state["delay_seconds"] = seconds
            await asyncio.to_thread(db_save_delay, uid, state["delay_enabled"], seconds)
            await update.message.reply_text(f"✅ Delay time set to `{seconds} seconds`.", parse_mode="Markdown")
        except (ValueError, TypeError):
            await update.message.reply_text("❌ Invalid number. Please send a positive number (e.g., `0.5`).")
        return

    # If waiting for custom workers input
    elif state.get("awaiting_workers"):
        try:
            n = int(text.strip())
            if n < 1 or n > 20:
                raise ValueError
            state["awaiting_workers"] = False
            state["parallel_limit"] = n
            await asyncio.to_thread(db_save_workers, uid, n)
            await update.message.reply_text(f"✅ Workers set to `{n}`.", parse_mode="Markdown")
        except (ValueError, TypeError):
            await update.message.reply_text("❌ Invalid number. Please send a whole number between 1 and 20.")
        return

    if text == "🔍 Search":
        if not state["selected_countries"]:
            await update.message.reply_text("❌ Please select countries first using '🌍 Countries'.")
            return
        # FIX 5: check coordinator_task directly instead of relying solely on stopped flag
        if state["coordinator_task"] is not None and not state["coordinator_task"].done():
            await update.message.reply_text("⚠️ Search already running. Use '🛑 Stop' first.")
            return

        state["stopped"] = False
        state["chat_id"] = update.message.chat_id
        await update.message.reply_text("🚀 Search started. Workers are hunting for numbers...")
        state["coordinator_task"] = asyncio.create_task(continuous_loop(uid, context))

    elif text == "🛑 Stop":
        state["stopped"] = True
        if state.get("coordinator_task"):
            state["coordinator_task"].cancel()
            try:
                await state["coordinator_task"]
            except asyncio.CancelledError:
                pass
            state["coordinator_task"] = None
        await update.message.reply_text("🛑 Search stopped.")

    elif text == "🌍 Countries":
        state["awaiting_codes"] = True
        current = " ".join(state["selected_countries"])
        await update.message.reply_text(
            f"Current countries: `{current}`\n\n"
            "Send a space‑separated list of **2‑letter country codes** (e.g. `us gb de`).\n"
            "• If a code is **new**, it gets added.\n"
            "• If a code is **already selected**, it gets removed (toggle).\n\n"
            "Any valid ISO 3166-1 alpha-2 code is allowed."
        )

    elif text == "💰 Balance":
        async with aiohttp.ClientSession() as session:
            res = await api_get(session, "getUserInfo", {})
            score = res.get("data", {}).get("score", "N/A")
            await update.message.reply_text(f"💰 Balance: `{score}`", parse_mode="Markdown")

    elif text == "⏱ Delay":
        await show_delay_menu(update, context)

    elif text == "👷 Workers":
        await show_workers_menu(update, context)

    elif state.get("awaiting_codes"):
        state["awaiting_codes"] = False
        current_set = set(state["selected_countries"])
        new_codes = {c.lower() for c in text.split() if len(c) == 2 and c.isalpha()}
        if not new_codes:
            await update.message.reply_text("❌ No valid 2‑letter country codes found. Example: `us de fr`")
            return
        for code in new_codes:
            if code in current_set:
                current_set.remove(code)
            else:
                current_set.add(code)
        state["selected_countries"] = current_set
        await asyncio.to_thread(db_save_countries, uid, current_set)  # FIX 6
        if current_set:
            await update.message.reply_text(f"✅ Updated countries: `{' '.join(sorted(current_set))}`\n(To remove a country, send it again.)")
        else:
            await update.message.reply_text("✅ Country list is now empty. Send codes to add them.")

    else:
        await update.message.reply_text("Use the buttons or type country codes.")

async def callback_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    uid = update.effective_user.id
    if not db_is_allowed(uid):
        return
    state = get_state(uid)
    data = query.data

    if data.startswith("workers_set_"):
        try:
            n = int(data.removeprefix("workers_set_"))
            if n < 1 or n > 20:
                raise ValueError
            state["parallel_limit"] = n
            await asyncio.to_thread(db_save_workers, uid, n)
            await query.edit_message_text(f"✅ Workers set to `{n}`.", parse_mode="Markdown")
        except (ValueError, TypeError):
            await query.edit_message_text("❌ Invalid value.")
    elif data == "workers_custom":
        state["awaiting_workers"] = True
        await query.edit_message_text(
            "Send the number of workers (1–20):",
            parse_mode="Markdown"
        )
    elif data == "delay_on":
        state["delay_enabled"] = True
        await asyncio.to_thread(db_save_delay, uid, True, state["delay_seconds"])  # FIX 6
        await query.edit_message_text(f"✅ Delay *enabled*. Current time: {state['delay_seconds']}s", parse_mode="Markdown")
    elif data == "delay_off":
        state["delay_enabled"] = False
        await asyncio.to_thread(db_save_delay, uid, False, state["delay_seconds"])  # FIX 6
        await query.edit_message_text("✅ Delay *disabled*.", parse_mode="Markdown")
    elif data.startswith("delay_set_"):
        try:
            # FIX 4: use removeprefix instead of fragile split index
            seconds = float(data.removeprefix("delay_set_"))
            state["delay_seconds"] = seconds
            await asyncio.to_thread(db_save_delay, uid, state["delay_enabled"], seconds)  # FIX 6
            await query.edit_message_text(f"✅ Delay time set to `{seconds} seconds`.", parse_mode="Markdown")
        except (ValueError, TypeError):  # FIX 7: specific exceptions only
            await query.edit_message_text("❌ Invalid value.")
    elif data == "delay_custom":
        state["awaiting_codes"] = False
        state["awaiting_delay"] = True
        await query.edit_message_text(
            "Send the delay time in seconds (e.g. `0.3` or `2`):",
            parse_mode="Markdown"
        )

    elif query.data.startswith("gsms:"):
        number = query.data.split(":", 1)[1]
        async with aiohttp.ClientSession() as session:
            resp = await api_get(session, "getMsg", {
                "pn": number,
                "pid": PROJECT_ID,
                "serial": SERIAL
            })
            if resp.get("code") == 200:
                otp = resp.get("data", "????")
                await query.edit_message_text(
                    f"✅ *OTP RECEIVED!*\n`{number}`\nCode: `{otp}`",
                    parse_mode="Markdown"
                )
            elif resp.get("code") == 908:
                await query.answer("⏳ Not received yet. Try again in 15 seconds.", show_alert=True)
            else:
                await query.answer(f"Error: {resp.get('msg', 'Unknown')}", show_alert=True)

    elif query.data.startswith("bl:"):
        number = query.data.split(":", 1)[1]
        async with aiohttp.ClientSession() as session:
            resp = await api_get(session, "addBlack", {
                "pn": number,
                "pid": PROJECT_ID
            })
        if resp.get("code") in (200, 912):
            msg = "🚫 Blacklisted"
        else:
            msg = "🚫 Failed to blacklist"
        await query.edit_message_text(f"{msg}\n`{number}`", parse_mode="Markdown")

# ─────────────────────────────────────────────
#  MAIN
# ─────────────────────────────────────────────

def main():
    init_db()
    app = Application.builder().token(BOT_TOKEN).build()
    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("adduser", add_user))
    app.add_handler(CommandHandler("removeuser", remove_user))
    app.add_handler(CallbackQueryHandler(callback_handler))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_text))
    logger.info(f"Bot running. Database: {DB_PATH}")
    app.run_polling()

if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        logger.info("Bot stopped by user")
    except Exception as e:
        logger.critical(f"FATAL ERROR: {e}", exc_info=True)
        input("Press Enter to close...")
