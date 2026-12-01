# -*- coding: utf-8 -*-
"""Sizning video-qidirish botingiz (aiogram 3 + FastAPI webhook).

Saqlangan handler'lar: /start, /add, /delete, /foydalanuvchilar,
kod bo'yicha qidirish, obuna tekshirish, del_ tugmasi.
Qo'shilgani: /jadval (avtomatik yangilanadi), mv: tugmasi, tezlashtirish.
"""

import asyncio
import html
import json
import logging
import os
import time
from contextlib import asynccontextmanager

import aiosqlite
from aiogram import Bot, Dispatcher, F
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ChatMemberStatus, ParseMode
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError
from aiogram.filters import Command, CommandStart, StateFilter
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import (
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
    Update,
)
from fastapi import FastAPI, Request, Response

logging.basicConfig(
    format="%(asctime)s | %(levelname)s | %(message)s", level=logging.INFO
)
log = logging.getLogger("moviebot")

# ===================== SOZLAMALAR (.env dan o'qiladi) =====================
BOT_TOKEN = os.environ.get("BOT_TOKEN")
if not BOT_TOKEN:
    raise RuntimeError("BOT_TOKEN muhit o'zgaruvchisi topilmadi!")

ADMIN_IDS = {
    int(x) for x in os.getenv("ADMIN_IDS", "1853625").split(",") if x.strip()
}
CHANNEL_ID = os.getenv("CHANNEL_ID", "")
CHANNEL_URL = os.getenv("CHANNEL_URL", "https://t.me/")
DB_PATH = os.getenv("DB_PATH", "bot.db")
WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET", "change-me")
WEBHOOK_PATH = f"/webhook/{WEBHOOK_SECRET}"
_RENDER_URL = os.getenv("RENDER_EXTERNAL_URL", "").rstrip("/")
WEBHOOK_URL = os.getenv("WEBHOOK_URL") or (
    f"{_RENDER_URL}{WEBHOOK_PATH}"
    if _RENDER_URL
    else f"https://{os.getenv('HOST_DOMAIN', 'example.onrender.com')}{WEBHOOK_PATH}"
)
SUB_TTL = int(os.getenv("SUB_TTL", "300"))  # obuna kashi (sekund)

bot = Bot(token=BOT_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
dp = Dispatcher()
db: aiosqlite.Connection | None = None

# ===================== BAZA =====================
async def init_db() -> None:
    global db
    db = await aiosqlite.connect(DB_PATH)
    db.row_factory = aiosqlite.Row
    await db.execute("PRAGMA journal_mode=WAL")
    await db.executescript(
        """
        CREATE TABLE IF NOT EXISTS movies (
            code        TEXT PRIMARY KEY,
            file_id     TEXT NOT NULL,
            description TEXT NOT NULL,
            created_at  TEXT DEFAULT CURRENT_TIMESTAMP
        );
        CREATE TABLE IF NOT EXISTS users (
            user_id    INTEGER PRIMARY KEY,
            first_name TEXT,
            username   TEXT,
            seen_at    TEXT DEFAULT CURRENT_TIMESTAMP
        );
        CREATE TABLE IF NOT EXISTS sub_cache (
            user_id    INTEGER PRIMARY KEY,
            checked_at REAL NOT NULL,
            ok         INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS tables (
            chat_id    INTEGER NOT NULL,
            message_id INTEGER NOT NULL,
            PRIMARY KEY (chat_id, message_id)
        );
        """
    )
    await db.commit()
    await migrate_from_json()


async def migrate_from_json() -> None:
    """Eski movie.json / users.json bo'lsa, bazaga ko'chirib olamiz."""
    async with db.execute("SELECT COUNT(*) FROM movies") as cur:
        count = (await cur.fetchone())[0]
    if count == 0 and os.path.exists("movie.json"):
        try:
            with open("movie.json", "r", encoding="utf-8") as f:
                old = json.load(f)
            for code, item in old.items():
                await db.execute(
                    "INSERT OR IGNORE INTO movies(code,file_id,description) VALUES(?,?,?)",
                    (str(code), item.get("file_id", ""), item.get("description", "")),
                )
            await db.commit()
            log.info("movie.json -> bot.db ko'chirildi: %d ta", len(old))
        except Exception as e:
            log.warning("movie.json o'qilmadi: %s", e)

    if os.path.exists("users.json"):
        try:
            with open("users.json", "r", encoding="utf-8") as f:
                old_users = json.load(f)
            for uid, info in old_users.items():
                await db.execute(
                    """INSERT OR IGNORE INTO users(user_id,first_name,username)
                       VALUES(?,?,?)""",
                    (int(uid), info.get("first_name", ""), info.get("username", "")),
                )
            await db.commit()
        except Exception as e:
            log.warning("users.json o'qilmadi: %s", e)


async def save_user(user) -> None:
    await db.execute(
        """INSERT INTO users(user_id,first_name,username,seen_at)
           VALUES(?,?,?,CURRENT_TIMESTAMP)
           ON CONFLICT(user_id) DO UPDATE SET
             first_name=excluded.first_name,
             username=excluded.username,
             seen_at=CURRENT_TIMESTAMP""",
        (user.id, user.first_name or "", f"@{user.username}" if user.username else "Mavjud emas"),
    )
    await db.commit()


async def is_subscribed(user_id: int, force: bool = False) -> bool:
    """Obunani kashlaymiz -> har xabarda Telegram API ga so'rov yo'q."""
    if not CHANNEL_ID or CHANNEL_ID.startswith("kanal"):
        return True
    if not force:
        async with db.execute(
            "SELECT checked_at, ok FROM sub_cache WHERE user_id=?", (user_id,)
        ) as cur:
            row = await cur.fetchone()
        if row and time.time() - row["checked_at"] < SUB_TTL:
            return bool(row["ok"])
    try:
        member = await bot.get_chat_member(chat_id=CHANNEL_ID, user_id=user_id)
        ok = member.status not in (ChatMemberStatus.LEFT, ChatMemberStatus.KICKED)
    except Exception as e:
        log.warning("Obuna tekshirish xatoligi: %s", e)
        return False
    await db.execute(
        """INSERT INTO sub_cache(user_id,checked_at,ok) VALUES(?,?,?)
           ON CONFLICT(user_id) DO UPDATE SET
             checked_at=excluded.checked_at, ok=excluded.ok""",
        (user_id, time.time(), int(ok)),
    )
    await db.commit()
    return ok


# ===================== JADVAL =====================
def short(text: str, n: int = 46) -> str:
    text = " ".join((text or "").split())
    return text if len(text) <= n else text[: n - 1] + "…"


async def build_table(for_admin: bool = False):
    async with db.execute(
        "SELECT code, description FROM movies ORDER BY created_at DESC"
    ) as cur:
        rows = await cur.fetchall()
    if not rows:
        if for_admin:
            return "📺 <b>Video jadvali hozircha bo'sh.</b>\nYangi video: /add", None
        return "📺 <b>Video jadvali hozircha bo'sh.</b>", None

    lines = ["📺 <b>Video jadvali</b> — kod va qisqacha tavsif:\n"]
    buttons = []
    for row in rows:
        code = row["code"]
        lines.append(
            f"• <code>{html.escape(code)}</code> — {html.escape(short(row['description']))}"
        )
        if len(code.encode("utf-8")) <= 60:
            buttons.append(InlineKeyboardButton(text=code, callback_data=f"mv:{code}"))
    text = "\n".join(lines)
    if len(text) > 4000:
        text = text[:3990] + "…"
    markup = InlineKeyboardMarkup(
        inline_keyboard=[buttons[i : i + 3] for i in range(0, len(buttons), 3)]
    )
    return text, markup


async def remember_table(chat_id: int, message_id: int) -> None:
    await db.execute(
        "INSERT OR REPLACE INTO tables(chat_id,message_id) VALUES(?,?)",
        (chat_id, message_id),
    )
    await db.execute(
        """DELETE FROM tables WHERE rowid NOT IN
           (SELECT rowid FROM tables ORDER BY rowid DESC LIMIT 50)"""
    )
    await db.commit()


async def refresh_tables() -> None:
    """Yangi video qo'shilganda/o'chirilganda barcha jadvallarni yangilaydi."""
    async with db.execute("SELECT chat_id, message_id FROM tables") as cur:
        rows = await cur.fetchall()
    cache = {}
    for row in rows:
        is_admin = int(row["chat_id"]) in ADMIN_IDS
        if is_admin not in cache:
            cache[is_admin] = await build_table(for_admin=is_admin)
        text, markup = cache[is_admin]
        try:
            await bot.edit_message_text(
                chat_id=row["chat_id"],
                message_id=row["message_id"],
                text=text,
                reply_markup=markup,
            )
        except (TelegramBadRequest, TelegramForbiddenError) as e:
            log.debug("Jadvalni tahrirlash mumkin emas: %s", e)
            await db.execute(
                "DELETE FROM tables WHERE chat_id=? AND message_id=?",
                (row["chat_id"], row["message_id"]),
            )
    await db.commit()


async def get_movie(code: str):
    async with db.execute(
        "SELECT file_id, description FROM movies WHERE code=?", (code,)
    ) as cur:
        return await cur.fetchone()


async def send_movie(target, code: str, user_id: int) -> None:
    row = await get_movie(code)
    if not row:
        await target.answer("❌ Bunday kodli video topilmadi. Qayta tekshirib ko'ring.")
        return
    caption = (
        f"📹 <b>Video kodi:</b> {html.escape(code)}\n"
        f"📝 <b>Tavsif:</b> {html.escape(row['description'])}"
    )
    markup = admin_movie_keyboard(code) if user_id in ADMIN_IDS else None
    await target.answer_video(video=row["file_id"], caption=caption, reply_markup=markup)


# ===================== KLAVIATURALAR =====================
channel_keyboard = InlineKeyboardMarkup(
    inline_keyboard=[
        [InlineKeyboardButton(text="📢 Kanalga a'zo bo'lish", url=CHANNEL_URL)],
        [
            InlineKeyboardButton(
                text="✅ Obunani tekshirish", callback_data="check_subscription"
            )
        ],
    ]
)


def admin_movie_keyboard(code: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="🗑 Videoni o'chirish", callback_data=f"del_{code}"
                )
            ]
        ]
    )


# ===================== FSM =====================
class Movie(StatesGroup):
    video = State()
    code = State()
    description = State()


class DeleteMovie(StatesGroup):
    code = State()


class Broadcast(StatesGroup):
    message = State()


# ===================== HANDLER'LAR =====================
@dp.message(CommandStart())
async def start(message: Message):
    await save_user(message.from_user)
    if message.from_user.id in ADMIN_IDS:
        await message.answer(
            "👋 <b>Salom admin!</b>\n\n"
            "• /add — yangi video qo'shish\n"
            "• /delete — videoni o'chirish\n"
            "• /jadval — video ro'yxati\n"
            "• /foydalanuvchilar — foydalanuvchilar soni va ro'yxati\n"
            "• /stats — statistika\n"
            "• /broadcast — hammaga xabar yuborish\n"
            "• /admin — admin panel\n"
            "• /cancel — amaldagi jarayonni bekor qilish"
        )
        return
    user = message.from_user.first_name or "do'stim"
    if await is_subscribed(message.from_user.id):
        await message.answer(
            f"Hurmatli {user}, botga xush kelibsiz!\n"
            "Video kodini yuboring yoki /jadval orqali ro'yxatni ko'ring."
        )
    else:
        await message.answer(
            f"Hurmatli {user}, botdan foydalanish uchun kanalimizga obuna bo'ling:",
            reply_markup=channel_keyboard,
        )


@dp.message(Command("jadval"))
async def jadval(message: Message):
    is_admin = message.from_user.id in ADMIN_IDS
    text, markup = await build_table(for_admin=is_admin)
    sent = await message.answer(text, reply_markup=markup)
    await remember_table(message.chat.id, sent.message_id)


@dp.message(StateFilter(None), F.text, ~F.text.startswith("/"))
async def find_movie(message: Message):
    await save_user(message.from_user)
    code = message.text.strip()
    if not code:
        return

    if message.from_user.id not in ADMIN_IDS:
        if not await is_subscribed(message.from_user.id):
            await message.answer(
                "❌ Botdan foydalanish uchun avval kanalga obuna bo'ling!",
                reply_markup=channel_keyboard,
            )
            return
    await send_movie(message, code, message.from_user.id)


@dp.callback_query(F.data == "check_subscription")
async def check_sub_btn(callback: CallbackQuery):
    await save_user(callback.from_user)
    if await is_subscribed(callback.from_user.id, force=True):
        await callback.message.delete()
        await callback.message.answer(
            "✅ Obuna tasdiqlandi! Endi video kodini yuborishingiz mumkin."
        )
    else:
        await callback.answer("❌ Siz hali kanalga obuna bo'lmadingiz!", show_alert=True)


@dp.callback_query(F.data.startswith("mv:"))
async def movie_from_table(callback: CallbackQuery):
    await save_user(callback.from_user)
    code = callback.data.split(":", 1)[1]
    if callback.from_user.id not in ADMIN_IDS:
        if not await is_subscribed(callback.from_user.id):
            await callback.answer(
                "❌ Avval kanalga obuna bo'ling!", show_alert=True
            )
            return
    await callback.answer()
    await send_movie(callback.message, code, callback.from_user.id)


@dp.message(Command("cancel"))
async def cancel_cmd(message: Message, state: FSMContext):
    if await state.get_state() is None:
        await message.answer("Bekor qilinadigan jarayon yo'q.")
        return
    await state.clear()
    await message.answer("✅ Jarayon bekor qilindi.")


@dp.message(Command("admin"))
async def admin_panel(message: Message):
    if message.from_user.id not in ADMIN_IDS:
        return
    await message.answer(
        "🛠 <b>Admin panel</b>\n\n"
        "• /add — yangi video qo'shish\n"
        "• /delete — kod bo'yicha o'chirish\n"
        "• /jadval — ro'yxat\n"
        "• /stats — statistika\n"
        "• /broadcast — hammaga xabar\n"
        "• /foydalanuvchilar — foydalanuvchilar\n"
        "• /cancel — bekor qilish"
    )


@dp.message(Command("stats"))
async def stats_cmd(message: Message):
    if message.from_user.id not in ADMIN_IDS:
        return
    async with db.execute("SELECT COUNT(*) FROM movies") as cur:
        movies = (await cur.fetchone())[0]
    async with db.execute("SELECT COUNT(*) FROM users") as cur:
        users = (await cur.fetchone())[0]
    async with db.execute(
        "SELECT code, description, created_at FROM movies ORDER BY created_at DESC LIMIT 5"
    ) as cur:
        recent = await cur.fetchall()
    lines = [
        "📊 <b>Statistika</b>\n",
        f"🎬 Videolar: <b>{movies}</b>",
        f"👥 Foydalanuvchilar: <b>{users}</b>",
    ]
    if recent:
        lines.append("\n<b>So'nggi videolar:</b>")
        for r in recent:
            lines.append(
                f"• <code>{html.escape(r['code'])}</code> — {html.escape(short(r['description']))}"
            )
    await message.answer("\n".join(lines))
@dp.message(Command("broadcast"))
async def broadcast_start(message: Message, state: FSMContext):
    if message.from_user.id not in ADMIN_IDS:
        return
    await state.set_state(Broadcast.message)
    await message.answer(
        "📣 Hammaga yuboriladigan xabarni yuboring (matn, rasm, video ham bo'ladi).\n"
        "Bekor qilish: /cancel"
    )


@dp.message(Broadcast.message)
async def broadcast_send(message: Message, state: FSMContext):
    if message.from_user.id not in ADMIN_IDS:
        await state.clear()
        return
    await state.clear()
    async with db.execute("SELECT user_id FROM users") as cur:
        rows = await cur.fetchall()
    ok = 0
    fail = 0
    for r in rows:
        try:
            await bot.copy_message(
                chat_id=r["user_id"],
                from_chat_id=message.chat.id,
                message_id=message.message_id,
            )
            ok += 1
            await asyncio.sleep(0.05)
        except Exception:
            fail += 1
    await message.answer(f"📣 Yuborildi: <b>{ok}</b>\n⚠️ Xatolik: <b>{fail}</b>")


@dp.message(Command("foydalanuvchilar"))
async def get_users_list(message: Message):
    if message.from_user.id not in ADMIN_IDS:
        return
    async with db.execute(
        "SELECT user_id, first_name, username FROM users ORDER BY seen_at DESC"
    ) as cur:
        rows = await cur.fetchall()
    if not rows:
        await message.answer("📁 Botdan hali hech kim foydalanmadi.")
        return
    text = f"👥 <b>Jami foydalanuvchilar:</b> {len(rows)} ta\n\n"
    for r in rows:
        text += f"🆔 <code>{r['user_id']}</code> | {html.escape(r['first_name'] or '')} ({html.escape(r['username'] or '')})\n"
    for i in range(0, len(text), 4000):
        await message.answer(text[i : i + 4000])


@dp.message(Command("add"))
async def add(message: Message, state: FSMContext):
    if message.from_user.id in ADMIN_IDS:
        await message.answer("1. Videoni jo'nating:")
        await state.set_state(Movie.video)
    else:
        await message.answer("❌ Siz admin emassiz!")


@dp.message(Movie.video)
async def video(message: Message, state: FSMContext):
    if not message.video:
        await message.answer("⚠️ Iltimos, faqat video fayl yuboring!")
        return
    await state.update_data(movie=message.video.file_id)
    await message.answer("2. Video kodini jo'nating:")
    await state.set_state(Movie.code)


@dp.message(Movie.code)
async def code(message: Message, state: FSMContext):
    code_value = (message.text or "").strip()
    if not code_value:
        await message.answer("⚠️ Kod bo'sh bo'lishi mumkin emas. Qayta yuboring:")
        return
    if await get_movie(code_value):
        await message.answer(
            f"⚠️ <b>{html.escape(code_value)}</b> kodli video allaqachon bor. "
            "Boshqa kod yuboring (ustiga yozish uchun avval /delete qiling)."
        )
        return
    await state.update_data(code=code_value)
    await message.answer("3. Video izohini (qisqacha tavsif) jo'nating:")
    await state.set_state(Movie.description)


@dp.message(Movie.description)
async def description(message: Message, state: FSMContext):
    malumot = await state.get_data()
    desc = message.text or ""
    await db.execute(
        "INSERT OR REPLACE INTO movies(code,file_id,description) VALUES(?,?,?)",
        (malumot["code"], malumot["movie"], desc),
    )
    await db.commit()
    await state.clear()
    await message.answer(
        f"✅ Video saqlandi!\n📹 Kod: <b>{html.escape(malumot['code'])}</b>\n"
        "📺 Jadval avtomatik yangilandi."
    )
    await refresh_tables()


@dp.message(Command("delete"))
async def delete_movie_start(message: Message, state: FSMContext):
    if message.from_user.id in ADMIN_IDS:
        await message.answer("O'chirmoqchi bo'lgan video kodini yuboring:")
        await state.set_state(DeleteMovie.code)
    else:
        await message.answer("❌ Siz admin emassiz!")


@dp.message(DeleteMovie.code)
async def delete_movie_process(message: Message, state: FSMContext):
    code_value = (message.text or "").strip()
    await db.execute("DELETE FROM movies WHERE code=?", (code_value,))
    await db.commit()
    await state.clear()
    await message.answer(
        f"🗑 <b>{html.escape(code_value)}</b> kodli video o'chirildi!",
        reply_markup=None,
    )
    await refresh_tables()


@dp.callback_query(F.data.startswith("del_"))
async def delete_movie_callback(callback: CallbackQuery):
    if callback.from_user.id not in ADMIN_IDS:
        await callback.answer("❌ Siz admin emassiz!", show_alert=True)
        return
    code_value = callback.data.split("_", 1)[1]
    await db.execute("DELETE FROM movies WHERE code=?", (code_value,))
    await db.commit()
    await callback.message.delete()
    await callback.answer(f"🗑 {code_value} kodli video o'chirildi!", show_alert=True)
    await refresh_tables()


# ===================== SERVER =====================
@asynccontextmanager
async def lifespan(app: FastAPI):
    await init_db()
    info = await bot.get_webhook_info()
    if info.url != WEBHOOK_URL:
        await bot.set_webhook(url=WEBHOOK_URL, drop_pending_updates=True)
        log.info("Webhook o'rnatildi: %s", WEBHOOK_URL)
    else:
        log.info("Webhook allaqachon to'g'ri: %s", info.url)
    yield
    log.info("Bot to'xtatilmoqda (webhook o'chirilmaydi)...")
    await db.close()


app = FastAPI(lifespan=lifespan)


@app.get("/")
async def health():
    return {"status": "ok"}


@app.post(WEBHOOK_PATH)
async def bot_webhook(request: Request):
    data = await request.json()
    update = Update.model_validate(data, context={"bot": bot})
    await dp.feed_update(bot, update)
    return Response(status_code=200)
