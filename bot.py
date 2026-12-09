import os, json, time, secrets, asyncio, logging
from urllib.parse import urlsplit, urlunsplit
import asyncpg
from aiohttp import web, ClientSession
from aiogram import Bot, Dispatcher, F
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramRetryAfter
from aiogram.filters import CommandStart, Command, CommandObject
from aiogram.types import (Message, CallbackQuery, InlineKeyboardMarkup,
                           InlineKeyboardButton, LinkPreviewOptions)

logging.basicConfig(level=logging.INFO)

TOKEN = os.environ["BOT_TOKEN"]
BASE_URL = os.environ.get("RENDER_EXTERNAL_URL", "").rstrip("/")
PORT = int(os.environ.get("PORT", 10000))
TTL = 600  # 10 минут
COOLDOWN = 1800  # 1 ссылка на человека на каждый ресурс раз в 30 минут (админы без лимита)

# Админы (Telegram ID через запятую). Свой ID: команда /id
ADMINS = {int(x) for x in os.environ.get("ADMIN_IDS", "").split(",") if x.strip()}
# Приватный канал/группа, где бот — админ. Там в закреплённом сообщении
# хранится список ресурсов (на бесплатном Render файлы стираются при перезапуске).
STORAGE_ID = os.environ.get("STORAGE_CHAT_ID", "").strip()
# Postgres (например Neon) для списка пользователей, которым можно делать рассылку
DB_URL = os.environ.get("DATABASE_URL", "").strip()

# Стартовый список, пока в хранилище пусто. Дальше правится командами админа.
DEFAULTS = [
    {"title": "💬 Чат", "type": "chat", "value": -1001234567890},
    {"title": "🌐 Сайт", "type": "url", "value": "https://example.com"},
]

bot = Bot(TOKEN)
dp = Dispatcher()
resources: list = []
store_msg_id = None
tokens = {}  # token -> (url, expires_at)
last_req = {}  # (user_id, ресурс) -> время последней выданной ссылки
bg = set()
NO_PREVIEW = LinkPreviewOptions(is_disabled=True)


def spawn(coro):
    t = asyncio.create_task(coro)
    bg.add(t)
    t.add_done_callback(bg.discard)


# ---------- хранилище ----------
storage_ready = False
storage_state = "не проверено"


async def save() -> bool:
    """Пишет список в закреплённое сообщение. False — не получилось."""
    global store_msg_id
    if not (STORAGE_ID and storage_ready):
        return False
    chat = int(STORAGE_ID)
    text = json.dumps(resources, ensure_ascii=False)
    try:
        if store_msg_id:
            try:
                await bot.edit_message_text(text, chat_id=chat, message_id=store_msg_id)
                return True
            except TelegramBadRequest as e:
                if "not modified" in str(e):
                    return True
                logging.warning("edit failed: %s", e)
        msg = await bot.send_message(chat, text)
        try:
            await bot.pin_chat_message(chat, msg.message_id, disable_notification=True)
        except Exception:
            try:
                await bot.delete_message(chat, msg.message_id)
            except Exception:
                pass
            raise
        store_msg_id = msg.message_id
        return True
    except Exception as e:
        logging.warning("save failed: %s", e)
        return False


async def load():
    global resources, store_msg_id, storage_ready, storage_state
    if not STORAGE_ID:
        resources = list(DEFAULTS)
        storage_state = "STORAGE_CHAT_ID не задан, правки не сохраняются"
        return
    last = None
    for _ in range(5):
        try:
            pm = (await bot.get_chat(int(STORAGE_ID))).pinned_message
            if pm and pm.text:
                resources = json.loads(pm.text)
                store_msg_id = pm.message_id
                storage_ready = True
                storage_state = f"ок, ресурсов: {len(resources)}"
                return
            # хранилище доступно, но данных ещё нет: первый запуск
            resources = list(DEFAULTS)
            storage_ready = True
            ok = await save()
            storage_state = ("первый запуск, список создан" if ok else
                             "не удалось закрепить сообщение, проверьте права бота в канале")
            return
        except Exception as e:
            last = e
            await asyncio.sleep(3)
    # Хранилище не прочиталось: список из DEFAULTS только в памяти,
    # в хранилище ничего не пишем, чтобы не затереть сохранённое.
    resources = list(DEFAULTS)
    storage_ready = False
    storage_state = f"хранилище недоступно: {last}"
    logging.warning(storage_state)


async def persist(m: Message):
    if not await save():
        await m.answer("⚠️ Не сохранилось в хранилище, после перезапуска изменения пропадут. "
                       "Статус: /storage")


# ---------- база пользователей (для рассылки) ----------
pool = None
db_state = "не подключена"
mem_users = set()


async def db_init():
    global pool, db_state
    if not DB_URL:
        return
    try:
        u = urlsplit(DB_URL)
        dsn = urlunsplit((u.scheme, u.netloc, u.path, "", ""))  # без ?sslmode=… и т.п.
        pool = await asyncpg.create_pool(
            dsn, ssl="require", min_size=0, max_size=3,
            statement_cache_size=0, command_timeout=30,
        )
        await pool.execute(
            "CREATE TABLE IF NOT EXISTS linkbot_users ("
            "user_id BIGINT PRIMARY KEY, joined TIMESTAMPTZ DEFAULT now())"
        )
        db_state = "ок"
    except Exception as e:
        pool = None
        db_state = f"ошибка: {e}"
        logging.warning("db init failed: %s", e)


async def add_user(uid: int):
    if uid in mem_users:
        return
    mem_users.add(uid)
    if pool:
        try:
            await pool.execute(
                "INSERT INTO linkbot_users(user_id) VALUES($1) ON CONFLICT DO NOTHING", uid)
        except Exception as e:
            logging.warning("add_user failed: %s", e)


async def remove_user(uid: int):
    mem_users.discard(uid)
    if pool:
        try:
            await pool.execute("DELETE FROM linkbot_users WHERE user_id=$1", uid)
        except Exception as e:
            logging.warning("remove_user failed: %s", e)


async def all_users() -> list:
    if pool:
        try:
            rows = await pool.fetch("SELECT user_id FROM linkbot_users")
            return [r["user_id"] for r in rows]
        except Exception as e:
            logging.warning("all_users failed: %s", e)
    return list(mem_users)


# ---------- пользователи ----------
def menu_kb():
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=r["title"], callback_data=f"get:{i}")]
        for i, r in enumerate(resources)
    ])


async def delete_later(msg: Message):
    await asyncio.sleep(TTL)
    try:
        await msg.delete()
    except Exception:
        pass


@dp.message(Command("id"))
async def my_id(m: Message):
    await m.answer(f"Твой ID: {m.from_user.id}")


@dp.message(CommandStart())
async def start(m: Message):
    if m.chat.type == "private":
        await add_user(m.from_user.id)
    if not resources:
        return await m.answer("Ресурсов пока нет.")
    await m.answer("Выбери ресурс. Ссылка живёт 10 минут.", reply_markup=menu_kb())


@dp.callback_query(F.data.startswith("get:"))
async def get_link(c: CallbackQuery):
    try:
        r = resources[int(c.data[4:])]
    except (ValueError, IndexError):
        return await c.answer("Список обновился, нажми /start", show_alert=True)
    uid = c.from_user.id
    key = (uid, str(r["value"]))
    if uid not in ADMINS:
        left = last_req.get(key, 0) + COOLDOWN - time.time()
        if left > 0:
            return await c.answer(
                f"Эту ссылку можно взять снова через {int(left // 60) + 1} мин.",
                show_alert=True,
            )
        last_req[key] = time.time()
    if r["type"] == "chat":
        try:
            link = await bot.create_chat_invite_link(
                int(r["value"]), expire_date=int(time.time()) + TTL, member_limit=1
            )
        except TelegramBadRequest as e:
            logging.warning("invite failed: %s", e)
            last_req.pop(key, None)
            return await c.answer("Не удалось создать ссылку", show_alert=True)
        url = link.invite_link
    elif r["type"] == "tmp" and BASE_URL:
        t = secrets.token_urlsafe(16)
        tokens[t] = (r["value"], time.time() + TTL)
        url = f"{BASE_URL}/go/{t}"
    else:
        url = r["value"]
    if r["type"] == "chat" or (r["type"] == "tmp" and BASE_URL):
        note = "⏳ Действует 10 минут, потом сообщение удалится"
    else:
        note = "⏳ Сообщение удалится через 10 минут"
    sent = await c.message.answer(
        f"{r['title']}\n{url}\n{note}",
        link_preview_options=NO_PREVIEW,
    )
    spawn(delete_later(sent))
    await c.answer()


# ---------- админ ----------
HELP = (
    "Команды админа:\n"
    "/add Название | chat | -100123…  (ID чата, бот там админ)\n"
    "/add Название | url | https://…  (ссылка как есть)\n"
    "/add Название | tmp | https://…  (через бота, 10 минут)\n"
    "/edit N | Название | тип | значение\n"
    "/del N\n"
    "/admin — список и кнопки удаления\n"
    "/storage — статус хранилища\n"
    "/users — число пользователей бота\n"
    "/broadcast — рассылка (ответом на сообщение или /broadcast текст)"
)


def is_admin(m) -> bool:
    return m.from_user.id in ADMINS


def parse_item(parts):
    title, typ, val = [p.strip() for p in parts]
    if not title or typ not in ("chat", "url", "tmp"):
        raise ValueError
    if typ == "chat":
        val = int(val)
    elif not val.startswith("http"):
        raise ValueError
    return {"title": title, "type": typ, "value": val}


def admin_view():
    lines = [f"{i+1}. {r['title']} — {r['type']}: {r['value']}" for i, r in enumerate(resources)]
    text = ("Ресурсы:\n" + "\n".join(lines) if lines else "Список пуст.") + "\n\n" + HELP
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=f"🗑 {i+1}. {r['title']}", callback_data=f"del:{i}")]
        for i, r in enumerate(resources)
    ])
    return text, kb


@dp.message(Command("admin"))
async def admin(m: Message):
    if not is_admin(m):
        return await m.answer("Нет прав.")
    text, kb = admin_view()
    await m.answer(text, reply_markup=kb, link_preview_options=NO_PREVIEW)


@dp.message(Command("storage"))
async def storage_cmd(m: Message):
    if not is_admin(m):
        return await m.answer("Нет прав.")
    await m.answer(f"Хранилище: {storage_state}\nРесурсов в памяти: {len(resources)}")


@dp.message(Command("users"))
async def users_cmd(m: Message):
    if not is_admin(m):
        return await m.answer("Нет прав.")
    n = len(await all_users())
    note = "" if pool else "\n⚠️ База не подключена: список пропадёт при перезапуске."
    await m.answer(f"Пользователей: {n}{note}")


pending = {}  # admin_id -> задание рассылки


@dp.message(Command("broadcast"))
async def broadcast(m: Message, command: CommandObject):
    if not is_admin(m):
        return await m.answer("Нет прав.")
    src = m.reply_to_message
    text = (command.args or "").strip()
    if not src and not text:
        return await m.answer(
            "Ответьте командой /broadcast на нужное сообщение (сохранятся формат и медиа) "
            "или напишите /broadcast Текст")
    n = len(await all_users())
    pending[m.from_user.id] = (src.chat.id, src.message_id) if src else text
    kb = InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text=f"✅ Отправить ({n})", callback_data="bc:yes"),
        InlineKeyboardButton(text="✖️ Отмена", callback_data="bc:no"),
    ]])
    await m.answer(f"Разослать это сообщение {n} пользователям?", reply_markup=kb)


async def send_one(uid: int, job) -> str:
    for _ in range(3):
        try:
            if isinstance(job, tuple):
                await bot.copy_message(uid, job[0], job[1])
            else:
                await bot.send_message(uid, job)
            return "ok"
        except TelegramRetryAfter as e:
            await asyncio.sleep(e.retry_after + 1)
        except TelegramForbiddenError:
            await remove_user(uid)
            return "blocked"
        except Exception as e:
            logging.warning("send to %s failed: %s", uid, e)
            return "fail"
    return "fail"


@dp.callback_query(F.data.startswith("bc:"))
async def bc_confirm(c: CallbackQuery):
    if c.from_user.id not in ADMINS:
        return await c.answer("Нет прав", show_alert=True)
    job = pending.pop(c.from_user.id, None)
    if c.data == "bc:no":
        await c.message.edit_text("Рассылка отменена.")
        return await c.answer()
    if job is None:
        await c.message.edit_text("Задание устарело, начните заново: /broadcast")
        return await c.answer()
    await c.answer()
    users = await all_users()
    await c.message.edit_text(f"Рассылка запущена: 0/{len(users)}")
    stats = {"ok": 0, "blocked": 0, "fail": 0}
    for i, uid in enumerate(users, 1):
        stats[await send_one(uid, job)] += 1
        await asyncio.sleep(0.05)  # ~20 сообщений в секунду, в пределах лимитов Telegram
        if i % 100 == 0:
            try:
                await c.message.edit_text(f"Рассылка: {i}/{len(users)}")
            except Exception:
                pass
    await c.message.edit_text(
        f"Готово. Доставлено: {stats['ok']}, заблокировали бота: {stats['blocked']}, "
        f"ошибок: {stats['fail']}")


@dp.message(Command("add"))
async def add(m: Message, command: CommandObject):
    if not is_admin(m):
        return await m.answer("Нет прав.")
    try:
        item = parse_item((command.args or "").split("|"))
    except ValueError:
        return await m.answer("Формат: /add Название | chat или url | значение")
    resources.append(item)
    await persist(m)
    await m.answer(f"Добавлено: {item['title']}")


@dp.message(Command("edit"))
async def edit(m: Message, command: CommandObject):
    if not is_admin(m):
        return await m.answer("Нет прав.")
    try:
        n, *rest = (command.args or "").split("|")
        idx = int(n) - 1
        if idx < 0:
            raise IndexError
        old = resources[idx]
        resources[idx] = parse_item(rest)
    except (ValueError, IndexError):
        return await m.answer("Формат: /edit N | Название | chat или url | значение")
    await persist(m)
    await m.answer(f"Изменено: {resources[idx]['title']}")


@dp.message(Command("del"))
async def delete(m: Message, command: CommandObject):
    if not is_admin(m):
        return await m.answer("Нет прав.")
    try:
        idx = int(command.args) - 1
        if idx < 0:
            raise IndexError
        r = resources.pop(idx)
    except (TypeError, ValueError, IndexError):
        return await m.answer("Формат: /del N")
    await persist(m)
    await m.answer(f"Удалено: {r['title']}")


@dp.callback_query(F.data.startswith("del:"))
async def del_btn(c: CallbackQuery):
    if c.from_user.id not in ADMINS:
        return await c.answer("Нет прав", show_alert=True)
    try:
        resources.pop(int(c.data[4:]))
    except (ValueError, IndexError):
        return await c.answer("Список уже изменился")
    await persist(c.message)
    text, kb = admin_view()
    await c.message.edit_text(text, reply_markup=kb, link_preview_options=NO_PREVIEW)
    await c.answer("Удалено")


# ---------- веб-часть и автопинг ----------
async def go(req: web.Request):
    item = tokens.get(req.match_info["t"])
    if not item or item[1] < time.time():
        return web.Response(text="Ссылка истекла", status=410)
    raise web.HTTPFound(item[0])


async def health(_):
    return web.Response(text="ok")


async def keepalive():
    async with ClientSession() as s:
        while True:
            await asyncio.sleep(480)
            if BASE_URL:
                try:
                    await s.get(f"{BASE_URL}/health")
                except Exception as e:
                    logging.warning("ping failed: %s", e)
            now = time.time()
            for k in [k for k, v in tokens.items() if v[1] < now]:
                tokens.pop(k, None)
            for u in [u for u, t in last_req.items() if t + COOLDOWN < now]:
                last_req.pop(u, None)


async def main():
    if BASE_URL:  # веб-часть нужна только на Render (автопинг и tmp-ссылки)
        app = web.Application()
        app.add_routes([web.get("/health", health), web.get("/go/{t}", go)])
        runner = web.AppRunner(app)
        await runner.setup()
        await web.TCPSite(runner, "0.0.0.0", PORT).start()
    spawn(keepalive())
    await db_init()
    await load()
    for a in ADMINS:
        try:
            await bot.send_message(
                a, f"🔄 Бот запущен. Ресурсов: {len(resources)}. Хранилище: {storage_state}. База: {db_state}")
        except Exception:
            pass
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())
