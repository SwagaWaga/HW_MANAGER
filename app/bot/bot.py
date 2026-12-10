import os
import re
import time
import asyncio
import logging
import html
import base64
from datetime import datetime, date, timedelta
from zoneinfo import ZoneInfo
from typing import Optional, List, Dict, Any, Tuple, Callable, Awaitable
from dotenv import load_dotenv
from aiogram import Bot, Dispatcher, BaseMiddleware, F
from aiogram.filters import CommandStart, Command, CommandObject, ChatMemberUpdatedFilter, JOIN_TRANSITION, LEAVE_TRANSITION
from aiogram.types import (
    Message, CallbackQuery, InlineKeyboardMarkup, InlineKeyboardButton, WebAppInfo,
    ReplyKeyboardMarkup, KeyboardButton, ReplyKeyboardRemove,
    ChatMemberUpdated, FSInputFile, InputMediaPhoto, TelegramObject,
    BotCommandScopeDefault, BotCommandScopeAllPrivateChats,
    BotCommandScopeAllGroupChats, BotCommandScopeAllChatAdministrators
)
try:
    from app.database.db import (
        init_db,
        upsert_user,
        get_user,
        get_task_by_id,
        get_pending_tasks,
        add_task,
        mark_task_done,
        delete_task,
        get_today_tasks,
        get_overdue_tasks,
        delete_all_tasks,
        get_materials_for_task,
        get_all_users,
        get_notification_prefs,
        upsert_notification_prefs,
        get_leaderboard,
        cleanup_old_tasks,
        normalize_time_str,
        parse_custom_times,
        upsert_group_chat,
        get_group_chat,
        get_active_group_chats,
        set_group_reminder,
        get_all_subjects,
        get_class_tasks_for_date,
        get_upcoming_tasks_for_subject,
        touch_user_presence,
        record_analytics_events_batch,
        verify_user_by_phone_hash,
        get_available_classes,
        get_class_moderators,
        set_user_role_and_class,
        create_access_request,
        get_pending_access_request,
        get_access_request_by_id,
        resolve_access_request,
        create_auth_token,
        create_short_login_code,
    )
    from app.database.admin_config import (
        is_admin_identity,
        is_excluded_analytics_identity,
        get_admin_ids,
        is_staff_for_class,
        normalize_nick,
    )
    from app.database.roster_utils import (
        normalize_class_name,
        hash_phone,
        is_phone_hash_configured,
    )
except ImportError:
    from db import (
        init_db,
        upsert_user,
        get_user,
        get_task_by_id,
        get_pending_tasks,
        add_task,
        mark_task_done,
        delete_task,
        get_today_tasks,
        get_overdue_tasks,
        delete_all_tasks,
        get_materials_for_task,
        get_all_users,
        get_notification_prefs,
        upsert_notification_prefs,
        get_leaderboard,
        cleanup_old_tasks,
        normalize_time_str,
        parse_custom_times,
        upsert_group_chat,
        get_group_chat,
        get_active_group_chats,
        set_group_reminder,
        get_all_subjects,
        get_class_tasks_for_date,
        get_upcoming_tasks_for_subject,
        touch_user_presence,
        record_analytics_events_batch,
        verify_user_by_phone_hash,
        get_available_classes,
        get_class_moderators,
        set_user_role_and_class,
        create_access_request,
        get_pending_access_request,
        get_access_request_by_id,
        resolve_access_request,
        create_auth_token,
        create_short_login_code,
    )
    from admin_config import (
        is_admin_identity,
        is_excluded_analytics_identity,
        get_admin_ids,
        is_staff_for_class,
        normalize_nick,
    )
    from roster_utils import (
        normalize_class_name,
        hash_phone,
        is_phone_hash_configured,
    )
from apscheduler.schedulers.asyncio import AsyncIOScheduler

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Loads secret environment variables
load_dotenv()
BOT_TOKEN = os.getenv('BOT_TOKEN')
WEB_APP_URL = (
    os.getenv('WEBAPP_URL')
    or os.getenv('WEB_APP_URL')
    or os.getenv('RENDER_EXTERNAL_URL')
    or (f"https://{os.getenv('RENDER_EXTERNAL_HOSTNAME')}" if os.getenv('RENDER_EXTERNAL_HOSTNAME') else None)
    or ''
).strip().rstrip('/')

# Версия приложения для мгновенного сброса кэша Telegram WebView
APP_VERSION = "2.11.0"
WEB_APP_LAUNCH_URL = f"{WEB_APP_URL}?v={APP_VERSION}" if WEB_APP_URL else ""

TARGET_TZ_NAME = os.getenv("BOT_TIMEZONE", "Asia/Tashkent")
try:
    TARGET_TZ = ZoneInfo(TARGET_TZ_NAME)
except Exception:
    TARGET_TZ = ZoneInfo("Asia/Tashkent")

bot = Bot(token=BOT_TOKEN) if BOT_TOKEN else None
dp = Dispatcher()

# ─────────────────────────────────────────────────────────────
# АНТИ-СПАМ И ЗАЩИТА ОТ ФЛУДА (RATE LIMITING & FLOOD CONTROL)
# ─────────────────────────────────────────────────────────────
class AntiSpamMiddleware(BaseMiddleware):
    """
    Интеллектуальная защита от спама и флуда в личных и групповых чатах:
    1. Ограничение частоты запросов (rate limiting / throttling):
       - В личных чатах: не чаще 1 команды в 1.2 секунды.
       - В групповых чатах: не чаще 1 команды в 2.5 секунды от одного пользователя
         (так как отправка Д/З с карточками и фото требует нескольких сообщений Telegram).
       - Общий флуд-контроль группы: не чаще 1 команды в 1.2 секунды на группу в целом.
    2. Поведение при спаме:
       - Первое превышение частоты: вежливое предупреждение с оставшимся временем ожидания (не чаще 1 раза в 8 секунд).
       - Повторный спам (2-4 раза подряд): ПОЛНЫЙ МОЛЧАЛИВЫЙ СБРОС (silent drop). Бот ничего не отправляет и не тратит лимиты.
       - Злостный спам (>= 5 раз подряд): временная теневая блокировка (shadow ban) на 30 секунд.
    3. Защита от спама по inline-кнопкам (CallbackQuery debounce 0.6 сек).
    4. Автоматическая очистка устаревших записей в памяти.
    """
    def __init__(self):
        super().__init__()
        self.user_stats: Dict[int, Dict[str, Any]] = {}
        self.group_last_time: Dict[int, float] = {}
        self.cb_last_time: Dict[int, float] = {}

    async def __call__(
        self,
        handler: Callable[[TelegramObject, Dict[str, Any]], Awaitable[Any]],
        event: TelegramObject,
        data: Dict[str, Any]
    ) -> Any:
        loop = asyncio.get_event_loop()
        now = loop.time()

        # 1. Защита от спама по кнопкам (CallbackQuery)
        if isinstance(event, CallbackQuery):
            user = event.from_user
            if user:
                last_cb = self.cb_last_time.get(user.id, 0.0)
                if (now - last_cb) < 0.6:
                    try:
                        await event.answer("⏳ Подождите...", show_alert=False)
                    except Exception:
                        pass
                    return
                self.cb_last_time[user.id] = now
            return await handler(event, data)

        # 2. Защита от спама по сообщениям (Message)
        if not isinstance(event, Message):
            return await handler(event, data)

        user = event.from_user
        if not user or user.is_bot:
            return await handler(event, data)

        chat = event.chat
        is_group = chat.type in ("group", "supergroup")
        user_id = user.id

        # В групповых чатах проверяем, направлено ли сообщение боту (команда, упоминание, ответ боту или вопрос о ДЗ).
        # Обычные разговоры одноклассников пропускаем без учёта в спам-фильтре, чтобы они не блокировали команды.
        if is_group:
            raw_text = (event.text or event.caption or "").strip()
            is_targeted = False
            if raw_text.startswith("/"):
                is_targeted = True
            elif "@" in raw_text and "hw" in raw_text.lower():
                is_targeted = True
            elif event.reply_to_message and event.reply_to_message.from_user and event.reply_to_message.from_user.is_bot:
                is_targeted = True
            elif any(kw in raw_text.lower() for kw in ("дз", "д/з", "домашка", "задали", "задано", "уроки")):
                is_targeted = True

            if not is_targeted:
                return await handler(event, data)

        # Авто-очистка устаревших записей памяти
        if len(self.user_stats) > 1000:
            cutoff = now - 180.0
            self.user_stats = {
                uid: s for uid, s in self.user_stats.items()
                if s.get("last_time", 0) > cutoff or s.get("banned_until", 0) > now
            }

        stats = self.user_stats.setdefault(user_id, {
            "last_time": 0.0,
            "spam_count": 0,
            "last_warned": 0.0,
            "banned_until": 0.0
        })

        # А) Проверка временного бана за спам
        if stats["banned_until"] > now:
            # Предупреждаем о remaining time только раз в 10 секунд, чтобы не засорять чат
            if (now - stats["last_warned"]) > 10.0:
                stats["last_warned"] = now
                remaining = max(1, int(stats["banned_until"] - now))
                try:
                    await safe_reply(
                        event,
                        f"⛔ <b>Действует временная блокировка от спама.</b>\n"
                        f"Пожалуйста, подождите ещё <b>{remaining} сек.</b> перед повторным запросом."
                    )
                except Exception:
                    pass
            return

        # Б) Определение минимального интервала между командами (1.0 сек для комфортной работы)
        limit_interval = 1.0
        elapsed = now - stats["last_time"]

        # В) Обработка превышения скорости (спама)
        if elapsed < limit_interval:
            stats["spam_count"] += 1
            # ВАЖНО: не сдвигаем stats["last_time"] вперед, чтобы не запирать пользователя в бесконечной блокировке!

            # Злостный спам (5+ раз подряд быстрее 1 секунды)
            if stats["spam_count"] >= 5:
                stats["banned_until"] = now + 25.0
                stats["spam_count"] = 0
                try:
                    await safe_reply(
                        event,
                        "⛔ <b>Слишком много запросов!</b>\n"
                        "Пожалуйста, подождите 25 секунд перед следующей командой."
                    )
                except Exception:
                    pass
                return

            # Предупреждение пользователю (не чаще одного раза в 6 секунд, чтобы не засорять чат)
            if (now - stats["last_warned"]) > 6.0:
                stats["last_warned"] = now
                try:
                    await safe_reply(
                        event,
                        "⏳ <b>Пожалуйста, не спамьте командами!</b>\n"
                        "Подождите секунду перед следующим запросом."
                    )
                except Exception:
                    pass

            # Молча сбрасываем выполнение при спаме
            return

        # Успешный запрос в пределах лимита
        stats["spam_count"] = 0
        stats["last_time"] = now

        return await handler(event, data)


_BOT_HW_ANALYTICS_RE = re.compile(
    r"(?:что|какое|какие|есть ли|скиньте|подскажите|задали|задано|\bдз\b|д/з|домашк|\bуроки\b|завтра|сегодня)",
    re.IGNORECASE,
)
_BOT_PRESENCE_THROTTLE: Dict[int, float] = {}


def _extract_bot_analytics_meta(event: TelegramObject) -> Optional[Tuple[Any, str, str, str, str]]:
    if isinstance(event, CallbackQuery):
        user = event.from_user
        data_str = str(event.data or "").strip()
        if not user or user.is_bot or not data_str:
            return None
        if is_excluded_analytics_identity(user_id=user.id, telegram_nick=user.username):
            return None
        chat_obj = event.message.chat if getattr(event, "message", None) else None
        chat_type = "group" if (chat_obj and chat_obj.type in ("group", "supergroup")) else "private"
        if data_str.startswith("done:"):
            key, label = "cb_done", "Чат-бот: отметил Д/З"
        elif data_str.startswith("del_time:"):
            key, label = "cb_del_time", "Чат-бот: удалил время"
        elif data_str.startswith("add_quick_time:"):
            key, label = "cb_add_quick_time", "Чат-бот: быстрое время"
        elif data_str.startswith("toggle_notif:"):
            sub = data_str.split(":", 1)[1][:24]
            key, label = f"cb_toggle_notif_{sub}", f"Чат-бот: уведомл. ({sub})"
        elif data_str in ("open_leaderboard", "open_settings", "add_time_menu", "back_to_settings"):
            labels = {
                "open_leaderboard": "Чат-бот: рейтинг",
                "open_settings": "Чат-бот: настройки",
                "add_time_menu": "Чат-бот: меню времени",
                "back_to_settings": "Чат-бот: назад в настройки",
            }
            key, label = f"cb_{data_str}", labels[data_str]
        else:
            head = data_str.split(":", 1)[0][:36]
            key, label = f"cb_{head}", f"Чат-бот: кнопка {head[:24]}"
        return user, "bot_callback", key, label, chat_type

    if isinstance(event, Message):
        user = event.from_user
        if not user or user.is_bot:
            return None
        if is_excluded_analytics_identity(user_id=user.id, telegram_nick=user.username):
            return None
        chat_type = "group" if event.chat.type in ("group", "supergroup") else "private"
        raw_text = (event.text or event.caption or "").strip()
        if not raw_text:
            return None
        if raw_text.startswith("/"):
            cmd = "/" + raw_text.split(maxsplit=1)[0].lstrip("/").split("@", 1)[0].lower()
            cmd_clean = cmd[:48]
            return user, "bot_command", cmd_clean, f"Команда {cmd_clean}", chat_type

        if chat_type == "group":
            is_reply_bot = bool(
                event.reply_to_message
                and event.reply_to_message.from_user
                and event.reply_to_message.from_user.is_bot
            )
            has_mention = "@" in raw_text and "hw" in raw_text.lower()
            has_kw = bool(_BOT_HW_ANALYTICS_RE.search(raw_text))
            if not (is_reply_bot or has_mention or has_kw):
                return None

        return (
            user,
            "bot_command",
            "text_hw_query",
            "Чат-бот: вопрос в группе" if chat_type == "group" else "Чат-бот: текстовый запрос",
            chat_type,
        )
    return None


async def _record_bot_interaction_bg(
    user_id: int,
    nick: Optional[str],
    full_name: Optional[str],
    event_type: str,
    action_key: str,
    label: str,
    chat_type: str,
) -> None:
    try:
        import sys
        now = time.time()
        ev = {
            "ts": now,
            "user_id": int(user_id),
            "name": full_name or "",
            "nick": nick or "",
            "type": event_type,
            "key": action_key,
            "label": label,
            "platform": "TG_BOT",
            "chat_type": chat_type,
        }
        srv_mod = sys.modules.get("app.api.server") or sys.modules.get("server")
        if srv_mod and hasattr(srv_mod, "record_external_analytics_event"):
            srv_mod.record_external_analytics_event(ev)
        else:
            await asyncio.to_thread(record_analytics_events_batch, [ev])

        last_touch = _BOT_PRESENCE_THROTTLE.get(user_id, 0.0)
        if (now - last_touch) >= 720.0:
            if len(_BOT_PRESENCE_THROTTLE) > 2000:
                cutoff = now - 720.0
                for k in [uid for uid, ts in _BOT_PRESENCE_THROTTLE.items() if ts < cutoff][:500]:
                    _BOT_PRESENCE_THROTTLE.pop(k, None)
            _BOT_PRESENCE_THROTTLE[user_id] = now
            await asyncio.to_thread(touch_user_presence, user_id, "TG_BOT", nick, full_name, now)
    except Exception:
        pass


class BotAnalyticsMiddleware(BaseMiddleware):
    """Лёгкий неблокирующий трекер команд и callback-кнопок Telegram-бота (platform = TG_BOT)."""
    async def __call__(
        self,
        handler: Callable[[TelegramObject, Dict[str, Any]], Awaitable[Any]],
        event: TelegramObject,
        data: Dict[str, Any],
    ) -> Any:
        try:
            meta = _extract_bot_analytics_meta(event)
            if meta:
                user, ev_type, action_key, label, chat_type = meta
                nick = f"@{user.username}" if user.username else (user.first_name or "")
                full_name = f"{user.first_name or ''} {user.last_name or ''}".strip()
                asyncio.create_task(
                    _record_bot_interaction_bg(
                        user_id=user.id,
                        nick=nick,
                        full_name=full_name,
                        event_type=ev_type,
                        action_key=action_key,
                        label=label,
                        chat_type=chat_type,
                    )
                )
        except Exception:
            pass
        return await handler(event, data)


# Подключение Anti-Spam и Analytics Middleware
anti_spam_middleware = AntiSpamMiddleware()
bot_analytics_middleware = BotAnalyticsMiddleware()
dp.message.middleware(anti_spam_middleware)
dp.callback_query.middleware(anti_spam_middleware)
dp.message.middleware(bot_analytics_middleware)
dp.callback_query.middleware(bot_analytics_middleware)

async def sync_menu_button(chat_id: int = None):
    """
    Synchronizes Telegram Chat Menu Button (the button next to the message field)
    to the permanent active WebApp URL.
    """
    if not bot or not WEB_APP_LAUNCH_URL:
        return
    try:
        from aiogram.types import MenuButtonWebApp, WebAppInfo
        await bot.set_chat_menu_button(
            chat_id=chat_id,
            menu_button=MenuButtonWebApp(
                text="🚀 ДЗ Портал",
                web_app=WebAppInfo(url=WEB_APP_LAUNCH_URL)
            )
        )
        logger.info(f"✅ Telegram Chat Menu Button synced to: {WEB_APP_URL} (chat_id={chat_id})")
    except Exception as e:
        logger.warning(f"Note syncing menu button: {e}")

async def sync_bot_profile():
    """
    Sets global Menu Button (Mini App launch button in Telegram chat),
    custom short description (replaces the plain 'bot' in chat list),
    full bot description, and bot commands menu.
    """
    if not bot:
        return
    from aiogram.types import MenuButtonWebApp, WebAppInfo, BotCommand

    await _ensure_bot_username()

    # 1. Global Menu Button
    if WEB_APP_LAUNCH_URL:
        try:
            await bot.set_chat_menu_button(
                menu_button=MenuButtonWebApp(
                    text="🚀 ДЗ Портал",
                    web_app=WebAppInfo(url=WEB_APP_LAUNCH_URL)
                )
            )
            logger.info(f"✅ Global Chat Menu Button set to: {WEB_APP_URL}")
        except Exception as e:
            logger.warning(f"Note setting global menu button: {e}")
    else:
        logger.warning("⚠️ WEBAPP_URL / WEB_APP_URL is not configured; skipping WebApp menu button setup.")

    # 2. Short description (replaces grey 'bot' subtitle under bot name in chat list)
    try:
        await bot.set_my_short_description(
            "🎒 ДЗ Портал школы • Расписание, домашка и конспекты"
        )
        logger.info("✅ Bot short description updated.")
    except Exception as e:
        logger.warning(f"Note setting short description: {e}")

    # 3. Full description (displayed on empty chat screen before clicking Start)
    try:
        await bot.set_my_description(
            "🎒 Официальный бот и WebApp ДЗ Портал школы.\n\n"
            "✨ Доступ строго по классам после быстрой верификации\n"
            "📚 Домашние задания и дедлайны по дням\n"
            "📸 Фотографии конспектов, учебников и файлов\n"
            "🏆 Таблица лидеров своего класса\n"
            "⚙️ Авто-напоминания раз в день в 18:00\n\n"
            "Нажмите «Запустить» и подтвердите свой класс!"
        )
        logger.info("✅ Bot full description updated.")
    except Exception as e:
        logger.warning(f"Note setting full description: {e}")

    # 4. Commands menu (для личных и групповых чатов, включая админов групп и default scope)
    try:
        private_commands = [
            BotCommand(command="start", description="🚀 Открыть ДЗ Портал"),
            BotCommand(command="web", description="🌐 Войти в браузере / PWA"),
            BotCommand(command="dz", description="📚 Д/З на завтра (или /dz алгебра)"),
            BotCommand(command="today", description="📅 Уроки и задания на сегодня"),
            BotCommand(command="week", description="🗓️ Все задания на неделю"),
            BotCommand(command="priority", description="⚡ Срочные задания по дням"),
            BotCommand(command="overdue", description="⏳ Просроченные задания"),
            BotCommand(command="top", description="🏆 Таблица лидеров класса"),
            BotCommand(command="settings", description="⚙️ Настройки уведомлений (18:00)"),
            BotCommand(command="help", description="ℹ️ Справка по всем командам"),
        ]
        group_commands = [
            BotCommand(command="dz", description="📚 Д/З на завтра (/dz сегодня, /dz предмет)"),
            BotCommand(command="week", description="🗓️ Задания на всю неделю"),
            BotCommand(command="remind", description="⏰ Напоминания группы (/remind HH:MM | off)"),
            BotCommand(command="help", description="ℹ️ Команды бота в группе"),
        ]
        for scope_obj, cmds in (
            (BotCommandScopeDefault(), private_commands),
            (BotCommandScopeAllPrivateChats(), private_commands),
            (BotCommandScopeAllGroupChats(), group_commands),
            (BotCommandScopeAllChatAdministrators(), group_commands),
        ):
            try:
                await bot.set_my_commands(cmds, scope=scope_obj)
            except Exception as sc_err:
                logger.warning(f"Note setting bot commands for {type(scope_obj).__name__}: {sc_err}")
        logger.info("✅ Bot commands updated for default, private, group, and group-admin scopes.")
    except Exception as e:
        logger.warning(f"Note setting bot commands: {e}")

# Russian localization helpers
RU_WEEKDAYS = {
    0: "в понедельник",
    1: "во вторник",
    2: "в среду",
    3: "в четверг",
    4: "в пятницу",
    5: "в субботу",
    6: "в воскресенье"
}

RU_WEEKDAYS_NOMINATIVE = {
    0: "Понедельник",
    1: "Вторник",
    2: "Среда",
    3: "Четверг",
    4: "Пятница",
    5: "Суббота",
    6: "Воскресенье"
}

RU_MONTHS = [
    "", "января", "февраля", "марта", "апреля", "мая", "июня",
    "июля", "августа", "сентября", "октября", "ноября", "декабря"
]

# Точные короткие аббревиатуры из расписания
EXACT_SHORT_ICONS = {
    'ая': '🇬🇧',
    'уя': '🇺🇿',
    'пд': '📑',
    'шу': '🎓',
    'ндп': '🛡️',
    'ивт': '💻',
    'рил': '📚',
    'мат': '📐',
    'физ': '⚡',
    'ист': '🏛️',
    'ф-ра': '⚽',
    'ор.иск': '🎭',
    'ор.иск.': '🎭'
}

# Упорядоченный список сопоставления ключевых слов (от более специфичных к общим)
SUBJECT_ORDERED_KEYWORDS = [
    ('физкульт', '⚽'),
    ('физ-р', '⚽'),
    ('ф-ра', '⚽'),
    ('проект', '📑'),
    ('оратор', '🎭'),
    ('ор.иск', '🎭'),
    ('театр', '🎭'),
    ('рил', '📚'),
    ('литератур', '📚'),
    ('русск', '📚'),
    ('узбек', '🇺🇿'),
    ('геометр', '📐'),
    ('алгебр', '📐'),
    ('матем', '📐'),
    ('информ', '💻'),
    ('ивт', '💻'),
    ('истори', '🏛️'),
    ('ист', '🏛️'),
    ('биолог', '🧬'),
    ('географ', '🌍'),
    ('хими', '🧪'),
    ('обществ', '⚖️'),
    ('обж', '🦺'),
    ('шу', '🎓'),
    ('ндп', '🛡️'),
    ('физик', '⚡'),
    ('физ', '⚡'),
    ('англ', '🇬🇧'),
    ('english', '🇬🇧'),
    ('math', '📐'),
    ('cs', '💻'),
    ('мат', '📐'),
]

def get_subject_icon(subject: str) -> str:
    s = (subject or "").strip().lower()
    s_clean = s.rstrip('.')
    if s in EXACT_SHORT_ICONS:
        return EXACT_SHORT_ICONS[s]
    if s_clean in EXACT_SHORT_ICONS:
        return EXACT_SHORT_ICONS[s_clean]

    for key, icon in SUBJECT_ORDERED_KEYWORDS:
        if key in s:
            return icon
    return "📝"

_CACHED_BOT_USERNAME: Optional[str] = None


def _is_group_chat(chat_or_type: Any) -> bool:
    if isinstance(chat_or_type, str):
        return chat_or_type in ("group", "supergroup", "channel")
    if hasattr(chat_or_type, "type"):
        return chat_or_type.type in ("group", "supergroup", "channel")
    if hasattr(chat_or_type, "chat") and hasattr(chat_or_type.chat, "type"):
        return chat_or_type.chat.type in ("group", "supergroup", "channel")
    return False


def _get_bot_username_sync() -> str:
    if _CACHED_BOT_USERNAME:
        return _CACHED_BOT_USERNAME
    env_u = (os.getenv("BOT_USERNAME") or "").strip().lstrip("@")
    return env_u or "my_hw_manager_bot"


async def _ensure_bot_username() -> str:
    global _CACHED_BOT_USERNAME
    if _CACHED_BOT_USERNAME:
        return _CACHED_BOT_USERNAME
    if bot is not None:
        try:
            me = await bot.get_me()
            uname = (getattr(me, "username", None) or "").strip().lstrip("@")
            if uname:
                _CACHED_BOT_USERNAME = uname
                return uname
        except Exception:
            pass
    return _get_bot_username_sync()


def get_portal_keyboard(
    button_text: str = "🚀 Открыть ДЗ Портал",
    chat_or_type: Any = None,
    bot_username: Optional[str] = None,
) -> InlineKeyboardMarkup:
    """
    Возвращает клавиатуру для открытия ДЗ Портала.
    В личных чатах используется WebAppInfo (открытие Mini App прямо внутри Telegram).
    В групповых чатах Telegram ЗАПРЕЩАЕТ WebAppInfo кнопки (ошибка BUTTON_TYPE_INVALID),
    поэтому для групп создаётся безопасная deep-link ссылка https://t.me/<bot>?start=portal.
    """
    is_group = _is_group_chat(chat_or_type)

    bot_user = (bot_username or _get_bot_username_sync()).strip().lstrip("@")
    if is_group or not WEB_APP_LAUNCH_URL:
        return InlineKeyboardMarkup(inline_keyboard=[[
            InlineKeyboardButton(text=button_text, url=f"https://t.me/{bot_user}?start=portal")
        ]])
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text=button_text, web_app=WebAppInfo(url=WEB_APP_LAUNCH_URL))
    ]])


def _make_portal_button(text: str = "🚀 Открыть ДЗ Портал") -> InlineKeyboardButton:
    if WEB_APP_LAUNCH_URL:
        return InlineKeyboardButton(text=text, web_app=WebAppInfo(url=WEB_APP_LAUNCH_URL))
    bot_user = _get_bot_username_sync().strip().lstrip("@")
    return InlineKeyboardButton(text=text, url=f"https://t.me/{bot_user}?start=portal")

def sanitize_markup_for_chat(reply_markup: Optional[InlineKeyboardMarkup], chat_or_type: Any) -> Optional[InlineKeyboardMarkup]:
    """
    Проверяет разметку кнопок на совместимость с типом чата.
    Telegram в группах/супергруппах/каналах строго запрещает InlineKeyboardButton(web_app=...),
    возвращая ошибку BUTTON_TYPE_INVALID. Данная функция заменяет их на url-ссылку на бота.
    """
    if not reply_markup or not hasattr(reply_markup, "inline_keyboard"):
        return reply_markup

    is_group = False
    if isinstance(chat_or_type, str):
        is_group = chat_or_type in ("group", "supergroup", "channel")
    elif hasattr(chat_or_type, "type"):
        is_group = chat_or_type.type in ("group", "supergroup", "channel")
    elif hasattr(chat_or_type, "chat") and hasattr(chat_or_type.chat, "type"):
        is_group = chat_or_type.chat.type in ("group", "supergroup", "channel")

    if not is_group:
        return reply_markup

    bot_user = _get_bot_username_sync()
    new_keyboard = []
    has_changes = False
    for row in reply_markup.inline_keyboard:
        new_row = []
        for btn in row:
            if getattr(btn, "web_app", None):
                new_row.append(InlineKeyboardButton(
                    text=btn.text,
                    url=f"https://t.me/{bot_user}?start=portal"
                ))
                has_changes = True
            else:
                new_row.append(btn)
        new_keyboard.append(new_row)

    if has_changes:
        return InlineKeyboardMarkup(inline_keyboard=new_keyboard)
    return reply_markup

async def safe_reply(
    message: Message,
    text: str,
    reply_markup: Optional[InlineKeyboardMarkup] = None,
    parse_mode: str = "HTML"
):
    """
    Безопасная отправка сообщения.
    Автоматически адаптирует кнопки под тип чата (личный vs группа),
    и в случае любых ограничений Telegram отправляет сообщение без ошибок.
    Никогда не роняет вызывающий хэндлер необработанным исключением.
    """
    if _is_group_chat(message):
        uname = await _ensure_bot_username()
    else:
        uname = _get_bot_username_sync()
    if reply_markup is None:
        reply_markup = get_portal_keyboard(chat_or_type=message, bot_username=uname)
    else:
        reply_markup = sanitize_markup_for_chat(reply_markup, message)
    try:
        return await message.answer(text, parse_mode=parse_mode, reply_markup=reply_markup)
    except Exception as e:
        logger.warning(f"Failed to reply with markup in chat {message.chat.id}: {e}")
        try:
            fallback_kb = InlineKeyboardMarkup(inline_keyboard=[[
                InlineKeyboardButton(text="Открыть в портале", url=f"https://t.me/{uname}?start=portal")
            ]])
            return await message.answer(text, parse_mode=parse_mode, reply_markup=fallback_kb)
        except Exception:
            try:
                return await message.answer(text, parse_mode=parse_mode)
            except Exception:
                # Фолбэк на случай ошибки парсинга HTML-тегов Telegram
                try:
                    plain = re.sub(r'<[^>]+>', '', text)
                    return await message.answer(plain)
                except Exception as e4:
                    logger.error(f"safe_reply completely failed in chat {message.chat.id}: {e4}")
                    return None

async def _reject_if_group_command(message: Message, hint: Optional[str] = None) -> bool:
    """Блокирует личные и модифицирующие команды в групповых чатах."""
    if not _is_group_chat(message):
        return False
    uname = await _ensure_bot_username()
    kb = get_portal_keyboard("Открыть в портале", chat_or_type=message, bot_username=uname)
    text = hint or (
        "⛔ <b>Эта команда доступна только в личных сообщениях бота или в Mini App.</b>\n"
        "В группе работают: <code>/dz</code>, <code>/week</code>, <code>/remind</code>, <code>/help</code>."
    )
    await safe_reply(message, text, reply_markup=kb)
    return True

async def safe_send_photo(
    message: Message,
    photo_path: str,
    caption: str,
    reply_markup: Optional[InlineKeyboardMarkup] = None
):
    """Безопасная отправка фото с клавиатурой и авто-фолбэком."""
    if reply_markup is None:
        reply_markup = get_portal_keyboard("🚀 Открыть в ДЗ Портале", chat_or_type=message)
    else:
        reply_markup = sanitize_markup_for_chat(reply_markup, message)
    try:
        return await message.answer_photo(
            photo=FSInputFile(photo_path),
            caption=caption[:1024],
            parse_mode="HTML",
            reply_markup=reply_markup
        )
    except Exception as e:
        logger.warning(f"Failed to send photo with markup: {e}")
        try:
            return await message.answer_photo(
                photo=FSInputFile(photo_path),
                caption=caption[:1024],
                parse_mode="HTML"
            )
        except Exception as e2:
            try:
                # Если ошибка в HTML caption
                plain = re.sub(r'<[^>]+>', '', caption)
                return await message.answer_photo(
                    photo=FSInputFile(photo_path),
                    caption=plain[:1024]
                )
            except Exception as e3:
                logger.warning(f"Failed to send photo plain: {e3}")
                return await safe_reply(message, caption, reply_markup=reply_markup)

def format_plural_ru(n: int, one: str, few: str, many: str) -> str:
    """Русское склонение существительных после числительных."""
    mod10 = n % 10
    mod100 = n % 100
    if 11 <= mod100 <= 19:
        return many
    if mod10 == 1:
        return one
    if 2 <= mod10 <= 4:
        return few
    return many

# ─────────────────────────────────────────────────────────────
# УМНОЕ РАСПОЗНАВАНИЕ ПРЕДМЕТОВ (СИНОНИМЫ И АББРЕВИАТУРЫ)
# ─────────────────────────────────────────────────────────────

SUBJECT_SYNONYMS = {
    "Алгебра": ["алгебр", "алебр", "алг"],
    "Геометрия": ["геометр", "геом"],
    "Математика": ["матем", "математик", "мат"],
    "Физика": ["физик", "физ"],
    "Химия": ["хими", "хим"],
    "Биология": ["биолог", "био"],
    "Информатика": ["информ", "ивт", "cs", "инф"],
    "Русский язык": ["русск", "русский", "рус"],
    "Литература": ["литератур", "лит-ра", "литра", "лит", "рил"],
    "Английский язык": ["англ", "английск", "инглиш", "english", "ая"],
    "История": ["истори", "ист"],
    "География": ["географ", "гео"],
    "Обществознание": ["обществ", "общество", "общ"],
    "Физкультура": ["физкульт", "физ-р", "физра", "ф-ра"],
    "Узбекский язык": ["узбек", "узб", "уя"],
    "Ораторское искусство": ["оратор", "ор.иск", "театр"],
    "Проект": ["проект", "пд"],
    "ОБЖ": ["обж"],
    "НДП": ["ндп"],
    "ШУ": ["шу"]
}

def find_subject_in_text(text: str, class_name: Optional[str] = None) -> Optional[str]:
    """Находит предмет в тексте запроса ученика с учетом синонимов и базы данных."""
    if not text:
        return None
    raw = text.lower().strip()

    # 1. Сначала проверяем точные совпадения с синонимами
    for canonical, keywords in SUBJECT_SYNONYMS.items():
        for kw in keywords:
            if re.search(r'\b' + re.escape(kw), raw) or kw in raw:
                return canonical

    # 2. Проверяем реальные предметы из базы только внутри указанного класса
    norm_cls = normalize_class_name(class_name, default="") if class_name else ""
    if norm_cls:
        try:
            db_subjects = get_all_subjects(norm_cls)
            for s in db_subjects:
                s_clean = s.strip().lower()
                if s_clean in raw or (len(s_clean) >= 3 and s_clean[:4] in raw):
                    return s
        except Exception:
            pass
    return None

SUBJECT_FAMILIES = {
    "Алгебра": ["Алгебра", "Математика", "Геометрия", "Мат", "Алг", "Геом"],
    "Математика": ["Математика", "Алгебра", "Геометрия", "Мат", "Алг", "Геом"],
    "Геометрия": ["Геометрия", "Алгебра", "Математика", "Мат", "Алг", "Геом"],
    "Русский язык": ["Русский язык", "Литература", "Русский и Литература", "РиЛ", "Рус"],
    "Литература": ["Литература", "Русский язык", "Русский и Литература", "РиЛ", "Лит"],
    "РиЛ": ["РиЛ", "Русский и Литература", "Русский язык", "Литература"],
    "Информатика": ["Информатика", "ИВТ", "Информатика (ИВТ)", "Инф"],
    "ИВТ": ["ИВТ", "Информатика", "Информатика (ИВТ)", "Инф"],
    "Английский язык": ["Английский язык", "Английский", "Ая", "English"],
    "Узбекский язык": ["Узбекский язык", "Узбекский", "Уя"],
    "Проектная деятельность": ["Проектная деятельность", "Проект", "Пд", "ПД"],
    "Проект": ["Проект", "Проектная деятельность", "Пд", "ПД"],
}

def get_subject_family(subject_name: str) -> List[str]:
    """Возвращает список связанных предметов или синонимов для поиска (например, Алгебра + Математика)."""
    if not subject_name:
        return []
    s_clean = subject_name.strip()
    if s_clean in SUBJECT_FAMILIES:
        return SUBJECT_FAMILIES[s_clean]
    for k, v in SUBJECT_FAMILIES.items():
        if k.lower() == s_clean.lower():
            return v
    return [s_clean]

def is_file_material(m: Dict[str, Any]) -> bool:
    """Проверяет, является ли материал загруженным документом/архивом/файлом кода."""
    if not m:
        return False
    if m.get("type") == "file":
        return True
    cap = str(m.get("caption") or "")
    return cap.startswith("[FILE]")


def is_link_material(m: Dict[str, Any]) -> bool:
    """Проверяет, является ли материал внешней ссылкой."""
    if not m or is_file_material(m):
        return False
    if m.get("type") == "link":
        return True
    m_url = str(m.get("url") or m.get("file_id") or "")
    m_cap = str(m.get("caption") or "")
    return m_cap.startswith("[LINK]") or (
        m_url.startswith(("http://", "https://")) and "/api/materials/" not in m_url
    )


def parse_file_material_meta(m: Dict[str, Any]) -> Tuple[str, int]:
    """Извлекает имя файла и размер в байтах из материала типа file."""
    cap = str(m.get("caption") or "")
    filename = str(m.get("filename") or m.get("title") or "").strip()
    try:
        size_bytes = int(m.get("size") or 0)
    except Exception:
        size_bytes = 0

    if cap.startswith("[FILE]"):
        raw = cap[6:]
        if "::" in raw:
            f_part, s_part = raw.rsplit("::", 1)
            filename = filename or f_part.strip()
            if not size_bytes:
                try:
                    size_bytes = int(s_part.strip())
                except Exception:
                    size_bytes = 0
        else:
            filename = filename or raw.strip()

    filename = os.path.basename(filename) or f"file_{m.get('id') or 'doc'}.bin"
    return filename, size_bytes


def format_file_size_ru(size_bytes: int) -> str:
    """Форматирует размер файла для отображения в Telegram."""
    if not size_bytes or size_bytes <= 0:
        return ""
    if size_bytes < 1024:
        return f"{size_bytes} Б"
    if size_bytes < 1024 * 1024:
        return f"{max(1, round(size_bytes / 1024))} КБ"
    return f"{size_bytes / (1024 * 1024):.1f} МБ"


def format_materials_badge(mats: List[Dict[str, Any]]) -> str:
    """Формирует компактный бейдж прикрепленных фото, файлов и ссылок для дайджеста."""
    if not mats:
        return ""
    photos_c = 0
    files_c = 0
    links_c = 0
    for m in mats:
        if is_file_material(m):
            files_c += 1
        elif is_link_material(m):
            links_c += 1
        else:
            photos_c += 1
    parts = []
    if photos_c:
        parts.append(f"📷 {photos_c}")
    if files_c:
        parts.append(f"📎 {files_c}")
    if links_c:
        parts.append(f"🔗 {links_c}")
    return f" [{', '.join(parts)}]" if parts else ""


def _fetch_material_by_id(mat_id: int) -> Optional[Dict[str, Any]]:
    """Загружает запись материала из БД с поддержкой обоих вариантов импорта."""
    try:
        from app.database.db import get_material_by_id
    except ImportError:
        from db import get_material_by_id
    return get_material_by_id(mat_id)


def _find_local_upload_candidate(raw_f: str) -> Optional[str]:
    """Ищет существующий непустой файл по относительному или uploads-пути."""
    if not raw_f or raw_f.startswith(("data:", "http://", "https://", "/api/materials/")):
        return None
    clean_name = os.path.basename(raw_f)
    candidates = [
        raw_f,
        os.path.join("uploads", raw_f),
        os.path.join("uploads", clean_name),
        os.path.join(os.getcwd(), "uploads", clean_name),
    ]
    for c in candidates:
        if os.path.isfile(c) and os.path.getsize(c) > 0:
            return c
    return None


def resolve_material_file(m: Dict[str, Any]) -> Optional[str]:
    """
    Гарантированно возвращает локальный путь к файлу изображения.
    Если файла нет на диске (например, после деплоя контейнера Render),
    извлекает его из базы данных и кэширует в uploads/.
    """
    if is_link_material(m) or is_file_material(m):
        return None

    mat_id = m.get("id")
    if mat_id:
        for ext in (".jpg", ".png", ".jpeg", ".webp"):
            disk_p = f"uploads/cached_{mat_id}{ext}"
            if os.path.isfile(disk_p) and os.path.getsize(disk_p) > 0:
                return disk_p

    # Проверяем пути file_id / url
    raw_f = m.get("file_id") or m.get("url") or ""
    local_candidate = _find_local_upload_candidate(raw_f)
    if local_candidate:
        return local_candidate

    # Если на диске нет — достаем из БД и сохраняем
    if mat_id:
        try:
            mat = _fetch_material_by_id(mat_id)
            if mat and mat.get("file_id"):
                fid = mat["file_id"]
                if fid.startswith("data:"):
                    header, b64_str = fid.split(",", 1)
                    data = base64.b64decode(b64_str)
                    ext = ".png" if "png" in header else ".jpg"
                    os.makedirs("uploads", exist_ok=True)
                    disk_p = f"uploads/cached_{mat_id}{ext}"
                    with open(disk_p, "wb") as f:
                        f.write(data)
                    return disk_p
                elif os.path.isfile(fid):
                    return fid
        except Exception as e:
            logger.warning(f"Error resolving material #{mat_id}: {e}")

    return None


def resolve_document_file(m: Dict[str, Any]) -> Optional[Tuple[str, str]]:
    """
    Возвращает кортеж (disk_path, clean_filename) для прикрепленного документа/архива.
    При холодном старте контейнера декодирует base64 из БД и сохраняет в uploads/.
    """
    if not is_file_material(m):
        return None

    filename, _ = parse_file_material_meta(m)
    _, ext = os.path.splitext(filename)
    safe_ext = "".join(c for c in ext.lower() if c.isalnum() or c == ".")
    if not (safe_ext.startswith(".") and 2 <= len(safe_ext) <= 12):
        safe_ext = ".bin"

    mat_id = m.get("id")
    if mat_id:
        for prefix in ("cached_file_", "cached_doc_"):
            disk_p = os.path.join("uploads", f"{prefix}{mat_id}{safe_ext}")
            if os.path.isfile(disk_p) and os.path.getsize(disk_p) > 0:
                return disk_p, filename

    raw_f = m.get("file_id") or m.get("url") or ""
    local_candidate = _find_local_upload_candidate(raw_f)
    if local_candidate:
        return local_candidate, filename

    if mat_id:
        try:
            mat = _fetch_material_by_id(mat_id)
            if mat and mat.get("file_id"):
                fid = mat["file_id"]
                if fid.startswith("data:"):
                    _, b64_str = fid.split(",", 1)
                    data = base64.b64decode(b64_str)
                    os.makedirs("uploads", exist_ok=True)
                    disk_p = os.path.join("uploads", f"cached_doc_{mat_id}{safe_ext}")
                    with open(disk_p, "wb") as f:
                        f.write(data)
                    return disk_p, filename
                local_db_file = _find_local_upload_candidate(fid)
                if local_db_file:
                    return local_db_file, filename
        except Exception as e:
            logger.warning(f"Error resolving document #{mat_id}: {e}")

    return None

async def send_single_task_card(
    message: Message,
    task: Dict[str, Any],
    date_badge: str,
    index: Optional[int] = None,
    total: Optional[int] = None
):
    """
    Отправляет одно домашнее задание отдельно со всеми прикрепленными фотографиями страниц.
    - 1 фото -> фото с описанием и кнопкой портала
    - Несколько фото -> красивый фотоальбом (media group)
    - Без фото -> текстовая карточка с кнопкой портала
    """
    task_subject = str(task.get("subject", "Предмет")).strip()
    icon = get_subject_icon(task_subject)
    desc = str(task.get("description", "")).strip()
    author_name = task.get("author_name") or task.get("author_nick") or "ученик"
    materials = task.get("materials") or []

    link_items = []
    file_items = []
    photo_materials = []
    for m in materials:
        if is_file_material(m):
            fname, fsize = parse_file_material_meta(m)
            file_items.append({"filename": fname, "size": fsize, "material": m})
        elif is_link_material(m):
            m_url = m.get("url") or m.get("file_id") or ""
            m_cap = m.get("caption") or ""
            u = m_url if m_url.startswith(("http://", "https://")) else ""
            if not u and m_cap.startswith("[LINK]"):
                raw = m_cap[6:]
                u = raw.split("::", 1)[0].strip() if "::" in raw else raw.strip()
            title = m.get("title") or m_cap
            if title.startswith("[LINK]"):
                raw = title[6:]
                title = raw.split("::", 1)[1].strip() if "::" in raw else raw.strip()
            title = title or "Открыть материал"
            if u:
                link_items.append({"url": u, "title": title})
        else:
            photo_materials.append(m)

    idx_str = f" [{index}/{total}]" if index and total and total > 1 else ""
    caption_lines = [
        f"{icon} <b>{html.escape(task_subject)}</b>{idx_str}",
        f"{date_badge}",
        f"\n📝 <b>Задание:</b>\n{html.escape(desc) if desc else '<i>(см. прикрепленные материалы)</i>'}",
    ]

    if file_items:
        caption_lines.append("\n📎 <b>Прикреплённые файлы:</b>")
        for f_item in file_items:
            sz_label = format_file_size_ru(f_item["size"])
            sz_suffix = f" ({sz_label})" if sz_label else ""
            caption_lines.append(f"• {html.escape(f_item['filename'])}{html.escape(sz_suffix)}")

    if link_items:
        caption_lines.append("\n🔗 <b>Материалы и ссылки:</b>")
        for l in link_items:
            u_clean = html.escape(l["url"])
            t_clean = html.escape(l["title"])
            caption_lines.append(f"• <a href=\"{u_clean}\">{t_clean}</a>")

    if author_name:
        caption_lines.append(f"\n👤 <i>Опубликовал: {html.escape(str(author_name))}</i>")

    caption = "\n".join(caption_lines)

    photo_paths = []
    for m in photo_materials:
        p = resolve_material_file(m)
        if p and p not in photo_paths:
            photo_paths.append(p)

    # Формируем клавиатуру с кнопками ссылок + кнопка открытия портала
    base_kb = get_portal_keyboard("🚀 Открыть в ДЗ Портале", chat_or_type=message)
    keyboard_rows = []
    for l in link_items[:3]:
        u = l["url"]
        t = l["title"]
        l_icon = "🎬 " if any(x in u.lower() for x in ("youtube", "youtu.be", "rutube", "vk.com/video")) else ("📄 " if any(x in u.lower() for x in ("docs.google", "drive.google", ".pdf")) else "🔗 ")
        keyboard_rows.append([InlineKeyboardButton(text=f"{l_icon}{t[:28]}", url=u)])
    if base_kb and base_kb.inline_keyboard:
        keyboard_rows.extend(base_kb.inline_keyboard)
    card_markup = InlineKeyboardMarkup(inline_keyboard=keyboard_rows)

    sent = False
    if photo_paths:
        try:
            if len(photo_paths) == 1:
                await safe_send_photo(
                    message=message,
                    photo_path=photo_paths[0],
                    caption=caption,
                    reply_markup=card_markup
                )
                sent = True
            else:
                media = [
                    InputMediaPhoto(
                        media=FSInputFile(p),
                        caption=caption[:1024] if idx == 0 else None,
                        parse_mode="HTML"
                    )
                    for idx, p in enumerate(photo_paths[:10])
                ]
                await message.answer_media_group(media=media)
                if card_markup and card_markup.inline_keyboard:
                    await message.answer("👇 <b>Действия и материалы:</b>", reply_markup=card_markup, parse_mode="HTML")
                sent = True
        except Exception as err:
            logger.warning(f"Error sending photos for task #{task.get('id')}: {err}")
            sent = False

    if not sent:
        await safe_reply(message, caption, reply_markup=card_markup)

    # Отправляем прикреплённые файлы/документы следом за карточкой
    for f_item in file_items:
        try:
            resolved_doc = await asyncio.to_thread(resolve_document_file, f_item["material"])
            if resolved_doc:
                doc_path, doc_name = resolved_doc
                sz_label = format_file_size_ru(f_item["size"])
                sz_suffix = f" ({sz_label})" if sz_label else ""
                await message.answer_document(
                    document=FSInputFile(doc_path, filename=doc_name),
                    caption=f"📎 <b>{html.escape(task_subject)}</b> — {html.escape(doc_name)}{html.escape(sz_suffix)}",
                    parse_mode="HTML",
                )
        except Exception as doc_err:
            logger.warning(f"Error sending document {f_item.get('filename')} for task #{task.get('id')}: {doc_err}")

def _format_group_material_tag(task: Dict[str, Any]) -> str:
    """Компактная пометка о прикреплённых материалах для групповой сводки."""
    mats = task.get("materials") or []
    if not mats:
        return ""
    has_media_or_file = any(not is_link_material(m) for m in mats)
    if has_media_or_file:
        return " <i>(📎 фото/файл)</i>"
    return " <i>(🔗 ссылка)</i>"


def _build_group_tasks_digest_text(
    title_html: str,
    tasks: List[Dict[str, Any]],
    include_date: bool = False,
) -> str:
    """Собирает одно компактное текстовое сообщение со списком заданий для группового чата."""
    now_local = datetime.now(TARGET_TZ)
    today = now_local.date()
    tomorrow = today + timedelta(days=1)
    today_str = today.isoformat()
    tomorrow_str = tomorrow.isoformat()

    lines = [title_html, ""]
    for idx, task in enumerate(tasks, start=1):
        subj = html.escape(str(task.get("subject") or "Предмет").strip())
        icon = get_subject_icon(subj)
        desc = html.escape(str(task.get("description") or "").strip() or "Без описания")
        if len(desc) > 280:
            desc = desc[:277].rstrip() + "..."
        date_tag = ""
        if include_date:
            due_date = str(task.get("due_date") or "").strip()
            if due_date == today_str:
                date_tag = " [сегодня]"
            elif due_date == tomorrow_str:
                date_tag = " [завтра]"
            elif due_date:
                try:
                    d_obj = datetime.strptime(due_date, "%Y-%m-%d").date()
                    date_tag = f" [{d_obj.day} {RU_MONTHS[d_obj.month]}]"
                except Exception:
                    date_tag = f" [{html.escape(due_date)}]"
        mat_tag = _format_group_material_tag(task)
        entry = f"{idx}. {icon} <b>{subj}</b>{date_tag}: {desc}{mat_tag}"
        if sum(len(x) + 1 for x in lines) + len(entry) > 3700:
            rem = len(tasks) - idx + 1
            lines.append(f"\n<i>…и ещё {rem} {format_plural_ru(rem, 'задание', 'задания', 'заданий')} в портале</i>")
            break
        lines.append(entry)
    return "\n".join(lines)


async def _send_group_tasks_summary(
    message: Message,
    title_html: str,
    tasks: List[Dict[str, Any]],
    include_date: bool = False,
    empty_html: Optional[str] = None,
) -> None:
    """Отправляет в группу одну компактную текстовую сводку и кнопку deep-link «Открыть в портале»."""
    uname = await _ensure_bot_username()
    kb = get_portal_keyboard("Открыть в портале", chat_or_type=message, bot_username=uname)
    if not tasks:
        await safe_reply(
            message,
            empty_html or f"{title_html}\n\n✨ Заданий пока нет!",
            reply_markup=kb,
        )
        return
    digest_text = _build_group_tasks_digest_text(title_html, tasks, include_date=include_date)
    await safe_reply(message, digest_text, reply_markup=kb)


async def send_subject_homework(
    message: Message,
    subject_query: str,
    target_date_str: Optional[str] = None,
    class_name: Optional[str] = None,
):
    """
    Находит и отправляет домашние задания по предмету (или семье предметов) строго в рамках class_name.
    В личном чате — отдельные карточки с фото; в группе — одна компактная текстовая сводка.
    """
    norm_cls = normalize_class_name(class_name, default="")
    if not norm_cls:
        return
    is_group = _is_group_chat(message)
    now_local = datetime.now(TARGET_TZ)
    today = now_local.date()
    today_str = today.isoformat()
    tomorrow = today + timedelta(days=1)
    tomorrow_str = tomorrow.isoformat()

    if not target_date_str:
        target_date_str = tomorrow_str

    matched_subject = find_subject_in_text(subject_query, class_name=norm_cls) or subject_query.strip()
    subject_family = get_subject_family(matched_subject)

    # 1. Поиск заданий на целевую дату (с учетом родственных предметов, например Алгебра + Математика)
    tasks = get_class_tasks_for_date(target_date_str, class_name=norm_cls, subject=subject_family)

    # 2. Если на целевую дату нет — ищем ближайшие будущие задания по предмету/семье
    if not tasks:
        upcoming = get_upcoming_tasks_for_subject(subject_family, start_date_str=today_str, class_name=norm_cls, limit=5)
        if upcoming:
            tasks = upcoming

    # 3. Если всё равно не найдено — ищем любые последние задания по предмету
    if not tasks:
        upcoming_all = get_upcoming_tasks_for_subject(subject_family, start_date_str="2026-01-01", class_name=norm_cls, limit=5)
        if upcoming_all:
            tasks = upcoming_all

    if not tasks:
        icon = get_subject_icon(matched_subject)
        d_label = "на завтра" if target_date_str == tomorrow_str else ("на сегодня" if target_date_str == today_str else f"на {target_date_str}")
        not_found_text = (
            f"{icon} <b>По предмету «{html.escape(matched_subject)}» заданий {d_label} нет!</b>\n\n"
            f"В базе данных пока не найдено актуального Д/З. Возможно, его ещё не записали или уроков нет."
        )
        uname = await _ensure_bot_username()
        btn_label = "Открыть в портале" if is_group else "🎒 Проверить в ДЗ Портале"
        btn = get_portal_keyboard(btn_label, chat_or_type=message, bot_username=uname)
        await safe_reply(message, not_found_text, reply_markup=btn)
        return

    if is_group:
        icon = get_subject_icon(matched_subject)
        title_html = f"{icon} <b>Д/З по предмету «{html.escape(matched_subject)}» ({html.escape(norm_cls)}):</b>"
        await _send_group_tasks_summary(message, title_html, tasks, include_date=True)
        return

    # В личке отправляем КАЖДОЕ задание отдельно со всеми фотографиями!
    if len(tasks) > 1:
        subjects_found = list(dict.fromkeys([str(t.get('subject')).strip() for t in tasks if t.get('subject')]))
        subjs_label = " / ".join(subjects_found)
        await safe_reply(
            message,
            f"📚 <b>Найдено {len(tasks)} {format_plural_ru(len(tasks), 'задание', 'задания', 'заданий')} ({html.escape(subjs_label)}):</b>\n"
            f"<i>Отправляю каждое задание отдельно с фотографиями страниц 👇</i>"
        )

    for idx, task in enumerate(tasks, start=1):
        due_date = str(task.get("due_date", ""))
        if due_date == today_str:
            date_badge = "📅 <b>Сегодня</b>"
        elif due_date == tomorrow_str:
            tomorrow_nom = RU_WEEKDAYS_NOMINATIVE.get(tomorrow.weekday(), "Завтра")
            tomorrow_label = f"{tomorrow.day} {RU_MONTHS[tomorrow.month]}"
            date_badge = f"📅 <b>Завтра</b> ({tomorrow_nom}, {tomorrow_label})"
        else:
            try:
                d_obj = datetime.strptime(due_date, "%Y-%m-%d").date()
                d_nom = RU_WEEKDAYS_NOMINATIVE.get(d_obj.weekday(), "")
                d_label = f"{d_obj.day} {RU_MONTHS[d_obj.month]}"
                date_badge = f"📅 <b>{due_date}</b> ({d_nom}, {d_label})"
            except Exception:
                date_badge = f"📅 <b>{due_date}</b>"

        await send_single_task_card(
            message=message,
            task=task,
            date_badge=date_badge,
            index=idx,
            total=len(tasks)
        )
        await asyncio.sleep(0.3)

async def send_group_daily_reminder(group: Dict[str, Any]):
    """Отправляет вечернее напоминание с Д/З на завтра в привязанный групповой чат."""
    chat_id = group.get("chat_id")
    class_name = normalize_class_name(group.get("class_name"), default="")
    if not chat_id or not bot or not class_name:
        return

    now_local = datetime.now(TARGET_TZ)
    tomorrow = now_local.date() + timedelta(days=1)
    tomorrow_str = tomorrow.isoformat()
    tomorrow_nom = RU_WEEKDAYS_NOMINATIVE.get(tomorrow.weekday(), "Завтра")
    tomorrow_label = f"{tomorrow.day} {RU_MONTHS[tomorrow.month]}"
    tomorrow_prep = RU_WEEKDAYS.get(tomorrow.weekday(), "завтра")

    tasks = get_class_tasks_for_date(tomorrow_str, class_name=class_name)

    if not tasks:
        text = (
            f"🌆 <b>Вечерняя проверка домашнего задания {tomorrow_prep}!</b>\n"
            f"📅 <b>{tomorrow_nom}, {tomorrow_label} (завтра)</b>\n\n"
            f"🎉 <b>На завтра уроков не задано!</b>\n"
            f"Отдыхайте или проверьте расписание в приложении."
        )
    else:
        lines = [
            f"🌆 <b>Вечернее напоминание для {html.escape(class_name)}!</b>",
            f"📅 <b>{tomorrow_nom}, {tomorrow_label} (завтра)</b>",
            f"\n📚 <b>Задания на завтра ({len(tasks)}):</b>"
        ]
        for idx, t in enumerate(tasks, start=1):
            subj = str(t.get('subject', 'Предмет')).strip()
            icon = get_subject_icon(subj)
            desc = str(t.get('description', '')).strip()
            mat_badge = _format_group_material_tag(t)
            lines.append(f"{idx}. {icon} <b>{html.escape(subj)}</b>: {html.escape(desc)}{mat_badge}")

        lines.append("\n💡 <i>Спросите: «Что по алгебре?» или отправьте <code>/dz [предмет]</code>.</i>")
        text = "\n".join(lines)

    uname = await _ensure_bot_username()
    btn = get_portal_keyboard("Открыть в портале", chat_or_type="group", bot_username=uname)
    try:
        await bot.send_message(chat_id=chat_id, text=text, parse_mode="HTML", reply_markup=btn)
        logger.info(f"✅ Group reminder sent to {chat_id} ({group.get('title')})")
    except Exception as e:
        logger.warning(f"Could not send group reminder to {chat_id} with markup: {e}")
        try:
            await bot.send_message(chat_id=chat_id, text=text, parse_mode="HTML")
        except Exception:
            pass

async def send_group_weekly_reminder(group: Dict[str, Any]):
    """Отправляет воскресный недельный дайджест заданий в привязанный групповой чат."""
    chat_id = group.get("chat_id")
    class_name = normalize_class_name(group.get("class_name"), default="")
    if not chat_id or not bot or not class_name:
        return
    now_local = datetime.now(TARGET_TZ)
    monday = now_local.date() + timedelta(days=1)
    sunday = monday + timedelta(days=6)

    days_tasks = {}
    total_count = 0
    for day_offset in range(7):
        curr_d = monday + timedelta(days=day_offset)
        curr_str = curr_d.isoformat()
        t_list = get_class_tasks_for_date(curr_str, class_name=class_name)
        if t_list:
            days_tasks[curr_d] = t_list
            total_count += len(t_list)

    if total_count == 0:
        return

    lines = [
        f"🗓️ <b>План домашнего задания на неделю для {html.escape(class_name)}!</b>",
        f"📅 <b>{monday.day} {RU_MONTHS[monday.month]} – {sunday.day} {RU_MONTHS[sunday.month]}</b>\n"
    ]

    for d_obj, t_list in sorted(days_tasks.items(), key=lambda x: x[0]):
        d_nom = RU_WEEKDAYS_NOMINATIVE.get(d_obj.weekday(), "")
        d_label = f"{d_obj.day} {RU_MONTHS[d_obj.month]}"
        lines.append(f"📌 <b>{d_nom}, {d_label}:</b>")
        for t in t_list:
            subj = str(t.get('subject', 'Предмет')).strip()
            icon = get_subject_icon(subj)
            desc = str(t.get('description', '')).strip()
            mat_badge = _format_group_material_tag(t)
            lines.append(f"  • {icon} <b>{html.escape(subj)}</b>: {html.escape(desc)}{mat_badge}")
        lines.append("")

    lines.append("🚀 <i>Открывайте ДЗ Портал для просмотра фото страниц и расписания:</i>")
    uname = await _ensure_bot_username()
    btn = get_portal_keyboard("Открыть в портале", chat_or_type="group", bot_username=uname)
    try:
        await bot.send_message(
            chat_id=chat_id,
            text="\n".join(lines),
            parse_mode="HTML",
            reply_markup=btn
        )
        logger.info(f"✅ Group weekly reminder sent to {chat_id}")
    except Exception as e:
        logger.warning(f"Could not send group weekly reminder to {chat_id} with markup: {e}")
        try:
            await bot.send_message(chat_id=chat_id, text="\n".join(lines), parse_mode="HTML")
        except Exception:
            pass

_user_activity_cache: Dict[int, float] = {}
_user_activity_profile: Dict[int, Tuple[Optional[str], Optional[str]]] = {}

def record_user_activity(from_user):
    if not from_user or not getattr(from_user, "id", None):
        return
    uid = int(from_user.id)
    uname = getattr(from_user, "username", None)
    nick = f"@{str(uname).strip().lstrip('@')}"[:64] if uname and str(uname).strip() else None
    first_name = getattr(from_user, "first_name", None)
    last_name = getattr(from_user, "last_name", None)
    full_name = f"{first_name or ''} {last_name or ''}".strip()[:120] or None

    now = time.time()
    last_sync = _user_activity_cache.get(uid, 0.0)
    last_prof = _user_activity_profile.get(uid)
    cur_prof = (nick, full_name)
    # Если пользователь сменил @username или имя в Telegram — обновляем БД немедленно без ожидания 10 минут
    if last_prof == cur_prof and (now - last_sync) < 600.0:
        return
    _user_activity_cache[uid] = now
    _user_activity_profile[uid] = cur_prof

    def _sync_worker():
        try:
            upsert_user(
                uid,
                telegram_nick=nick,
                full_name=full_name,
                allow_clear_nick=True,
            )
            from app.services.sync_service import sync_global_user
            sync_global_user(
                uid,
                first_name=first_name,
                last_name=last_name,
                telegram_nick=nick,
                full_name=full_name,
                source="telegram_bot",
            )
        except Exception:
            pass

    try:
        loop = asyncio.get_running_loop()
        loop.run_in_executor(None, _sync_worker)
    except Exception:
        _sync_worker()

def get_local_today() -> date:
    """Returns today's date in target timezone (Asia/Tashkent)."""
    return datetime.now(TARGET_TZ).date()

def build_reminder_notification(
    user_id: int,
    hour: Optional[int] = None,
    class_name: Optional[str] = None,
) -> tuple[str, bool]:
    """
    Builds contextual homework notification text for the user depending on the hour (08:00, 16:00, 18:00).
    Returns (formatted_html_text, has_tasks).
    """
    if not class_name:
        u = get_user(user_id)
        class_name = normalize_class_name(u.get("class_name") if isinstance(u, dict) else None, default="")
    norm_cls = normalize_class_name(class_name, default="")
    if not norm_cls:
        return "", False

    now_local = datetime.now(TARGET_TZ)
    target_hour = hour if hour is not None else now_local.hour

    today = now_local.date()
    tomorrow = today + timedelta(days=1)
    in_2_days = today + timedelta(days=2)
    today_str = today.isoformat()
    tomorrow_str = tomorrow.isoformat()
    in_2_days_str = in_2_days.isoformat()

    pending = get_pending_tasks(user_id, class_name=norm_cls)
    today_tasks = [t for t in pending if str(t.get('due_date')) == today_str]
    tomorrow_tasks = [t for t in pending if str(t.get('due_date')) == tomorrow_str]
    in_2_days_tasks = [t for t in pending if str(t.get('due_date')) == in_2_days_str]
    overdue_tasks = [t for t in pending if str(t.get('due_date')) < today_str]

    today_nom = RU_WEEKDAYS_NOMINATIVE.get(today.weekday(), "Сегодня")
    today_label = f"{today.day} {RU_MONTHS[today.month]}"
    tomorrow_nom = RU_WEEKDAYS_NOMINATIVE.get(tomorrow.weekday(), "Завтра")
    tomorrow_label = f"{tomorrow.day} {RU_MONTHS[tomorrow.month]}"
    tomorrow_prep = RU_WEEKDAYS.get(tomorrow.weekday(), "завтра")
    in_2_days_nom = RU_WEEKDAYS_NOMINATIVE.get(in_2_days.weekday(), "Послезавтра")
    in_2_days_label = f"{in_2_days.day} {RU_MONTHS[in_2_days.month]}"
    in_2_days_prep = RU_WEEKDAYS.get(in_2_days.weekday(), "через 2 дня")

    prefs = get_notification_prefs(user_id)
    include_today = prefs.get('notify_today', True)
    include_tomorrow = prefs.get('notify_tomorrow', True)
    include_2days = prefs.get('notify_2days', True)
    include_overdue = prefs.get('notify_overdue', True)

    def format_task_list(tasks):
        lines = []
        for idx, t in enumerate(tasks, 1):
            icon = get_subject_icon(t.get('subject', ''))
            subj = html.escape(str(t.get('subject', 'Предмет')).strip())
            desc = html.escape(str(t.get('description', '')).strip())
            lines.append(f"  {idx}. {icon} <b>{subj}</b>: {desc}")
        return lines

    if target_hour <= 10:
        # --- 08:00 Morning Reminder ---
        active_today = today_tasks if include_today else []
        active_tomorrow = tomorrow_tasks if include_tomorrow else []
        active_2days = in_2_days_tasks if include_2days else []
        active_overdue = overdue_tasks if include_overdue else []
        has_tasks = bool(active_today or active_tomorrow or active_2days or active_overdue)
        if not has_tasks:
            text = (
                f"☀️ <b>Доброе утро!</b>\n\n"
                f"📅 <i>{today_nom}, {today_label}</i>\n\n"
                f"🎉 По выбранным настройкам нет невыполненных заданий!\n"
                f"Отличного и продуктивного учебного дня! 🚀"
            )
            return text, False

        lines = [
            f"☀️ <b>Доброе утро! Напоминание о домашнем задании:</b>",
            f"📅 <b>{today_nom}, {today_label}</b>",
            ""
        ]
        if active_today:
            lines.append(f"🔴 <b>Сдать сегодня ({len(active_today)}):</b>")
            lines.extend(format_task_list(active_today))
            lines.append("")

        if active_tomorrow:
            lines.append(f"📚 <b>Задания на завтра ({len(active_tomorrow)}):</b>")
            lines.extend(format_task_list(active_tomorrow))
            lines.append("")

        if active_2days:
            lines.append(f"⏳ <b>Дедлайн через 2 дня ({in_2_days_prep}, {in_2_days_label}) ({len(active_2days)}):</b>")
            lines.extend(format_task_list(active_2days))
            lines.append("")

        if active_overdue:
            lines.append(f"⚠️ <b>Просроченные задания ({len(active_overdue)}):</b>")
            lines.extend(format_task_list(active_overdue))
            lines.append("")

        lines.append("🚀 Нажмите кнопку ниже, чтобы открыть ДЗ Портал, посмотреть страницы учебников или отметить сделанным 👇")
        return "\n".join(lines).strip(), True

    elif target_hour <= 16:
        # --- 16:00 Afternoon / After-school Reminder ---
        active_today = today_tasks if include_today else []
        active_tomorrow = tomorrow_tasks if include_tomorrow else []
        active_2days = in_2_days_tasks if include_2days else []
        active_overdue = overdue_tasks if include_overdue else []
        has_tasks = bool(active_tomorrow or active_2days or active_today or active_overdue)
        if not has_tasks:
            text = (
                f"🎒 <b>Дневное напоминание о ДЗ</b>\n\n"
                f"📅 <i>{tomorrow_nom}, {tomorrow_label} (завтра)</i>\n\n"
                f"🎉 По выбранным настройкам нет невыполненных заданий!\n"
                f"Все уроки готовы, можно отдыхать или заняться своими делами ☕"
            )
            return text, False

        lines = [
            f"🎒 <b>Дневное напоминание о домашнем задании!</b>",
            f"📅 <b>{tomorrow_nom}, {tomorrow_label} (завтра)</b>",
            ""
        ]
        if active_tomorrow:
            lines.append(f"📚 <b>Задания на завтра ({len(active_tomorrow)}):</b>")
            lines.extend(format_task_list(active_tomorrow))
            lines.append("")

        if active_2days:
            lines.append(f"⏳ <b>Дедлайн через 2 дня ({in_2_days_prep}, {in_2_days_label}) ({len(active_2days)}):</b>")
            lines.extend(format_task_list(active_2days))
            lines.append("")

        if active_today:
            lines.append(f"⏳ <b>Осталось сдать на сегодня ({len(active_today)}):</b>")
            lines.extend(format_task_list(active_today))
            lines.append("")

        if active_overdue:
            lines.append(f"⚠️ <b>Просроченные долги ({len(active_overdue)}):</b>")
            lines.extend(format_task_list(active_overdue))
            lines.append("")

        lines.append("🚀 Нажмите кнопку ниже, чтобы открыть ДЗ Портал, сверить фото заданий и отметить сделанным 👇")
        return "\n".join(lines).strip(), True

    else:
        # --- 18:00 Evening Reminder ---
        active_today = today_tasks if include_today else []
        active_tomorrow = tomorrow_tasks if include_tomorrow else []
        active_2days = in_2_days_tasks if include_2days else []
        active_overdue = overdue_tasks if include_overdue else []
        has_tasks = bool(active_tomorrow or active_2days or active_today or active_overdue)
        if not has_tasks:
            text = (
                f"🌆 <b>Вечерний чек-лист ДЗ</b>\n\n"
                f"📅 <i>{tomorrow_nom}, {tomorrow_label} (завтра)</i>\n\n"
                f"🎉 По выбранным настройкам нет невыполненных заданий!\n"
                f"Все уроки сделаны, приятного вечера и хорошего отдыха ✨"
            )
            return text, False

        lines = [
            f"🌆 <b>Вечерняя проверка домашнего задания {tomorrow_prep}!</b>",
            f"📅 <b>{tomorrow_nom}, {tomorrow_label}</b>",
            ""
        ]
        if active_tomorrow:
            lines.append(f"📚 <b>Задания на завтра ({len(active_tomorrow)}):</b>")
            lines.extend(format_task_list(active_tomorrow))
            lines.append("")

        if active_2days:
            lines.append(f"⏳ <b>Дедлайн через 2 дня ({in_2_days_prep}, {in_2_days_label}) ({len(active_2days)}):</b>")
            lines.extend(format_task_list(active_2days))
            lines.append("")

        if active_today:
            lines.append(f"⏳ <b>Осталось сдать сегодня ({len(active_today)}):</b>")
            lines.extend(format_task_list(active_today))
            lines.append("")

        if active_overdue:
            lines.append(f"⚠️ <b>Не сданные ранее долги ({len(active_overdue)}):</b>")
            lines.extend(format_task_list(active_overdue))
            lines.append("")

        lines.append("🚀 Нажмите кнопку ниже, чтобы открыть ДЗ Портал, просмотреть прикреплённые фото или отметить сделанным 👇")
        return "\n".join(lines).strip(), True

def build_tomorrow_notification(user_id: int) -> tuple[str, bool]:
    """
    Builds tomorrow's homework notification text and returns (formatted_text, has_tasks).
    Backward-compatible alias for build_reminder_notification(user_id, hour=18).
    """
    return build_reminder_notification(user_id, hour=18)

async def send_scheduled_reminder(target_hour: Optional[int] = None):
    """
    Scheduled job sending targeted homework notifications to all registered students
    at 08:00, 16:00, and 18:00 local time (Asia/Tashkent).
    """
    if not bot:
        logger.warning("⏰ send_scheduled_reminder skipped: Telegram Bot instance is not initialized")
        return

    now_local = datetime.now(TARGET_TZ)
    current_hour = target_hour if target_hour is not None else now_local.hour
    logger.info(f"⏰ Running scheduled reminder for hour={current_hour} (local time: {now_local.strftime('%Y-%m-%d %H:%M:%S %Z')})...")

    users = get_all_users(class_name=None, verified_only=True)
    if not users:
        users = [
            au for aid in get_admin_ids()
            for au in [get_user(aid)]
            if isinstance(au, dict) and normalize_class_name(au.get("class_name"), default="")
        ]

    sent_count = 0
    skipped_count = 0
    for u in users:
        uid = u.get("id")
        if not uid:
            continue
        u_cls = normalize_class_name(u.get("class_name"), default="")
        if not u_cls:
            continue
        try:
            # Check personal notification preferences
            prefs = get_notification_prefs(uid)
            pref_key = f"notify_{current_hour:02d}"
            if not prefs.get(pref_key, True):
                skipped_count += 1
                logger.info(f"⏭ Skipping user {uid}: {pref_key} is disabled")
                continue

            text, has_tasks = build_reminder_notification(uid, hour=current_hour, class_name=u_cls)
            if has_tasks:
                await bot.send_message(
                    chat_id=uid,
                    text=text,
                    parse_mode="HTML",
                    reply_markup=get_portal_keyboard("🚀 Открыть ДЗ Портал")
                )
                sent_count += 1
                await asyncio.sleep(0.05)
            else:
                skipped_count += 1
        except Exception as e:
            logger.warning(f"Could not send reminder (hour={current_hour}) to user {uid}: {e}")

    logger.info(f"⏰ Scheduled reminder for hour={current_hour} finished: sent {sent_count} notifications, {skipped_count} skipped (no tasks).")

async def send_evening_reminder():
    """Backward-compatible wrapper calling send_scheduled_reminder for 18:00."""
    await send_scheduled_reminder(target_hour=18)

async def check_and_send_minutely_reminders():
    """
    Called every minute by background scheduler.
    Dispatches:
    1. Daily built-in auto-reminder once a day at 18:00 (Asia/Tashkent) for students with notify_18 enabled.
    2. Any custom time (e.g. 07:30, 20:00) explicitly added by the user when notify_custom is enabled.
    3. Active group chat reminders.
    """
    if not bot:
        return
    now_local = datetime.now(TARGET_TZ)
    cur_time_str = now_local.strftime("%H:%M")
    cur_hour = now_local.hour
    cur_min = now_local.minute

    users = get_all_users(class_name=None, verified_only=True)
    if not users:
        users = [
            au for aid in get_admin_ids()
            for au in [get_user(aid)]
            if isinstance(au, dict) and normalize_class_name(au.get("class_name"), default="")
        ]

    sent_users = set()

    for u in users:
        uid = u.get("id")
        if not uid or uid in sent_users:
            continue
        u_cls = normalize_class_name(u.get("class_name"), default="")
        if not u_cls:
            continue
        try:
            prefs = get_notification_prefs(uid)
            should_send = False

            # 1. Встроенное авто-напоминание раз в день в 18:00:
            if cur_hour == 18 and cur_min == 0 and prefs.get("notify_18", True):
                should_send = True

            # 2. Персональное время, добавленное пользователем (например 07:00, 19:30):
            if not should_send and prefs.get("notify_custom", False):
                c_times = prefs.get("custom_times")
                if not c_times and prefs.get("custom_time"):
                    c_times = parse_custom_times(prefs.get("custom_time"))
                if c_times and cur_time_str in c_times:
                    should_send = True

            if should_send:
                text, has_tasks = build_reminder_notification(uid, hour=cur_hour, class_name=u_cls)
                if has_tasks:
                    await bot.send_message(
                        chat_id=uid,
                        text=text,
                        parse_mode="HTML",
                        reply_markup=get_portal_keyboard("🚀 Открыть ДЗ Портал")
                    )
                    sent_users.add(uid)
                    await asyncio.sleep(0.05)
        except Exception as err:
            logger.warning(f"Error checking reminder for user {uid} at {cur_time_str}: {err}")

    # 3. Отправка напоминаний в активные групповые чаты класса
    try:
        active_groups = get_active_group_chats()
        for g in active_groups:
            g_remind_time = normalize_time_str(g.get("remind_time") or "18:00")
            if g_remind_time == cur_time_str:
                await send_group_daily_reminder(g)
    except Exception as g_err:
        logger.warning(f"Error checking group reminders at {cur_time_str}: {g_err}")

def build_weekly_notification(
    user_id: int,
    start_date: Optional[date] = None,
    end_date: Optional[date] = None,
    class_name: Optional[str] = None,
) -> tuple[str, bool]:
    """
    Builds a weekly summary of all upcoming homework assignments
    grouped by day of the week for the upcoming school week.
    Returns (formatted_html_text, has_tasks).
    """
    if not class_name:
        u = get_user(user_id)
        class_name = normalize_class_name(u.get("class_name") if isinstance(u, dict) else None, default="")
    norm_cls = normalize_class_name(class_name, default="")
    if not norm_cls:
        return "", False

    now_local = datetime.now(TARGET_TZ)
    today = now_local.date()

    if start_date is None or end_date is None:
        if today.weekday() == 6:  # Воскресенье
            # Предстоящая учебная неделя: пн - вс
            start_date = today + timedelta(days=1)
            end_date = start_date + timedelta(days=6)
        elif today.weekday() == 0:  # Понедельник
            start_date = today
            end_date = today + timedelta(days=6)
        else:
            # Ближайшие 7 дней от сегодня
            start_date = today
            end_date = today + timedelta(days=7)

    start_str = start_date.isoformat()
    end_str = end_date.isoformat()

    pending = get_pending_tasks(user_id, class_name=norm_cls)
    week_tasks = [t for t in pending if start_str <= str(t.get('due_date', '')) <= end_str]

    start_lbl = f"{start_date.day} {RU_MONTHS[start_date.month]}"
    end_lbl = f"{end_date.day} {RU_MONTHS[end_date.month]}"

    if not week_tasks:
        text = (
            f"🗓️ <b>ДЗ на неделю · {html.escape(norm_cls)} ({start_lbl} — {end_lbl})</b>\n\n"
            f"🎉 <b>На предстоящую неделю нет невыполненных заданий!</b>\n"
            f"Все уроки готовы или ещё не записаны в расписание. Отличного отдыха! ✨"
        )
        return text, False

    by_date: Dict[str, List[Dict[str, Any]]] = {}
    for t in week_tasks:
        d = str(t.get('due_date', ''))
        by_date.setdefault(d, []).append(t)

    sorted_dates = sorted(by_date.keys())
    lines = [
        f"🗓️ <b>ПЛАН Д/З НА ПРЕДСТОЯЩУЮ НЕДЕЛЮ ({html.escape(norm_cls)} класс)</b>",
        f"📅 <i>Период: {start_lbl} — {end_lbl}</i>\n"
    ]

    for d_str in sorted_dates:
        d_tasks = by_date[d_str]
        try:
            d_obj = datetime.strptime(d_str, "%Y-%m-%d").date()
            weekday_nom = RU_WEEKDAYS_NOMINATIVE.get(d_obj.weekday(), "День")
            date_lbl = f"{d_obj.day} {RU_MONTHS[d_obj.month]}"
        except Exception:
            weekday_nom = "Срок"
            date_lbl = d_str

        lines.append(f"🔹 <b>{weekday_nom}, {date_lbl} ({len(d_tasks)}):</b>")
        for idx, t in enumerate(d_tasks, 1):
            icon = get_subject_icon(t.get('subject', ''))
            subj = html.escape(str(t.get('subject', 'Предмет')).strip())
            desc = html.escape(str(t.get('description', '')).strip())
            lines.append(f"  {idx}. {icon} <b>{subj}</b>: {desc}")
        lines.append("")

    lines.append(f"📊 Всего заданий на неделю: <b>{len(week_tasks)}</b>")
    lines.append("🚀 Нажмите кнопку ниже, чтобы открыть ДЗ Портал, посмотреть страницы учебников или отметить сделанным 👇")
    return "\n".join(lines).strip(), True

async def send_weekly_reminder():
    """
    Weekly automated digest sent every Sunday at 18:00 (Asia/Tashkent),
    summarizing all homework for the upcoming week.
    """
    if not bot:
        logger.warning("⏰ send_weekly_reminder skipped: Telegram Bot instance is not initialized")
        return

    now_local = datetime.now(TARGET_TZ)
    logger.info(f"📅 Running weekly reminder for upcoming week (local time: {now_local.strftime('%Y-%m-%d %H:%M:%S %Z')})...")

    users = get_all_users(class_name=None, verified_only=True)
    if not users:
        users = [
            au for aid in get_admin_ids()
            for au in [get_user(aid)]
            if isinstance(au, dict) and normalize_class_name(au.get("class_name"), default="")
        ]

    sent_count = 0
    skipped_count = 0
    for u in users:
        uid = u.get("id")
        if not uid:
            continue
        u_cls = normalize_class_name(u.get("class_name"), default="")
        if not u_cls:
            continue
        try:
            prefs = get_notification_prefs(uid)
            if not prefs.get("notify_weekly", True):
                skipped_count += 1
                logger.info(f"⏭ Skipping user {uid}: notify_weekly is disabled")
                continue

            text, has_tasks = build_weekly_notification(uid, class_name=u_cls)
            if has_tasks:
                await bot.send_message(
                    chat_id=uid,
                    text=text,
                    parse_mode="HTML",
                    reply_markup=get_portal_keyboard("🗓️ Открыть Портал на неделю")
                )
                sent_count += 1
                await asyncio.sleep(0.05)
            else:
                skipped_count += 1
        except Exception as e:
            logger.warning(f"Could not send weekly reminder to user {uid}: {e}")

    # 2. Отправка недельного плана в активные групповые чаты класса
    try:
        active_groups = get_active_group_chats()
        for g in active_groups:
            if g.get("is_active", 1):
                await send_group_weekly_reminder(g)
    except Exception as g_err:
        logger.warning(f"Error checking group weekly reminders: {g_err}")

    logger.info(f"📅 Weekly reminder finished: sent {sent_count} notifications, {skipped_count} skipped.")

# ─────────────────────────────────────────────────────────────
# NOTIFICATION SETTINGS HELPERS
# ─────────────────────────────────────────────────────────────

def build_settings_text(prefs) -> str:
    if isinstance(prefs, int):
        prefs = get_notification_prefs(prefs)
    elif not isinstance(prefs, dict):
        prefs = {}
    def st(enabled: bool) -> str:
        return "ВКЛ ✅" if enabled else "ВЫКЛ ❌"

    c_times = prefs.get('custom_times')
    if not c_times and prefs.get('custom_time'):
        c_times = parse_custom_times(prefs.get('custom_time'))
    if not c_times:
        c_times = []

    lines = [
        "⚙️ <b>Настройки личных напоминаний</b>\n",
        "⏰ <b>АВТО-НАПОМИНАНИЕ (Раз в день):</b>",
        f"🌆 <b>18:00</b> — Ежедневная сводка Д/З   [{st(prefs.get('notify_18', True))}]\n",
        "🕒 <b>СВОЁ ВРЕМЯ (Доп. часы):</b>"
    ]
    if c_times:
        for ct in c_times:
            lines.append(f"🔔 <b>{ct}</b> — Личное время [ВКЛ ✅]")
    else:
        lines.append("<i>Пока нет добавленных часов (можно добавить своё время через /addtime 07:30 или кнопкой ниже).</i>")

    lines.append("")
    lines.append("📋 <b>КАКИЕ Д/З НАПОМИНАТЬ (Фильтр):</b>")
    lines.append(f"📌 <b>На сегодня</b> — Сдать сегодня        [{st(prefs.get('notify_today', True))}]")
    lines.append(f"📚 <b>На завтра</b> — Сдать завтра         [{st(prefs.get('notify_tomorrow', True))}]")
    lines.append(f"⏳ <b>На послезавтра</b> — За 2 дня до сдачи [{st(prefs.get('notify_2days', True))}]")
    lines.append(f"⚠️ <b>Просроченные</b> — Долги и дедлайны  [{st(prefs.get('notify_overdue', True))}]\n")
    lines.append("<i>Нажми на нужную кнопку ниже, чтобы изменить настройки.</i>")

    return "\n".join(lines)

def build_settings_keyboard(prefs) -> InlineKeyboardMarkup:
    if isinstance(prefs, int):
        prefs = get_notification_prefs(prefs)
    elif not isinstance(prefs, dict):
        prefs = {}
    def label(key: str, emoji: str, time: str) -> str:
        on = prefs.get(key, True)
        return f"{emoji} {time} {'✅' if on else '❌'}"

    c_times = prefs.get('custom_times')
    if not c_times and prefs.get('custom_time'):
        c_times = parse_custom_times(prefs.get('custom_time'))
    if not c_times:
        c_times = []

    rows = [
        [
            InlineKeyboardButton(text=label("notify_18", "🌆", "18:00 (раз в день)"), callback_data="toggle_notif:18")
        ]
    ]

    if c_times:
        time_buttons = [InlineKeyboardButton(text=f"🔔 {ct} ✕", callback_data=f"del_time:{ct}") for ct in c_times]
        for i in range(0, len(time_buttons), 2):
            rows.append(time_buttons[i:i+2])

    rows.append([
        InlineKeyboardButton(text="➕ Добавить своё время", callback_data="add_time_menu")
    ])

    rows.append([
        InlineKeyboardButton(text=label("notify_today", "📌", "На сегодня"), callback_data="toggle_notif:today"),
        InlineKeyboardButton(text=label("notify_tomorrow", "📚", "На завтра"), callback_data="toggle_notif:tomorrow")
    ])

    rows.append([
        InlineKeyboardButton(text=label("notify_2days", "⏳", "На послезавтра"), callback_data="toggle_notif:2days"),
        InlineKeyboardButton(text=label("notify_overdue", "⚠️", "Просроченные"), callback_data="toggle_notif:overdue")
    ])

    rows.append([
        _make_portal_button("⚙️ Открыть Настройки в WebApp")
    ])

    return InlineKeyboardMarkup(inline_keyboard=rows)

_AWAITING_ACCESS_NAME: Dict[int, Dict[str, Any]] = {}


def _prune_awaiting_access() -> None:
    now = time.time()
    for uid in [k for k, v in _AWAITING_ACCESS_NAME.items() if (now - float(v.get("ts") or 0)) > 1800]:
        _AWAITING_ACCESS_NAME.pop(uid, None)
    if len(_AWAITING_ACCESS_NAME) > 500:
        _AWAITING_ACCESS_NAME.clear()


def _build_verification_reply_keyboard() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(
        keyboard=[[KeyboardButton(text="📱 Подтвердить номер телефона", request_contact=True)]],
        resize_keyboard=True,
        one_time_keyboard=True,
    )


def _build_verification_inline_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[[
            InlineKeyboardButton(text="📝 Номера нет в списке? Подать заявку", callback_data="auth_no_phone")
        ]]
    )


def _build_class_picker_keyboard(classes: List[str]) -> InlineKeyboardMarkup:
    rows = []
    cur_row = []
    for cls in classes[:30]:
        cb_data = f"auth_pick_cls:{cls}"
        if len(cb_data.encode("utf-8")) > 64:
            continue
        cur_row.append(InlineKeyboardButton(text=cls, callback_data=cb_data))
        if len(cur_row) == 3:
            rows.append(cur_row)
            cur_row = []
    if cur_row:
        rows.append(cur_row)
    return InlineKeyboardMarkup(inline_keyboard=rows)


def _get_verified_user_and_class(from_user) -> Tuple[bool, Optional[Dict[str, Any]], str, bool]:
    """
    Строгий порядок проверки:
    1) Админы из ADMIN_IDS (или explicit role='admin' / ADMIN_NICKS)
    2) Пользователь в БД с is_verified = True и непустым class_name
    3) Неверифицированный или без class_name -> (False, u, "", False)
    """
    if not from_user or not getattr(from_user, "id", None):
        return False, None, "", False
    uid = int(from_user.id)
    uname = getattr(from_user, "username", None)
    u = get_user(uid)
    if is_admin_identity(user_id=uid, telegram_nick=uname, role=u.get("role") if isinstance(u, dict) else None):
        if not u:
            nick = f"@{uname}" if uname else None
            fname = f"{getattr(from_user, 'first_name', '') or ''} {getattr(from_user, 'last_name', '') or ''}".strip() or None
            upsert_user(uid, telegram_nick=nick, full_name=fname, role="admin", is_verified=True)
            u = get_user(uid)
        eff_cls = normalize_class_name(u.get("class_name") if isinstance(u, dict) else None, default="")
        return True, u, eff_cls, True

    if isinstance(u, dict) and bool(u.get("is_verified")):
        eff_cls = normalize_class_name(u.get("class_name"), default="")
        if eff_cls:
            return True, u, eff_cls, False

    return False, u, "", False


def _resolve_target_class(event_obj) -> Tuple[bool, str, bool]:
    """Возвращает (allowed, class_name, is_group) для Message или CallbackQuery.
    Если группа или пользователь ещё не привязаны к классу (class_name is None/пустой), фолбэк НЕ подставляется."""
    chat = event_obj.chat if isinstance(event_obj, Message) else (event_obj.message.chat if getattr(event_obj, "message", None) else None)
    is_group = bool(chat and chat.type in ("group", "supergroup", "channel"))
    if is_group:
        grp = get_group_chat(chat.id)
        raw_cls = grp.get("class_name") if isinstance(grp, dict) else None
        cls = normalize_class_name(raw_cls, default="") if raw_cls and str(raw_cls).strip() else ""
        if not cls:
            return False, "", True
        return True, cls, True
    ok, _, cls, _ = _get_verified_user_and_class(event_obj.from_user)
    return ok, cls, False


def _build_verified_portal_markup(user_class: str, include_web_btn: bool = True) -> InlineKeyboardMarkup:
    rows = [
        [_make_portal_button(f"🚀 Открыть ДЗ Портал ({user_class})")],
        [
            InlineKeyboardButton(text="🏆 Таблица лидеров", callback_data="open_leaderboard"),
            InlineKeyboardButton(text="⚙️ Уведомления", callback_data="open_settings"),
        ],
    ]
    if include_web_btn and WEB_APP_URL:
        rows.append([InlineKeyboardButton(text="🌐 Войти в браузере / PWA", callback_data="auth_web_login")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


async def _send_verification_gate(message: Message, extra_note: str = "") -> None:
    if not message.from_user:
        return
    uid = message.from_user.id
    user_name = html.escape(message.from_user.first_name or "ученик")
    pending = get_pending_access_request(uid)
    note_block = f"{extra_note}\n\n" if extra_note else ""

    if pending:
        req_cls = html.escape(str(pending.get("requested_class") or ""))
        req_name = html.escape(str(pending.get("full_name") or ""))
        await safe_reply(
            message,
            f"⏳ <b>{user_name}</b>, ваша заявка в класс <b>{req_cls}</b> ({req_name}) уже отправлена на проверку!\n\n"
            f"Как только староста или администратор одобрит её, я сразу пришлю уведомление.\n\n"
            f"💡 <i>Если у вас есть сим-карта из базы школы — вы можете моментально войти по кнопке внизу «📱 Подтвердить номер телефона».</i>",
            reply_markup=_build_verification_reply_keyboard(),
        )
        return

    await safe_reply(
        message,
        f"👋 Привет, <b>{user_name}</b>!\n\n"
        f"{note_block}"
        f"🎒 Это школьный <b>ДЗ Портал</b>. Чтобы открыть задания именно вашего класса, подтвердите номер телефона — система автоматически найдёт вас в списке школы.\n\n"
        f"🔒 <i>Номер не сохраняется и не записывается в логи — проверяется только криптографический хэш.</i>\n\n"
        f"Нажмите кнопку <b>«📱 Подтвердить номер телефона»</b> внизу 👇",
        reply_markup=_build_verification_reply_keyboard(),
    )
    await message.answer(
        "Если вашего номера нет в базе школы (например, там номер родителей или другая SIM):",
        reply_markup=_build_verification_inline_keyboard(),
    )


async def _ensure_private_verified(message: Message) -> Tuple[bool, str, bool]:
    """Проверяет доступ в личном чате или привязанной группе и при отказе выводит нужную подсказку."""
    ok, cls, is_group = _resolve_target_class(message)
    if ok:
        return True, cls, is_group
    if is_group:
        await safe_reply(
            message,
            "⚠️ <b>Эта группа ещё не привязана к классу.</b>\n\n"
            "Сначала подтвердите свой аккаунт в личке бота или попросите старосту/администратора привязать чат:\n"
            "<code>/setclass 9-Б</code>"
        )
        return False, "", True
    await _send_verification_gate(message)
    return False, "", False


async def _send_web_login_link(target_message: Message, user_id: int) -> None:
    ok, _, user_class, _ = _get_verified_user_and_class(target_message.from_user if target_message.from_user and target_message.from_user.id == user_id else type("_U", (), {"id": user_id, "username": None})())
    if not ok:
        await safe_reply(target_message, "⛔ Сначала подтвердите свой класс через /start.")
        return
    tok = create_auth_token(user_id, token_type="one_time", ttl_seconds=600)
    short_code = create_short_login_code(user_id, ttl_seconds=600)
    if not tok and not short_code:
        await safe_reply(target_message, "❌ Не удалось сгенерировать данные входа. Попробуйте через минуту.")
        return
    login_url = f"{WEB_APP_URL}/auth?token={tok}" if tok else WEB_APP_URL
    kb = InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="🌐 Открыть в браузере", url=login_url)]]) if tok else None
    code_block = (
        f"\n\n📱 <b>Код для PWA / iPhone</b> <i>(если открываете иконку с экрана Домой)</i>:\n"
        f"<code>{html.escape(short_code)}</code> <i>(нажмите, чтобы скопировать)</i>"
    ) if short_code else ""
    cls_suffix = f" ({html.escape(user_class)})" if user_class else ""
    await safe_reply(
        target_message,
        f"🔑 <b>Одноразовый вход в браузер / PWA{cls_suffix}</b>{code_block}\n\n"
        f"• Действует <b>10 минут</b> и срабатывает <b>1 раз</b>.\n"
        f"• После входа устройство запоминается на <b>180 дней</b> с автопродлением.\n\n"
        f"⚠️ <i>Никому не пересылайте код и ссылку!</i>",
        reply_markup=kb,
    )


async def _dispatch_access_request_notifications(req_row: Dict[str, Any]) -> None:
    if not bot or not req_row:
        return
    req_id = int(req_row.get("id") or 0)
    uid = int(req_row.get("telegram_id") or 0)
    req_cls = normalize_class_name(req_row.get("requested_class"), default="")
    if not req_cls:
        return
    f_name = html.escape(str(req_row.get("full_name") or f"Ученик #{uid}"))
    raw_nick = str(req_row.get("telegram_nick") or "").strip().lstrip("@")
    nick_str = f" (@{html.escape(raw_nick)})" if raw_nick else ""

    mods = get_class_moderators(req_cls)
    recipients: List[int] = [int(m["id"]) for m in (mods or []) if m.get("id")]
    if not recipients:
        recipients = sorted(int(aid) for aid in get_admin_ids() if aid)

    msg_text = (
        f"🆕 <b>Заявка на доступ в класс {html.escape(req_cls)}</b>\n\n"
        f"👤 Имя: <b>{f_name}</b>{nick_str}\n"
        f"🆔 Telegram ID: <code>{uid}</code>\n"
        f"🏫 Класс: <b>{html.escape(req_cls)}</b>\n\n"
        f"<i>Проверьте ученика и подтвердите доступ:</i>"
    )
    kb = InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="✅ Одобрить", callback_data=f"req_approve:{req_id}"),
        InlineKeyboardButton(text="❌ Отклонить", callback_data=f"req_reject:{req_id}"),
    ]])
    for rid in recipients:
        try:
            await bot.send_message(chat_id=rid, text=msg_text, parse_mode="HTML", reply_markup=kb)
        except Exception as e:
            logger.warning(f"Failed notifying reviewer {rid} for access request #{req_id}: {e}")


@dp.message(Command("settings", "уведомления", "notif"))
async def handle_settings(message: Message):
    if await _reject_if_group_command(message):
        return
    allowed, _, _ = await _ensure_private_verified(message)
    if not allowed:
        return
    record_user_activity(message.from_user)
    prefs = get_notification_prefs(message.from_user.id)
    await safe_reply(
        message,
        build_settings_text(prefs),
        reply_markup=build_settings_keyboard(prefs)
    )

@dp.message(Command("addtime", "добавить"))
async def handle_add_time(message: Message, command: CommandObject = None):
    if await _reject_if_group_command(message):
        return
    allowed, _, _ = await _ensure_private_verified(message)
    if not allowed:
        return
    record_user_activity(message.from_user)
    arg = command.args.strip() if command and command.args else ""
    norm = normalize_time_str(arg)
    if not norm:
        await message.answer(
            "❌ Укажите корректное время в формате <b>ЧЧ:ММ</b> или час, например:\n"
            "• <code>/addtime 07:00</code>\n"
            "• <code>/addtime 7</code>\n"
            "• <code>/addtime 19:30</code>"
        )
        return
    uid = message.from_user.id
    prefs = get_notification_prefs(uid)
    c_times = list(prefs.get("custom_times", []))
    if norm not in c_times:
        c_times.append(norm)
    c_times.sort()
    upsert_notification_prefs(
        user_id=uid,
        notify_08=prefs.get("notify_08", True),
        notify_16=prefs.get("notify_16", True),
        notify_18=prefs.get("notify_18", True),
        notify_2days=prefs.get("notify_2days", True),
        notify_weekly=prefs.get("notify_weekly", True),
        notify_today=prefs.get("notify_today", True),
        notify_tomorrow=prefs.get("notify_tomorrow", True),
        notify_overdue=prefs.get("notify_overdue", True),
        notify_custom=True,
        custom_times=c_times
    )
    updated = get_notification_prefs(uid)
    await message.answer(
        f"✅ Время <b>{norm}</b> успешно добавлено в ваше расписание напоминаний!\n\n"
        f"Бот будет напоминать о заданиях в это время.",
        reply_markup=build_settings_keyboard(updated)
    )

@dp.message(Command("deltime", "удалить"))
async def handle_del_time(message: Message, command: CommandObject = None):
    if await _reject_if_group_command(message):
        return
    allowed, _, _ = await _ensure_private_verified(message)
    if not allowed:
        return
    record_user_activity(message.from_user)
    arg = command.args.strip() if command and command.args else ""
    norm = normalize_time_str(arg)
    if not norm:
        await message.answer(
            "❌ Укажите время для удаления (например, <code>/deltime 07:00</code>)."
        )
        return
    uid = message.from_user.id
    prefs = get_notification_prefs(uid)
    c_times = [t for t in prefs.get("custom_times", []) if t != norm]
    upsert_notification_prefs(
        user_id=uid,
        notify_08=prefs.get("notify_08", True),
        notify_16=prefs.get("notify_16", True),
        notify_18=prefs.get("notify_18", True),
        notify_2days=prefs.get("notify_2days", True),
        notify_weekly=prefs.get("notify_weekly", True),
        notify_today=prefs.get("notify_today", True),
        notify_tomorrow=prefs.get("notify_tomorrow", True),
        notify_overdue=prefs.get("notify_overdue", True),
        notify_custom=bool(c_times),
        custom_times=c_times
    )
    updated = get_notification_prefs(uid)
    await message.answer(
        f"🗑️ Время <b>{norm}</b> удалено из вашего расписания.",
        reply_markup=build_settings_keyboard(updated)
    )

@dp.message(Command("time", "время", "times"))
async def handle_set_time(message: Message, command: CommandObject = None):
    if await _reject_if_group_command(message):
        return
    allowed, _, _ = await _ensure_private_verified(message)
    if not allowed:
        return
    record_user_activity(message.from_user)
    arg = command.args.strip() if command and command.args else ""
    if not arg:
        uid = message.from_user.id
        prefs = get_notification_prefs(uid)
        await message.answer(
            build_settings_text(prefs),
            parse_mode="HTML",
            reply_markup=build_settings_keyboard(prefs)
        )
        return
    await handle_add_time(message, command)

def format_leaderboard_text(leaders: List[Dict[str, Any]], class_name: Optional[str] = None) -> str:
    norm_cls = normalize_class_name(class_name, default="") if class_name else ""
    cls_lbl = html.escape(norm_cls) if norm_cls else "класс"
    if not leaders:
        return (
            f"🏆 <b>Таблица лидеров {cls_lbl} класса</b>\n\n"
            "Пока нет данных об активности. Добавляйте задания и загружайте фото, чтобы занять 1-е место!"
        )
    medals = {1: "🥇", 2: "🥈", 3: "🥉"}
    lines = [
        f"🏆 <b>Таблица лидеров редакторов ({cls_lbl})</b>\n",
        "<i>Баллы начисляются за вклад в общее дело:</i>",
        "➕ Задание: <b>+5</b> | 📸 Фото/конспект: <b>+3</b> | ✅ Выполнение: <b>+1</b>\n"
    ]
    for item in leaders[:10]:
        rank = item["rank"]
        medal = medals.get(rank, f"<b>{rank}.</b>")
        name = html.escape(str(item.get("name", "Ученик")))
        badge = item.get("badge", "")
        score = item["score"]
        t = item["tasks"]
        m = item["materials"]
        c = item["completions"]
        lines.append(f"{medal} <b>{name}</b> — <b>{score}</b> очк. ({badge})")
        lines.append(f"    └ 📝 Заданий: {t} | 📸 Фото: {m} | ✅ Сдано: {c}")
    return "\n".join(lines)

@dp.callback_query()
async def handle_done_callback(callback: CallbackQuery):
    data_str = callback.data or ""

    # ── Верификация: резервная заявка и выбор класса ───────
    if data_str == "auth_no_phone":
        await callback.answer()
        classes = get_available_classes()
        kb = _build_class_picker_keyboard(classes)
        await callback.message.answer(
            "🏫 <b>Выберите ваш класс из списка:</b>\n"
            "<i>После выбора введите имя и фамилию — заявку проверят староста или администратор.</i>",
            parse_mode="HTML",
            reply_markup=kb,
        )
        return

    if data_str.startswith("auth_pick_cls:"):
        chosen_cls = normalize_class_name(data_str.split(":", 1)[1])
        classes = get_available_classes()
        if not chosen_cls or chosen_cls not in classes:
            await callback.answer("Некорректный класс", show_alert=True)
            return
        _prune_awaiting_access()
        _AWAITING_ACCESS_NAME[callback.from_user.id] = {"class_name": chosen_cls, "ts": time.time()}
        await callback.answer()
        await callback.message.answer(
            f"✍️ Выбран класс <b>{html.escape(chosen_cls)}</b>.\n\n"
            f"Отправьте одним сообщением ваши <b>Имя и Фамилию</b> (например: <i>Иван Петров</i>):",
            parse_mode="HTML",
        )
        return

    if data_str == "auth_web_login":
        await callback.answer()
        ok, _, _, _ = _get_verified_user_and_class(callback.from_user)
        if not ok:
            await callback.message.answer("⛔ Сначала подтвердите свой класс через /start.")
            return
        await _send_web_login_link(callback.message, callback.from_user.id)
        return

    # ── Модерация заявок на доступ (Одобрить / Отклонить) ───
    if data_str.startswith(("req_approve:", "req_reject:")):
        action, raw_id = data_str.split(":", 1)
        if not raw_id.isdigit():
            await callback.answer("Некорректный ID заявки", show_alert=True)
            return
        req_id = int(raw_id)
        req_row = get_access_request_by_id(req_id)
        if not req_row:
            await callback.answer("Заявка не найдена", show_alert=True)
            return

        reviewer = callback.from_user
        reviewer_db = get_user(reviewer.id) or {"id": reviewer.id, "telegram_nick": f"@{reviewer.username}" if reviewer.username else None}
        req_cls = normalize_class_name(req_row.get("requested_class"), default="")
        if not req_cls:
            await callback.answer("Некорректный класс в заявке", show_alert=True)
            return
        is_adm = _is_bot_admin(reviewer)
        if not is_adm and not is_staff_for_class(reviewer_db, req_cls):
            await callback.answer("⛔ Одобрять заявки может только админ или староста этого класса.", show_alert=True)
            return

        if req_row.get("status") != "pending":
            await callback.answer(f"Заявка уже обработана ({req_row.get('status')})", show_alert=True)
            return

        approve = (action == "req_approve")
        resolved = resolve_access_request(req_id, approve=approve, reviewer_id=reviewer.id)
        if not resolved:
            await callback.answer("Заявка уже была обработана другим проверяющим", show_alert=True)
            return

        reviewer_label = html.escape(f"@{reviewer.username}" if reviewer.username else (reviewer.first_name or str(reviewer.id)))
        stu_uid = int(resolved["telegram_id"])
        stu_name = html.escape(str(resolved.get("full_name") or f"Ученик #{stu_uid}"))
        status_line = f"✅ <b>ОДОБРЕНО</b> ({reviewer_label})" if approve else f"❌ <b>ОТКЛОНЕНО</b> ({reviewer_label})"
        await callback.answer("✅ Одобрено!" if approve else "❌ Отклонено")
        try:
            await callback.message.edit_text(
                f"{status_line}\n\n"
                f"👤 {stu_name} (<code>{stu_uid}</code>)\n"
                f"🏫 Класс: <b>{html.escape(req_cls)}</b>",
                parse_mode="HTML",
            )
        except Exception:
            pass

        if bot:
            try:
                if approve:
                    await bot.send_message(
                        chat_id=stu_uid,
                        text=(
                            f"🎉 <b>Доступ открыт!</b>\n\n"
                            f"Ваша заявка подтверждена. Вы зачислены в класс <b>{html.escape(req_cls)}</b>.\n\n"
                            f"Нажмите кнопку ниже, чтобы открыть портал 👇"
                        ),
                        parse_mode="HTML",
                        reply_markup=_build_verified_portal_markup(req_cls, include_web_btn=True),
                    )
                else:
                    await bot.send_message(
                        chat_id=stu_uid,
                        text=(
                            f"❌ <b>Заявка в класс {html.escape(req_cls)} отклонена.</b>\n\n"
                            f"Если это ошибка — попробуйте подтвердить номер телефона или подайте заявку заново через /start."
                        ),
                        parse_mode="HTML",
                        reply_markup=_build_verification_inline_keyboard(),
                    )
            except Exception as dm_err:
                logger.warning(f"Failed notifying student {stu_uid} after access decision: {dm_err}")
        return

    # ── Для остальных callback'ов в личном чате требуется верификация ──
    ok_access, eff_cls, is_grp = _resolve_target_class(callback)
    if not is_grp and not ok_access:
        await callback.answer("Сначала подтвердите доступ через /start", show_alert=True)
        return

    # ── Delete a custom notification time ───────────────────
    if data_str.startswith("del_time:"):
        time_to_del = callback.data.split(":", 1)[1]
        uid = callback.from_user.id
        prefs = get_notification_prefs(uid)
        c_times = [t for t in prefs.get("custom_times", []) if t != time_to_del]
        upsert_notification_prefs(
            user_id=uid,
            notify_08=prefs.get("notify_08", True),
            notify_16=prefs.get("notify_16", True),
            notify_18=prefs.get("notify_18", True),
            notify_2days=prefs.get("notify_2days", True),
            notify_weekly=prefs.get("notify_weekly", True),
            notify_today=prefs.get("notify_today", True),
            notify_tomorrow=prefs.get("notify_tomorrow", True),
            notify_overdue=prefs.get("notify_overdue", True),
            notify_custom=bool(c_times),
            custom_times=c_times
        )
        await callback.answer(f"🗑️ Время {time_to_del} удалено!")
        updated = get_notification_prefs(uid)
        await callback.message.edit_text(
            build_settings_text(updated),
            parse_mode="HTML",
            reply_markup=build_settings_keyboard(updated)
        )
        return

    # ── Interactive Add Time Menu ───────────────────────────
    if callback.data == "add_time_menu":
        kb = InlineKeyboardMarkup(inline_keyboard=[
            [
                InlineKeyboardButton(text="+ 07:00", callback_data="add_quick_time:07:00"),
                InlineKeyboardButton(text="+ 15:00", callback_data="add_quick_time:15:00"),
                InlineKeyboardButton(text="+ 19:00", callback_data="add_quick_time:19:00"),
            ],
            [
                InlineKeyboardButton(text="+ 20:00", callback_data="add_quick_time:20:00"),
                InlineKeyboardButton(text="+ 21:00", callback_data="add_quick_time:21:00"),
                InlineKeyboardButton(text="+ 22:00", callback_data="add_quick_time:22:00"),
            ],
            [
                InlineKeyboardButton(text="🔙 Назад в настройки", callback_data="back_to_settings")
            ]
        ])
        await callback.answer()
        await callback.message.edit_text(
            "🕒 <b>Добавление своего времени напоминания</b>\n\n"
            "Нажмите на нужное время ниже, либо отправьте команду в чат:\n"
            "• <code>/addtime 07:00</code>\n"
            "• <code>/addtime 19:30</code>\n"
            "• <code>/addtime 7</code>\n\n"
            "Также вы можете добавлять любое время в ДЗ Портале в окне <b>⚙️ Настройки</b>.",
            parse_mode="HTML",
            reply_markup=kb
        )
        return

    if callback.data.startswith("add_quick_time:"):
        t_add = callback.data.split(":", 1)[1]
        uid = callback.from_user.id
        prefs = get_notification_prefs(uid)
        c_times = list(prefs.get("custom_times", []))
        if t_add not in c_times:
            c_times.append(t_add)
        c_times.sort()
        upsert_notification_prefs(
            user_id=uid,
            notify_08=prefs.get("notify_08", True),
            notify_16=prefs.get("notify_16", True),
            notify_18=prefs.get("notify_18", True),
            notify_2days=prefs.get("notify_2days", True),
            notify_weekly=prefs.get("notify_weekly", True),
            notify_today=prefs.get("notify_today", True),
            notify_tomorrow=prefs.get("notify_tomorrow", True),
            notify_overdue=prefs.get("notify_overdue", True),
            notify_custom=True,
            custom_times=c_times
        )
        await callback.answer(f"✅ Добавлено {t_add}!")
        updated = get_notification_prefs(uid)
        await callback.message.edit_text(
            build_settings_text(updated),
            parse_mode="HTML",
            reply_markup=build_settings_keyboard(updated)
        )
        return

    if callback.data == "back_to_settings":
        uid = callback.from_user.id
        prefs = get_notification_prefs(uid)
        await callback.answer()
        await callback.message.edit_text(
            build_settings_text(prefs),
            parse_mode="HTML",
            reply_markup=build_settings_keyboard(prefs)
        )
        return

    # ── Toggle notification preference ──────────────────────
    if callback.data.startswith("toggle_notif:"):
        hour = callback.data.split(":")[1]  # "08", "16", "18", "2days", "weekly", "today", "tomorrow", "overdue"
        uid = callback.from_user.id
        prefs = get_notification_prefs(uid)
        key = f"notify_{hour}"
        prefs[key] = not prefs.get(key, True)
        c_times = list(prefs.get("custom_times", []))
        upsert_notification_prefs(
            user_id=uid,
            notify_08=False,
            notify_16=False,
            notify_18=prefs.get("notify_18", True),
            notify_2days=prefs.get("notify_2days", True),
            notify_weekly=False,
            notify_today=prefs.get("notify_today", True),
            notify_tomorrow=prefs.get("notify_tomorrow", True),
            notify_overdue=prefs.get("notify_overdue", True),
            notify_custom=bool(c_times),
            custom_time=prefs.get("custom_time", ""),
            custom_times=c_times
        )
        await callback.answer("✅ Сохранено!")
        updated = get_notification_prefs(uid)
        await callback.message.edit_text(
            build_settings_text(updated),
            parse_mode="HTML",
            reply_markup=build_settings_keyboard(updated)
        )
        return

    if callback.data == "open_settings":
        prefs = get_notification_prefs(callback.from_user.id)
        await callback.answer()
        await callback.message.answer(
            build_settings_text(prefs),
            parse_mode="HTML",
            reply_markup=build_settings_keyboard(prefs)
        )
        return

    if data_str == "open_leaderboard":
        await callback.answer()
        leaders = get_leaderboard(eff_cls)
        text = format_leaderboard_text(leaders, class_name=eff_cls)
        await callback.message.answer(
            text,
            parse_mode="HTML",
            reply_markup=get_portal_keyboard("🏆 Открыть рейтинг в приложении")
        )
        return

    if data_str.startswith("done:"):
        task_id = int(data_str.split(":")[1])
        t_row = get_task_by_id(task_id)
        t_cls = normalize_class_name(t_row.get("class_name"), default="") if t_row else ""
        if not t_row or (not _is_bot_admin(callback.from_user) and (not eff_cls or not t_cls or t_cls != eff_cls)):
            await callback.answer("⛔ Нет доступа к заданиям другого класса", show_alert=True)
            return
        mark_task_done(task_id, callback.from_user.id)
        await callback.answer("Задание выполнено! 🎉")
        await callback.message.edit_text(f"Задание #{task_id} выполнено! ✅")


@dp.message(F.contact)
async def handle_contact_verification(message: Message):
    """Критически защищённый приём контакта Telegram (verify message.contact.user_id == message.from_user.id)."""
    if message.chat.type != "private":
        return
    if not message.contact or not message.from_user:
        return

    if not message.contact.user_id or int(message.contact.user_id) != int(message.from_user.id):
        await safe_reply(
            message,
            "⛔ <b>Проверка безопасности не пройдена:</b> пересланный или чужой контакт не принимается.\n"
            "Нажмите кнопку <b>«📱 Подтвердить номер телефона»</b> ниже 👇",
            reply_markup=_build_verification_reply_keyboard(),
        )
        return

    if not is_phone_hash_configured():
        await safe_reply(
            message,
            "⚙️ <b>Верификация по номеру телефона ещё не настроена на сервере.</b>\n"
            "Вы можете подать заявку с выбором класса:",
            reply_markup=ReplyKeyboardRemove(),
        )
        await message.answer("Выберите действие:", reply_markup=_build_verification_inline_keyboard())
        return

    raw_phone = message.contact.phone_number
    try:
        p_hash = hash_phone(raw_phone)
    except ValueError:
        await safe_reply(
            message,
            "❌ Не удалось распознать номер телефона. Попробуйте подать заявку с указанием класса:",
            reply_markup=ReplyKeyboardRemove(),
        )
        await message.answer("Выберите класс:", reply_markup=_build_verification_inline_keyboard())
        return
    finally:
        raw_phone = ""

    uid = message.from_user.id
    nick = f"@{message.from_user.username}" if message.from_user.username else None
    full_name = f"{message.from_user.first_name or ''} {message.from_user.last_name or ''}".strip() or None
    _AWAITING_ACCESS_NAME.pop(uid, None)

    res = verify_user_by_phone_hash(uid, p_hash, telegram_nick=nick, full_name=full_name)
    status = res.get("status")

    if status in ("verified", "bound"):
        cls = normalize_class_name(res.get("class_name"), default="")
        if not cls:
            await safe_reply(
                message,
                "⚠️ Номер подтверждён, но в базе не указан класс. Обратитесь к администратору.",
                reply_markup=ReplyKeyboardRemove(),
            )
            return
        if status == "bound":
            msg = (
                f"✅ <b>Номер телефона успешно привязан к вашему профилю!</b>\n\n"
                f"🏫 Ваш класс: <b>{html.escape(cls)}</b>\n"
                f"Можете продолжать работу в портале 👇"
            )
        else:
            msg = (
                f"🎉 <b>Вы успешно подтвердили номер и зачислены в класс {html.escape(cls)}!</b>\n\n"
                f"Открывайте ДЗ Портал в Telegram или входите через браузер/PWA 👇"
            )
        await safe_reply(message, msg, reply_markup=ReplyKeyboardRemove())
        await message.answer(
            "🎒 <b>Главное меню:</b>",
            parse_mode="HTML",
            reply_markup=_build_verified_portal_markup(cls, include_web_btn=True),
        )
        return

    if status == "already_claimed":
        admin_ids = sorted(get_admin_ids())
        support_url = (os.getenv("SUPPORT_CONTACT_URL") or "").strip() or (f"tg://user?id={admin_ids[0]}" if admin_ids else "")
        admin_btn = InlineKeyboardMarkup(inline_keyboard=[[
            InlineKeyboardButton(text="✉️ Написать администратору", url=support_url)
        ]]) if support_url else None
        await safe_reply(
            message,
            "⛔ <b>Этот номер уже привязан к другому Telegram-аккаунту.</b>\n\n"
            "Если вы сменили аккаунт или это ошибка базы — свяжитесь с администратором:",
            reply_markup=ReplyKeyboardRemove(),
        )
        if admin_btn:
            await message.answer("Связь с администратором:", reply_markup=admin_btn)
        return

    if status == "not_found":
        classes = get_available_classes()
        await safe_reply(
            message,
            "🤔 <b>Ваш номер не найден в списке от школы.</b>\n\n"
            "Так часто бывает, если в базе школы указан телефон родителя или старая SIM-карта. "
            "Не переживайте — просто выберите свой класс ниже, чтобы староста или админ открыли вам доступ 👇",
            reply_markup=ReplyKeyboardRemove(),
        )
        await message.answer(
            "🏫 <b>Выберите ваш класс:</b>",
            parse_mode="HTML",
            reply_markup=_build_class_picker_keyboard(classes),
        )
        return

    await safe_reply(
        message,
        "❌ Ошибка проверки номера. Попробуйте снова или подайте заявку через «Номера нет в списке».",
        reply_markup=ReplyKeyboardRemove(),
    )
    await message.answer("Резервный вход:", reply_markup=_build_verification_inline_keyboard())


@dp.message(CommandStart())
async def handle_start(message: Message, command: CommandObject = None):
    # В групповых чатах команда /start отключена и игнорируется
    if message.chat.type in ("group", "supergroup", "channel"):
        return

    uid = message.from_user.id
    start_arg = (command.args or "").strip().lower() if command and command.args else ""

    try:
        await sync_menu_button(message.chat.id)
    except Exception:
        pass

    ok, user_row, user_class, _ = _get_verified_user_and_class(message.from_user)
    if not ok:
        record_user_activity(message.from_user)
        note = (
            "🌐 Чтобы войти через браузер или PWA, сначала подтвердите ваш класс — после этого напишите /web."
            if start_arg == "web_login"
            else ""
        )
        await _send_verification_gate(message, extra_note=note)
        return

    record_user_activity(message.from_user)

    if start_arg == "bind_phone":
        if user_row and user_row.get("has_phone"):
            await safe_reply(
                message,
                f"✅ Телефон уже привязан к вашему профилю (<b>{html.escape(user_class)}</b>).",
                reply_markup=_build_verified_portal_markup(user_class, include_web_btn=True),
            )
        else:
            await safe_reply(
                message,
                f"📱 <b>Привязка номера телефона к профилю ({html.escape(user_class)})</b>\n\n"
                f"Нажмите кнопку ниже — мы сохраним только хэш номера в вашей текущей записи, ничего не сбрасывая 👇",
                reply_markup=_build_verification_reply_keyboard(),
            )
        return

    if start_arg == "web_login":
        await _send_web_login_link(message, uid)
        return

    user_name = message.from_user.first_name or "ученик"
    text = (
        f"👋 Привет, <b>{html.escape(user_name)}</b>!\n\n"
        f"🎒 Добро пожаловать в <b>ДЗ Портал · {html.escape(user_class)}</b>.\n\n"
        f"Здесь собраны все актуальные домашние задания, дедлайны, фото учебников и конспектов вашего класса.\n\n"
        f"Нажмите кнопку ниже, чтобы открыть приложение 👇"
    )
    await safe_reply(message, text, reply_markup=_build_verified_portal_markup(user_class, include_web_btn=True))


@dp.message(Command("web", "login", "pwa", "браузер"))
async def handle_web_login_command(message: Message):
    if message.chat.type != "private":
        uname = await _ensure_bot_username()
        await safe_reply(
            message,
            "🔐 Для входа в браузер или PWA напишите боту в личные сообщения команду <code>/web</code>.",
            reply_markup=InlineKeyboardMarkup(inline_keyboard=[[
                InlineKeyboardButton(text="🔑 Написать боту", url=f"https://t.me/{uname}?start=web_login")
            ]]),
        )
        return
    allowed, _, _ = await _ensure_private_verified(message)
    if not allowed:
        return
    await _send_web_login_link(message, message.from_user.id)


def _find_user_id_by_target(raw_target: str) -> Optional[int]:
    t = (raw_target or "").strip()
    if not t:
        return None
    if t.isdigit():
        return int(t)
    clean_nick = normalize_nick(t)
    if not clean_nick:
        return None
    for u in get_all_users(class_name=None, verified_only=False) or []:
        if normalize_nick(u.get("telegram_nick")) == clean_nick:
            return int(u["id"])
    return None


@dp.message(Command("setmod"))
async def handle_set_moderator(message: Message, command: CommandObject = None):
    if not _is_bot_admin(message.from_user):
        await safe_reply(message, "⛔ Команда доступна только главному администратору.")
        return
    args = (command.args or "").split(maxsplit=1) if command and command.args else []
    if len(args) < 2:
        await safe_reply(message, "Использование: <code>/setmod @username 9-Б</code> или <code>/setmod 123456789 9-Б</code>")
        return
    target_uid = _find_user_id_by_target(args[0])
    cls_norm = normalize_class_name(args[1])
    if not target_uid or not cls_norm:
        await safe_reply(message, "❌ Пользователь не найден в базе (он должен хотя бы раз написать /start боту) или некорректный класс.")
        return
    ok = set_user_role_and_class(target_uid, role="moderator", class_name=cls_norm, is_verified=True)
    if not ok:
        await safe_reply(message, "❌ Не удалось назначить модератора.")
        return
    await safe_reply(message, f"✅ Пользователь <code>{target_uid}</code> назначен модератором (старостой) класса <b>{html.escape(cls_norm)}</b>.")
    if bot:
        try:
            await bot.send_message(
                target_uid,
                f"⭐ Вам назначена роль <b>старосты (модератора)</b> класса <b>{html.escape(cls_norm)}</b>.\n"
                f"Теперь заявки новых учеников вашего класса будут приходить вам на одобрение.",
                parse_mode="HTML",
            )
        except Exception:
            pass


@dp.message(Command("unsetmod"))
async def handle_unset_moderator(message: Message, command: CommandObject = None):
    if not _is_bot_admin(message.from_user):
        await safe_reply(message, "⛔ Команда доступна только главному администратору.")
        return
    arg = (command.args or "").strip() if command and command.args else ""
    target_uid = _find_user_id_by_target(arg)
    if not target_uid:
        await safe_reply(message, "Использование: <code>/unsetmod @username</code> или <code>/unsetmod 123456789</code>")
        return
    if set_user_role_and_class(target_uid, role="student"):
        await safe_reply(message, f"✅ Роль модератора снята с пользователя <code>{target_uid}</code>.")
    else:
        await safe_reply(message, "❌ Не удалось обновить роль.")


@dp.message(Command("setclass"))
async def handle_set_group_class(message: Message, command: CommandObject = None):
    if message.chat.type not in ("group", "supergroup"):
        await safe_reply(message, "ℹ️ Команда <code>/setclass 9-Б</code> привязывает групповой чат к классу и работает в группе.")
        return
    actor_db = get_user(message.from_user.id) if message.from_user else None
    raw_cls_arg = (command.args or "").strip() if command and command.args else ""
    cls_arg = normalize_class_name(raw_cls_arg, default="") if raw_cls_arg else ""
    if not _is_bot_admin(message.from_user) and not is_staff_for_class(actor_db, cls_arg):
        await safe_reply(message, "⛔ Менять класс группы может администратор или староста этого класса.")
        return
    if not cls_arg:
        await safe_reply(message, "Использование: <code>/setclass 9-Б</code>")
        return
    prev_grp = get_group_chat(message.chat.id)
    keep_time = (prev_grp.get("remind_time") or "18:00") if isinstance(prev_grp, dict) else "18:00"
    upsert_group_chat(
        chat_id=message.chat.id,
        title=message.chat.title or "Группа класса",
        chat_type=message.chat.type,
        added_by=message.from_user.id if message.from_user else None,
        is_active=1,
        remind_time=keep_time,
        class_name=cls_arg,
    )
    await safe_reply(message, f"✅ Эта группа привязана к классу <b>{html.escape(cls_arg)}</b>.")

@dp.message(Command("top", "leaderboard", "rating", "рейтинг"))
async def handle_leaderboard_command(message: Message):
    if await _reject_if_group_command(message):
        return
    allowed, eff_cls, _ = await _ensure_private_verified(message)
    if not allowed:
        return
    record_user_activity(message.from_user)
    leaders = get_leaderboard(eff_cls)
    text = format_leaderboard_text(leaders, class_name=eff_cls)
    await safe_reply(
        message,
        text,
        reply_markup=get_portal_keyboard("🏆 Открыть рейтинг в приложении", chat_or_type=message)
    )

@dp.message(Command("remind", "notify"))
async def handle_remind(message: Message, command: CommandObject = None):
    """
    В группе показывает статус напоминаний или настраивает их (/remind HH:MM | off).
    В личном чате отправляет мгновенное персональное напоминание.
    """
    if message.chat.type in ("group", "supergroup"):
        await handle_remind_group(message, command=command)
        return

    allowed, eff_cls, _ = await _ensure_private_verified(message)
    if not allowed:
        return
    record_user_activity(message.from_user)
    target_hour = None
    if command and command.args:
        arg = command.args.strip().lower()
        if arg in ("8", "08", "morning", "утро"):
            target_hour = 8
        elif arg in ("16", "day", "afternoon", "день"):
            target_hour = 16
        elif arg in ("18", "evening", "вечер"):
            target_hour = 18
        elif arg.isdigit():
            target_hour = int(arg)

    text, has_tasks = build_reminder_notification(message.from_user.id, hour=target_hour, class_name=eff_cls)
    btn_text = "🚀 Открыть ДЗ Портал" if has_tasks else "🎒 Открыть ДЗ Портал"
    await safe_reply(message, text, reply_markup=get_portal_keyboard(btn_text, chat_or_type=message))

# ─────────────────────────────────────────────────────────────
# ОБРАБОТКА ДОБАВЛЕНИЯ БОТА В ГРУППОВЫЕ ЧАТЫ КЛАССА
# ─────────────────────────────────────────────────────────────

@dp.my_chat_member(ChatMemberUpdatedFilter(member_status_changed=JOIN_TRANSITION))
async def on_bot_joined_group(event: ChatMemberUpdated):
    chat = event.chat
    if chat.type not in ("group", "supergroup"):
        return
    user = event.from_user
    ok_u, _, u_cls, _ = _get_verified_user_and_class(user) if user else (False, None, "", None)

    bot_obj = event.bot or bot
    uname = _get_bot_username_sync()
    if bot_obj is not None:
        try:
            me = await bot_obj.get_me()
            if getattr(me, "username", None):
                uname = me.username.strip().lstrip("@")
                global _CACHED_BOT_USERNAME
                _CACHED_BOT_USERNAME = uname
        except Exception:
            pass

    if ok_u and u_cls:
        upsert_group_chat(
            chat_id=chat.id,
            title=chat.title or "Групповой чат",
            chat_type=chat.type,
            added_by=user.id if user else None,
            is_active=1,
            remind_time="18:00",
            class_name=u_cls,
        )
        welcome_text = (
            f"👋 <b>Привет! Я бот ДЗ Портала для класса {html.escape(u_cls)}.</b>\n\n"
            "📌 <b>Команды в группе:</b>\n"
            "• <b>/dz</b> — Д/З на завтра (<code>/dz сегодня</code>, <code>/dz предмет</code>)\n"
            "• <b>/week</b> — задания на неделю\n"
            "• <b>/remind</b> — статус и время напоминаний (<code>18:00</code> / <code>off</code>)\n"
            "• <b>/help</b> — справка\n\n"
            "💡 <i>Также можно тегнуть меня или спросить в чате: «что задали по алгебре?».</i>"
        )
    else:
        upsert_group_chat(
            chat_id=chat.id,
            title=chat.title or "Групповой чат",
            chat_type=chat.type,
            added_by=user.id if user else None,
            is_active=0,
            remind_time="18:00",
            class_name=None,
        )
        welcome_text = (
            f"👋 <b>Бот ДЗ Портала добавлен в «{html.escape(chat.title or 'чат класса')}».</b>\n\n"
            "⚠️ Чат пока <b>не привязан к классу</b>, потому что добавивший пользователь ещё не подтвердил аккаунт.\n\n"
            "Как привязать группу:\n"
            "1️⃣ Подтвердите номер телефона в личных сообщениях бота и передобавьте меня, <b>или</b>\n"
            "2️⃣ Попросите старосту/администратора класса выполнить в чате команду:\n"
            "<code>/setclass 9-Б</code>"
        )

    btn = get_portal_keyboard("Открыть в портале", chat_or_type="group", bot_username=uname)
    if bot_obj is None:
        return
    try:
        await bot_obj.send_message(chat.id, welcome_text, parse_mode="HTML", reply_markup=btn)
        logger.info(f"✅ Bot joined group {chat.id} ({chat.title}), bound_class={u_cls if (ok_u and u_cls) else None}")
    except Exception as e:
        logger.warning(f"Could not send welcome message to group {chat.id} with markup: {e}")
        try:
            await bot_obj.send_message(chat.id, welcome_text, parse_mode="HTML")
        except Exception:
            pass

@dp.my_chat_member(ChatMemberUpdatedFilter(member_status_changed=LEAVE_TRANSITION))
async def on_bot_left_group(event: ChatMemberUpdated):
    if event.chat.type in ("group", "supergroup"):
        set_group_reminder(event.chat.id, is_active=False)
        logger.info(f"Bot was removed from group {event.chat.id} ({event.chat.title})")

# ─────────────────────────────────────────────────────────────
# КОМАНДЫ Д/З: /dz (/tomorrow), /today, /remind
# ─────────────────────────────────────────────────────────────

@dp.message(Command("dz", "дз", "tomorrow", "завтра", "hw", "tasks"))
async def handle_tomorrow(message: Message, command: CommandObject = None):
    allowed, eff_cls, is_group = await _ensure_private_verified(message)
    if not allowed:
        return
    record_user_activity(message.from_user)
    now_local = datetime.now(TARGET_TZ)
    today_date = now_local.date()
    today_str = today_date.isoformat()
    tomorrow = today_date + timedelta(days=1)
    tomorrow_str = tomorrow.isoformat()
    tomorrow_nom = RU_WEEKDAYS_NOMINATIVE.get(tomorrow.weekday(), "Завтра")
    tomorrow_label = f"{tomorrow.day} {RU_MONTHS[tomorrow.month]}"

    if command and command.args:
        arg_subject = command.args.strip()
        arg_low = arg_subject.lower()
        if arg_low in ("сегодня", "today"):
            if is_group:
                weekday_nom = RU_WEEKDAYS_NOMINATIVE.get(today_date.weekday(), "Сегодня")
                date_label = f"{today_date.day} {RU_MONTHS[today_date.month]}"
                today_tasks = get_class_tasks_for_date(today_str, class_name=eff_cls)
                await _send_group_tasks_summary(
                    message,
                    f"📋 <b>Д/З на сегодня ({weekday_nom}, {date_label}) · {html.escape(eff_cls)}:</b>",
                    today_tasks,
                    empty_html=f"🎉 <b>На сегодня ({weekday_nom}, {date_label}) для {html.escape(eff_cls)} ничего не задано!</b>",
                )
            else:
                await handle_today_tasks(message, command=CommandObject(prefix="/", command="today", args=None))
            return
        if arg_low.startswith(("сегодня ", "today ")):
            subj_part = arg_subject.split(maxsplit=1)[1].strip()
            await send_subject_homework(message, subject_query=subj_part, target_date_str=today_str, class_name=eff_cls)
            return
        await send_subject_homework(message, subject_query=arg_subject, target_date_str=tomorrow_str, class_name=eff_cls)
        return

    tasks = get_class_tasks_for_date(tomorrow_str, class_name=eff_cls)

    if is_group:
        await _send_group_tasks_summary(
            message,
            f"📚 <b>Д/З на завтра ({tomorrow_nom}, {tomorrow_label}) · {html.escape(eff_cls)}:</b>",
            tasks,
            empty_html=f"🎉 <b>На завтра ({tomorrow_nom}, {tomorrow_label}) для {html.escape(eff_cls)} ничего не задано!</b>",
        )
        return

    if not tasks:
        upcoming_lines = []
        try:
            pending = get_pending_tasks(message.from_user.id, class_name=eff_cls)
            upcoming_list = [t for t in pending if str(t.get("due_date", "")) > tomorrow_str][:3]
            for t in upcoming_list:
                s_name = t.get("subject", "Предмет")
                d_date = t.get("due_date", "")
                t_desc = str(t.get("description", "")).strip()
                t_short = f" — {t_desc[:35]}..." if len(t_desc) > 35 else (f" — {t_desc}" if t_desc else "")
                upcoming_lines.append(f"• <b>{html.escape(s_name)}</b> ({d_date}){html.escape(t_short)}")
        except Exception:
            pass

        upcoming_block = ""
        if upcoming_lines:
            upcoming_block = "\n\n📌 <b>Ближайшие задания:</b>\n" + "\n".join(upcoming_lines)

        text = (
            f"🎉 <b>На завтра ({tomorrow_nom}, {tomorrow_label}) ничего не задано!</b>\n\n"
            f"Все уроки на завтра сделаны или ещё не записаны. Отличный повод отдохнуть!{upcoming_block}\n\n"
            f"Если учитель задал домашку — добавьте её через кнопку ниже."
        )
        btn = get_portal_keyboard("🎒 Открыть ДЗ Портал", chat_or_type=message)
        await safe_reply(message, text, reply_markup=btn)
        return

    count_subj = len(tasks)
    header_text = (
        f"📚 <b>Домашнее задание на завтра!</b>\n"
        f"📅 <b>{tomorrow_nom}, {tomorrow_label}</b> ({count_subj} {format_plural_ru(count_subj, 'предмет', 'предмета', 'предметов')}):\n"
        f"<i>Отправляю каждое задание отдельно с фотографиями страниц 👇</i>"
    )
    await safe_reply(message, header_text)

    for idx, t in enumerate(tasks, start=1):
        await send_single_task_card(
            message=message,
            task=t,
            date_badge=f"📅 <b>{tomorrow_nom}, {tomorrow_label}</b>",
            index=idx,
            total=count_subj
        )
        await asyncio.sleep(0.3)

@dp.message(Command("remind_group", "group_remind"))
async def handle_remind_group(message: Message, command: CommandObject = None):
    record_user_activity(message.from_user)
    chat = message.chat
    if chat.type not in ("group", "supergroup"):
        await message.answer(
            "ℹ️ Настройка групповых напоминаний работает прямо в чате класса командой <b>/remind</b>.\n"
            "Добавьте бота в группу класса и отправьте <code>/remind</code>!",
            parse_mode="HTML"
        )
        return

    allowed, grp_cls, _ = await _ensure_private_verified(message)
    if not allowed:
        return

    group_info = get_group_chat(chat.id) or {}
    cur_active = bool(group_info.get("is_active", 0))
    cur_time = group_info.get("remind_time") or "18:00"

    raw_arg = (command.args or "").strip() if command and command.args else ""
    if raw_arg:
        actor_db = get_user(message.from_user.id) if message.from_user else None
        if not _is_bot_admin(message.from_user) and not is_staff_for_class(actor_db, grp_cls):
            await safe_reply(
                message,
                f"⛔ Изменять время или отключать напоминания группы может только администратор или староста класса <b>{html.escape(grp_cls)}</b>."
            )
            return

        arg = raw_arg.lower()
        if arg in ("off", "выкл", "disable", "stop"):
            set_group_reminder(chat.id, is_active=False)
            await safe_reply(
                message,
                "🔕 <b>Ежедневные напоминания в этой группе выключены.</b>\n"
                "Чтобы включить их обратно, укажите время: <code>/remind 18:00</code>",
            )
            return

        norm = normalize_time_str(arg) if ":" in arg else None
        if norm:
            set_group_reminder(chat.id, is_active=True, remind_time=norm)
            await safe_reply(
                message,
                f"🔔 <b>Напоминания группы включены на {norm}!</b> (Asia/Tashkent)\n"
                f"Каждый день в <b>{norm}</b> бот будет публиковать сводку Д/З на завтра для <b>{html.escape(grp_cls)}</b>.",
            )
            return

        await safe_reply(
            message,
            "❌ Неверный формат. Используйте <code>/remind HH:MM</code> (например: <code>/remind 18:30</code>) или <code>/remind off</code>.",
        )
        return

    status_str = "🔔 <b>Включены</b>" if cur_active else "🔕 <b>Выключены</b>"
    text = (
        f"⚙️ <b>Напоминания группы ({html.escape(grp_cls)}):</b>\n\n"
        f"• Статус: {status_str}\n"
        f"• Время: <b>{html.escape(str(cur_time))}</b> (Asia/Tashkent)\n\n"
        f"📌 <b>Управление (для старосты и админа):</b>\n"
        f"• <code>/remind 18:30</code> — установить время и включить\n"
        f"• <code>/remind off</code> — выключить напоминания"
    )
    await safe_reply(message, text)

def _is_bot_admin(user) -> bool:
    if not user or not getattr(user, "id", None):
        return False
    uname = getattr(user, "username", None)
    if is_admin_identity(user_id=user.id, telegram_nick=uname):
        return True
    try:
        db_user = get_user(int(user.id))
        if isinstance(db_user, dict):
            return is_admin_identity(
                user_id=user.id,
                telegram_nick=uname or db_user.get("telegram_nick"),
                role=db_user.get("role"),
            )
    except Exception:
        pass
    return False


@dp.message(Command("notify_all", "broadcast_reminders"))
async def handle_notify_all(message: Message, command: CommandObject = None):
    """
    Admin command to immediately broadcast notifications to all students.
    Supports optional hour argument: /notify_all 8, /notify_all 16, /notify_all 18
    """
    record_user_activity(message.from_user)
    if not _is_bot_admin(message.from_user):
        await safe_reply(message, "⛔ Эта команда доступна только администратору.")
        return
    target_hour = None
    if command and command.args:
        arg = command.args.strip().lower()
        if arg in ("8", "08", "morning", "утро"):
            target_hour = 8
        elif arg in ("16", "day", "afternoon", "день"):
            target_hour = 16
        elif arg in ("18", "evening", "вечер"):
            target_hour = 18
        elif arg.isdigit():
            target_hour = int(arg)

    mode_label = f"{target_hour}:00" if target_hour is not None else "текущее время"
    await message.answer(f"📢 Запускаю рассылку напоминаний ({mode_label}) всем ученикам...")
    users = get_all_users(class_name=None, verified_only=True)
    if not users:
        au = get_user(message.from_user.id)
        if isinstance(au, dict) and normalize_class_name(au.get("class_name"), default=""):
            users = [au]
        else:
            users = []

    sent_count = 0
    skipped_count = 0
    failed_count = 0

    for u in users:
        uid = u.get("id")
        if not uid:
            continue
        u_cls = normalize_class_name(u.get("class_name"), default="")
        if not u_cls:
            continue
        try:
            text, has_tasks = build_reminder_notification(uid, hour=target_hour, class_name=u_cls)
            if has_tasks:
                await bot.send_message(
                    chat_id=uid,
                    text=text,
                    parse_mode="HTML",
                    reply_markup=get_portal_keyboard("🚀 Открыть ДЗ Портал")
                )
                sent_count += 1
                await asyncio.sleep(0.05)
            else:
                skipped_count += 1
        except Exception as e:
            failed_count += 1
            logger.warning(f"Broadcast failed for user {uid}: {e}")

    await message.answer(
        f"✅ <b>Рассылка ({mode_label}) завершена!</b>\n\n"
        f"• Отправлено: <b>{sent_count}</b>\n"
        f"• Без заданий (пропущено): <b>{skipped_count}</b>\n"
        f"• Ошибок отправки: <b>{failed_count}</b>",
        parse_mode="HTML",
        reply_markup=get_portal_keyboard()
    )

@dp.message(Command("today", "сегодня"))
async def handle_today_tasks(message: Message, command: CommandObject = None):
    if await _reject_if_group_command(message, "ℹ️ В группе используйте команду <code>/dz сегодня</code> (или <code>/dz сегодня предмет</code>)."):
        return
    allowed, eff_cls, is_group = await _ensure_private_verified(message)
    if not allowed:
        return
    record_user_activity(message.from_user)
    today = get_local_today()
    today_str = today.isoformat()
    weekday_nom = RU_WEEKDAYS_NOMINATIVE.get(today.weekday(), "Сегодня")
    date_label = f"{today.day} {RU_MONTHS[today.month]}"

    if command and command.args:
        arg_subject = command.args.strip()
        await send_subject_homework(message, subject_query=arg_subject, target_date_str=today_str, class_name=eff_cls)
        return

    tasks = get_today_tasks(message.from_user.id, today_str, class_name=eff_cls)

    if not tasks:
        await safe_reply(
            message,
            f"🎉 <b>На сегодня ({weekday_nom}, {date_label}) нет заданий!</b>\n\n"
            f"На сегодня ничего не осталось. Ты свободен! Отдыхай или загляни в ДЗ Портал 👇",
            reply_markup=get_portal_keyboard(chat_or_type=message)
        )
    else:
        count_subj = len(tasks)
        header_text = (
            f"📋 <b>Задания на сегодня ({weekday_nom}, {date_label}) [{count_subj}]:</b>\n"
            f"<i>Отправляю каждое задание отдельно с фотографиями страниц 👇</i>"
        )
        await safe_reply(message, header_text)

        for idx, t in enumerate(tasks, start=1):
            await send_single_task_card(
                message=message,
                task=t,
                date_badge=f"📅 <b>Сегодня ({weekday_nom}, {date_label})</b>",
                index=idx,
                total=count_subj
            )
            await asyncio.sleep(0.3)

@dp.message(Command("overdue"))
async def handle_overdue(message: Message):
    if await _reject_if_group_command(message):
        return
    allowed, eff_cls, is_group = await _ensure_private_verified(message)
    if not allowed:
        return
    record_user_activity(message.from_user)
    today_str = get_local_today().isoformat()
    overdue = get_overdue_tasks(message.from_user.id, today_str, class_name=eff_cls)

    if not overdue:
        await safe_reply(message, "✨ <b>Просроченных заданий нет! Вы молодец!</b>", reply_markup=get_portal_keyboard(chat_or_type=message))
    else:
        lines = [f"⚠️ <b>Просроченные задания ({len(overdue)}):</b>", ""]
        for idx, t in enumerate(overdue, 1):
            icon = get_subject_icon(t.get('subject', ''))
            subj = html.escape(str(t.get('subject', 'Предмет')).strip())
            desc = html.escape(str(t.get('description', '')).strip())
            due = t.get('due_date', '')
            lines.append(f"{idx}. {icon} <b>{subj}</b>: {desc} <i>(дедлайн: {due})</i>")

        lines.append("")
        lines.append("🚀 Откройте ДЗ Портал, чтобы закрыть задания 👇")
        await safe_reply(message, "\n".join(lines), reply_markup=get_portal_keyboard(chat_or_type=message))

@dp.message(Command("priority", "pending"))
async def handle_priority(message: Message):
    if await _reject_if_group_command(message):
        return
    allowed, eff_cls, is_group = await _ensure_private_verified(message)
    if not allowed:
        return
    record_user_activity(message.from_user)
    today = get_local_today()
    today_str = today.isoformat()
    tomorrow_str = (today + timedelta(days=1)).isoformat()
    in2days_str = (today + timedelta(days=2)).isoformat()
    tasks = get_pending_tasks(message.from_user.id, class_name=eff_cls)

    if not tasks:
        await safe_reply(message, "🎉 <b>У вас нет невыполненных заданий! Всё чисто.</b>", reply_markup=get_portal_keyboard(chat_or_type=message))
        return

    p_today, p_tomorrow, p_in2days, p_other = [], [], [], []
    for t in tasks:
        d = str(t.get('due_date', ''))
        if d <= today_str:
            p_today.append(t)
        elif d == tomorrow_str:
            p_tomorrow.append(t)
        elif d == in2days_str:
            p_in2days.append(t)
        else:
            p_other.append(t)

    lines = ["📋 <b>Список невыполненных заданий:</b>\n"]
    if p_today:
        lines.append(f"⚠️ <b>Сегодня / Просрочено ({len(p_today)}):</b>")
        for t in p_today:
            lines.append(f"• {get_subject_icon(t.get('subject', ''))} <b>{html.escape(str(t.get('subject', '')))}</b>: {html.escape(str(t.get('description', '')))}")
        lines.append("")

    if p_tomorrow:
        lines.append(f"🔔 <b>На завтра ({len(p_tomorrow)}):</b>")
        for t in p_tomorrow:
            lines.append(f"• {get_subject_icon(t.get('subject', ''))} <b>{html.escape(str(t.get('subject', '')))}</b>: {html.escape(str(t.get('description', '')))}")
        lines.append("")

    if p_in2days:
        lines.append(f"⏳ <b>Через 2 дня ({len(p_in2days)}):</b>")
        for t in p_in2days:
            lines.append(f"• {get_subject_icon(t.get('subject', ''))} <b>{html.escape(str(t.get('subject', '')))}</b>: {html.escape(str(t.get('description', '')))}")
        lines.append("")

    if p_other:
        lines.append(f"📅 <b>На другие дни ({len(p_other)}):</b>")
        for t in p_other:
            lines.append(f"• {get_subject_icon(t.get('subject', ''))} <b>{html.escape(str(t.get('subject', '')))}</b> ({t.get('due_date')}): {html.escape(str(t.get('description', '')))}")
        lines.append("")

    lines.append("🚀 Открыть приложение:")
    await safe_reply(message, "\n".join(lines), reply_markup=get_portal_keyboard(chat_or_type=message))

@dp.message(Command("week", "weekly", "неделя"))
async def handle_weekly_command(message: Message):
    allowed, eff_cls, is_group = await _ensure_private_verified(message)
    if not allowed:
        return
    record_user_activity(message.from_user)
    text, has_tasks = build_weekly_notification(0 if is_group else message.from_user.id, class_name=eff_cls)
    uname = await _ensure_bot_username()
    btn_label = "Открыть в портале" if is_group else "🗓️ Открыть Портал на неделю"
    await safe_reply(
        message,
        text,
        reply_markup=get_portal_keyboard(btn_label, chat_or_type=message, bot_username=uname)
    )

@dp.message(Command("broadcast_weekly", "notify_week"))
async def handle_broadcast_weekly(message: Message):
    record_user_activity(message.from_user)
    if not _is_bot_admin(message.from_user):
        await safe_reply(message, "⛔ Эта команда доступна только администратору.")
        return
    await safe_reply(message, "🔄 Запуск рассылки недельного дайджеста...")
    await send_weekly_reminder()
    await safe_reply(message, "✅ Рассылка недельного дайджеста завершена!")

@dp.message(Command("add"))
async def handle_add(message: Message, command: CommandObject):
    if await _reject_if_group_command(message):
        return
    allowed, eff_cls, _ = await _ensure_private_verified(message)
    if not allowed:
        return
    record_user_activity(message.from_user)
    if not command.args:
        await safe_reply(message, "Использование: /add <предмет> <ГГГГ-ММ-ДД> <описание>\nПример: /add Алгебра 2026-11-16 Стр. 45 № 1-5")
        return

    args = command.args.split(maxsplit=2)
    if len(args) < 3:
        await safe_reply(message, "Использование: /add <предмет> <ГГГГ-ММ-ДД> <описание>")
        return

    subject = args[0].strip()[:50]
    due_date = args[1].strip()
    description = args[2].strip()[:1500]
    if not re.match(r"^\d{4}-\d{2}-\d{2}$", due_date):
        await safe_reply(message, "❌ Неверный формат даты. Используйте <code>ГГГГ-ММ-ДД</code> (например: <code>2026-12-01</code>).")
        return

    user = message.from_user
    nick = f"@{user.username}" if user.username else (user.first_name or "Ученик")
    full_name = f"{user.first_name or ''} {user.last_name or ''}".strip()
    task_id = add_task(user.id, subject, description, due_date, class_name=eff_cls, telegram_nick=nick, full_name=full_name)

    keyboard = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="✅ Отметить сделанным", callback_data=f"done:{task_id}")],
        [_make_portal_button("🚀 Открыть ДЗ Портал")]
    ])

    await safe_reply(
        message,
        f"✅ Добавлено #{task_id} ({html.escape(eff_cls)}): [{html.escape(subject)}] {html.escape(description)} (Дедлайн: {html.escape(due_date)})",
        reply_markup=keyboard
    )

@dp.message(Command("done"))
async def handle_done(message: Message, command: CommandObject):
    if await _reject_if_group_command(message):
        return
    allowed, eff_cls, _ = await _ensure_private_verified(message)
    if not allowed:
        return
    record_user_activity(message.from_user)
    if not command.args or not command.args.isdigit():
        await safe_reply(message, "Использование: /done <номер_задания>\nПример: /done 2")
        return

    task_id = int(command.args)
    t_row = get_task_by_id(task_id)
    t_cls = normalize_class_name(t_row.get("class_name"), default="") if t_row else ""
    if not t_row or (not _is_bot_admin(message.from_user) and (not eff_cls or not t_cls or t_cls != eff_cls)):
        await safe_reply(message, "❌ Задание не найдено или относится к другому классу.")
        return

    mark_task_done(task_id, message.from_user.id)
    await safe_reply(message, f"🎉 Отлично! Задание #{task_id} отмечено выполненным.", reply_markup=get_portal_keyboard(chat_or_type=message))

@dp.message(Command("delete"))
async def handle_delete(message: Message, command: CommandObject):
    if await _reject_if_group_command(message):
        return
    allowed, _, _ = await _ensure_private_verified(message)
    if not allowed:
        return
    record_user_activity(message.from_user)
    if not command.args or not command.args.isdigit():
        await safe_reply(message, "Использование: /delete <номер_задания>\nПример: /delete 2")
        return

    task_id = int(command.args)
    success, msg = delete_task(task_id, message.from_user.id)
    if not success:
        await safe_reply(message, f"❌ {msg}")
        return
    await safe_reply(message, f"🗑️ Задание #{task_id} удалено.")

@dp.message(Command("delete_all"))
async def handle_delete_all(message: Message):
    if await _reject_if_group_command(message):
        return
    allowed, _, _ = await _ensure_private_verified(message)
    if not allowed:
        return
    record_user_activity(message.from_user)
    delete_all_tasks(message.from_user.id)
    await safe_reply(message, "🗑️ Все ваши задания успешно удалены.")

@dp.message(Command("materials"))
async def handle_materials(message: Message, command: CommandObject):
    if await _reject_if_group_command(message):
        return
    allowed, eff_cls, _ = await _ensure_private_verified(message)
    if not allowed:
        return
    record_user_activity(message.from_user)
    if not command.args or not command.args.isdigit():
        await safe_reply(message, "Использование: /materials <номер_задания>")
        return

    task_id = int(command.args)
    t_row = get_task_by_id(task_id)
    t_cls = normalize_class_name(t_row.get("class_name"), default="") if t_row else ""
    if not t_row or (not _is_bot_admin(message.from_user) and (not eff_cls or not t_cls or t_cls != eff_cls)):
        await safe_reply(message, "❌ Задание не найдено или относится к другому классу.")
        return

    materials = get_materials_for_task(task_id)

    if not materials:
        await safe_reply(message, f"К заданию #{task_id} пока не прикреплено материалов.", reply_markup=get_portal_keyboard(chat_or_type=message))
    else:
        text_lines = [f"📎 <b>Материалы к заданию #{task_id} ({len(materials)} шт.):</b>"]
        for idx, m in enumerate(materials, start=1):
            nick = html.escape(str(m.get('uploader_nick') or ''))
            if is_file_material(m):
                fname, fsize = parse_file_material_meta(m)
                sz = format_file_size_ru(fsize)
                sz_str = f" ({sz})" if sz else ""
                text_lines.append(f"• 📎 <b>{html.escape(fname)}</b>{html.escape(sz_str)} — {nick}")
            elif is_link_material(m):
                cap = str(m.get('caption') or '')
                raw = cap[6:] if cap.startswith("[LINK]") else cap
                title = raw.split("::", 1)[1].strip() if "::" in raw else (m.get('title') or raw or 'Ссылка')
                text_lines.append(f"• 🔗 {html.escape(title)} — {nick}")
            else:
                cap = str(m.get('caption') or f'Фото #{idx}')
                text_lines.append(f"• 📷 {html.escape(cap)} — {nick}")
        await safe_reply(message, "\n".join(text_lines), reply_markup=get_portal_keyboard(chat_or_type=message))

@dp.message(Command("help"))
async def handle_help(message: Message):
    record_user_activity(message.from_user)
    allowed, eff_cls, is_group = _resolve_target_class(message)
    uname = await _ensure_bot_username()
    if is_group:
        cls_lbl = html.escape(eff_cls) if (allowed and eff_cls) else "не привязан"
        help_text = (
            f"🤖 <b>Команды бота в группе (класс: {cls_lbl}):</b>\n\n"
            "• <b>/dz</b> — Д/З на завтра\n"
            "• <b>/dz сегодня</b> — Д/З на сегодня\n"
            "• <b>/dz [предмет]</b> — Д/З по предмету\n"
            "• <b>/week</b> — задания на неделю\n"
            "• <b>/remind</b> — статус напоминаний (<code>/remind 18:30</code>, <code>/remind off</code> для старост)\n"
            "• <b>/setclass [класс]</b> — привязать чат к классу (для старост и админов)\n"
            "• <b>/help</b> — эта справка\n\n"
            "💡 <i>Также можно тегнуть бота или спросить: «что задали по алгебре?».</i>"
        )
        kb = get_portal_keyboard("Открыть в портале", chat_or_type=message, bot_username=uname)
    else:
        cls_lbl = html.escape(eff_cls) if eff_cls else ""
        header_cls = f"({cls_lbl})" if (allowed and cls_lbl) else "(Школьный ДЗ Портал)"
        help_text = (
            f"🤖 <b>Команды ДЗ Бота {header_cls}:</b>\n\n"
            "• <b>/start</b> — Главное меню, проверка доступа и запуск приложения\n"
            "• <b>/web</b> — Войти в веб-версию / PWA через одноразовую ссылку\n"
            "• <b>/dz</b> (или <b>/tomorrow</b>) — Задания на завтра\n"
            "• <b>/dz [предмет]</b> — Д/З по предмету (с фото!)\n"
            "• <b>/today</b> — Задания на сегодня\n"
            "• <b>/week</b> — Все задания на неделю\n"
            "• <b>/priority</b> — Невыполненные задания по дням\n"
            "• <b>/overdue</b> — Просроченные задания\n"
            "• <b>/top</b> — 🏆 Таблица лидеров класса\n"
            "• <b>/settings</b> — Настройки уведомлений (18:00)\n"
            "• <b>/done &lt;id&gt;</b> — Отметить задание выполненным\n\n"
            "💡 <i>В группе доступны команды /dz, /week, /remind, /help.</i>"
        )
        kb = get_portal_keyboard(chat_or_type=message, bot_username=uname)
    await safe_reply(message, help_text, reply_markup=kb)

@dp.message(Command("cleanup"))
async def cmd_cleanup(message: Message):
    """Ручная очистка заданий старше 30 дней."""
    record_user_activity(message.from_user)
    if not _is_bot_admin(message.from_user):
        await safe_reply(message, "⛔ Эта команда доступна только администратору.")
        return
    deleted = cleanup_old_tasks(days=30)
    await message.answer(
        f"🧹 <b>Очистка устаревших заданий завершена!</b>\n\n"
        f"Удалено заданий старше 1 месяца (> 30 дней): <b>{deleted}</b>\n"
        f"База данных и кэш оптимизированы.",
        parse_mode="HTML"
    )

GROUP_AUTOREPLY_COOLDOWN_SEC = 30.0
_GROUP_AUTOREPLY_LAST_TS: Dict[int, float] = {}


# --- Умная обработка текстовых запросов и fallback ---
@dp.message()
async def handle_text_fallback(message: Message):
    record_user_activity(message.from_user)
    raw_text = (message.text or message.caption or "").strip()
    if not raw_text:
        return

    is_group = _is_group_chat(message.chat)

    # Заявка без номера телефона: ожидание ФИО после выбора класса
    if not is_group and message.from_user:
        _prune_awaiting_access()
        pending_entry = _AWAITING_ACCESS_NAME.get(message.from_user.id)
        if pending_entry and not raw_text.startswith("/"):
            if raw_text.lower() in ("отмена", "cancel", "назад"):
                _AWAITING_ACCESS_NAME.pop(message.from_user.id, None)
                await safe_reply(message, "❌ Подача заявки отменена.", reply_markup=ReplyKeyboardRemove())
                await _send_verification_gate(message)
                return
            clean_name = " ".join(raw_text.split())
            if len(clean_name) < 2 or len(clean_name) > 120:
                await safe_reply(message, "✍️ Укажите, пожалуйста, ваши <b>Имя и Фамилию</b> (от 2 до 120 символов):")
                return
            _AWAITING_ACCESS_NAME.pop(message.from_user.id, None)
            chosen_cls = normalize_class_name(pending_entry.get("class_name"), default="")
            if not chosen_cls:
                await safe_reply(message, "⚠️ Не выбран класс для заявки. Выберите класс заново через /start.")
                return
            nick = f"@{message.from_user.username}" if message.from_user.username else None
            res = create_access_request(
                message.from_user.id,
                clean_name,
                chosen_cls,
                telegram_nick=nick,
            )
            req_row = res.get("request") if isinstance(res, dict) else None
            if req_row:
                await _dispatch_access_request_notifications(req_row)
                await safe_reply(
                    message,
                    f"📩 <b>Заявка отправлена!</b>\n"
                    f"Класс: <b>{html.escape(chosen_cls)}</b>\n"
                    f"ФИО: <b>{html.escape(clean_name)}</b>\n\n"
                    "Модератор класса или администратор рассмотрит её, после чего вы получите уведомление здесь.",
                )
            else:
                await safe_reply(message, "⚠️ Не удалось сохранить заявку. Попробуйте позже или выберите другой способ через /start.")
            return

    # Запасная обработка команд со слэшем — только базовые групповые команды
    if raw_text.startswith("/"):
        parts = raw_text.split(maxsplit=1)
        cmd_part = parts[0].lower().lstrip("/")
        cmd_clean = cmd_part.split("@")[0]
        cmd_args = parts[1].strip() if len(parts) > 1 else None

        if cmd_clean in ("dz", "дз"):
            fake_cmd = CommandObject(prefix="/", command=cmd_clean, args=cmd_args)
            await handle_tomorrow(message, command=fake_cmd)
            return
        elif cmd_clean in ("week", "неделя"):
            await handle_weekly_command(message)
            return
        elif cmd_clean == "remind":
            fake_cmd = CommandObject(prefix="/", command=cmd_clean, args=cmd_args)
            await handle_remind(message, command=fake_cmd)
            return
        elif cmd_clean == "help":
            await handle_help(message)
            return
        elif cmd_clean == "setclass":
            fake_cmd = CommandObject(prefix="/", command=cmd_clean, args=cmd_args)
            await handle_set_group_class(message, command=fake_cmd)
            return
        return

    bot_info = None
    try:
        bot_info = await bot.get_me() if bot else None
        if bot_info and getattr(bot_info, "username", None):
            global _CACHED_BOT_USERNAME
            _CACHED_BOT_USERNAME = bot_info.username.strip().lstrip("@")
    except Exception:
        pass
    bot_username = (_get_bot_username_sync() if bot_info is None else (bot_info.username or _get_bot_username_sync())).lower()

    # Проверка упоминания бота или ответа боту в группе
    is_mentioned = False
    if is_group:
        if bot_username and f"@{bot_username}" in raw_text.lower():
            is_mentioned = True
        elif message.reply_to_message and bot_info and message.reply_to_message.from_user and message.reply_to_message.from_user.id == bot_info.id:
            is_mentioned = True

    # Регулярные выражения для распознавания вопросов о Д/З
    HW_QUERY_PATTERNS = [
        r'(?:что|какое|какие|есть ли|скиньте|подскажите)\s+(?:задали|задано|дз|д\/з|домашк[аеу]|задани[ея]|уроки?)',
        r'^(?:дз|д\/з|домашка)\s+(?:по\s+)?(\w+)',
        r'(?:что|какое дз|какие уроки)\s+(?:на\s+)?(?:завтра|сегодня)',
        r'(?:что|как)\s+там\s+(?:по\s+)?(\w+)',
        r'по\s+([а-яa-z\-]+)\s+(?:что|какое|задали)',
        r'что\s+(?:завтра|сегодня)\s+(?:по\s+)?(\w+)',
        r'что\s+по\s+([а-яa-z\-]+)',
    ]
    is_hw_query = any(re.search(pat, raw_text.lower()) for pat in HW_QUERY_PATTERNS)

    if is_group and not is_mentioned and not is_hw_query:
        # В групповом чате бот не спамит и игнорирует обычные разговоры одноклассников
        return

    if is_group:
        now_mono = time.monotonic()
        last_ts = _GROUP_AUTOREPLY_LAST_TS.get(message.chat.id, 0.0)
        if (now_mono - last_ts) < GROUP_AUTOREPLY_COOLDOWN_SEC:
            return
        _GROUP_AUTOREPLY_LAST_TS[message.chat.id] = now_mono

    allowed, eff_cls, is_group = await _ensure_private_verified(message)
    if not allowed:
        return

    now_local = datetime.now(TARGET_TZ)
    today = now_local.date()
    today_str = today.isoformat()
    tomorrow = today + timedelta(days=1)
    tomorrow_str = tomorrow.isoformat()

    # Определение целевой даты (по умолчанию "завтра", если явно не сказано "сегодня")
    target_date = today_str if ("сегодня" in raw_text.lower()) else tomorrow_str

    # Поиск предмета в тексте (например: "алгебра", "физика", "геометрия")
    found_subject = find_subject_in_text(raw_text, class_name=eff_cls)

    if found_subject:
        await send_subject_homework(message, subject_query=found_subject, target_date_str=target_date, class_name=eff_cls)
        return

    # Если спросили в общем про завтра / сегодня или упомянули бота
    if "сегодня" in raw_text.lower() or "завтра" in raw_text.lower() or is_hw_query or is_mentioned:
        if "сегодня" in raw_text.lower():
            tasks = get_class_tasks_for_date(today_str, class_name=eff_cls)
            day_title = "сегодня"
        else:
            tasks = get_class_tasks_for_date(tomorrow_str, class_name=eff_cls)
            day_title = "завтра"

        if is_group:
            await _send_group_tasks_summary(
                message,
                f"📚 <b>Д/З на {day_title} ({html.escape(eff_cls)}):</b>",
                tasks,
                empty_html=f"🎉 <b>На {day_title} ({html.escape(eff_cls)}) уроков не задано!</b>",
            )
            return

        if not tasks:
            upcoming_lines = []
            try:
                pending = get_pending_tasks(message.from_user.id, class_name=eff_cls)
                target_str = today_str if day_title == "сегодня" else tomorrow_str
                upcoming_list = [t for t in pending if str(t.get("due_date", "")) > target_str][:3]
                for t in upcoming_list:
                    s_name = t.get("subject", "Предмет")
                    d_date = t.get("due_date", "")
                    t_desc = str(t.get("description", "")).strip()
                    t_short = f" — {t_desc[:35]}..." if len(t_desc) > 35 else (f" — {t_desc}" if t_desc else "")
                    upcoming_lines.append(f"• <b>{html.escape(s_name)}</b> ({d_date}){html.escape(t_short)}")
            except Exception:
                pass

            upcoming_block = ""
            if upcoming_lines:
                upcoming_block = "\n\n📌 <b>Ближайшие задания:</b>\n" + "\n".join(upcoming_lines)

            btn = get_portal_keyboard("🎒 Открыть ДЗ Портал", chat_or_type=message)
            await safe_reply(
                message,
                f"🎉 <b>На {day_title} уроков не задано!</b>{upcoming_block}\n\nОтдыхайте или загляните в ДЗ Портал 👇",
                reply_markup=btn
            )
            return

        header_text = (
            f"📚 <b>Домашнее задание на {day_title}!</b> ({len(tasks)} {format_plural_ru(len(tasks), 'предмет', 'предмета', 'предметов')}):\n"
            f"<i>Отправляю каждое задание отдельно с фотографиями страниц 👇</i>"
        )
        await safe_reply(message, header_text)

        date_badge_text = f"📅 <b>{day_title.capitalize()}</b>"
        for idx, t in enumerate(tasks, start=1):
            await send_single_task_card(
                message=message,
                task=t,
                date_badge=date_badge_text,
                index=idx,
                total=len(tasks)
            )
            await asyncio.sleep(0.3)
        return

    # Для личного чата: общее приветствие и кнопка WebApp
    if not is_group:
        user_name = message.from_user.first_name or "ученик"
        text = (
            f"👋 <b>{html.escape(user_name)}</b>, для просмотра и добавления домашних заданий используйте наш <b>ДЗ Портал</b>!\n\n"
            f"В приложении вы можете:\n"
            f"• 📚 Смотреть все предметы и дедлайны\n"
            f"• 📸 Загружать и увеличивать фото заданий\n"
            f"• ✅ Отмечать сделанное в один клик\n"
            f"• ➕ Быстро публиковать новые задания\n\n"
            f"Нажмите кнопку ниже, чтобы открыть портал 👇"
        )
        btn = get_portal_keyboard("🚀 Открыть ДЗ Портал", chat_or_type=message)
        await safe_reply(message, text, reply_markup=btn)

# --- Глобальный обработчик ошибок ---
@dp.error()
async def global_error_handler(event):
    logger.exception(f"⚠️ Unhandled bot error: {getattr(event, 'exception', event)}")
    try:
        update = getattr(event, "update", None)
        msg = getattr(update, "message", None) if update else None
        if msg:
            await safe_reply(
                msg,
                "⚠️ <b>Произошла временная ошибка при обработке команды.</b>\n"
                "Пожалуйста, попробуйте ещё раз через пару секунд."
            )
    except Exception:
        pass

async def main():
    if not bot:
        logger.error("❌ BOT_TOKEN is missing! Please configure BOT_TOKEN in .env or Render Environment Variables.")
        return
    init_db()
    # Sync global menu button, short description and commands on startup
    try:
        await sync_bot_profile()
    except Exception as e:
        logger.warning(f"Could not sync bot profile on startup: {e}")

    # 1. Start background reminder scheduler (checks every minute in Asia/Tashkent)
    scheduler = AsyncIOScheduler(timezone=TARGET_TZ)
    # Поминутная проверка ежедневного авто-напоминания раз в день в 18:00 (и групповых напоминаний)
    scheduler.add_job(check_and_send_minutely_reminders, 'cron', minute='*', misfire_grace_time=60)
    # Ежедневная автоочистка заданий старше 30 дней в 03:30 ночи
    scheduler.add_job(lambda: cleanup_old_tasks(days=30), 'cron', hour=3, minute=30)
    scheduler.start()
    logger.info(f"⏰ Background scheduler started (daily auto-reminder at 18:00; cleanup at 03:30 in {TARGET_TZ})")

    # Разовая проверка устаревших заданий при старте
    try:
        cleanup_old_tasks(days=30)
    except Exception as cl_err:
        logger.warning(f"Startup task cleanup error: {cl_err}")

    await dp.start_polling(bot)

if __name__ == '__main__':
    asyncio.run(main())
