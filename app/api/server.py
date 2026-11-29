from fastapi import FastAPI, UploadFile, File, Form, HTTPException, Request
from fastapi.responses import FileResponse, Response, RedirectResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from starlette.middleware.gzip import GZipMiddleware
from pydantic import BaseModel, Field
from typing import Optional, List, Dict, Any, Tuple
try:
    from app.database.db import (
        mark_task_done,
        unmark_task_done,
        get_pending_tasks,
        get_tasks_with_details,
        get_task_by_id,
        add_task,
        update_task,
        delete_task,
        add_material,
        add_materials_batch,
        delete_material,
        get_materials_for_task,
        get_materials_for_tasks_batch,
        get_materials_and_comments_batch,
        get_material_by_id,
        upsert_user,
        get_user,
        get_all_users,
        is_using_supabase,
        is_feed_temporarily_unavailable,
        get_notification_prefs,
        upsert_notification_prefs,
        get_leaderboard,
        cleanup_old_tasks,
        add_task_comment,
        get_task_comments,
        get_comments_count_batch,
        delete_task_comment,
        load_analytics_snapshot,
        save_analytics_snapshot,
        clear_analytics_snapshot,
        get_historical_activity,
        load_feedback_snapshot,
        save_feedback_snapshot,
        load_read_state_snapshot,
        save_read_state_snapshot,
    )
    from app.database.admin_config import is_admin_identity, resolve_effective_role, get_admin_ids
except ImportError:
    from db import (
        mark_task_done,
        unmark_task_done,
        get_pending_tasks,
        get_tasks_with_details,
        get_task_by_id,
        add_task,
        update_task,
        delete_task,
        add_material,
        add_materials_batch,
        delete_material,
        get_materials_for_task,
        get_materials_for_tasks_batch,
        get_materials_and_comments_batch,
        get_material_by_id,
        upsert_user,
        get_user,
        get_all_users,
        is_using_supabase,
        is_feed_temporarily_unavailable,
        get_notification_prefs,
        upsert_notification_prefs,
        get_leaderboard,
        cleanup_old_tasks,
        add_task_comment,
        get_task_comments,
        get_comments_count_batch,
        delete_task_comment,
        load_analytics_snapshot,
        save_analytics_snapshot,
        clear_analytics_snapshot,
        get_historical_activity,
        load_feedback_snapshot,
        save_feedback_snapshot,
        load_read_state_snapshot,
        save_read_state_snapshot,
    )
    from admin_config import is_admin_identity, resolve_effective_role, get_admin_ids
import uuid
import os
import json
import gzip
import io
import re
import hmac
import html
import secrets
import time
import threading
from collections import deque
from datetime import datetime, timezone, timedelta
import mimetypes
import base64
import hashlib
import asyncio
import logging
from urllib.parse import quote, parse_qsl, urlsplit
import httpx
from dotenv import load_dotenv

load_dotenv()

logger = logging.getLogger("server")

app = FastAPI()
# Сжимает HTML/JSON ответы в ~5-6 раз (изображения/видео уже исключены по умолчанию)
app.add_middleware(GZipMiddleware, minimum_size=500, compresslevel=6)

_SAFE_UPLOAD_IMAGE_EXTS = (".jpg", ".jpeg", ".png", ".webp", ".gif")


def _is_trusted_origin(origin_val: str, host_header: str) -> bool:
    """Разрешает запросы со своего домена, localhost (dev) и официальных клиентов Telegram."""
    try:
        parsed = urlsplit(origin_val.strip())
    except Exception:
        return False
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        return False
    origin_host = (parsed.hostname or "").lower()
    req_host = (host_header or "").split(":", 1)[0].strip().lower()
    if req_host and origin_host == req_host:
        return True
    if origin_host in ("localhost", "127.0.0.1") and req_host in ("localhost", "127.0.0.1", ""):
        return True
    if origin_host in ("web.telegram.org", "telegram.org", "t.me") or origin_host.endswith(".telegram.org"):
        return True
    return False


@app.middleware("http")
async def add_static_cache_headers(request: Request, call_next):
    # Базовая защита от cross-site CSRF без поломки Telegram WebApp и PWA
    if request.method in ("POST", "PUT", "DELETE", "PATCH"):
        origin = (request.headers.get("origin") or "").strip()
        if origin and origin.lower() != "null":
            if not _is_trusted_origin(origin, request.headers.get("host") or ""):
                return JSONResponse(status_code=403, content={"detail": "Cross-origin request blocked"})

    response = await call_next(request)
    path = request.url.path

    # Защитные заголовки (без X-Frame-Options, чтобы Telegram Mini App iframe не ломался)
    response.headers.setdefault("X-Content-Type-Options", "nosniff")
    response.headers.setdefault("Referrer-Policy", "strict-origin-when-cross-origin")
    response.headers.setdefault("Permissions-Policy", "geolocation=(), microphone=(), payment=(), usb=()")

    if path.startswith("/static/") and response.status_code == 200 and "cache-control" not in response.headers:
        response.headers["Cache-Control"] = "public, max-age=86400"
    elif path.startswith("/uploads/") and response.status_code == 200:
        ext_lower = os.path.splitext(path.lower())[1]
        if ext_lower not in _SAFE_UPLOAD_IMAGE_EXTS:
            # Никогда не выполняем HTML/JS/XML из /uploads/ на origin — только скачивание в sandbox
            response.headers["Content-Disposition"] = "attachment"
            response.headers["Content-Security-Policy"] = "sandbox; default-src 'none'"
    return response

_root_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
_uploads_dir = os.path.join(_root_dir, "uploads")
_static_dir = os.path.join(_root_dir, "static")
_index_file = os.path.join(_static_dir, "index.html")

os.makedirs(_uploads_dir, exist_ok=True)
if os.path.exists(_uploads_dir):
    app.mount("/uploads", StaticFiles(directory=_uploads_dir), name="uploads")
if os.path.exists(_static_dir):
    app.mount("/static", StaticFiles(directory=_static_dir), name="static")

# Кэш index.html (raw + pre-gzipped) в RAM с обновлением по mtime для 0ms отдачи
_INDEX_CACHE: Dict[str, Any] = {"mtime_ns": -1, "bytes": b"", "gz_bytes": b"", "etag": ""}

def _get_cached_index_payload() -> tuple[bytes, bytes, str]:
    path = _index_file if os.path.exists(_index_file) else os.path.join(_root_dir, "static", "index.html")
    st = os.stat(path)
    if _INDEX_CACHE["mtime_ns"] != st.st_mtime_ns or not _INDEX_CACHE["bytes"]:
        with open(path, "rb") as f:
            raw = f.read()
        gz_raw = gzip.compress(raw, compresslevel=6)
        etag = f'"{hashlib.md5(raw).hexdigest()}"'
        _INDEX_CACHE["mtime_ns"] = st.st_mtime_ns
        _INDEX_CACHE["bytes"] = raw
        _INDEX_CACHE["gz_bytes"] = gz_raw
        _INDEX_CACHE["etag"] = etag
    return _INDEX_CACHE["bytes"], _INDEX_CACHE["gz_bytes"], _INDEX_CACHE["etag"]

async def _prewarm_backend_caches():
    """Прогревает TLS-пул Supabase, ленту заданий, рейтинг и index.html при старте сервера."""
    try:
        await asyncio.gather(
            asyncio.to_thread(get_tasks_with_details, 0),
            asyncio.to_thread(get_leaderboard, "10-А"),
            asyncio.to_thread(_get_cached_index_payload),
        )
        logger.info("⚡ [Startup] Кэши заданий, рейтинга и index.html успешно прогреты")
    except Exception as e:
        logger.warning(f"Startup prewarm warning: {e}")

_ANALYTICS_LOCK = threading.Lock()
_ANALYTICS_STATE: Dict[str, Any] = {
    "users": {},
    "actions": {},
    "events": deque(maxlen=2000),
    "pending_events": [],
    "dirty": False,
}

def _hydrate_analytics():
    users_map, actions_map, log_events = load_analytics_snapshot(event_limit=1500)
    with _ANALYTICS_LOCK:
        _ANALYTICS_STATE["users"].update(users_map)
        _ANALYTICS_STATE["actions"].update(actions_map)
        _ANALYTICS_STATE["events"].extend(log_events)

def _flush_analytics_sync():
    with _ANALYTICS_LOCK:
        if not _ANALYTICS_STATE["dirty"] and not _ANALYTICS_STATE["pending_events"]:
            return
        users_snapshot = [dict(v) for v in _ANALYTICS_STATE["users"].values()]
        actions_snapshot = [dict(v) for v in _ANALYTICS_STATE["actions"].values()]
        pending_snapshot = list(_ANALYTICS_STATE["pending_events"])
        all_events_snapshot = list(_ANALYTICS_STATE["events"])
        _ANALYTICS_STATE["pending_events"].clear()
        _ANALYTICS_STATE["dirty"] = False
    save_analytics_snapshot(users_snapshot, actions_snapshot, pending_snapshot, all_events=all_events_snapshot)

async def run_periodic_analytics_flush():
    """Периодически сбрасывает накопленную в RAM аналитику в WAL SQLite (0мс для пользователей)."""
    while True:
        await asyncio.sleep(15)
        try:
            await asyncio.to_thread(_flush_analytics_sync)
        except Exception as e:
            logger.warning(f"Analytics flush error: {e}")

# ─────────────────────────────────────────────────────────────
# ФОНОВАЯ АВТОМАТИЧЕСКАЯ ОЧИСТКА ЗАДАНИЙ СТАРШЕ 30 ДНЕЙ
# ─────────────────────────────────────────────────────────────
async def _background_startup_warmup():
    """Не блокирует открытие порта Uvicorn: гидратация снимков и прогрев Supabase кэшей в фоне."""
    try:
        await asyncio.gather(
            asyncio.to_thread(_hydrate_analytics),
            asyncio.to_thread(_hydrate_feedback),
            asyncio.to_thread(_hydrate_read_state),
        )
    except Exception as hyd_err:
        logger.warning(f"Startup hydration warning: {hyd_err}")
    await _prewarm_backend_caches()


@app.on_event("startup")
async def on_startup_tasks():
    try:
        await asyncio.to_thread(_get_cached_index_payload)
    except Exception:
        pass
    asyncio.create_task(_background_startup_warmup())
    asyncio.create_task(run_periodic_cleanup_loop())
    asyncio.create_task(run_periodic_analytics_flush())

@app.on_event("shutdown")
async def on_shutdown_tasks():
    await asyncio.gather(
        asyncio.to_thread(_flush_analytics_sync),
        asyncio.to_thread(_flush_read_state_sync),
    )

async def run_periodic_cleanup_loop():
    """Фоновый цикл автоочистки устаревших заданий (> 30 дней) каждые 12 часов."""
    await asyncio.sleep(30)
    while True:
        try:
            cleaned = await asyncio.to_thread(cleanup_old_tasks, 30)
            if cleaned > 0:
                logger.info(f"🧹 [Auto-Cleanup] Успешно удалено {cleaned} устаревших заданий старше 30 дней")
        except Exception as e:
            logger.warning(f"Auto-cleanup error: {e}")
        await asyncio.sleep(43200)  # Раз в 12 часов

# Сверхбыстрый многоуровневый кэш фото и миниатюр (RAM -> Диск uploads/ -> Supabase)
# Устраняет повторные сетевые запросы к БД и отдает материалы за 0-2 миллисекунды
_MATERIAL_CACHE: Dict[int, Dict[str, Any]] = {}
_MATERIAL_THUMB_CACHE: Dict[tuple, Dict[str, Any]] = {}

MAX_DOCUMENT_BYTES = 10 * 1024 * 1024  # 10 MB
MAX_DOCUMENTS_PER_UPLOAD = 5
MAX_PHOTOS_PER_UPLOAD = 10
MAX_PHOTO_BYTES = 15 * 1024 * 1024  # 15 MB per photo before compression
MAX_ANALYTICS_BODY_BYTES = 64 * 1024  # 64 KB telemetry batch cap

_BLOCKED_FILE_EXTS = {
    ".exe", ".bat", ".cmd", ".com", ".msi", ".sh", ".vbs", ".vbe",
    ".jse", ".wsf", ".wsh", ".ps1", ".scr", ".dll", ".pif", ".apk",
    ".jar", ".cpl", ".hta", ".reg", ".svg", ".svgz", ".lnk", ".url",
    ".inf", ".scf", ".iso", ".img", ".dmg", ".pkg", ".deb", ".rpm",
    ".appimage",
}

_INLINE_SAFE_MIMES = {
    "image/jpeg", "image/jpg", "image/png", "image/webp", "image/gif",
    "application/pdf",
    "text/plain", "text/csv", "text/markdown",
}

_EXT_TO_MIME: Dict[str, str] = {
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
    ".png": "image/png",
    ".webp": "image/webp",
    ".gif": "image/gif",
    ".pdf": "application/pdf",
    ".doc": "application/msword",
    ".docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    ".xls": "application/vnd.ms-excel",
    ".xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    ".ppt": "application/vnd.ms-powerpoint",
    ".pptx": "application/vnd.openxmlformats-officedocument.presentationml.presentation",
    ".odt": "application/vnd.oasis.opendocument.text",
    ".ods": "application/vnd.oasis.opendocument.spreadsheet",
    ".odp": "application/vnd.oasis.opendocument.presentation",
    ".rtf": "application/rtf",
    ".txt": "text/plain",
    ".md": "text/markdown",
    ".csv": "text/csv",
    ".zip": "application/zip",
    ".rar": "application/vnd.rar",
    ".7z": "application/x-7z-compressed",
    ".tar": "application/x-tar",
    ".gz": "application/gzip",
    ".py": "text/x-python",
    ".js": "text/javascript",
    ".ts": "text/typescript",
    ".html": "text/html",
    ".htm": "text/html",
    ".css": "text/css",
    ".json": "application/json",
    ".xml": "application/xml",
    ".sql": "application/sql",
    ".cpp": "text/x-c++src",
    ".c": "text/x-csrc",
    ".h": "text/x-chdr",
    ".java": "text/x-java-source",
    ".ipynb": "application/json",
    ".mp3": "audio/mpeg",
    ".wav": "audio/wav",
    ".mp4": "video/mp4",
}

_MIME_TO_EXT: Dict[str, str] = {
    "image/jpeg": ".jpg",
    "image/jpg": ".jpg",
    "image/png": ".png",
    "image/webp": ".webp",
    "image/gif": ".gif",
    "application/pdf": ".pdf",
    "application/msword": ".doc",
    "application/vnd.openxmlformats-officedocument.wordprocessingml.document": ".docx",
    "application/vnd.ms-excel": ".xls",
    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet": ".xlsx",
    "application/vnd.ms-powerpoint": ".ppt",
    "application/vnd.openxmlformats-officedocument.presentationml.presentation": ".pptx",
    "application/vnd.oasis.opendocument.text": ".odt",
    "application/vnd.oasis.opendocument.spreadsheet": ".ods",
    "application/vnd.oasis.opendocument.presentation": ".odp",
    "application/rtf": ".rtf",
    "text/plain": ".txt",
    "text/markdown": ".md",
    "text/csv": ".csv",
    "application/zip": ".zip",
    "application/x-zip-compressed": ".zip",
    "application/vnd.rar": ".rar",
    "application/x-rar-compressed": ".rar",
    "application/x-7z-compressed": ".7z",
    "application/json": ".json",
    "application/xml": ".xml",
}

def _safe_cache_ext(filename: str, fallback: str = ".bin") -> str:
    """Возвращает безопасное ASCII-расширение файла для имени кэша на диске."""
    _, ext = os.path.splitext((filename or "").strip())
    cleaned = "".join(c for c in ext.lower() if c.isalnum() or c == ".")
    if cleaned.startswith(".") and 2 <= len(cleaned) <= 12:
        return cleaned
    return fallback

def guess_file_mime(filename: str, fallback_mime: str = "") -> str:
    """Определяет точный MIME-тип по расширению файла с безопасным fallback."""
    _, ext = os.path.splitext((filename or "").strip())
    ext_lower = ext.lower()
    if ext_lower in _EXT_TO_MIME:
        return _EXT_TO_MIME[ext_lower]
    clean_fallback = (fallback_mime or "").split(";", 1)[0].strip().lower()
    if clean_fallback and clean_fallback != "application/octet-stream":
        return clean_fallback
    guessed, _ = mimetypes.guess_type(filename or "")
    return guessed or "application/octet-stream"

def _detect_mime_from_bytes(data: bytes) -> str:
    """Определяет MIME-тип изображения по сигнатуре байтов при fallback."""
    if data.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if data.startswith(b"RIFF") and data[8:12] == b"WEBP":
        return "image/webp"
    if data.startswith((b"GIF87a", b"GIF89a")):
        return "image/gif"
    return "image/jpeg"

def build_content_disposition(
    filename: str,
    media_type: str = "image/jpeg",
    material_id: int = 0,
    disposition: str = "inline",
) -> str:
    """
    Формирует RFC 6266/5987 Content-Disposition с безопасным ASCII fallback и UTF-8 filename*.
    Исключает UnicodeEncodeError ('latin-1' codec can't encode...) для кириллических имен файлов.
    """
    base_mime = (media_type or "").split(";", 1)[0].strip().lower()
    default_ext = _MIME_TO_EXT.get(base_mime) or (".jpg" if base_mime.startswith("image/") else (mimetypes.guess_extension(base_mime) or ".bin"))
    raw_clean = (filename or "").replace("\r", " ").replace("\n", " ").replace('"', "'").replace("\\", "/").strip()
    clean = os.path.basename(raw_clean) or f"material_{material_id}{default_ext}"
    stem, ext = os.path.splitext(clean)
    if not ext:
        ext = default_ext
        clean_full = f"{clean}{ext}"
        stem = clean
    else:
        clean_full = clean
    ascii_stem = stem.encode("ascii", "ignore").decode("ascii")
    ascii_stem = "".join(c if (c.isalnum() or c in " -_.") else "_" for c in ascii_stem).strip(" ._-\t")
    if not ascii_stem:
        ascii_stem = f"material_{material_id}"
    ascii_ext = ext.encode("ascii", "ignore").decode("ascii")
    ascii_ext = "".join(c for c in ascii_ext if c.isalnum() or c == ".") or default_ext
    ascii_name = f"{ascii_stem}{ascii_ext}"
    utf8_encoded = quote(clean_full, safe="")
    disp = "attachment" if disposition == "attachment" else "inline"
    return f'{disp}; filename="{ascii_name}"; filename*=UTF-8\'\'{utf8_encoded}'

def optimize_image_bytes(image_bytes: bytes, max_dim: int = 1600, quality: int = 80) -> tuple[bytes, str]:
    """
    Интеллектуальная оптимизация и сжатие загружаемых фото:
    - Автоматически выравнивает ориентацию по EXIF смартфонов (устраняет перевернутые фото).
    - Защищает память от image decompression bombs (MAX_IMAGE_PIXELS = 40M).
    - Уменьшает гигантские снимки смартфонов (4000px -> до 1600px по длинной стороне).
    - Сохраняет в прогрессивный JPEG с качеством 80%.
    """
    try:
        from PIL import Image, ImageOps, ImageFile
        Image.MAX_IMAGE_PIXELS = 40_000_000
        ImageFile.LOAD_TRUNCATED_IMAGES = True
        with Image.open(io.BytesIO(image_bytes)) as img:
            img = ImageOps.exif_transpose(img)
            if img.mode in ("RGBA", "LA", "P"):
                rgba = img.convert("RGBA")
                bg = Image.new("RGB", rgba.size, (255, 255, 255))
                bg.paste(rgba, mask=rgba.split()[3])
                img = bg
            elif img.mode != "RGB":
                img = img.convert("RGB")
            w, h = img.size
            if w > max_dim or h > max_dim:
                img.thumbnail((max_dim, max_dim), Image.Resampling.LANCZOS)
            buf = io.BytesIO()
            img.save(buf, format="JPEG", quality=quality, optimize=True)
            return buf.getvalue(), "image/jpeg"
    except Exception as e:
        logger.warning(f"Image optimization note: {e}")
        return image_bytes, _detect_mime_from_bytes(image_bytes)


def _is_valid_image_upload(raw_bytes: bytes) -> bool:
    """Проверяет, что загруженный файл действительно является корректным изображением без bomb-размера."""
    if not raw_bytes:
        return False
    try:
        from PIL import Image
        Image.MAX_IMAGE_PIXELS = 40_000_000
        with Image.open(io.BytesIO(raw_bytes)) as img:
            w, h = img.size
            if w <= 0 or h <= 0 or (w * h) > 40_000_000:
                return False
            img.verify()
        return True
    except Exception:
        return False


_SECURITY_RATE_LOCK = threading.Lock()
_SECURITY_RATE_BUCKETS: Dict[str, Dict[str, deque]] = {
    "write": {},
    "upload": {},
    "sync": {},
    "send_chat": {},
    "admin_fail": {},
}
_FORBIDDEN_URL_SCHEMES = ("javascript:", "vbscript:", "data:", "file:", "about:", "blob:")
_INTERNAL_MATERIAL_PREFIXES = (
    "[ANALYTICS_SNAPSHOT]",
    "[FEEDBACK_SNAPSHOT]",
    "[READ_STATE_SNAPSHOT]",
    "[COMMENT]",
)


def _enforce_ip_rate_limit(bucket_name: str, request: Request, limit: int, window_sec: float = 300.0) -> None:
    ip_digest = _get_client_ip_digest(request)
    now = time.time()
    buckets = _SECURITY_RATE_BUCKETS.setdefault(bucket_name, {})
    with _SECURITY_RATE_LOCK:
        allowed, retry_after = _check_sliding_window(buckets, ip_digest, window_sec, limit, now, record=True)
    if not allowed:
        raise HTTPException(
            status_code=429,
            detail="Слишком много запросов. Подождите немного и попробуйте снова.",
            headers={"Retry-After": str(retry_after)},
        )


def _validate_safe_external_url(raw_url: str, *, auto_https: bool = True, raise_on_error: bool = True) -> str:
    """Разрешает только корректные внешние http/https ссылки (защита от javascript:/data:/CRLF инъекций)."""
    s = (raw_url or "").strip()
    if not s or len(s) > 1500 or any(ord(ch) < 32 or ord(ch) == 127 for ch in s):
        if raise_on_error:
            raise HTTPException(status_code=400, detail="Некорректная ссылка")
        return ""
    low = s.lower().lstrip()
    if low.startswith(_FORBIDDEN_URL_SCHEMES):
        if raise_on_error:
            raise HTTPException(status_code=400, detail="Запрещённый протокол ссылки")
        return ""
    if auto_https and not low.startswith(("http://", "https://")):
        # Отклоняем прочие схемы вроде ftp://, tel:, intent: перед добавлением https://
        if re.match(r"^[a-zA-Z][a-zA-Z0-9+.-]*:", s):
            if raise_on_error:
                raise HTTPException(status_code=400, detail="Разрешены только http:// и https:// ссылки")
            return ""
        s = "https://" + s
    try:
        parsed = urlsplit(s)
    except Exception:
        if raise_on_error:
            raise HTTPException(status_code=400, detail="Некорректный URL")
        return ""
    host = (parsed.hostname or "").lower()
    if parsed.scheme not in ("http", "https") or not parsed.netloc or not host:
        if raise_on_error:
            raise HTTPException(status_code=400, detail="Разрешены только http:// и https:// ссылки")
        return ""
    if "." not in host and host != "localhost":
        if raise_on_error:
            raise HTTPException(status_code=400, detail="Укажите полный адрес сайта")
        return ""
    return s


def _extract_verified_tg_user_id(raw_init_data: Optional[str]) -> Optional[int]:
    """Проверяет Telegram WebApp initData (HMAC-SHA256 по BOT_TOKEN) и возвращает telegram user_id."""
    raw = (raw_init_data or "").strip()
    bot_token = (os.getenv("BOT_TOKEN") or "").strip()
    if not raw or not bot_token:
        return None
    try:
        pairs = parse_qsl(raw, keep_blank_values=True)
        data_map: Dict[str, str] = {}
        recv_hash = ""
        for k, v in pairs:
            if k == "hash":
                recv_hash = v
            else:
                data_map[k] = v
        if not recv_hash or not data_map:
            return None

        check_str = "\n".join(f"{k}={data_map[k]}" for k in sorted(data_map.keys()))
        secret_key = hmac.new(b"WebAppData", bot_token.encode("utf-8"), hashlib.sha256).digest()
        calc_hash = hmac.new(secret_key, check_str.encode("utf-8"), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(calc_hash, recv_hash):
            return None

        auth_date = int(data_map.get("auth_date") or 0)
        now = time.time()
        if auth_date <= 0 or (now - auth_date) > 86400 or (auth_date - now) > 120:
            return None

        user_raw = data_map.get("user") or ""
        user_obj = json.loads(user_raw) if user_raw else {}
        uid = int(user_obj.get("id") or 0)
        return uid if uid > 0 else None
    except Exception:
        return None


def _has_verified_tg_header(request: Optional[Request], expected_user_id: int) -> bool:
    if not request or expected_user_id <= 0:
        return False
    raw_hdr = (request.headers.get("x-telegram-init-data") or "").strip()
    if not raw_hdr:
        return False
    verified_uid = _extract_verified_tg_user_id(raw_hdr)
    return bool(verified_uid and verified_uid == int(expected_user_id))


def _assert_actor_matches_header(
    request: Optional[Request],
    claimed_user_id: Optional[int],
    *,
    require_positive: bool = True,
) -> int:
    try:
        uid = int(claimed_user_id or 0)
    except (TypeError, ValueError):
        uid = 0

    raw_hdr = (request.headers.get("x-telegram-init-data") or "").strip() if request else ""
    if raw_hdr:
        verified_uid = _extract_verified_tg_user_id(raw_hdr)
        if not verified_uid:
            raise HTTPException(status_code=403, detail="Недействительная подпись Telegram сессии")
        if uid > 0 and verified_uid != uid:
            raise HTTPException(status_code=403, detail="Несовпадение Telegram-пользователя")
        if uid <= 0:
            uid = verified_uid

    if require_positive and uid <= 0:
        raise HTTPException(status_code=401, detail="Требуется авторизация пользователя")
    return uid


def _authorize_task_edit_access(task: Dict[str, Any], uid: int) -> None:
    if _is_admin_user(uid):
        return
    try:
        task_author = int(task.get("user_id") or 0)
    except (TypeError, ValueError):
        task_author = 0
    if task_author <= 0 or task_author != uid:
        author_nick = task.get("author_nick") or (f"ID {task_author}" if task_author > 0 else "Администратор")
        raise HTTPException(status_code=403, detail=f"Изменять материалы задания может только автор ({author_nick})")


def _assert_admin_request(
    request: Request,
    *,
    user_id: Optional[int] = 0,
    admin_secret: Optional[str] = None,
) -> None:
    ip_digest = _get_client_ip_digest(request)
    now = time.time()
    with _SECURITY_RATE_LOCK:
        allowed, retry_after = _check_sliding_window(
            _SECURITY_RATE_BUCKETS["admin_fail"], ip_digest, 300.0, 20, now, record=False
        )
    if not allowed:
        raise HTTPException(
            status_code=429,
            detail="Слишком много неудачных попыток доступа",
            headers={"Retry-After": str(retry_after)},
        )

    uid = _assert_actor_matches_header(request, user_id, require_positive=False)
    hdr_secret = (request.headers.get("x-admin-secret") or "").strip()
    eff_secret = admin_secret if admin_secret is not None else (hdr_secret or None)
    if not _is_admin_user(uid, eff_secret):
        with _SECURITY_RATE_LOCK:
            _check_sliding_window(_SECURITY_RATE_BUCKETS["admin_fail"], ip_digest, 300.0, 20, now, record=True)
        raise HTTPException(status_code=403, detail="Admin access required")

def _etag_matches(request: Request, etag: str) -> bool:
    inm = request.headers.get("if-none-match")
    return bool(inm and (etag in inm or inm.strip() == "*"))

@app.get("/")
def route(request: Request):
    raw_bytes, gz_bytes, etag = _get_cached_index_payload()
    headers = {
        "ETag": etag,
        "Cache-Control": "no-cache, must-revalidate",
        "Vary": "Accept-Encoding",
    }
    if _etag_matches(request, etag):
        return Response(status_code=304, headers=headers)
    accept_enc = (request.headers.get("accept-encoding") or "").lower()
    if "gzip" in accept_enc and gz_bytes:
        headers["Content-Encoding"] = "gzip"
        return Response(content=gz_bytes, media_type="text/html; charset=utf-8", headers=headers)
    return Response(content=raw_bytes, media_type="text/html; charset=utf-8", headers=headers)

def _serve_static_file(rel_path: str, media_type: str, headers: Optional[Dict[str, str]] = None):
    path = os.path.join(_static_dir, rel_path)
    if not os.path.isfile(path):
        raise HTTPException(status_code=404, detail="Asset not found")
    return FileResponse(path, media_type=media_type, headers=headers or {})

@app.get("/manifest.webmanifest")
@app.get("/manifest.json")
def pwa_manifest():
    return _serve_static_file(
        "manifest.webmanifest",
        media_type="application/manifest+json; charset=utf-8",
        headers={"Cache-Control": "public, max-age=3600"},
    )

@app.get("/sw.js")
def pwa_service_worker():
    return _serve_static_file(
        "sw.js",
        media_type="application/javascript; charset=utf-8",
        headers={
            "Cache-Control": "no-cache, no-store, must-revalidate",
            "Service-Worker-Allowed": "/",
        },
    )


@app.get("/api/app-version")
def get_app_version():
    """Возвращает текущую версию сборки (ETag index.html + mtime sw.js) для авто-обновления PWA."""
    _, _, etag = _get_cached_index_payload()
    sw_path = os.path.join(_static_dir, "sw.js")
    sw_mtime = int(os.stat(sw_path).st_mtime) if os.path.isfile(sw_path) else 0
    return Response(
        content=json.dumps({"version": f"{etag.strip(chr(34))}:{sw_mtime}"}),
        media_type="application/json; charset=utf-8",
        headers={"Cache-Control": "no-store, no-cache, must-revalidate"},
    )

@app.get("/favicon.ico")
def pwa_favicon():
    return _serve_static_file(
        os.path.join("pwa", "favicon-32.png"),
        media_type="image/png",
        headers={"Cache-Control": "public, max-age=86400"},
    )

@app.get("/apple-touch-icon.png")
@app.get("/apple-touch-icon-precomposed.png")
def pwa_apple_touch_icon():
    return _serve_static_file(
        os.path.join("pwa", "apple-touch-icon.png"),
        media_type="image/png",
        headers={"Cache-Control": "public, max-age=86400"},
    )

@app.get("/test-backpack")
def test_backpack():
    backpack_path = "scratch/test_backpack_real.html"
    if os.path.exists(backpack_path):
        return FileResponse(backpack_path)
    return {"status": "ok", "message": "Backpack preview not active"}

@app.get("/api/status")
@app.get("/health")
@app.get("/ping")
def get_db_status():
    return {
        "status": "ok",
        "backend": "supabase" if is_using_supabase() else "sqlite"
    }

@app.get("/api/tasks")
def get_tasks(request: Request, user_id: int = 0, include_completed: bool = False):
    results = get_tasks_with_details(user_id, include_completed=include_completed)
    if not results and is_feed_temporarily_unavailable():
        raise HTTPException(
            status_code=503,
            detail="База данных просыпается, повторите через секунду",
            headers={"Retry-After": "2"},
        )
    if include_completed and user_id and int(user_id) > 0 and int(user_id) != 12345:
        read_map = _get_user_read_map(int(user_id))
        enriched = []
        for t in results:
            tc = dict(t)
            total_c = max(0, int(tc.get("comments_count") or 0))
            seen_c = max(0, int(read_map.get(int(tc.get("id") or 0), 0)))
            tc["seen_comments"] = min(total_c, seen_c)
            enriched.append(tc)
        results = enriched
    body = json.dumps(results, ensure_ascii=False, separators=(",", ":"), default=str).encode("utf-8")
    etag = f'"{hashlib.md5(body).hexdigest()}"'
    headers = {
        "ETag": etag,
        "Cache-Control": "no-cache, must-revalidate",
    }
    if _etag_matches(request, etag):
        return Response(status_code=304, headers=headers)
    return Response(content=body, media_type="application/json; charset=utf-8", headers=headers)

def _save_material_cache(
    material_id: int,
    content: bytes,
    media_type: str,
    filename: str,
    is_doc_file: bool = False,
) -> Dict[str, Any]:
    """Сохраняет материал в RAM и на диск (для документов — с метаданными имени и MIME)."""
    etag = f'"{hashlib.md5(content).hexdigest()}"'
    cached = {
        "content": content,
        "media_type": media_type,
        "etag": etag,
        "filename": filename,
    }
    _MATERIAL_CACHE[material_id] = cached
    try:
        os.makedirs(_uploads_dir, exist_ok=True)
        if is_doc_file:
            safe_ext = _safe_cache_ext(filename, ".bin")
            cache_file = f"cached_file_{material_id}{safe_ext}"
            with open(os.path.join(_uploads_dir, cache_file), "wb") as f:
                f.write(content)
            meta_path = os.path.join(_uploads_dir, f"cached_file_{material_id}.meta.json")
            with open(meta_path, "w", encoding="utf-8") as mf:
                json.dump(
                    {"filename": filename, "media_type": media_type, "cache_file": cache_file},
                    mf,
                    ensure_ascii=False,
                )
        else:
            ext = _MIME_TO_EXT.get((media_type or "").lower(), ".jpg")
            if ext not in (".jpg", ".png", ".webp", ".gif"):
                ext = ".jpg"
            with open(os.path.join(_uploads_dir, f"cached_{material_id}{ext}"), "wb") as f:
                f.write(content)
    except Exception:
        pass
    return cached


def _get_or_build_thumbnail(material_id: int, cached: Dict[str, Any], prefer_webp: bool) -> Optional[Dict[str, Any]]:
    """Генерирует и кэширует лёгкую миниатюру (до 360px) для мгновенной загрузки ленты."""
    out_fmt = "WEBP" if prefer_webp else "JPEG"
    ext = ".webp" if prefer_webp else ".jpg"
    mime = "image/webp" if prefer_webp else "image/jpeg"
    cache_key = (material_id, out_fmt)

    mem_thumb = _MATERIAL_THUMB_CACHE.get(cache_key)
    if mem_thumb:
        return mem_thumb

    disk_thumb = os.path.join(_uploads_dir, f"thumb_{material_id}{ext}")
    if os.path.isfile(disk_thumb):
        try:
            with open(disk_thumb, "rb") as tf:
                tbytes = tf.read()
            if tbytes:
                entry = {
                    "content": tbytes,
                    "media_type": mime,
                    "etag": f'"{hashlib.md5(tbytes).hexdigest()}-{out_fmt.lower()}"',
                }
                if len(_MATERIAL_THUMB_CACHE) > 400:
                    _MATERIAL_THUMB_CACHE.clear()
                _MATERIAL_THUMB_CACHE[cache_key] = entry
                return entry
        except Exception:
            pass

    try:
        from PIL import Image, ImageOps, ImageFile
        ImageFile.LOAD_TRUNCATED_IMAGES = True
        with Image.open(io.BytesIO(cached["content"])) as img:
            img = ImageOps.exif_transpose(img)
            if img.mode in ("RGBA", "LA", "P"):
                rgba = img.convert("RGBA")
                bg = Image.new("RGB", rgba.size, (255, 255, 255))
                bg.paste(rgba, mask=rgba.split()[3])
                img = bg
            elif img.mode != "RGB":
                img = img.convert("RGB")
            img.thumbnail((360, 360), Image.Resampling.LANCZOS)
            buf = io.BytesIO()
            if out_fmt == "WEBP":
                img.save(buf, format="WEBP", quality=76, method=4)
            else:
                img.save(buf, format="JPEG", quality=76, optimize=True)
            tbytes = buf.getvalue()
        try:
            os.makedirs(_uploads_dir, exist_ok=True)
            with open(disk_thumb, "wb") as tf:
                tf.write(tbytes)
        except Exception:
            pass
        entry = {
            "content": tbytes,
            "media_type": mime,
            "etag": f'"{hashlib.md5(tbytes).hexdigest()}-{out_fmt.lower()}"',
        }
        if len(_MATERIAL_THUMB_CACHE) > 400:
            _MATERIAL_THUMB_CACHE.clear()
        _MATERIAL_THUMB_CACHE[cache_key] = entry
        return entry
    except Exception:
        return None


def _resolve_material_payload(material_id: int) -> Dict[str, Any]:
    """Извлекает материал из RAM, локального кэша uploads/ или БД (без дублирования логики)."""
    if material_id <= 0:
        raise HTTPException(status_code=404, detail="Material not found")

    cached = _MATERIAL_CACHE.get(material_id)

    if not cached:
        meta_path = os.path.join(_uploads_dir, f"cached_file_{material_id}.meta.json")
        if os.path.exists(meta_path):
            try:
                with open(meta_path, "r", encoding="utf-8") as mf:
                    meta = json.load(mf)
                cache_name = os.path.basename(meta.get("cache_file") or "")
                disk_path = os.path.join(_uploads_dir, cache_name) if cache_name else ""
                if disk_path and os.path.isfile(disk_path):
                    with open(disk_path, "rb") as f:
                        data = f.read()
                    cached = {
                        "content": data,
                        "media_type": meta.get("media_type") or "application/octet-stream",
                        "etag": f'"{hashlib.md5(data).hexdigest()}"',
                        "filename": meta.get("filename") or cache_name,
                    }
                    _MATERIAL_CACHE[material_id] = cached
            except Exception:
                pass

    if not cached:
        for ext, mime in [(".jpg", "image/jpeg"), (".png", "image/png"), (".webp", "image/webp"), (".gif", "image/gif")]:
            disk_path = os.path.join(_uploads_dir, f"cached_{material_id}{ext}")
            if os.path.exists(disk_path):
                try:
                    with open(disk_path, "rb") as f:
                        data = f.read()
                    cached = {
                        "content": data,
                        "media_type": mime,
                        "etag": f'"{hashlib.md5(data).hexdigest()}"',
                        "filename": f"material_{material_id}{ext}",
                    }
                    _MATERIAL_CACHE[material_id] = cached
                    break
                except Exception:
                    pass

    if not cached:
        mat = get_material_by_id(material_id)
        if not mat:
            raise HTTPException(status_code=404, detail="Material not found")

        cap = str(mat.get("caption") or "")
        if cap.startswith(_INTERNAL_MATERIAL_PREFIXES):
            raise HTTPException(status_code=404, detail="Material not found")

        fid = str(mat.get("file_id") or "")
        if cap.startswith("[LINK]"):
            raw = cap[6:]
            link_url = raw.split("::", 1)[0].strip() if "::" in raw else raw.strip()
            safe_redir = _validate_safe_external_url(link_url, auto_https=False, raise_on_error=False)
            if not safe_redir:
                raise HTTPException(status_code=400, detail="Unsafe material URL")
            return {"redirect_url": safe_redir}
        elif fid.lower().startswith(("http://", "https://")):
            safe_redir = _validate_safe_external_url(fid, auto_https=False, raise_on_error=False)
            if not safe_redir:
                raise HTTPException(status_code=400, detail="Unsafe material URL")
            return {"redirect_url": safe_redir}

        is_doc_file = cap.startswith("[FILE]")
        if is_doc_file:
            raw_file_meta = cap[6:]
            fname_part = raw_file_meta.rsplit("::", 1)[0] if "::" in raw_file_meta else raw_file_meta
            filename = os.path.basename(fname_part.strip()) or f"file_{material_id}.bin"
            media_type = guess_file_mime(filename)
        else:
            caption = cap or f"material_{material_id}.jpg"
            filename = caption if caption.lower().endswith((".jpg", ".png", ".jpeg", ".webp", ".gif")) else f"{caption}.jpg"
            media_type = "image/jpeg"

        content = None
        if fid.startswith("data:"):
            try:
                header, b64_data = fid.split(",", 1)
                parsed_mime = header.split(";")[0].replace("data:", "").strip()
                media_type = guess_file_mime(filename, parsed_mime) if is_doc_file else (parsed_mime or "image/jpeg")
                content = base64.b64decode(b64_data)
            except Exception as e:
                logger.error(f"Failed to decode data URL for material {material_id}: {e}")
                raise HTTPException(status_code=500, detail="Failed to decode material")
        else:
            clean_path = fid.lstrip("/")
            candidate_path = os.path.join(_root_dir, clean_path) if not os.path.isabs(clean_path) else clean_path
            base_upload_dir = os.path.abspath(_uploads_dir)
            abs_clean_path = os.path.abspath(candidate_path)
            if not (abs_clean_path == base_upload_dir or abs_clean_path.startswith(base_upload_dir + os.sep)):
                raise HTTPException(status_code=403, detail="Forbidden access")
            if os.path.exists(abs_clean_path):
                try:
                    with open(abs_clean_path, "rb") as f:
                        content = f.read()
                    media_type = guess_file_mime(filename if is_doc_file else abs_clean_path)
                except Exception as e:
                    logger.error(f"Failed to read file for material {material_id}: {e}")
                    raise HTTPException(status_code=500, detail="Failed to read material")

        if not content:
            raise HTTPException(status_code=404, detail="File content not found")

        cached = _save_material_cache(material_id, content, media_type, filename, is_doc_file=is_doc_file)

    return {"cached": cached}


@app.get("/api/materials/{material_id}/download")
@app.get("/api/materials/{material_id}")
def download_material(material_id: int, request: Request):
    resolved = _resolve_material_payload(material_id)
    if "redirect_url" in resolved:
        return RedirectResponse(url=resolved["redirect_url"], status_code=302)
    cached = resolved["cached"]

    base_mime = (cached.get("media_type") or "application/octet-stream").split(";", 1)[0].strip().lower()
    want_thumb = request.query_params.get("thumb") == "1" and not request.url.path.endswith("/download")
    if want_thumb and base_mime.startswith("image/") and base_mime != "image/gif":
        prefer_webp = "image/webp" in (request.headers.get("accept") or "").lower()
        thumb_entry = _get_or_build_thumbnail(material_id, cached, prefer_webp)
        if thumb_entry:
            client_etag = request.headers.get("if-none-match")
            if client_etag and client_etag == thumb_entry["etag"]:
                return Response(
                    status_code=304,
                    headers={
                        "ETag": thumb_entry["etag"],
                        "Cache-Control": "public, max-age=2592000, immutable",
                        "Vary": "Accept",
                    },
                )
            return Response(
                content=thumb_entry["content"],
                media_type=thumb_entry["media_type"],
                headers={
                    "Cache-Control": "public, max-age=2592000, immutable",
                    "ETag": thumb_entry["etag"],
                    "Vary": "Accept",
                    "X-Content-Type-Options": "nosniff",
                },
            )

    # Проверяем HTTP ETag (браузерный кэш 304 Not Modified без повторного скачивания)
    client_etag = request.headers.get("if-none-match")
    if client_etag and client_etag == cached["etag"]:
        return Response(
            status_code=304,
            headers={
                "ETag": cached["etag"],
                "Cache-Control": "public, max-age=2592000, immutable"
            }
        )

    # Отдаем материал с правильным Content-Disposition и долгосрочным кэшем (30 дней)
    force_download = request.url.path.endswith("/download") or request.query_params.get("download") == "1"
    disp_mode = "attachment" if (force_download or base_mime not in _INLINE_SAFE_MIMES) else "inline"
    content_disp = build_content_disposition(
        cached.get("filename", ""),
        media_type=base_mime,
        material_id=material_id,
        disposition=disp_mode,
    )
    resp_headers = {
        "Content-Disposition": content_disp,
        "Cache-Control": "public, max-age=2592000, immutable",
        "ETag": cached["etag"],
        "X-Content-Type-Options": "nosniff",
    }
    if disp_mode == "attachment" and base_mime != "application/pdf":
        resp_headers["Content-Security-Policy"] = "sandbox; default-src 'none'"
    return Response(
        content=cached["content"],
        media_type=cached["media_type"],
        headers=resp_headers,
    )


class SendToChatRequest(BaseModel):
    user_id: int


async def _send_telegram_document(chat_id: int, filename: str, content: bytes, mime_type: str, caption: str) -> Dict[str, Any]:
    """Отправляет документ пользователю в личный чат через Telegram Bot API."""
    if chat_id <= 0 or chat_id == 12345:
        return {"sent": False, "reason": "guest"}
    bot_token = (os.getenv("BOT_TOKEN") or "").strip()
    if not bot_token:
        return {"sent": False, "reason": "no_bot_token"}
    api_base = f"https://api.telegram.org/bot{bot_token}"
    async with httpx.AsyncClient(timeout=25.0) as client:
        resp = await client.post(
            f"{api_base}/sendDocument",
            data={"chat_id": str(chat_id), "caption": caption[:1024]},
            files={"document": (filename, content, mime_type)},
        )
    data = resp.json() if resp.headers.get("content-type", "").startswith("application/json") else {}
    if resp.status_code == 200 and data.get("ok"):
        return {"sent": True, "kind": "document", "filename": filename}
    desc = str(data.get("description") or "").lower()
    if resp.status_code == 403 or "chat not found" in desc or "blocked" in desc:
        return {"sent": False, "reason": "start_bot"}
    return {"sent": False, "reason": "telegram_error", "detail": data.get("description") or f"HTTP {resp.status_code}"}


async def _send_telegram_message(chat_id: int, text: str, parse_mode: str = "HTML") -> bool:
    """Асинхронно отправляет текстовое уведомление в Telegram (для оповещений админов)."""
    bot_token = (os.getenv("BOT_TOKEN") or "").strip()
    if not bot_token or chat_id <= 0 or chat_id == 12345:
        return False
    try:
        async with httpx.AsyncClient(timeout=12.0) as client:
            resp = await client.post(
                f"https://api.telegram.org/bot{bot_token}/sendMessage",
                json={
                    "chat_id": int(chat_id),
                    "text": text[:4000],
                    "parse_mode": parse_mode,
                    "disable_web_page_preview": True,
                },
            )
            return resp.status_code == 200
    except Exception:
        return False


@app.post("/api/materials/{material_id}/send-to-chat")
async def send_material_to_chat(material_id: int, req: SendToChatRequest, request: Request):
    """Отправляет файл или фото напрямую в личный чат пользователя в Telegram через бота."""
    _enforce_ip_rate_limit("send_chat", request, limit=25, window_sec=300.0)
    uid = _assert_actor_matches_header(request, req.user_id, require_positive=False)
    if uid <= 0 or uid == 12345:
        return {"sent": False, "reason": "guest"}

    bot_token = (os.getenv("BOT_TOKEN") or "").strip()
    if not bot_token:
        return {"sent": False, "reason": "no_bot_token"}

    resolved = await asyncio.to_thread(_resolve_material_payload, material_id)
    api_base = f"https://api.telegram.org/bot{bot_token}"

    async with httpx.AsyncClient(timeout=25.0) as client:
        if "redirect_url" in resolved:
            resp = await client.post(
                f"{api_base}/sendMessage",
                json={"chat_id": req.user_id, "text": f"🔗 {resolved['redirect_url']}"},
            )
            data = resp.json() if resp.headers.get("content-type", "").startswith("application/json") else {}
            if resp.status_code == 200 and data.get("ok"):
                return {"sent": True, "kind": "link", "filename": resolved["redirect_url"]}
            return {"sent": False, "reason": "start_bot" if resp.status_code in (400, 403) else "telegram_error"}

        cached = resolved["cached"]
        content = cached["content"]
        base_mime = (cached.get("media_type") or "application/octet-stream").split(";", 1)[0].strip().lower()
        filename = cached.get("filename") or f"material_{material_id}"
        is_photo = base_mime in ("image/jpeg", "image/jpg", "image/png", "image/webp")

        if is_photo:
            resp = await client.post(
                f"{api_base}/sendPhoto",
                data={"chat_id": str(req.user_id), "caption": f"🖼 {filename}"[:1024]},
                files={"photo": (filename, content, base_mime)},
            )
            data = resp.json() if resp.headers.get("content-type", "").startswith("application/json") else {}
            if resp.status_code == 200 and data.get("ok"):
                return {"sent": True, "kind": "photo", "filename": filename}
            desc = str(data.get("description") or "").lower()
            if resp.status_code == 403 or "chat not found" in desc or "blocked" in desc:
                return {"sent": False, "reason": "start_bot"}

        # Документы или фолбэк (если Telegram отклонил размер/пропорции как фото)
        resp = await client.post(
            f"{api_base}/sendDocument",
            data={"chat_id": str(req.user_id), "caption": f"📎 {filename}"[:1024]},
            files={"document": (filename, content, base_mime)},
        )
        data = resp.json() if resp.headers.get("content-type", "").startswith("application/json") else {}
        if resp.status_code == 200 and data.get("ok"):
            return {"sent": True, "kind": "document", "filename": filename}
        desc = str(data.get("description") or "").lower()
        if resp.status_code == 403 or "chat not found" in desc or "blocked" in desc:
            return {"sent": False, "reason": "start_bot"}
        return {"sent": False, "reason": "telegram_error", "detail": data.get("description") or f"HTTP {resp.status_code}"}

class TaskDone(BaseModel):
    user_id: int
    task_id: int

@app.post('/api/done')
def mark_done(data: TaskDone, request: Request):
    uid = _assert_actor_matches_header(request, data.user_id, require_positive=True)
    if data.task_id <= 0:
        raise HTTPException(status_code=400, detail="Invalid task_id")
    mark_task_done(data.task_id, uid)
    return {'status': 'ok'}

@app.post('/api/undone')
def unmark_done(data: TaskDone, request: Request):
    uid = _assert_actor_matches_header(request, data.user_id, require_positive=True)
    if data.task_id <= 0:
        raise HTTPException(status_code=400, detail="Invalid task_id")
    unmark_task_done(data.task_id, uid)
    return {'status': 'ok'}

class TaskCreate(BaseModel):
    user_id: int
    subject: str = Field(..., max_length=50)
    description: str = Field(..., max_length=1500)
    due_date: str = Field(..., pattern=r"^\d{4}-\d{2}-\d{2}$")
    telegram_nick: Optional[str] = Field(default=None, max_length=64)
    full_name: Optional[str] = Field(default=None, max_length=120)

@app.post('/api/tasks')
def create_task(data: TaskCreate, request: Request):
    _enforce_ip_rate_limit("write", request, limit=40, window_sec=300.0)
    uid = _assert_actor_matches_header(request, data.user_id, require_positive=True)
    subject = data.subject.strip()
    description = data.description.strip()
    if not subject or not description:
        raise HTTPException(status_code=400, detail="Предмет и описание не могут быть пустыми")
    task_id = add_task(
        user_id=uid,
        subject=subject,
        description=description,
        due_date=data.due_date,
        telegram_nick=data.telegram_nick,
        full_name=data.full_name
    )
    return {"status": "ok", "task_id": task_id}

class TaskUpdate(BaseModel):
    user_id: int
    subject: str = Field(..., max_length=50)
    description: str = Field(..., max_length=1500)
    due_date: str = Field(..., pattern=r"^\d{4}-\d{2}-\d{2}$")
    editor_name: Optional[str] = Field(default=None, max_length=120)

@app.put('/api/tasks/{task_id}')
@app.post('/api/tasks/{task_id}/edit')
def edit_task(task_id: int, data: TaskUpdate, request: Request):
    _enforce_ip_rate_limit("write", request, limit=60, window_sec=300.0)
    if task_id <= 0:
        raise HTTPException(status_code=400, detail="Invalid task_id")
    uid = _assert_actor_matches_header(request, data.user_id, require_positive=True)
    subject = data.subject.strip()
    description = data.description.strip()
    if not subject or not description:
        raise HTTPException(status_code=400, detail="Предмет и описание не могут быть пустыми")
    success, msg = update_task(task_id, subject, description, data.due_date, uid, data.editor_name)
    if not success:
        raise HTTPException(status_code=403, detail=msg)
    return {"status": "ok", "task_id": task_id, "message": msg}

class TaskDelete(BaseModel):
    user_id: int

@app.delete('/api/tasks/{task_id}')
@app.post('/api/tasks/{task_id}/delete')
def remove_task(task_id: int, request: Request, user_id: Optional[int] = None, data: Optional[TaskDelete] = None):
    _enforce_ip_rate_limit("write", request, limit=60, window_sec=300.0)
    if task_id <= 0:
        raise HTTPException(status_code=400, detail="Invalid task_id")
    effective_user_id = user_id if (user_id is not None and user_id > 0) else (data.user_id if data else None)
    uid = _assert_actor_matches_header(request, effective_user_id, require_positive=True)
    success, msg = delete_task(task_id, uid)
    if not success:
        raise HTTPException(status_code=403, detail=msg)
    return {"status": "ok", "message": msg}

@app.delete('/api/materials/{material_id}')
@app.post('/api/materials/{material_id}/delete')
async def remove_material(material_id: int, request: Request, user_id: Optional[int] = None):
    _enforce_ip_rate_limit("write", request, limit=80, window_sec=300.0)
    if material_id <= 0:
        raise HTTPException(status_code=400, detail="Invalid material_id")

    eff_uid = user_id
    if not eff_uid or int(eff_uid) <= 0:
        try:
            body_bytes = await request.body()
            if body_bytes and len(body_bytes) <= 4096:
                parsed = json.loads(body_bytes.decode("utf-8"))
                if isinstance(parsed, dict) and parsed.get("user_id") is not None:
                    eff_uid = int(parsed.get("user_id"))
        except Exception:
            pass

    uid = _assert_actor_matches_header(request, eff_uid, require_positive=True)
    if not delete_material(material_id, user_id=uid):
        raise HTTPException(status_code=403, detail="Недостаточно прав для удаления материала")

    # Очищаем кэш в RAM и на диске (включая кэши документов .meta.json и миниатюры)
    _MATERIAL_CACHE.pop(material_id, None)
    _MATERIAL_THUMB_CACHE.pop((material_id, "WEBP"), None)
    _MATERIAL_THUMB_CACHE.pop((material_id, "JPEG"), None)
    prefixes = (f"cached_{material_id}.", f"cached_file_{material_id}.", f"cached_doc_{material_id}.", f"thumb_{material_id}.")
    try:
        for fname in os.listdir(_uploads_dir):
            if fname.startswith(prefixes):
                try:
                    os.remove(os.path.join(_uploads_dir, fname))
                except Exception:
                    pass
    except Exception:
        pass
    return {"status": "ok"}

class LinkMaterialRequest(BaseModel):
    task_id: int
    user_id: int
    url: str
    title: Optional[str] = ""

class BatchLinksRequest(BaseModel):
    task_id: int
    user_id: int
    links: List[Dict[str, str]]

@app.post("/api/materials/link")
def add_link_material(req: LinkMaterialRequest, request: Request):
    _enforce_ip_rate_limit("write", request, limit=60, window_sec=300.0)
    uid = _assert_actor_matches_header(request, req.user_id, require_positive=True)
    task = get_task_by_id(req.task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Задание не найдено")
    _authorize_task_edit_access(task, uid)

    url = _validate_safe_external_url(req.url, auto_https=True, raise_on_error=True)
    title = (req.title or "").replace("::", " ").replace("\r", " ").replace("\n", " ").strip()[:200]
    caption = f"[LINK]{url}::{title}"
    created = add_materials_batch(req.task_id, [{"file_id": url, "caption": caption}], uid)
    return {"status": "ok", "created": created}

@app.post("/api/materials/links")
def add_batch_links(req: BatchLinksRequest, request: Request):
    _enforce_ip_rate_limit("write", request, limit=60, window_sec=300.0)
    uid = _assert_actor_matches_header(request, req.user_id, require_positive=True)
    task = get_task_by_id(req.task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Задание не найдено")
    _authorize_task_edit_access(task, uid)

    if len(req.links) > 15:
        raise HTTPException(status_code=400, detail="Максимум 15 ссылок за один запрос")

    items = []
    for l in req.links:
        raw_u = (l.get("url") or "").strip() if isinstance(l, dict) else ""
        if not raw_u:
            continue
        u = _validate_safe_external_url(raw_u, auto_https=True, raise_on_error=True)
        t = ((l.get("title") or "").replace("::", " ").replace("\r", " ").replace("\n", " ").strip())[:200]
        items.append({
            "file_id": u,
            "caption": f"[LINK]{u}::{t}"
        })
    if items:
        created = add_materials_batch(req.task_id, items, uid)
        return {"status": "ok", "created": created}
    return {"status": "ok", "created": []}

_READ_STATE_LOCK = threading.Lock()
_READ_STATE_PERSIST_LOCK = threading.Lock()
_READ_STATE_LOADED = False
_READ_STATE_DIRTY = False
_READ_STATE: Dict[int, Dict[int, int]] = {}


def _hydrate_read_state() -> None:
    global _READ_STATE_LOADED, _READ_STATE
    snap = load_read_state_snapshot()
    with _READ_STATE_LOCK:
        for uid, tmap in (snap or {}).items():
            cur = _READ_STATE.setdefault(uid, {})
            for tid, cnt in (tmap or {}).items():
                cur[tid] = max(cur.get(tid, 0), int(cnt))
        _READ_STATE_LOADED = True


def _ensure_read_state_loaded() -> None:
    with _READ_STATE_LOCK:
        if _READ_STATE_LOADED:
            return
    _hydrate_read_state()


def _snapshot_read_state_locked() -> Dict[int, Dict[int, int]]:
    return {uid: dict(tmap) for uid, tmap in _READ_STATE.items() if tmap}


def _persist_read_state_sync() -> None:
    global _READ_STATE_DIRTY
    with _READ_STATE_PERSIST_LOCK:
        with _READ_STATE_LOCK:
            snap = _snapshot_read_state_locked()
        if save_read_state_snapshot(snap):
            with _READ_STATE_LOCK:
                _READ_STATE_DIRTY = False


def _flush_read_state_sync() -> None:
    with _READ_STATE_LOCK:
        if not _READ_STATE_DIRTY:
            return
    _persist_read_state_sync()


def _get_user_read_map(user_id: int) -> Dict[int, int]:
    _ensure_read_state_loaded()
    with _READ_STATE_LOCK:
        return dict(_READ_STATE.get(int(user_id), {}))


def _set_user_task_read(user_id: int, task_id: int, seen_count: int) -> Dict[int, int]:
    global _READ_STATE_DIRTY
    _ensure_read_state_loaded()
    uid = int(user_id)
    tid = int(task_id)
    cnt = max(0, int(seen_count or 0))
    with _READ_STATE_LOCK:
        cur = _READ_STATE.setdefault(uid, {})
        cur[tid] = cnt
        _READ_STATE_DIRTY = True
        return dict(cur)


class CommentReadRequest(BaseModel):
    user_id: int
    task_id: int
    seen_count: int = 0


@app.get("/api/comments/read-state")
def api_get_comment_read_state(request: Request, user_id: int = 0):
    """Возвращает сохранённые на сервере счётчики прочитанных комментариев (синхронизация TG/Web/PWA)."""
    uid = _assert_actor_matches_header(request, user_id, require_positive=False)
    if uid <= 0 or uid == 12345:
        return {"status": "ok", "read_map": {}}
    rmap = _get_user_read_map(uid)
    return {"status": "ok", "read_map": {str(k): v for k, v in rmap.items()}}


@app.post("/api/comments/read")
async def api_mark_comment_read(req: CommentReadRequest, request: Request):
    """Сохраняет факт прочтения обсуждения задания на сервере и в Supabase."""
    uid = _assert_actor_matches_header(request, req.user_id, require_positive=False)
    if uid <= 0 or uid == 12345 or int(req.task_id) <= 0:
        return {"status": "ok", "saved": False}
    rmap = _set_user_task_read(uid, req.task_id, req.seen_count)
    await asyncio.to_thread(_persist_read_state_sync)
    return {"status": "ok", "saved": True, "read_map": {str(k): v for k, v in rmap.items()}}


# --- Комментарии к домашним заданиям ---
class CommentCreate(BaseModel):
    user_id: int
    text: str
    author_name: Optional[str] = Field(default=None, max_length=120)
    author_nick: Optional[str] = Field(default=None, max_length=64)

@app.get("/api/tasks/{task_id}/comments")
def api_get_task_comments(task_id: int):
    if task_id <= 0:
        return {"status": "ok", "comments": []}
    comments = get_task_comments(task_id)
    return {"status": "ok", "comments": comments}

@app.post("/api/tasks/{task_id}/comments")
async def api_add_task_comment(task_id: int, data: CommentCreate, request: Request):
    _enforce_ip_rate_limit("write", request, limit=40, window_sec=300.0)
    if task_id <= 0:
        raise HTTPException(status_code=400, detail="Invalid task_id")
    uid = _assert_actor_matches_header(request, data.user_id, require_positive=True)
    txt = (data.text or "").strip()
    if not txt:
        raise HTTPException(status_code=400, detail="Comment text cannot be empty")
    if len(txt) > 2000:
        raise HTTPException(status_code=400, detail="Comment is too long (max 2000 chars)")

    task = await asyncio.to_thread(get_task_by_id, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Задание не найдено")

    created = await asyncio.to_thread(
        add_task_comment,
        task_id=task_id,
        user_id=uid,
        text=txt,
        author_name=data.author_name,
        author_nick=data.author_nick,
    )
    if not created:
        raise HTTPException(status_code=500, detail="Failed to save comment")
    if uid > 0 and uid != 12345:
        all_c = await asyncio.to_thread(get_task_comments, task_id)
        _set_user_task_read(uid, task_id, len(all_c))
        await asyncio.to_thread(_persist_read_state_sync)
    return {"status": "ok", "comment": created}

@app.delete("/api/comments/{comment_id}")
@app.post("/api/comments/{comment_id}/delete")
def api_delete_task_comment(comment_id: int, request: Request, user_id: int = 0):
    _enforce_ip_rate_limit("write", request, limit=60, window_sec=300.0)
    uid = _assert_actor_matches_header(request, user_id, require_positive=True)
    if comment_id <= 0:
        raise HTTPException(status_code=400, detail="Invalid comment_id")
    success = delete_task_comment(comment_id, user_id=uid)
    if not success:
        raise HTTPException(status_code=403, detail="Cannot delete comment")
    return {"status": "deleted", "id": comment_id}

def _is_admin_user(user_id: int = 0, admin_secret: Optional[str] = None) -> bool:
    secret_required = (os.getenv("ADMIN_SECRET_KEY") or "").strip()
    if secret_required and admin_secret and hmac.compare_digest(str(admin_secret), secret_required):
        return True
    try:
        uid = int(user_id or 0)
    except (TypeError, ValueError):
        uid = 0
    if uid <= 0:
        return False
    if is_admin_identity(user_id=uid):
        return True
    u = get_user(uid)
    if isinstance(u, dict) and u.get("role") == "admin":
        return is_admin_identity(
            user_id=uid,
            telegram_nick=u.get("telegram_nick"),
            role=u.get("role"),
        )
    return False


class UserSync(BaseModel):
    user_id: int
    telegram_nick: Optional[str] = Field(default=None, max_length=64)
    full_name: Optional[str] = Field(default=None, max_length=120)


@app.post('/api/user/sync')
def sync_user(data: UserSync, request: Request):
    _enforce_ip_rate_limit("sync", request, limit=60, window_sec=60.0)
    uid = _assert_actor_matches_header(request, data.user_id, require_positive=False)
    if uid <= 0 or uid == 12345:
        return {"status": "ok", "role": "student"}

    verified_tg = _has_verified_tg_header(request, uid)
    clean_nick = (data.telegram_nick or "").strip()[:64] or None
    if clean_nick and clean_nick.lower() in ("@ученик_10а", "@ник"):
        clean_nick = None
    clean_name = (data.full_name or "").strip()[:120] or None
    if clean_name == "Ученик":
        clean_name = None

    # Запрещаем повышение прав путём подмены admin-ника по неавторизованному HTTP-запросу
    if clean_nick and not verified_tg and is_admin_identity(telegram_nick=clean_nick) and not is_admin_identity(user_id=uid):
        clean_nick = None

    existing = get_user(uid)
    existing_role = existing.get("role") if isinstance(existing, dict) else None
    existing_nick = existing.get("telegram_nick") if isinstance(existing, dict) else None
    existing_name = existing.get("full_name") if isinstance(existing, dict) else None

    if existing and not verified_tg:
        if existing_nick:
            clean_nick = existing_nick
        if existing_name:
            clean_name = existing_name

    if verified_tg:
        effective_role = resolve_effective_role(
            user_id=uid,
            telegram_nick=clean_nick or existing_nick,
            existing_role=existing_role,
        )
    else:
        trusted_existing_role = (
            existing_role
            if (existing_role == "admin" and is_admin_identity(user_id=uid, telegram_nick=existing_nick))
            else "student"
        )
        effective_role = resolve_effective_role(
            user_id=uid,
            telegram_nick=existing_nick if trusted_existing_role == "admin" else None,
            existing_role=trusted_existing_role,
        )

    if existing and (
        (not clean_nick or existing_nick == clean_nick)
        and (not clean_name or existing_name == clean_name)
        and existing_role == effective_role
    ):
        return {"status": "ok", "role": effective_role}

    upsert_user(
        uid,
        telegram_nick=clean_nick,
        full_name=clean_name,
        role=effective_role,
    )
    return {"status": "ok", "role": effective_role}

@app.post("/api/upload")
async def upload_photos(
    request: Request,
    task_id: int = Form(...),
    user_id: int = Form(...),
    photos: List[UploadFile] = File(None),
    photo: Optional[UploadFile] = File(None)
):
    _enforce_ip_rate_limit("upload", request, limit=25, window_sec=300.0)
    uid = _assert_actor_matches_header(request, user_id, require_positive=True)
    if task_id <= 0:
        raise HTTPException(status_code=400, detail="Invalid task_id")
    task = await asyncio.to_thread(get_task_by_id, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Задание не найдено")
    _authorize_task_edit_access(task, uid)

    try:
        os.makedirs(_uploads_dir, exist_ok=True)
        all_incoming: List[UploadFile] = []
        if photos:
            all_incoming.extend(photos)
        if photo:
            all_incoming.append(photo)

        if len(all_incoming) > MAX_PHOTOS_PER_UPLOAD:
            raise HTTPException(status_code=400, detail=f"Максимум {MAX_PHOTOS_PER_UPLOAD} фото за одну загрузку")

        uploaded_results = []
        batch_items = []
        items_contents = []

        for p in all_incoming:
            raw_base = os.path.basename((p.filename or "photo.jpg").replace("\\", "/").replace("\r", " ").replace("\n", " ").strip())
            raw_name = (raw_base or "photo.jpg")[:120]
            raw_contents = await p.read(MAX_PHOTO_BYTES + 1)
            if not raw_contents:
                continue
            if len(raw_contents) > MAX_PHOTO_BYTES:
                raise HTTPException(status_code=413, detail=f"Фото «{raw_name}» превышает лимит 15 МБ")
            if not _is_valid_image_upload(raw_contents):
                raise HTTPException(status_code=400, detail=f"Файл «{raw_name}» не является допустимым изображением")

            # Оптимизация и сжатие фото
            contents, mime = optimize_image_bytes(raw_contents, max_dim=1600, quality=80)
            ext = _MIME_TO_EXT.get(mime.lower(), ".jpg")
            unique_name = f"{task_id}_{uuid.uuid4().hex[:8]}{ext}"
            file_path = f"uploads/{unique_name}"
            disk_file_path = os.path.join(_uploads_dir, unique_name)

            # 1. Сохраняем на локальный диск
            try:
                with open(disk_file_path, "wb") as f:
                    f.write(contents)
            except Exception as disk_err:
                logger.warning(f"Disk write warning: {disk_err}")

            b64_str = base64.b64encode(contents).decode("utf-8")
            data_url = f"data:{mime};base64,{b64_str}"

            storage_ref = data_url if is_using_supabase() else file_path

            batch_items.append({"file_id": storage_ref, "caption": raw_name})
            uploaded_results.append({"url": file_path, "name": raw_name})
            items_contents.append((contents, mime, raw_name))

        if batch_items:
            created_ids = add_materials_batch(task_id, batch_items, uid)
            if created_ids is False:
                raise HTTPException(status_code=500, detail="Failed to save uploaded photos to database")
            # Моментально прогреваем кэш в RAM и на диске для новых материалов
            if isinstance(created_ids, list):
                for idx, mat_id in enumerate(created_ids):
                    if idx < len(items_contents):
                        c_bytes, c_mime, c_name = items_contents[idx]
                        _save_material_cache(mat_id, c_bytes, c_mime, c_name, is_doc_file=False)

        # Возвращаем url первого файла для обратной совместимости + список всех
        first_url = uploaded_results[0]["url"] if uploaded_results else ""
        return {"status": "ok", "url": first_url, "uploaded": uploaded_results}
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error in /api/upload: {e}")
        raise HTTPException(status_code=500, detail="Не удалось обработать загрузку фото")

@app.post("/api/materials/files")
async def upload_files(
    request: Request,
    task_id: int = Form(...),
    user_id: int = Form(...),
    files: List[UploadFile] = File(None),
    file: Optional[UploadFile] = File(None),
):
    """Загружает документы, презентации, архивы и файлы кода к домашнему заданию."""
    _enforce_ip_rate_limit("upload", request, limit=25, window_sec=300.0)
    uid = _assert_actor_matches_header(request, user_id, require_positive=True)
    if task_id <= 0:
        raise HTTPException(status_code=400, detail="Invalid task_id")
    task = await asyncio.to_thread(get_task_by_id, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Задание не найдено")
    _authorize_task_edit_access(task, uid)

    try:
        os.makedirs(_uploads_dir, exist_ok=True)
        all_incoming: List[UploadFile] = []
        if files:
            all_incoming.extend(files)
        if file:
            all_incoming.append(file)

        if not all_incoming:
            raise HTTPException(status_code=400, detail="Файлы не выбраны")
        if len(all_incoming) > MAX_DOCUMENTS_PER_UPLOAD:
            raise HTTPException(status_code=400, detail=f"Максимум {MAX_DOCUMENTS_PER_UPLOAD} файлов за одну загрузку")

        uploaded_results = []
        batch_items = []
        items_contents = []

        for f in all_incoming:
            raw_base = os.path.basename((f.filename or "").replace("\\", "/").replace("\r", " ").replace("\n", " ").replace("::", " ").strip())
            raw_name = (raw_base or f"document_{uuid.uuid4().hex[:6]}.bin")[:140]
            _, ext = os.path.splitext(raw_name)
            ext_lower = ext.lower()
            if ext_lower in _BLOCKED_FILE_EXTS:
                raise HTTPException(status_code=400, detail=f"Формат {ext_lower} запрещён по соображениям безопасности")

            raw_contents = await f.read(MAX_DOCUMENT_BYTES + 1)
            if not raw_contents:
                continue
            if len(raw_contents) > MAX_DOCUMENT_BYTES:
                raise HTTPException(status_code=413, detail=f"Файл «{raw_name}» превышает лимит 10 МБ")

            mime = guess_file_mime(raw_name, f.content_type or "")
            safe_ext = _safe_cache_ext(raw_name, _MIME_TO_EXT.get(mime, ".bin"))
            unique_name = f"{task_id}_{uuid.uuid4().hex[:8]}{safe_ext}"
            file_path = f"uploads/{unique_name}"
            disk_file_path = os.path.join(_uploads_dir, unique_name)

            try:
                with open(disk_file_path, "wb") as out_f:
                    out_f.write(raw_contents)
            except Exception as disk_err:
                logger.warning(f"Document disk write warning: {disk_err}")

            b64_str = base64.b64encode(raw_contents).decode("utf-8")
            data_url = f"data:{mime};base64,{b64_str}"
            storage_ref = data_url if is_using_supabase() else file_path
            caption = f"[FILE]{raw_name}::{len(raw_contents)}"

            batch_items.append({"file_id": storage_ref, "caption": caption})
            uploaded_results.append({
                "name": raw_name,
                "size": len(raw_contents),
                "mime": mime,
                "url": file_path,
            })
            items_contents.append((raw_contents, mime, raw_name))

        if not batch_items:
            raise HTTPException(status_code=400, detail="Выбранные файлы пусты")

        created_ids = add_materials_batch(task_id, batch_items, uid)
        if created_ids is False:
            raise HTTPException(status_code=500, detail="Failed to save uploaded files to database")

        if isinstance(created_ids, list):
            for idx, mat_id in enumerate(created_ids):
                if idx < len(items_contents):
                    c_bytes, c_mime, c_name = items_contents[idx]
                    _save_material_cache(mat_id, c_bytes, c_mime, c_name, is_doc_file=True)
                if idx < len(uploaded_results):
                    uploaded_results[idx]["id"] = mat_id
                    uploaded_results[idx]["url"] = f"/api/materials/{mat_id}"
                    uploaded_results[idx]["download_url"] = f"/api/materials/{mat_id}/download"

        return {"status": "ok", "uploaded": uploaded_results}
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error in /api/materials/files: {e}")
        raise HTTPException(status_code=500, detail="Не удалось загрузить файлы")

class NotifPrefsRequest(BaseModel):
    user_id: int
    notify_08: bool = False
    notify_16: bool = False
    notify_18: bool = True
    notify_weekly: bool = False
    notify_today: bool = True
    notify_tomorrow: bool = True
    notify_2days: bool = True
    notify_overdue: bool = True
    notify_custom: bool = False
    custom_time: Optional[str] = ""
    custom_times: Optional[List[str]] = None

@app.get("/api/notifications/prefs")
def get_user_notification_prefs(request: Request, user_id: int):
    uid = _assert_actor_matches_header(request, user_id, require_positive=True)
    return get_notification_prefs(uid)

@app.post("/api/notifications/prefs")
def update_user_notification_prefs(payload: NotifPrefsRequest, request: Request):
    uid = _assert_actor_matches_header(request, payload.user_id, require_positive=True)
    success = upsert_notification_prefs(
        uid,
        notify_08=payload.notify_08,
        notify_16=payload.notify_16,
        notify_18=payload.notify_18,
        notify_2days=payload.notify_2days,
        notify_weekly=payload.notify_weekly,
        notify_today=payload.notify_today,
        notify_tomorrow=payload.notify_tomorrow,
        notify_overdue=payload.notify_overdue,
        notify_custom=payload.notify_custom,
        custom_time=payload.custom_time or "",
        custom_times=payload.custom_times
    )
    prefs = get_notification_prefs(uid)
    return {"status": "ok" if success else "error", "prefs": prefs}

@app.get("/api/leaderboard")
def api_get_leaderboard(class_name: str = "10-А", refresh: bool = False):
    return {
        "status": "ok",
        "class_name": class_name,
        "leaderboard": get_leaderboard(class_name, force_refresh=refresh),
        "cache_interval_hours": 4
    }

@app.post("/api/tasks/cleanup")
@app.get("/api/tasks/cleanup")
def api_cleanup_old_tasks(
    request: Request,
    days: int = 30,
    user_id: int = 0,
    admin_secret: Optional[str] = None,
):
    """Ручной и автоматический эндпоинт для очистки заданий старше указанного количества дней."""
    if request.method == "GET":
        secret_required = (os.getenv("ADMIN_SECRET_KEY") or "").strip()
        hdr_secret = (request.headers.get("x-admin-secret") or "").strip()
        eff_secret = admin_secret if admin_secret is not None else hdr_secret
        has_secret = bool(secret_required and eff_secret and hmac.compare_digest(str(eff_secret), secret_required))
        if not has_secret and not _has_verified_tg_header(request, user_id):
            raise HTTPException(status_code=403, detail="Admin secret or POST request required")
    _assert_admin_request(request, user_id=user_id, admin_secret=admin_secret)
    safe_days = max(14, min(3650, int(days)))
    deleted_count = cleanup_old_tasks(days=safe_days)
    return {
        "status": "ok",
        "deleted_tasks": deleted_count,
        "days_threshold": safe_days,
        "message": f"Очищено {deleted_count} заданий старше {safe_days} дней"
    }

# ─────────────────────────────────────────────────────────────
# ЛЁГКАЯ ТЕЛЕМЕТРИЯ ПОСЕЩЕНИЙ, КЛИКОВ И ОНЛАЙН-СТАТУСА
# ─────────────────────────────────────────────────────────────
def _clean_real_name(val: str) -> str:
    s = (val or "").strip()
    if not s or s == "Ученик" or s.startswith("ID ") or s.startswith("Ученик #"):
        return ""
    return s


def _clean_real_nick(val: str) -> str:
    s = (val or "").strip()
    if not s or s == "@ученик_10а":
        return ""
    return s


_SCHOOL_TZ = timezone(timedelta(hours=5))


def _fmt_local_dt(ts: float) -> str:
    if not ts or ts <= 0:
        return "—"
    return datetime.fromtimestamp(float(ts), tz=_SCHOOL_TZ).strftime("%Y-%m-%d %H:%M:%S")


def _sanitize_analytics_label(val: str, fallback: str) -> str:
    s = (val or "").strip()
    if s in ("—", "✕", "") or s.lower() == "закрыть":
        return fallback
    return s


@app.post("/api/analytics/events")
async def ingest_analytics_events(request: Request):
    """Принимает пакеты событий телеметрии (включая navigator.sendBeacon) за <1мс в RAM."""
    try:
        cl = int(request.headers.get("content-length") or 0)
        if cl > MAX_ANALYTICS_BODY_BYTES:
            return JSONResponse(status_code=413, content={"ok": False, "accepted": 0})
    except (TypeError, ValueError):
        pass
    try:
        raw_body = await request.body()
        if not raw_body:
            return {"ok": True, "accepted": 0}
        if len(raw_body) > MAX_ANALYTICS_BODY_BYTES:
            return JSONResponse(status_code=413, content={"ok": False, "accepted": 0})
        payload = json.loads(raw_body.decode("utf-8"))
    except Exception:
        return {"ok": False, "accepted": 0}

    events = payload.get("events") if isinstance(payload, dict) else None
    if not isinstance(events, list) or not events:
        return {"ok": True, "accepted": 0}

    top_uid = payload.get("user_id")
    top_name = str(payload.get("name") or "").strip()[:120]
    top_nick = str(payload.get("nick") or "").strip()[:80]
    top_platform = str(payload.get("platform") or "Web").strip()[:24]
    now = time.time()
    accepted = 0

    with _ANALYTICS_LOCK:
        users_map = _ANALYTICS_STATE["users"]
        actions_map = _ANALYTICS_STATE["actions"]
        events_log = _ANALYTICS_STATE["events"]
        pending_events = _ANALYTICS_STATE["pending_events"]

        for ev in events[:40]:
            if not isinstance(ev, dict):
                continue
            try:
                uid = int(ev.get("user_id") if ev.get("user_id") is not None else (top_uid or 0))
            except (TypeError, ValueError):
                uid = 0
            if uid <= 0:
                continue

            ev_type = str(ev.get("type") or "click").strip().lower()
            ev_key = str(ev.get("key") or ev_type).strip()[:100]
            ev_label = _sanitize_analytics_label(str(ev.get("label") or ev_key), ev_key)[:120]
            u_name = str(ev.get("name") or top_name).strip()[:120]
            u_nick = str(ev.get("nick") or top_nick).strip()[:80]
            u_plat = str(ev.get("platform") or top_platform or "Web").strip()[:24]

            u_entry = users_map.get(uid)
            if not u_entry:
                u_entry = {
                    "user_id": uid,
                    "name": u_name,
                    "nick": u_nick,
                    "platform": u_plat,
                    "visits": 0,
                    "clicks": 0,
                    "last_seen": now,
                    "first_seen": now,
                    "last_action": "",
                    "explicit_offline": False,
                }
                users_map[uid] = u_entry

            clean_name = _clean_real_name(u_name)
            clean_nick = _clean_real_nick(u_nick)
            if clean_name:
                u_entry["name"] = clean_name
            if clean_nick:
                u_entry["nick"] = clean_nick
            if u_plat:
                u_entry["platform"] = u_plat
            if u_entry["first_seen"] <= 0:
                u_entry["first_seen"] = now
            u_entry["last_seen"] = now

            if ev_type == "leave":
                u_entry["explicit_offline"] = True
                log_item = {
                    "ts": now,
                    "user_id": uid,
                    "type": "leave",
                    "key": ev_key,
                    "label": ev_label or "Закрыл приложение",
                    "platform": u_entry["platform"],
                }
                events_log.append(log_item)
                pending_events.append(log_item)
            elif ev_type == "heartbeat":
                u_entry["explicit_offline"] = False
            elif ev_type == "visit":
                u_entry["explicit_offline"] = False
                u_entry["visits"] += 1
                u_entry["last_action"] = ev_label or "Открыл приложение"
                log_item = {
                    "ts": now,
                    "user_id": uid,
                    "type": "visit",
                    "key": ev_key,
                    "label": u_entry["last_action"],
                    "platform": u_entry["platform"],
                }
                events_log.append(log_item)
                pending_events.append(log_item)
            else:
                u_entry["explicit_offline"] = False
                u_entry["clicks"] += 1
                u_entry["last_action"] = ev_label
                act = actions_map.get(ev_key)
                if not act:
                    actions_map[ev_key] = {"key": ev_key, "label": ev_label, "clicks": 1}
                else:
                    if ev_label:
                        act["label"] = ev_label
                    act["clicks"] += 1
                log_item = {
                    "ts": now,
                    "user_id": uid,
                    "type": "click",
                    "key": ev_key,
                    "label": ev_label,
                    "platform": u_entry["platform"],
                }
                events_log.append(log_item)
                pending_events.append(log_item)
            accepted += 1

        if accepted > 0:
            _ANALYTICS_STATE["dirty"] = True

    return {"ok": True, "accepted": accepted}


def _collect_analytics_dataset() -> Dict[str, Any]:
    """Собирает единый структурированный снимок статистики для краткого экрана и экспорта ИИ."""
    now = time.time()
    db_users_by_id: Dict[int, Dict[str, Any]] = {}
    try:
        for u in get_all_users() or []:
            if u and u.get("id"):
                db_users_by_id[int(u["id"])] = u
    except Exception:
        pass

    with _ANALYTICS_LOCK:
        users_snapshot = {k: dict(v) for k, v in _ANALYTICS_STATE["users"].items()}
        actions_snapshot = [dict(v) for v in _ANALYTICS_STATE["actions"].values()]
        events_snapshot = [dict(ev) for ev in _ANALYTICS_STATE["events"]]

    # Считаем уникальных пользователей на действие, активность по дням/часам и топ действий каждого ученика
    action_unique_users: Dict[str, set] = {}
    user_action_counts: Dict[int, Dict[str, int]] = {}
    hourly_map: Dict[str, Dict[str, int]] = {}
    daily_map: Dict[str, Dict[str, Any]] = {}
    first_event_ts = 0.0
    last_event_ts = 0.0

    for ev in events_snapshot:
        ts = float(ev.get("ts") or 0.0)
        uid = int(ev.get("user_id") or 0)
        ev_type = ev.get("type") or "click"
        ev_key = str(ev.get("key") or "")
        ev_label = str(ev.get("label") or ev_key)
        if ts > 0:
            if first_event_ts <= 0 or ts < first_event_ts:
                first_event_ts = ts
            if ts > last_event_ts:
                last_event_ts = ts
            dt_local = datetime.fromtimestamp(ts, tz=_SCHOOL_TZ)
            hour_label = dt_local.strftime("%H:00")
            day_label = dt_local.strftime("%Y-%m-%d")
            hb = hourly_map.setdefault(hour_label, {"hour": hour_label, "visits": 0, "clicks": 0})
            db_day = daily_map.setdefault(day_label, {"date": day_label, "visits": 0, "clicks": 0, "uids": set()})
            if uid > 0:
                db_day["uids"].add(uid)
            if ev_type == "visit":
                hb["visits"] += 1
                db_day["visits"] += 1
            elif ev_type == "click":
                hb["clicks"] += 1
                db_day["clicks"] += 1
        if ev_type == "click" and ev_key and uid > 0:
            action_unique_users.setdefault(ev_key, set()).add(uid)
            ua = user_action_counts.setdefault(uid, {})
            ua[ev_label] = ua.get(ev_label, 0) + 1

    sb_hist_raw = get_historical_activity(limit=150)
    sb_hist_by_uid = {int(u["user_id"]): u for u in (sb_hist_raw.get("users_summary") or []) if u.get("user_id")}

    all_uids = set(users_snapshot.keys()) | set(db_users_by_id.keys())
    users_list: List[Dict[str, Any]] = []
    platform_counts: Dict[str, int] = {}
    online_now = 0
    recent_now = 0
    total_visits = 0
    total_clicks = 0
    active_users = 0

    def _resolve_identity(uid: int) -> tuple[str, str]:
        db_u = db_users_by_id.get(uid) or {}
        st = users_snapshot.get(uid) or {}
        name = (
            _clean_real_name(db_u.get("full_name") or "")
            or _clean_real_name(st.get("name") or "")
            or _clean_real_nick(db_u.get("telegram_nick") or "")
            or _clean_real_nick(st.get("nick") or "")
            or ("Гость (браузер)" if uid == 12345 else f"Ученик #{uid}")
        )
        nick = _clean_real_nick(db_u.get("telegram_nick") or "") or _clean_real_nick(st.get("nick") or "")
        return name, nick

    for uid in all_uids:
        st = users_snapshot.get(uid) or {}
        sb_u = sb_hist_by_uid.get(uid) or {}
        last_seen = float(st.get("last_seen") or 0.0)
        first_seen = float(st.get("first_seen") or 0.0)
        visits = int(st.get("visits") or 0)
        clicks = int(st.get("clicks") or 0)
        explicit_offline = bool(st.get("explicit_offline"))
        platform = st.get("platform") or ("TG Bot" if uid in db_users_by_id else "Web")

        if visits > 0 or clicks > 0:
            active_users += 1
            platform_counts[platform] = platform_counts.get(platform, 0) + 1
        total_visits += visits
        total_clicks += clicks

        age = (now - last_seen) if last_seen > 0 else 9999999.0
        if last_seen > 0 and not explicit_offline and age <= 75:
            presence = "online"
            online_now += 1
        elif last_seen > 0 and age <= 300:
            presence = "recent"
            recent_now += 1
        else:
            presence = "offline"

        effective_last_seen = last_seen if last_seen > 0 else float(sb_u.get("last_seen") or 0.0)
        effective_seconds_ago = max(0, int(now - effective_last_seen)) if effective_last_seen > 0 else None
        effective_last_action = st.get("last_action") or (f"БД: {sb_u['last_action']}" if sb_u.get("last_action") else "")

        display_name, display_nick = _resolve_identity(uid)
        top_user_actions = sorted(user_action_counts.get(uid, {}).items(), key=lambda x: -x[1])[:3]

        users_list.append({
            "user_id": uid,
            "name": display_name,
            "nick": display_nick,
            "platform": platform,
            "status": presence,
            "presence": presence,
            "visits": visits,
            "clicks": clicks,
            "first_seen": _fmt_local_dt(first_seen),
            "last_seen": _fmt_local_dt(effective_last_seen),
            "last_seen_ts": effective_last_seen,
            "seconds_ago": effective_seconds_ago,
            "last_action": effective_last_action,
            "top_actions": [{"label": lbl, "count": cnt} for lbl, cnt in top_user_actions],
        })

    presence_rank = {"online": 0, "recent": 1, "offline": 2}
    users_list.sort(
        key=lambda u: (
            presence_rank.get(u["presence"], 2),
            -(u["last_seen_ts"] or 0.0),
            -(u["visits"] + u["clicks"]),
            u["name"],
        )
    )

    actions_snapshot.sort(key=lambda a: -int(a.get("clicks") or 0))
    sum_clicks = max(1, sum(int(a.get("clicks") or 0) for a in actions_snapshot))
    for act in actions_snapshot:
        c = int(act.get("clicks") or 0)
        act["share_pct"] = round((c / sum_clicks) * 100, 1)
        act["unique_users"] = len(action_unique_users.get(act.get("key") or "", set()))

    chronological_events: List[Dict[str, Any]] = []
    for ev in events_snapshot[-600:]:
        uid = int(ev.get("user_id") or 0)
        u_name, u_nick = _resolve_identity(uid)
        ev_ts = float(ev.get("ts") or 0.0)
        chronological_events.append({
            "ts": ev_ts,
            "seconds_ago": max(0, int(now - ev_ts)) if ev_ts > 0 else 0,
            "time": _fmt_local_dt(ev_ts),
            "user_id": uid,
            "name": u_name,
            "nick": u_nick,
            "type": ev.get("type") or "click",
            "key": ev.get("key") or "",
            "label": ev.get("label") or "",
            "platform": ev.get("platform") or "Web",
        })

    recent_feed = list(reversed(chronological_events[-60:]))
    if len(recent_feed) < 25:
        for sb_ev in reversed(sb_hist_raw.get("events") or []):
            if len(recent_feed) >= 60:
                break
            ev_ts = float(sb_ev.get("ts") or 0.0)
            recent_feed.append({
                "ts": ev_ts,
                "seconds_ago": max(0, int(now - ev_ts)) if ev_ts > 0 else 0,
                "time": _fmt_local_dt(ev_ts),
                "user_id": sb_ev["user_id"],
                "name": sb_ev["name"],
                "nick": sb_ev["nick"],
                "type": "db",
                "key": sb_ev.get("kind") or "db",
                "label": sb_ev.get("label") or "",
                "platform": "БД",
            })

    hourly_activity = [hourly_map[h] for h in sorted(hourly_map.keys())]
    daily_activity = [
        {
            "date": d,
            "unique_users": len(daily_map[d]["uids"]),
            "visits": daily_map[d]["visits"],
            "clicks": daily_map[d]["clicks"],
        }
        for d in sorted(daily_map.keys())
    ]

    sb_hist_users = [
        {
            "user_id": u["user_id"],
            "name": u["name"],
            "nick": u["nick"],
            "last_seen": _fmt_local_dt(float(u.get("last_seen") or 0.0)),
            "last_action": u.get("last_action") or "",
            "db_actions": int(u.get("db_actions") or 0),
        }
        for u in (sb_hist_raw.get("users_summary") or [])
    ]
    sb_hist_events = [
        {
            "time": _fmt_local_dt(float(ev.get("ts") or 0.0)),
            "user_id": ev["user_id"],
            "name": ev["name"],
            "nick": ev["nick"],
            "kind": ev.get("kind") or "action",
            "label": ev.get("label") or "",
        }
        for ev in (sb_hist_raw.get("events") or [])
    ]

    feedback_data = _collect_feedback_dataset(db_users_by_id=db_users_by_id)

    return {
        "ai_context": {
            "app": "Homework Portal (10-А)",
            "timezone": "Asia/Tashkent (UTC+5)",
            "note": "Usage analytics exported for AI product/engagement analysis: summary KPIs, clicked features with unique user reach, daily & hourly usage (UTC+5), per-student activity profiles, chronological event log, historical database actions preserved in Supabase, and verified user feedback/recommendations.",
        },
        "summary": {
            "generated_at": _fmt_local_dt(now),
            "period_start": _fmt_local_dt(first_event_ts) if first_event_ts > 0 else _fmt_local_dt(now),
            "period_end": _fmt_local_dt(last_event_ts) if last_event_ts > 0 else _fmt_local_dt(now),
            "online_now": online_now,
            "recent_now": recent_now,
            "total_visits": total_visits,
            "total_clicks": total_clicks,
            "active_users": active_users,
            "registered_users": len(db_users_by_id),
            "log_events_count": len(events_snapshot),
            "platforms": platform_counts,
            "feedback_total": feedback_data["counts"]["all"],
            "feedback_new": feedback_data["counts"]["new"],
            "feedback_spam_blocked": feedback_data["spam_blocked"],
        },
        "top_actions": actions_snapshot,
        "daily_activity": daily_activity,
        "hourly_activity": hourly_activity,
        "users": users_list,
        "events": chronological_events,
        "recent_feed": recent_feed,
        "supabase_history": {
            "users_summary": sb_hist_users,
            "events": sb_hist_events,
        },
        "feedback": feedback_data,
    }


def _format_analytics_ai_txt(dataset: Dict[str, Any]) -> str:
    """Форматирует статистику в понятный структурированный отчёт (.txt/Markdown) специально для анализа ИИ."""
    s = dataset["summary"]
    lines = [
        "# Отчёт активности Homework Portal (10-А) для анализа ИИ",
        f"Сформировано: {s['generated_at']} (UTC+5)",
        f"Период событий: {s['period_start']} — {s['period_end']}",
        "",
        "Инструкция для ИИ: Проанализируй вовлечённость учеников, какие разделы/функции используют чаще всего и что почти не открывают, пиковые часы нагрузки, распределение платформ и предложи конкретные UX-улучшения.",
        "",
        "## 1. Общая сводка",
        f"- Сейчас онлайн: {s['online_now']}",
        f"- Всего заходов в приложение: {s['total_visits']}",
        f"- Всего кликов и действий: {s['total_clicks']}",
        f"- Активных учеников: {s['active_users']} из {s['registered_users']} в базе",
        f"- Записей в журнале событий: {s['log_events_count']}",
    ]
    if s.get("platforms"):
        plat_str = ", ".join(f"{k}: {v}" for k, v in s["platforms"].items())
        lines.append(f"- Платформы активных учеников: {plat_str}")

    lines.extend(["", "## 2. Куда чаще нажимают (разделы и кнопки)"])
    top_actions = dataset.get("top_actions") or []
    if not top_actions:
        lines.append("Кликов пока не зафиксировано.")
    else:
        lines.append("| № | Действие | Ключ | Кликов | Доля | Уникальных учеников |")
        lines.append("|---:|---|---|---:|---:|---:|")
        for idx, act in enumerate(top_actions, 1):
            lines.append(
                f"| {idx} | {act.get('label', '')} | {act.get('key', '')} | {act.get('clicks', 0)} | {act.get('share_pct', 0)}% | {act.get('unique_users', 0)} |"
            )

    daily = dataset.get("daily_activity") or []
    if daily:
        lines.extend(["", "## 3. Активность по дням (UTC+5)", "| Дата | Уникальных учеников | Заходов | Кликов |", "|---|---:|---:|---:|"])
        for d in daily:
            lines.append(f"| {d['date']} | {d['unique_users']} | {d['visits']} | {d['clicks']} |")

    hourly = dataset.get("hourly_activity") or []
    if hourly:
        lines.extend(["", "## 4. Активность по часам (UTC+5)", "| Час | Заходов | Кликов |", "|---|---:|---:|"])
        for h in hourly:
            lines.append(f"| {h['hour']} | {h['visits']} | {h['clicks']} |")

    active_list = [u for u in dataset.get("users") or [] if (u["visits"] > 0 or u["clicks"] > 0)]
    inactive_count = max(0, len(dataset.get("users") or []) - len(active_list))
    lines.extend(["", f"## 5. Активные ученики ({len(active_list)}, ещё не заходили за период: {inactive_count})"])
    if not active_list:
        lines.append("За этот период активных пользователей нет.")
    else:
        lines.append("| Ученик | Ник | Статус | Платформа | Заходы | Клики | Последняя активность | Топ действий |")
        lines.append("|---|---|---|---|---:|---:|---|---|")
        for u in active_list:
            nick_disp = f"@{u['nick'].lstrip('@')}" if u.get("nick") else f"ID {u['user_id']}"
            top_u = ", ".join(f"{x['label']} ({x['count']})" for x in u.get("top_actions") or []) or (u.get("last_action") or "—")
            lines.append(
                f"| {u['name']} | {nick_disp} | {u['status']} | {u['platform']} | {u['visits']} | {u['clicks']} | {u['last_seen']} | {top_u} |"
            )

    ev_list = (dataset.get("events") or [])[-400:]
    lines.extend(["", f"## 6. Хронология событий (последние {len(ev_list)})"])
    if not ev_list:
        lines.append("Журнал событий пуст.")
    else:
        for ev in ev_list:
            nick_disp = f"@{ev['nick'].lstrip('@')}, " if ev.get("nick") else ""
            lines.append(f"[{ev['time']}] {ev['name']} ({nick_disp}{ev['platform']}) | {ev['type']} | {ev['label']}")

    sb_hist = dataset.get("supabase_history") or {}
    sb_users = sb_hist.get("users_summary") or []
    sb_events = (sb_hist.get("events") or [])[-100:]
    if sb_users or sb_events:
        lines.extend(["", "## 7. История из постоянной БД (Supabase — сохраняется между деплоями)"])
        if sb_users:
            lines.append("| Ученик | Ник | Действий в БД | Последняя активность в БД | Последнее действие |")
            lines.append("|---|---|---:|---|---|")
            for u in sb_users:
                nick_disp = f"@{u['nick'].lstrip('@')}" if u.get("nick") else f"ID {u['user_id']}"
                lines.append(f"| {u['name']} | {nick_disp} | {u['db_actions']} | {u['last_seen']} | {u['last_action']} |")
        if sb_events:
            lines.extend(["", f"Последние события из БД ({len(sb_events)}):"])
            for ev in sb_events:
                nick_disp = f"@{ev['nick'].lstrip('@')}" if ev.get("nick") else f"ID {ev['user_id']}"
                lines.append(f"[{ev['time']}] {ev['name']} ({nick_disp}) | {ev['label']}")

    fb = dataset.get("feedback") or {}
    fb_items = fb.get("items") or []
    lines.extend([
        "",
        f"## 8. Фидбек и рекомендации учеников (всего: {len(fb_items)}, новых: {fb.get('counts', {}).get('new', 0)}, заблокировано антиспамом: {fb.get('spam_blocked', 0)})",
    ])
    if not fb_items:
        lines.append("Отзывов и рекомендаций пока нет.")
    else:
        for it in fb_items:
            nick_disp = f"@{it['nick'].lstrip('@')}" if it.get("nick") else f"ID {it['user_id']}"
            stars = f"{it['rating']}/5" if it.get("rating") else "без оценки"
            note_part = f" | Заметка админа: {it['admin_note']}" if it.get("admin_note") else ""
            lines.append(
                f"- [#{it['id']} | {it['status_label']} | {it['category_label']} | ★ {stars}] "
                f"{it['name']} ({nick_disp}, {it['platform']}, {it['created_at_str']}): {it['text']}{note_part}"
            )

    return "\n".join(lines) + "\n"


@app.get("/api/admin/analytics")
def get_admin_analytics(request: Request, user_id: int = 0, admin_secret: Optional[str] = None):
    """Возвращает живую статистику посещений, кликов, учеников, ленту событий и отзывы для админ-панели."""
    _assert_admin_request(request, user_id=user_id, admin_secret=admin_secret)
    dataset = _collect_analytics_dataset()
    return {
        "status": "ok",
        "server_time": time.time(),
        "summary": dataset["summary"],
        "top_actions": dataset["top_actions"][:20],
        "users": dataset["users"],
        "recent_feed": dataset["recent_feed"],
        "feedback": dataset["feedback"],
    }


@app.get("/api/admin/analytics/export")
def export_admin_analytics(request: Request, user_id: int = 0, format: str = "txt", admin_secret: Optional[str] = None):
    """Скачивание готового файла статистики (.txt для ИИ или .json) для анализа в нейросети."""
    _assert_admin_request(request, user_id=user_id, admin_secret=admin_secret)
    dataset = _collect_analytics_dataset()
    date_tag = datetime.now(_SCHOOL_TZ).strftime("%Y-%m-%d_%H-%M")
    fmt = (format or "txt").strip().lower()
    if fmt == "json":
        body = json.dumps(dataset, ensure_ascii=False, indent=2)
        filename = f"hw_analytics_{date_tag}.json"
        media_type = "application/json; charset=utf-8"
    else:
        body = _format_analytics_ai_txt(dataset)
        filename = f"hw_analytics_for_ai_{date_tag}.txt"
        media_type = "text/plain; charset=utf-8"

    return Response(
        content=body.encode("utf-8"),
        media_type=media_type,
        headers={
            "Content-Disposition": f'attachment; filename="{filename}"',
            "Cache-Control": "no-store",
            "X-Content-Type-Options": "nosniff",
        },
    )


class AdminExportChatRequest(BaseModel):
    user_id: int
    format: str = "txt"
    admin_secret: Optional[str] = None


@app.post("/api/admin/analytics/send-to-chat")
async def send_analytics_to_chat(req: AdminExportChatRequest, request: Request):
    """Отправляет файл статистики напрямую в личный Telegram-чат администратора."""
    _assert_admin_request(request, user_id=req.user_id, admin_secret=req.admin_secret)

    dataset = await asyncio.to_thread(_collect_analytics_dataset)
    date_tag = datetime.now(_SCHOOL_TZ).strftime("%Y-%m-%d_%H-%M")
    fmt = (req.format or "txt").strip().lower()
    if fmt == "json":
        content = json.dumps(dataset, ensure_ascii=False, indent=2).encode("utf-8")
        filename = f"hw_analytics_{date_tag}.json"
        mime_type = "application/json"
    else:
        content = _format_analytics_ai_txt(dataset).encode("utf-8")
        filename = f"hw_analytics_for_ai_{date_tag}.txt"
        mime_type = "text/plain"

    s = dataset["summary"]
    caption = (
        f"📊 Статистика для ИИ ({s['generated_at']})\n"
        f"Заходов: {s['total_visits']} · Кликов: {s['total_clicks']} · "
        f"Активных: {s['active_users']}/{s['registered_users']} · Событий: {s['log_events_count']}"
    )
    return await _send_telegram_document(req.user_id, filename, content, mime_type, caption)


@app.post("/api/admin/analytics/reset")
async def reset_admin_analytics(request: Request, user_id: int = 0, admin_secret: Optional[str] = None):
    """Очищает собранную статистику для начала нового периода измерений."""
    _assert_admin_request(request, user_id=user_id, admin_secret=admin_secret)
    with _ANALYTICS_LOCK:
        _ANALYTICS_STATE["users"].clear()
        _ANALYTICS_STATE["actions"].clear()
        _ANALYTICS_STATE["events"].clear()
        _ANALYTICS_STATE["pending_events"].clear()
        _ANALYTICS_STATE["dirty"] = False
    await asyncio.to_thread(clear_analytics_snapshot)
    return {"status": "ok"}


# ─────────────────────────────────────────────────────────────
# ОБРАТНЫЙ ФИДБЕК И РЕКОМЕНДАЦИИ С МНОГОУРОВНЕВОЙ АНТИСПАМ-ЗАЩИТОЙ
# ─────────────────────────────────────────────────────────────
FEEDBACK_COOLDOWN_SEC = 600
FEEDBACK_ADMIN_COOLDOWN_SEC = 20
FEEDBACK_MAX_DAILY_USER = 3
FEEDBACK_ADMIN_MAX_DAILY = 15
FEEDBACK_MAX_ATTEMPTS_10M_IP = 15
FEEDBACK_MAX_CHALLENGES_10M_IP = 25
FEEDBACK_MAX_ACCEPTED_1H_IP = 5
FEEDBACK_MAX_GLOBAL_1H = 30
FEEDBACK_POW_BITS = 14
FEEDBACK_MIN_DWELL_SEC = 2.0
FEEDBACK_CHALLENGE_TTL_SEC = 1800
FEEDBACK_NEW_ACCOUNT_WARMUP_SEC = 120

FEEDBACK_CATEGORY_LABELS = {
    "idea": "Идея",
    "bug": "Ошибка",
    "ux": "Интерфейс",
    "other": "Другое",
}
FEEDBACK_STATUS_LABELS = {
    "new": "Новый",
    "in_progress": "В работе",
    "done": "Готово",
    "rejected": "Отклонён",
}

_FEEDBACK_BOOT_SEED = (
    (os.getenv("ADMIN_SECRET_KEY") or "").strip()
    or (os.getenv("BOT_TOKEN") or "").strip()
    or secrets.token_hex(32)
)
_FEEDBACK_HMAC_KEY = hashlib.sha256(f"hw_feedback_hmac_v1:{_FEEDBACK_BOOT_SEED}".encode("utf-8")).digest()

_FEEDBACK_LOCK = threading.Lock()
_FEEDBACK_LOADED = False
_FEEDBACK_STATE: Dict[str, Any] = {
    "v": 1,
    "next_id": 1,
    "items": [],
    "user_submissions": {},
    "blocked_users": [],
    "spam_blocked": 0,
}
_FEEDBACK_USED_NONCES: Dict[str, float] = {}
_FEEDBACK_IP_CHALLENGES: Dict[str, deque] = {}
_FEEDBACK_IP_ATTEMPTS: Dict[str, deque] = {}
_FEEDBACK_IP_ACCEPTED: Dict[str, deque] = {}
_FEEDBACK_GLOBAL_ACCEPTED: deque = deque()

_URL_RE = re.compile(r"(?:https?://|t\.me/|www\.)\S+", re.IGNORECASE)
_INVITE_RE = re.compile(r"t\.me/(?:joinchat|\+)", re.IGNORECASE)


def _hydrate_feedback() -> None:
    global _FEEDBACK_LOADED, _FEEDBACK_STATE
    snap = load_feedback_snapshot()
    with _FEEDBACK_LOCK:
        _FEEDBACK_STATE = snap
        _FEEDBACK_LOADED = True


def _ensure_feedback_loaded() -> None:
    with _FEEDBACK_LOCK:
        if _FEEDBACK_LOADED:
            return
    _hydrate_feedback()


def _snapshot_feedback_locked() -> Dict[str, Any]:
    return {
        "v": 1,
        "next_id": int(_FEEDBACK_STATE.get("next_id") or 1),
        "items": [dict(it) for it in (_FEEDBACK_STATE.get("items") or [])],
        "user_submissions": {k: list(v) for k, v in (_FEEDBACK_STATE.get("user_submissions") or {}).items()},
        "blocked_users": list(_FEEDBACK_STATE.get("blocked_users") or []),
        "spam_blocked": int(_FEEDBACK_STATE.get("spam_blocked") or 0),
    }


def _get_client_ip_digest(request: Request) -> str:
    xff = (request.headers.get("x-forwarded-for") or "").split(",")[0].strip()
    xri = (request.headers.get("x-real-ip") or "").strip()
    raw_ip = xff or xri or (request.client.host if request.client else "") or "unknown"
    return hashlib.sha256(f"ip:{raw_ip}".encode("utf-8")).hexdigest()[:16]


def _check_sliding_window(buckets: Dict[str, deque], key: str, window_sec: float, limit: int, now: float, record: bool = True) -> Tuple[bool, int]:
    """Проверяет скользящее окно запросов по ключу и возвращает (allowed, retry_after_sec)."""
    q = buckets.setdefault(key, deque())
    cutoff = now - window_sec
    while q and q[0] <= cutoff:
        q.popleft()
    if len(q) >= limit:
        retry_after = max(1, int(q[0] + window_sec - now) + 1)
        return False, retry_after
    if record:
        q.append(now)
    if len(buckets) > 4096:
        stale = [k for k, dq in buckets.items() if not dq or dq[-1] <= cutoff]
        for k in stale[:1024]:
            buckets.pop(k, None)
    return True, 0


def _bump_spam_blocked() -> None:
    with _FEEDBACK_LOCK:
        _FEEDBACK_STATE["spam_blocked"] = int(_FEEDBACK_STATE.get("spam_blocked") or 0) + 1


def _verify_telegram_init_data(raw_init_data: Optional[str], expected_user_id: int) -> bool:
    """Криптографическая проверка Telegram WebApp initData через BOT_TOKEN HMAC-SHA256."""
    if not expected_user_id or int(expected_user_id) <= 0:
        return False
    uid = _extract_verified_tg_user_id(raw_init_data)
    return bool(uid and uid == int(expected_user_id))


def _parse_created_at_ts(val: Any) -> float:
    if val is None or val == "":
        return 0.0
    if isinstance(val, (int, float)):
        return float(val)
    try:
        s = str(val).strip()
        if s.replace(".", "", 1).isdigit():
            return float(s)
        if s.endswith("Z"):
            s = s[:-1] + "+00:00"
        return datetime.fromisoformat(s).timestamp()
    except Exception:
        return 0.0


def _leading_zero_bits(digest: bytes) -> int:
    total = 0
    for b in digest:
        if b == 0:
            total += 8
        else:
            total += 8 - b.bit_length()
            break
    return total


def _issue_feedback_challenge(user_id: int, ip_digest: str, now: float) -> Dict[str, Any]:
    nonce = secrets.token_hex(12)
    issued_ms = int(now * 1000)
    body = f"{int(user_id)}|{ip_digest}|{nonce}|{issued_ms}|{FEEDBACK_POW_BITS}"
    sig = hmac.new(_FEEDBACK_HMAC_KEY, body.encode("utf-8"), hashlib.sha256).hexdigest()[:32]
    return {
        "challenge_token": f"{body}|{sig}",
        "nonce": nonce,
        "difficulty": FEEDBACK_POW_BITS,
        "min_wait_sec": FEEDBACK_MIN_DWELL_SEC,
        "expires_in": FEEDBACK_CHALLENGE_TTL_SEC,
    }


def _verify_and_burn_challenge(token: str, user_id: int, ip_digest: str, pow_nonce: str, now: float) -> Tuple[bool, str, int]:
    parts = (token or "").strip().split("|")
    if len(parts) != 6:
        return False, "Недействительный токен проверки — обновите форму", 403
    tok_uid_s, tok_ip, nonce, issued_ms_s, diff_s, sig = parts
    body = f"{tok_uid_s}|{tok_ip}|{nonce}|{issued_ms_s}|{diff_s}"
    expected_sig = hmac.new(_FEEDBACK_HMAC_KEY, body.encode("utf-8"), hashlib.sha256).hexdigest()[:32]
    if not hmac.compare_digest(expected_sig, sig):
        return False, "Ошибка подписи формы — обновите страницу", 403

    try:
        tok_uid = int(tok_uid_s)
        issued_at = int(issued_ms_s) / 1000.0
        difficulty = max(8, min(20, int(diff_s)))
    except (TypeError, ValueError):
        return False, "Повреждённый токен проверки", 403

    if tok_uid != int(user_id) or tok_ip != ip_digest:
        return False, "Токен привязан к другой сессии — откройте форму заново", 403

    age = now - issued_at
    if age < -5 or age > FEEDBACK_CHALLENGE_TTL_SEC:
        return False, "Срок формы истёк — попробуйте отправить ещё раз", 403
    if age < FEEDBACK_MIN_DWELL_SEC:
        return False, "Слишком быстрая отправка — подождите пару секунд", 429

    pnonce = str(pow_nonce or "").strip()
    if not pnonce or len(pnonce) > 64:
        return False, "Не пройдена антибот-проверка", 403

    digest = hashlib.sha256(f"{nonce}:{pnonce}".encode("utf-8")).digest()
    if _leading_zero_bits(digest) < difficulty:
        return False, "Не пройдена антибот-проверка (PoW)", 403

    with _FEEDBACK_LOCK:
        expired_nonces = [k for k, exp in _FEEDBACK_USED_NONCES.items() if exp <= now]
        for k in expired_nonces:
            _FEEDBACK_USED_NONCES.pop(k, None)
        if nonce in _FEEDBACK_USED_NONCES:
            return False, "Эта форма уже была отправлена — откройте окно заново", 403
        _FEEDBACK_USED_NONCES[nonce] = issued_at + FEEDBACK_CHALLENGE_TTL_SEC + 60
        if len(_FEEDBACK_USED_NONCES) > 5000:
            oldest = sorted(_FEEDBACK_USED_NONCES.items(), key=lambda kv: kv[1])[:1000]
            for k, _ in oldest:
                _FEEDBACK_USED_NONCES.pop(k, None)

    return True, "", 200


def _validate_feedback_text(raw_text: str) -> Tuple[Optional[str], Optional[str], str]:
    clean = re.sub(r"[\u200b-\u200f\ufeff\u2060]", "", raw_text or "")
    clean = re.sub(r"\r\n?", "\n", clean)
    clean = "\n".join(re.sub(r"[ \t]+", " ", ln).strip() for ln in clean.split("\n"))
    clean = re.sub(r"\n{3,}", "\n\n", clean).strip()

    non_space = re.sub(r"\s+", "", clean)
    if len(non_space) < 8:
        return None, None, "Опишите идею или проблему подробнее (минимум 8 символов)"
    if len(clean) > 800:
        return None, None, "Слишком длинное сообщение (максимум 800 символов)"
    if len(set(non_space.lower())) < 4 or len(re.findall(r"[A-Za-zА-Яа-яЁё0-9]", clean)) < 5:
        return None, None, "Сообщение похоже на случайный набор символов"
    if re.search(r"(.)\1{6,}", non_space.lower()):
        return None, None, "Пожалуйста, не используйте длинные повторы одинаковых символов"

    urls = _URL_RE.findall(clean)
    if _INVITE_RE.search(clean) or len(urls) >= 2:
        return None, None, "Запрещено вставлять рекламные или пригласительные ссылки"
    if urls and sum(len(u) for u in urls) > len(non_space) * 0.45:
        return None, None, "Добавьте текстовое описание вместо одной ссылки"

    norm = re.sub(r"[^a-zа-яё0-9]+", "", clean.lower())
    text_hash = hashlib.sha256(norm.encode("utf-8")).hexdigest()[:24]
    return clean, text_hash, ""


def _check_user_eligibility(user_id: int, verified_tg: bool, now: float) -> Tuple[bool, Optional[Dict[str, Any]], str, int]:
    if not user_id or int(user_id) <= 0 or int(user_id) == 12345:
        return False, None, "Откройте приложение через бота @my_hw_manager_bot в Telegram, чтобы отправить отзыв", 401

    user_row = get_user(int(user_id))
    is_admin = _is_admin_user(int(user_id))

    if not verified_tg:
        if not user_row:
            return False, None, "Аккаунт не найден в классе — откройте приложение через бота @my_hw_manager_bot", 403
        created_ts = _parse_created_at_ts(user_row.get("created_at"))
        if created_ts > 0 and (now - created_ts) < FEEDBACK_NEW_ACCOUNT_WARMUP_SEC and not is_admin:
            return False, user_row, "Новым профилям для первого отзыва нужно открыть приложение в Telegram-боте @my_hw_manager_bot", 403

    with _FEEDBACK_LOCK:
        if int(user_id) in (_FEEDBACK_STATE.get("blocked_users") or []):
            return False, user_row, "Отправка отзывов для вашего аккаунта ограничена администратором", 403

    return True, user_row, "", 200


def _compute_user_quota(user_id: int, now: float) -> Dict[str, Any]:
    is_admin = _is_admin_user(int(user_id))
    cooldown_sec = FEEDBACK_ADMIN_COOLDOWN_SEC if is_admin else FEEDBACK_COOLDOWN_SEC
    daily_limit = FEEDBACK_ADMIN_MAX_DAILY if is_admin else FEEDBACK_MAX_DAILY_USER

    with _FEEDBACK_LOCK:
        ts_list = list((_FEEDBACK_STATE.get("user_submissions") or {}).get(str(int(user_id)), []))
        blocked = int(user_id) in (_FEEDBACK_STATE.get("blocked_users") or [])

    day_hits = [t for t in ts_list if (now - t) < 86400.0]
    cooldown_remaining = 0
    if day_hits:
        last_ts = max(day_hits)
        elapsed = now - last_ts
        if elapsed < cooldown_sec:
            cooldown_remaining = max(1, int(cooldown_sec - elapsed) + 1)

    daily_remaining = max(0, daily_limit - len(day_hits))
    return {
        "cooldown_sec": cooldown_sec,
        "cooldown_remaining": cooldown_remaining,
        "daily_limit": daily_limit,
        "daily_used": len(day_hits),
        "daily_remaining": daily_remaining,
        "blocked": blocked,
        "min_chars": 8,
        "max_chars": 800,
    }


def _enrich_feedback_item(it: Dict[str, Any], db_users_by_id: Dict[int, Dict[str, Any]], now: float) -> Dict[str, Any]:
    uid = int(it["user_id"])
    u_info = db_users_by_id.get(uid) or {}
    name = _clean_real_name(str(it.get("name") or "")) or _clean_real_name(str(u_info.get("full_name") or "")) or f"Ученик #{uid}"
    nick = _clean_real_nick(str(it.get("nick") or "")) or _clean_real_nick(str(u_info.get("telegram_nick") or ""))
    cat = str(it.get("category") or "idea")
    st = str(it.get("status") or "new")
    created_at = float(it.get("created_at") or 0.0)
    seconds_ago = max(0, int(now - created_at)) if created_at > 0 else 0
    return {
        "id": int(it["id"]),
        "user_id": uid,
        "name": name,
        "nick": nick,
        "category": cat,
        "category_label": FEEDBACK_CATEGORY_LABELS.get(cat, "Другое"),
        "rating": int(it.get("rating") or 0),
        "text": it["text"],
        "platform": it.get("platform") or "Web",
        "verified_tg": bool(it.get("verified_tg")),
        "status": st,
        "status_label": FEEDBACK_STATUS_LABELS.get(st, "Новый"),
        "admin_note": it.get("admin_note") or "",
        "created_at": created_at,
        "created_at_str": _fmt_local_dt(created_at),
        "seconds_ago": seconds_ago,
    }


def _collect_feedback_dataset(db_users_by_id: Optional[Dict[int, Dict[str, Any]]] = None) -> Dict[str, Any]:
    _ensure_feedback_loaded()
    now = time.time()
    if db_users_by_id is None:
        all_db = get_all_users("10-А") or []
        db_users_by_id = {int(u["id"]): u for u in all_db if u.get("id")}

    with _FEEDBACK_LOCK:
        raw_items = [dict(it) for it in (_FEEDBACK_STATE.get("items") or [])]
        spam_blocked = int(_FEEDBACK_STATE.get("spam_blocked") or 0)
        blocked_users = list(_FEEDBACK_STATE.get("blocked_users") or [])

    enriched = [_enrich_feedback_item(it, db_users_by_id, now) for it in reversed(raw_items)]
    counts = {
        "all": len(enriched),
        "new": sum(1 for x in enriched if x["status"] == "new"),
        "in_progress": sum(1 for x in enriched if x["status"] == "in_progress"),
        "done": sum(1 for x in enriched if x["status"] == "done"),
        "rejected": sum(1 for x in enriched if x["status"] == "rejected"),
    }
    return {
        "items": enriched,
        "counts": counts,
        "spam_blocked": spam_blocked,
        "blocked_users": blocked_users,
    }


async def _notify_admins_feedback(item: Dict[str, Any]) -> None:
    if _is_admin_user(int(item["user_id"])):
        return
    cat_lbl = FEEDBACK_CATEGORY_LABELS.get(item.get("category", "idea"), "Отзыв")
    stars = f" · ★ {item['rating']}/5" if int(item.get("rating") or 0) > 0 else ""
    nick_str = f" (@{item['nick'].lstrip('@')})" if item.get("nick") else ""
    badge = " ✅TG" if item.get("verified_tg") else f" ({item.get('platform', 'Web')})"
    msg = (
        f"💡 <b>Новый фидбек · {html.escape(cat_lbl)}{html.escape(stars)}</b>\n"
        f"От: <b>{html.escape(item['name'])}</b>{html.escape(nick_str)}{html.escape(badge)}\n\n"
        f"{html.escape(item['text'])}"
    )
    for admin_id in get_admin_ids():
        await _send_telegram_message(admin_id, msg)


class FeedbackSubmitRequest(BaseModel):
    user_id: int
    category: str = "idea"
    rating: int = 0
    text: str
    platform: str = "Web"
    challenge_token: str = ""
    pow_nonce: str = ""
    website: Optional[str] = ""  # Honeypot (должно оставаться пустым)
    tg_init_data: Optional[str] = ""


class AdminFeedbackStatusRequest(BaseModel):
    user_id: int
    status: str
    admin_note: Optional[str] = None
    admin_secret: Optional[str] = None


class AdminFeedbackBlockRequest(BaseModel):
    user_id: int
    target_user_id: int
    blocked: bool = True
    admin_secret: Optional[str] = None


@app.get("/api/feedback/status")
def get_feedback_status(user_id: int = 0):
    """Возвращает статус антиспам-лимитов пользователя и параметры валидации формы."""
    _ensure_feedback_loaded()
    now = time.time()
    if not user_id or int(user_id) <= 0 or int(user_id) == 12345:
        return {
            "status": "ok",
            "eligible": False,
            "reason": "Откройте приложение через бота @my_hw_manager_bot в Telegram, чтобы оставить отзыв",
            "quota": {
                "cooldown_sec": FEEDBACK_COOLDOWN_SEC,
                "cooldown_remaining": 0,
                "daily_limit": FEEDBACK_MAX_DAILY_USER,
                "daily_used": 0,
                "daily_remaining": 0,
                "blocked": False,
                "min_chars": 8,
                "max_chars": 800,
            },
        }

    quota = _compute_user_quota(int(user_id), now)
    eligible = not quota["blocked"]
    reason = "Отправка отзывов ограничена администратором" if quota["blocked"] else ""
    return {
        "status": "ok",
        "eligible": eligible,
        "reason": reason,
        "quota": quota,
    }


@app.get("/api/feedback/challenge")
def get_feedback_challenge(request: Request, user_id: int = 0):
    """Выдаёт одноразовый HMAC-токен и лёгкий PoW-челлендж против ботов."""
    _ensure_feedback_loaded()
    now = time.time()
    ip_digest = _get_client_ip_digest(request)

    with _FEEDBACK_LOCK:
        ok_ip, retry_ip = _check_sliding_window(_FEEDBACK_IP_CHALLENGES, ip_digest, 600.0, FEEDBACK_MAX_CHALLENGES_10M_IP, now)
    if not ok_ip:
        _bump_spam_blocked()
        raise HTTPException(status_code=429, detail=f"Слишком много запросов. Подождите {retry_ip} сек.")

    if not user_id or int(user_id) <= 0 or int(user_id) == 12345:
        raise HTTPException(status_code=401, detail="Авторизуйтесь через бота @my_hw_manager_bot в Telegram")
    with _FEEDBACK_LOCK:
        if int(user_id) in (_FEEDBACK_STATE.get("blocked_users") or []):
            raise HTTPException(status_code=403, detail="Отправка отзывов ограничена администратором")

    return {"status": "ok", **_issue_feedback_challenge(int(user_id), ip_digest, now)}


@app.get("/api/feedback/mine")
def get_my_feedback(user_id: int = 0):
    """Возвращает отзывы конкретного ученика и актуальную квоту антиспама."""
    _ensure_feedback_loaded()
    now = time.time()
    if not user_id or int(user_id) <= 0 or int(user_id) == 12345:
        return {"status": "ok", "items": [], "quota": None}

    uid = int(user_id)
    u_row = get_user(uid) or {}
    db_map = {uid: u_row} if u_row else {}
    with _FEEDBACK_LOCK:
        mine = [dict(it) for it in (_FEEDBACK_STATE.get("items") or []) if int(it.get("user_id") or 0) == uid]
    items_out = [_enrich_feedback_item(it, db_map, now) for it in reversed(mine[-20:])]
    return {"status": "ok", "items": items_out, "quota": _compute_user_quota(uid, now)}


@app.post("/api/feedback")
async def submit_user_feedback(request: Request, req: FeedbackSubmitRequest):
    """Принимает рекомендацию/отзыв с проверкой initData, PoW, honeypot, cooldown и антиспамом."""
    _ensure_feedback_loaded()
    now = time.time()
    ip_digest = _get_client_ip_digest(request)

    if (req.website or "").strip():
        _bump_spam_blocked()
        raise HTTPException(status_code=400, detail="Обнаружена автоматическая отправка")

    with _FEEDBACK_LOCK:
        ok_att, retry_att = _check_sliding_window(_FEEDBACK_IP_ATTEMPTS, ip_digest, 600.0, FEEDBACK_MAX_ATTEMPTS_10M_IP, now)
    if not ok_att:
        _bump_spam_blocked()
        raise HTTPException(status_code=429, detail=f"Слишком много попыток отправки. Повторите через {retry_att} сек.")

    verified_tg = _verify_telegram_init_data(req.tg_init_data, req.user_id)
    eligible, user_row, err_msg, err_code = _check_user_eligibility(req.user_id, verified_tg, now)
    if not eligible:
        _bump_spam_blocked()
        raise HTTPException(status_code=err_code, detail=err_msg)

    ok_ch, ch_msg, ch_code = _verify_and_burn_challenge(req.challenge_token, req.user_id, ip_digest, req.pow_nonce, now)
    if not ok_ch:
        _bump_spam_blocked()
        raise HTTPException(status_code=ch_code, detail=ch_msg)

    clean_text, text_hash, val_err = _validate_feedback_text(req.text)
    if val_err or not clean_text or not text_hash:
        _bump_spam_blocked()
        raise HTTPException(status_code=400, detail=val_err or "Некорректный текст отзыва")

    cat = (req.category or "idea").strip().lower()
    if cat not in FEEDBACK_CATEGORY_LABELS:
        cat = "other"
    rating = max(0, min(5, int(req.rating or 0)))
    platform = str(req.platform or "Web").strip()[:24] or "Web"

    uid = int(req.user_id)
    is_admin = _is_admin_user(uid)
    cooldown_sec = FEEDBACK_ADMIN_COOLDOWN_SEC if is_admin else FEEDBACK_COOLDOWN_SEC
    daily_limit = FEEDBACK_ADMIN_MAX_DAILY if is_admin else FEEDBACK_MAX_DAILY_USER

    u_name = ""
    u_nick = ""
    if isinstance(user_row, dict):
        u_name = _clean_real_name(str(user_row.get("full_name") or ""))
        u_nick = _clean_real_nick(str(user_row.get("telegram_nick") or ""))

    with _ANALYTICS_LOCK:
        a_user = _ANALYTICS_STATE["users"].get(uid)
        if isinstance(a_user, dict):
            u_name = u_name or _clean_real_name(str(a_user.get("name") or ""))
            u_nick = u_nick or _clean_real_nick(str(a_user.get("nick") or ""))

    if not u_name:
        u_name = u_nick or f"Ученик #{uid}"

    with _FEEDBACK_LOCK:
        # 1. Глобальный антифлуд
        while _FEEDBACK_GLOBAL_ACCEPTED and _FEEDBACK_GLOBAL_ACCEPTED[0] <= (now - 3600.0):
            _FEEDBACK_GLOBAL_ACCEPTED.popleft()
        if len(_FEEDBACK_GLOBAL_ACCEPTED) >= FEEDBACK_MAX_GLOBAL_1H:
            _FEEDBACK_STATE["spam_blocked"] = int(_FEEDBACK_STATE.get("spam_blocked") or 0) + 1
            raise HTTPException(status_code=429, detail="Сервер временно перегружен отзывами — попробуйте чуть позже")

        # 2. Лимит с одного IP (учитывает школьный Wi-Fi: до 5 принятых в час)
        ok_ip_acc, retry_ip_acc = _check_sliding_window(_FEEDBACK_IP_ACCEPTED, ip_digest, 3600.0, FEEDBACK_MAX_ACCEPTED_1H_IP, now, record=False)
        if not ok_ip_acc:
            _FEEDBACK_STATE["spam_blocked"] = int(_FEEDBACK_STATE.get("spam_blocked") or 0) + 1
            raise HTTPException(status_code=429, detail=f"С этой сети недавно отправлено много отзывов. Подождите {retry_ip_acc} сек.")

        # 3. Кулдаун и суточный лимит пользователя
        us_map = _FEEDBACK_STATE.setdefault("user_submissions", {})
        day_hits = [t for t in us_map.get(str(uid), []) if (now - t) < 86400.0]
        if day_hits:
            last_ts = max(day_hits)
            if (now - last_ts) < cooldown_sec:
                wait_sec = max(1, int(cooldown_sec - (now - last_ts)) + 1)
                raise HTTPException(status_code=429, detail=f"Повторная отправка доступна через {wait_sec} сек.")
        if len(day_hits) >= daily_limit:
            raise HTTPException(status_code=429, detail=f"Достигнут лимит: не более {daily_limit} отзывов за 24 часа")

        # 4. Дедупликация текста (от пользователя или глобальный копипаст-спам за 24ч)
        for existing in _FEEDBACK_STATE.get("items") or []:
            if existing.get("text_hash") == text_hash:
                if int(existing.get("user_id") or 0) == uid:
                    raise HTTPException(status_code=409, detail="Вы уже отправляли такое предложение")
                if (now - float(existing.get("created_at") or 0.0)) < 86400.0:
                    _FEEDBACK_STATE["spam_blocked"] = int(_FEEDBACK_STATE.get("spam_blocked") or 0) + 1
                    raise HTTPException(status_code=409, detail="Похожий отзыв уже был недавно отправлен")

        new_id = int(_FEEDBACK_STATE.get("next_id") or 1)
        _FEEDBACK_STATE["next_id"] = new_id + 1
        item = {
            "id": new_id,
            "user_id": uid,
            "name": u_name[:120],
            "nick": u_nick[:80],
            "category": cat,
            "rating": rating,
            "text": clean_text,
            "text_hash": text_hash,
            "platform": platform,
            "verified_tg": verified_tg,
            "status": "new",
            "admin_note": "",
            "created_at": now,
            "updated_at": now,
        }
        items = _FEEDBACK_STATE.setdefault("items", [])
        items.append(item)
        if len(items) > 500:
            del items[:-500]

        day_hits.append(now)
        us_map[str(uid)] = day_hits[-20:]
        _check_sliding_window(_FEEDBACK_IP_ACCEPTED, ip_digest, 3600.0, FEEDBACK_MAX_ACCEPTED_1H_IP, now, record=True)
        _FEEDBACK_GLOBAL_ACCEPTED.append(now)
        snap = _snapshot_feedback_locked()

    await asyncio.to_thread(save_feedback_snapshot, snap)
    asyncio.create_task(_notify_admins_feedback(item))

    enriched = _enrich_feedback_item(item, {uid: user_row or {}}, now)
    return {"status": "ok", "item": enriched, "quota": _compute_user_quota(uid, now)}


@app.get("/api/admin/feedback")
def get_admin_feedback(request: Request, user_id: int = 0, admin_secret: Optional[str] = None):
    """Список всех отзывов и счётчик заблокированного спама для администратора."""
    _assert_admin_request(request, user_id=user_id, admin_secret=admin_secret)
    return {"status": "ok", **_collect_feedback_dataset()}


@app.post("/api/admin/feedback/{feedback_id}/status")
async def update_admin_feedback_status(feedback_id: int, req: AdminFeedbackStatusRequest, request: Request):
    """Обновляет статус рассмотрения отзыва (new / in_progress / done / rejected)."""
    _assert_admin_request(request, user_id=req.user_id, admin_secret=req.admin_secret)
    st = (req.status or "").strip().lower()
    if st not in FEEDBACK_STATUS_LABELS:
        raise HTTPException(status_code=400, detail="Invalid feedback status")

    _ensure_feedback_loaded()
    now = time.time()
    found = None
    with _FEEDBACK_LOCK:
        for it in _FEEDBACK_STATE.get("items") or []:
            if int(it.get("id") or 0) == int(feedback_id):
                it["status"] = st
                if req.admin_note is not None:
                    it["admin_note"] = str(req.admin_note).strip()[:300]
                it["updated_at"] = now
                found = dict(it)
                break
        if not found:
            raise HTTPException(status_code=404, detail="Feedback item not found")
        snap = _snapshot_feedback_locked()

    await asyncio.to_thread(save_feedback_snapshot, snap)
    return {"status": "ok", "item": found}


@app.delete("/api/admin/feedback/{feedback_id}")
@app.post("/api/admin/feedback/{feedback_id}/delete")
async def delete_admin_feedback(feedback_id: int, request: Request, user_id: int = 0, admin_secret: Optional[str] = None):
    """Удаляет отзыв/спам из списка администратором."""
    _assert_admin_request(request, user_id=user_id, admin_secret=admin_secret)
    _ensure_feedback_loaded()
    with _FEEDBACK_LOCK:
        items = _FEEDBACK_STATE.get("items") or []
        before = len(items)
        _FEEDBACK_STATE["items"] = [it for it in items if int(it.get("id") or 0) != int(feedback_id)]
        if len(_FEEDBACK_STATE["items"]) == before:
            raise HTTPException(status_code=404, detail="Feedback item not found")
        snap = _snapshot_feedback_locked()

    await asyncio.to_thread(save_feedback_snapshot, snap)
    return {"status": "ok", "deleted_id": int(feedback_id)}


@app.post("/api/admin/feedback/block")
async def toggle_admin_feedback_block(req: AdminFeedbackBlockRequest, request: Request):
    """Блокирует или разблокирует пользователя от отправки фидбека."""
    _assert_admin_request(request, user_id=req.user_id, admin_secret=req.admin_secret)
    target_uid = int(req.target_user_id or 0)
    if target_uid <= 0 or _is_admin_user(target_uid):
        raise HTTPException(status_code=400, detail="Cannot block invalid or admin user")
    _ensure_feedback_loaded()
    with _FEEDBACK_LOCK:
        blocked = [int(u) for u in (_FEEDBACK_STATE.get("blocked_users") or []) if int(u) > 0]
        if req.blocked:
            if target_uid not in blocked:
                blocked.append(target_uid)
        else:
            blocked = [u for u in blocked if u != target_uid]
        _FEEDBACK_STATE["blocked_users"] = blocked
        snap = _snapshot_feedback_locked()

    await asyncio.to_thread(save_feedback_snapshot, snap)
    return {"status": "ok", "target_user_id": target_uid, "blocked": req.blocked}
