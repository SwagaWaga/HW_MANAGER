import os
import json
import time
import logging
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Optional, List, Dict, Any, Tuple, Set
from datetime import datetime, timezone
from dotenv import load_dotenv

try:
    from app.database.admin_config import (
        is_admin_identity,
        resolve_effective_role,
        is_excluded_analytics_identity,
        is_staff_for_class,
    )
    from app.database.roster_utils import (
        normalize_class_name,
        get_default_active_classes,
        generate_opaque_token,
        generate_short_login_code,
        normalize_login_code,
        hash_auth_token,
    )
except ImportError:
    from admin_config import (
        is_admin_identity,
        resolve_effective_role,
        is_excluded_analytics_identity,
        is_staff_for_class,
    )
    from roster_utils import (
        normalize_class_name,
        get_default_active_classes,
        generate_opaque_token,
        generate_short_login_code,
        normalize_login_code,
        hash_auth_token,
    )

load_dotenv()

logger = logging.getLogger(__name__)

raw_url = os.getenv("SUPABASE_URL", "").strip()
SUPABASE_URL = raw_url.split("/rest/v1")[0].rstrip("/") if raw_url else ""
SUPABASE_KEY = (
    os.getenv("SUPABASE_SERVICE_KEY")
    or os.getenv("SUPABASE_SERVICE_ROLE_KEY")
    or os.getenv("SUPABASE_KEY")
    or ""
).strip()

_client = None
_LAST_FEED_UNAVAILABLE = False

# Потокобезопасные кэши в RAM для снижения задержки и нагрузки на Supabase
_CACHE_LOCK = threading.RLock()
FEED_CACHE_TTL = 45.0
COMPLETIONS_CACHE_TTL = 60.0
USER_CACHE_TTL = 120.0

_TASKS_FEED_CACHE: Dict[str, Dict[str, Any]] = {}
_COMPLETIONS_CACHE: Dict[int, Dict[str, Any]] = {}
_USER_CACHE: Dict[int, Tuple[float, Dict[str, Any]]] = {}
_USERS_MAP_CACHE: Dict[str, Any] = {"ts": 0.0, "data": {}}
_KNOWN_USERS: Set[int] = set()


def was_last_feed_unavailable() -> bool:
    return bool(_LAST_FEED_UNAVAILABLE)


def _reset_supabase_client() -> None:
    global _client
    with _CACHE_LOCK:
        _client = None


def invalidate_feed_cache(user_id: Optional[int] = None) -> None:
    """Сбрасывает кэш общей ленты заданий/материалов (и опционально кэш выполнений пользователя)."""
    with _CACHE_LOCK:
        _TASKS_FEED_CACHE.clear()
        if user_id is not None:
            _COMPLETIONS_CACHE.pop(user_id, None)

def get_supabase_client():
    global _client
    with _CACHE_LOCK:
        if _client is not None:
            return _client

        if not SUPABASE_URL or not SUPABASE_KEY:
            return None

        try:
            from supabase import create_client
            _client = create_client(SUPABASE_URL, SUPABASE_KEY)
            return _client
        except Exception as e:
            logger.error(f"Error initializing Supabase client: {e}")
            return None

def is_supabase_configured() -> bool:
    return bool(SUPABASE_URL and SUPABASE_KEY and get_supabase_client() is not None)

def _is_acting_admin(user_id: Optional[int]) -> bool:
    if not user_id:
        return False
    if is_admin_identity(user_id=user_id):
        return True
    u = get_user(int(user_id))
    return bool(
        isinstance(u, dict)
        and is_admin_identity(
            user_id=user_id,
            telegram_nick=u.get("telegram_nick"),
            role=u.get("role"),
        )
    )


def invalidate_user_cache(user_id: Optional[int] = None) -> None:
    with _CACHE_LOCK:
        if user_id is None:
            _USER_CACHE.clear()
            _USERS_MAP_CACHE["ts"] = 0.0
            _USERS_MAP_CACHE["data"] = {}
            _KNOWN_USERS.clear()
        else:
            uid = int(user_id)
            _USER_CACHE.pop(uid, None)
            _USERS_MAP_CACHE["data"].pop(uid, None)
            _USERS_MAP_CACHE["ts"] = 0.0
            _KNOWN_USERS.discard(uid)


def _normalize_user_record(row: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    if not isinstance(row, dict):
        return None
    out = dict(row)
    raw_cls = out.get("class_name")
    norm_cls = normalize_class_name(raw_cls, default="") or None
    out["class_name"] = norm_cls
    uid = out.get("id")
    is_adm = is_admin_identity(user_id=uid, telegram_nick=out.get("telegram_nick"), role=out.get("role"))
    out["role"] = resolve_effective_role(
        user_id=uid,
        telegram_nick=out.get("telegram_nick"),
        existing_role=out.get("role"),
    )
    if "is_verified" in out and out["is_verified"] is not None:
        raw_ver = bool(out["is_verified"])
    else:
        raw_ver = False
    out["is_verified"] = bool(is_adm or (raw_ver and bool(norm_cls)))
    out["has_phone"] = bool(out.pop("phone_hash", None) or out.get("has_phone"))
    return out


def upsert_user(
    user_id: int,
    telegram_nick: Optional[str] = None,
    full_name: Optional[str] = None,
    role: Optional[str] = None,
    class_name: Optional[str] = None,
    is_verified: Optional[bool] = None,
    overwrite_class: bool = False,
    allow_clear_nick: bool = False,
) -> bool:
    if telegram_nick and telegram_nick.strip().lower() in ("@ученик_10а", "@ник"):
        telegram_nick = None
    if full_name and full_name.strip() == "Ученик":
        full_name = None

    existing = get_user(user_id)
    existing_role = existing.get("role") if isinstance(existing, dict) else None
    if isinstance(existing, dict) and not telegram_nick and not allow_clear_nick:
        telegram_nick = existing.get("telegram_nick")

    effective_role = resolve_effective_role(
        user_id=user_id,
        telegram_nick=telegram_nick,
        requested_role=role,
        existing_role=existing_role,
    )

    if isinstance(existing, dict):
        if overwrite_class:
            eff_class = normalize_class_name(class_name, default="") or None
        else:
            eff_class = normalize_class_name(existing.get("class_name"), default="") or None
            if not eff_class and class_name:
                eff_class = normalize_class_name(class_name, default="") or None
        if is_verified is not None:
            eff_verified = bool(is_verified)
        else:
            eff_verified = bool(existing.get("is_verified"))
    else:
        eff_class = normalize_class_name(class_name, default="") or None
        if is_verified is not None:
            eff_verified = bool(is_verified)
        else:
            eff_verified = is_admin_identity(user_id=user_id, telegram_nick=telegram_nick, role=effective_role)

    if is_admin_identity(user_id=user_id, telegram_nick=telegram_nick, role=effective_role):
        eff_verified = True
    elif not eff_class:
        eff_verified = False

    client = get_supabase_client()
    if not client:
        return False

    try:
        data: Dict[str, Any] = {
            "id": user_id,
            "role": effective_role,
            "class_name": eff_class,
            "is_verified": eff_verified,
            "updated_at": "now()",
        }
        if allow_clear_nick:
            data["telegram_nick"] = telegram_nick
        elif telegram_nick:
            data["telegram_nick"] = telegram_nick
        if full_name:
            data["full_name"] = full_name

        try:
            client.table("users").upsert(data, on_conflict="id").execute()
        except Exception as col_err:
            if _is_missing_schema_error(col_err):
                data.pop("is_verified", None)
                client.table("users").upsert(data, on_conflict="id").execute()
            else:
                raise
        with _CACHE_LOCK:
            _KNOWN_USERS.add(user_id)
            cached = _USER_CACHE.get(user_id)
            cached_data = cached[1] if cached else _USERS_MAP_CACHE["data"].get(user_id)
            nick_changed = (
                (cached_data.get("telegram_nick") != telegram_nick)
                if (cached_data and allow_clear_nick)
                else bool(telegram_nick and (not cached_data or cached_data.get("telegram_nick") != telegram_nick))
            )
            profile_changed = (
                nick_changed
                or (full_name and (not cached_data or cached_data.get("full_name") != full_name))
                or (not cached_data or cached_data.get("role") != effective_role)
                or (cached_data.get("class_name") != eff_class)
                or (bool(cached_data.get("is_verified")) != eff_verified)
            )
            if profile_changed:
                _USER_CACHE.pop(user_id, None)
                _TASKS_FEED_CACHE.clear()
                _USERS_MAP_CACHE["ts"] = 0.0
        return True
    except Exception as e:
        logger.error(f"Error in Supabase upsert_user: {e}")
        return False

def _ensure_user_exists(user_id: int, class_name: Optional[str] = None) -> bool:
    """Быстро гарантирует наличие пользователя без лишнего upsert/sync при каждом действии."""
    with _CACHE_LOCK:
        if user_id in _KNOWN_USERS:
            return True
    if get_user(user_id) is not None:
        return True
    return upsert_user(user_id, class_name=class_name)

def get_user(user_id: int) -> Optional[Dict[str, Any]]:
    now = time.monotonic()
    with _CACHE_LOCK:
        cached = _USER_CACHE.get(user_id)
        if cached and (now - cached[0] < USER_CACHE_TTL):
            return dict(cached[1])
        map_ts = _USERS_MAP_CACHE.get("ts", 0.0)
        if now - map_ts < USER_CACHE_TTL:
            mapped = _USERS_MAP_CACHE["data"].get(user_id)
            if mapped:
                return dict(mapped)

    client = get_supabase_client()
    if not client:
        return None
    try:
        try:
            res = client.table("users").select(
                "id, telegram_nick, full_name, role, class_name, is_verified, phone_hash, created_at"
            ).eq("id", user_id).limit(1).execute()
        except Exception as col_err:
            if _is_missing_schema_error(col_err):
                res = client.table("users").select(
                    "id, telegram_nick, full_name, role, class_name, is_verified, created_at"
                ).eq("id", user_id).limit(1).execute()
            else:
                raise
        raw_row = res.data[0] if (res.data and len(res.data) > 0) else None
        row = _normalize_user_record(raw_row)
        if row:
            with _CACHE_LOCK:
                _KNOWN_USERS.add(user_id)
                _USER_CACHE[user_id] = (time.monotonic(), dict(row))
        return row
    except Exception as e:
        logger.error(f"Error in Supabase get_user: {e}")
        return None

def get_all_users(class_name: Optional[str] = None, verified_only: bool = False) -> List[Dict[str, Any]]:
    client = get_supabase_client()
    if not client:
        return []
    target_cls: Optional[str] = None
    if class_name is not None:
        target_cls = normalize_class_name(class_name, default="")
        if not target_cls:
            return []
    try:
        try:
            q = client.table("users").select(
                "id, telegram_nick, full_name, role, class_name, is_verified, phone_hash, created_at"
            )
            if target_cls:
                q = q.eq("class_name", target_cls)
            if verified_only:
                q = q.eq("is_verified", True)
            res = q.execute()
        except Exception as col_err:
            if _is_missing_schema_error(col_err):
                q = client.table("users").select("id, telegram_nick, full_name, role, class_name, created_at")
                if target_cls:
                    q = q.eq("class_name", target_cls)
                res = q.execute()
            else:
                raise
        out: List[Dict[str, Any]] = []
        for raw in (res.data or []):
            norm_u = _normalize_user_record(raw)
            if not norm_u:
                continue
            if verified_only and not (norm_u.get("is_verified") and norm_u.get("class_name")):
                continue
            if target_cls and norm_u.get("class_name") != target_cls:
                continue
            out.append(norm_u)
        return out
    except Exception as e:
        logger.error(f"Error in Supabase get_all_users: {e}")
        return []

def add_task(user_id: int, subject: str, description: str, due_date: str, class_name: str = "", telegram_nick: Optional[str] = None, full_name: Optional[str] = None) -> Optional[int]:
    client = get_supabase_client()
    if not client:
        return None

    try:
        norm_cls = normalize_class_name(class_name, default="")
        if not norm_cls:
            return None
        # 1. Ensure user exists without overwriting their class_name
        if telegram_nick or full_name:
            upsert_user(user_id, telegram_nick=telegram_nick, full_name=full_name)
        else:
            _ensure_user_exists(user_id)

        # 2. Insert task
        task_data = {
            "user_id": user_id,
            "subject": subject,
            "description": description,
            "due_date": due_date,
            "class_name": norm_cls
        }
        res = client.table("tasks").insert(task_data).execute()
        if res.data and len(res.data) > 0:
            invalidate_feed_cache()
            return res.data[0]["id"]
        return None
    except Exception as e:
        logger.error(f"Error in Supabase add_task: {e}")
        return None

def get_task_by_id(task_id: int) -> Optional[Dict[str, Any]]:
    client = get_supabase_client()
    if not client:
        return None
    try:
        # First attempt: with author relation
        res = client.table("tasks").select("*, users!tasks_user_id_fkey(telegram_nick, full_name, role)").eq("id", task_id).limit(1).execute()
        if res.data and len(res.data) > 0:
            row = res.data[0]
            u_info = row.get("users") or {}
            row["author_nick"] = u_info.get("telegram_nick") or f"@ученик_{row.get('user_id')}"
            row["author_name"] = u_info.get("full_name") or ""
            row["role"] = u_info.get("role", "student")
            row["class_name"] = normalize_class_name(row.get("class_name"), default="") or None
            return row
    except Exception as e:
        logger.warning(f"Note: get_task_by_id with relation skipped: {e}")

    # Fallback: direct select without embedding
    try:
        res = client.table("tasks").select("*").eq("id", task_id).limit(1).execute()
        if res.data and len(res.data) > 0:
            row = res.data[0]
            row["class_name"] = normalize_class_name(row.get("class_name"), default="") or None
            uid = row.get("user_id")
            row["author_nick"] = f"@ученик_{uid}"
            row["author_name"] = ""
            row["role"] = "student"
            if uid:
                try:
                    u_res = client.table("users").select("telegram_nick, full_name, role").eq("id", uid).limit(1).execute()
                    if u_res.data:
                        u = u_res.data[0]
                        row["author_nick"] = u.get("telegram_nick") or row["author_nick"]
                        row["author_name"] = u.get("full_name") or ""
                        row["role"] = u.get("role", "student")
                except Exception:
                    pass
            return row
    except Exception as e:
        logger.error(f"Error in Supabase get_task_by_id fallback: {e}")

    return None

def _get_cached_feed_and_completions(
    user_id: int,
    class_name: Optional[str] = None,
    force_refresh: bool = False,
) -> Tuple[Optional[Dict[str, Any]], Set[int]]:
    """Загружает классовую ленту (tasks + task_materials + users) и выполнения пользователя параллельно с RAM-кэшем."""
    global _LAST_FEED_UNAVAILABLE
    norm_cls = normalize_class_name(class_name, default="")
    if not norm_cls:
        return None, set()
    client = get_supabase_client()
    if not client:
        return None, set()

    now = time.monotonic()
    with _CACHE_LOCK:
        feed = _TASKS_FEED_CACHE.get(norm_cls)
        feed_ok = (not force_refresh) and bool(feed and (now - feed["ts"] < FEED_CACHE_TTL))
        comp_entry = _COMPLETIONS_CACHE.get(user_id) if user_id > 0 else {"ts": now, "ids": set()}
        comp_ok = True if user_id <= 0 else ((not force_refresh) and bool(comp_entry and (now - comp_entry["ts"] < COMPLETIONS_CACHE_TTL)))
        umap_ok = (not force_refresh) and (now - _USERS_MAP_CACHE.get("ts", 0.0) < USER_CACHE_TTL) and bool(_USERS_MAP_CACHE["data"])
        cached_users_map = dict(_USERS_MAP_CACHE["data"])

    if feed_ok and comp_ok:
        _LAST_FEED_UNAVAILABLE = False
        return feed, comp_entry["ids"]

    last_err = None
    for attempt in range(2):
        client = get_supabase_client()
        if not client:
            break
        try:
            def _fetch_completions():
                comp_res = client.table("user_completions").select("task_id").eq("user_id", user_id).execute()
                return {row["task_id"] for row in (comp_res.data or [])}

            def _fetch_tasks_plain():
                res = client.table("tasks").select("*").eq("class_name", norm_cls).order("due_date", desc=False).execute()
                return res.data or []

            def _fetch_materials_plain():
                res = client.table("task_materials").select("id, task_id, caption, uploader_id, created_at").order("id").execute()
                return res.data or []

            def _fetch_users_plain():
                try:
                    res = client.table("users").select("id, telegram_nick, full_name, role, class_name, is_verified, phone_hash, created_at").execute()
                except Exception as col_err:
                    if _is_missing_schema_error(col_err):
                        res = client.table("users").select("id, telegram_nick, full_name, role, class_name, is_verified, created_at").execute()
                    else:
                        raise
                return res.data or []

            with ThreadPoolExecutor(max_workers=4) as pool:
                f_comp = pool.submit(_fetch_completions) if not comp_ok else None
                f_tasks = pool.submit(_fetch_tasks_plain) if not feed_ok else None
                f_mats = pool.submit(_fetch_materials_plain) if not feed_ok else None
                f_users = pool.submit(_fetch_users_plain) if (not feed_ok and not umap_ok) else None

                if f_comp is not None:
                    completed_ids = f_comp.result()
                    with _CACHE_LOCK:
                        _COMPLETIONS_CACHE[user_id] = {"ts": time.monotonic(), "ids": completed_ids}
                else:
                    completed_ids = set(comp_entry["ids"]) if comp_entry else set()

                if not feed_ok:
                    tasks_rows = f_tasks.result()
                    mats_rows = f_mats.result()
                    if f_users is not None:
                        u_rows = f_users.result()
                        users_map = {}
                        for u in u_rows:
                            norm_u = _normalize_user_record(u)
                            if norm_u and "id" in norm_u:
                                users_map[norm_u["id"]] = norm_u
                        with _CACHE_LOCK:
                            _USERS_MAP_CACHE["data"] = users_map
                            _USERS_MAP_CACHE["ts"] = time.monotonic()
                            _KNOWN_USERS.update(users_map.keys())
                    else:
                        users_map = cached_users_map
                        needed_uids = set()
                        for r in tasks_rows:
                            if r.get("user_id") and r["user_id"] not in users_map:
                                needed_uids.add(r["user_id"])
                        for r in mats_rows:
                            cap = r.get("caption") or ""
                            if not cap.startswith(("[COMMENT]", "[COMMENT_MEDIA]", "[ANALYTICS", "[FEEDBACK", "[READ_STATE")) and r.get("uploader_id") and r["uploader_id"] not in users_map:
                                needed_uids.add(r["uploader_id"])
                        if needed_uids:
                            try:
                                miss_res = client.table("users").select("id, telegram_nick, full_name, role, class_name, is_verified, created_at").in_("id", list(needed_uids)).execute()
                                if miss_res.data:
                                    with _CACHE_LOCK:
                                        for u in miss_res.data:
                                            norm_u = _normalize_user_record(u)
                                            if norm_u and "id" in norm_u:
                                                _USERS_MAP_CACHE["data"][norm_u["id"]] = norm_u
                                                _KNOWN_USERS.add(norm_u["id"])
                                        users_map = dict(_USERS_MAP_CACHE["data"])
                            except Exception:
                                pass

                    base_tasks: List[Dict[str, Any]] = []
                    task_id_set: Set[int] = set()
                    for row in tasks_rows:
                        row_cls = normalize_class_name(row.get("class_name"), default="")
                        if not row_cls or row_cls != norm_cls:
                            continue
                        tid = row["id"]
                        task_id_set.add(tid)
                        uid = row.get("user_id")
                        u_info = users_map.get(uid) or {}
                        author_nick = u_info.get("telegram_nick") or f"@ученик_{uid}"
                        author_name = u_info.get("full_name") or ""
                        base_tasks.append({
                            "id": tid,
                            "user_id": uid,
                            "subject": row.get("subject"),
                            "description": row.get("description"),
                            "due_date": str(row.get("due_date")),
                            "class_name": row_cls,
                            "last_edited_by": row.get("last_edited_by"),
                            "last_edited_by_name": row.get("last_edited_by_name"),
                            "last_edited_at": row.get("last_edited_at"),
                            "author_nick": author_nick,
                            "author_name": author_name,
                            "role": u_info.get("role", "student"),
                        })

                    materials_by_task: Dict[int, List[Dict[str, Any]]] = {tid: [] for tid in task_id_set}
                    comment_counts: Dict[int, int] = {tid: 0 for tid in task_id_set}
                    last_comments_by_task: Dict[int, Optional[Dict[str, Any]]] = {tid: None for tid in task_id_set}
                    for row in mats_rows:
                        t_id = row["task_id"]
                        if t_id not in task_id_set:
                            continue
                        caption = row.get("caption") or ""
                        if caption.startswith("[COMMENT]"):
                            comment_counts[t_id] = comment_counts.get(t_id, 0) + 1
                            raw_json = caption[9:]
                            try:
                                cdata = json.loads(raw_json)
                                if not isinstance(cdata, dict):
                                    cdata = {"text": str(raw_json)}
                            except Exception:
                                cdata = {"text": raw_json}
                            up_id = row.get("uploader_id")
                            u_info = users_map.get(up_id) or {}
                            c_text = str(cdata.get("text") or "").strip()
                            c_has_photo = bool(
                                cdata.get("photo")
                                or cdata.get("photo_url")
                                or cdata.get("has_photo")
                                or c_text.startswith(("[PHOTO]", "[PHOTO:", "📷"))
                            )
                            c_author = str(u_info.get("full_name") or u_info.get("telegram_nick") or cdata.get("author_name") or "").strip()
                            c_time = str(cdata.get("created_at") or row.get("created_at") or "").strip()
                            last_comments_by_task[t_id] = {
                                "id": row.get("id"),
                                "user_id": up_id,
                                "author_name": c_author,
                                "text": c_text,
                                "has_photo": c_has_photo,
                                "created_at": c_time,
                            }
                            continue
                        if caption.startswith(_INTERNAL_MATERIAL_PREFIXES):
                            continue
                        up_id = row.get("uploader_id")
                        u_info = users_map.get(up_id) or {}
                        mat_item = build_material_item(
                            mat_id=row["id"],
                            task_id=t_id,
                            caption=caption,
                            uploader_id=up_id,
                            uploader_nick=u_info.get("telegram_nick") or f"@ученик_{up_id}",
                            uploader_name=u_info.get("full_name") or "",
                        )
                        materials_by_task.setdefault(t_id, []).append(mat_item)

                    new_feed = {
                        "ts": time.monotonic(),
                        "tasks": base_tasks,
                        "materials": materials_by_task,
                        "comments_count": comment_counts,
                        "last_comments": last_comments_by_task,
                    }
                    with _CACHE_LOCK:
                        _TASKS_FEED_CACHE[norm_cls] = new_feed
                    feed = new_feed

            _LAST_FEED_UNAVAILABLE = False
            return feed, completed_ids
        except Exception as e:
            last_err = e
            logger.warning(f"Supabase feed fetch attempt {attempt + 1} note: {e}")
            if attempt == 0:
                _reset_supabase_client()
                time.sleep(0.25)

    logger.error(f"Error in Supabase _get_cached_feed_and_completions: {last_err}")
    with _CACHE_LOCK:
        stale_feed = _TASKS_FEED_CACHE.get(norm_cls)
        stale_comp = _COMPLETIONS_CACHE.get(user_id)
    _LAST_FEED_UNAVAILABLE = stale_feed is None
    return stale_feed, (stale_comp["ids"] if stale_comp else set())

def get_pending_tasks(user_id: int, class_name: Optional[str] = None) -> List[Dict[str, Any]]:
    feed, completed_ids = _get_cached_feed_and_completions(user_id, class_name=class_name)
    if not feed:
        return []
    return [dict(t) for t in feed["tasks"] if t["id"] not in completed_ids]

def get_pending_tasks_with_details(
    user_id: int,
    class_name: Optional[str] = None,
    include_completed: bool = False,
) -> List[Dict[str, Any]]:
    """Возвращает задания (активные и опционально выполненные) с материалами и числом комментариев из RAM-кэша."""
    feed, completed_ids = _get_cached_feed_and_completions(user_id, class_name=class_name)
    if not feed:
        return []
    results: List[Dict[str, Any]] = []
    mats_map = feed["materials"]
    cmts_map = feed["comments_count"]
    last_cmts_map = feed.get("last_comments") or {}
    for t in feed["tasks"]:
        tid = t["id"]
        is_done = tid in completed_ids
        if is_done and not include_completed:
            continue
        item = dict(t)
        item["completed"] = is_done
        item["materials"] = list(mats_map.get(tid, []))
        item["comments_count"] = cmts_map.get(tid, 0)
        item["last_comment"] = last_cmts_map.get(tid)
        results.append(item)
    return results

def mark_task_done(task_id: int, user_id: int) -> bool:
    client = get_supabase_client()
    if not client:
        return False

    try:
        _ensure_user_exists(user_id)
        client.table("user_completions").upsert({
            "user_id": user_id,
            "task_id": task_id
        }, on_conflict="user_id,task_id").execute()
        with _CACHE_LOCK:
            entry = _COMPLETIONS_CACHE.get(user_id)
            if entry is not None:
                entry["ids"].add(task_id)
                entry["ts"] = time.monotonic()
        return True
    except Exception as e:
        logger.error(f"Error in Supabase mark_task_done: {e}")
        return False

def unmark_task_done(task_id: int, user_id: int) -> bool:
    client = get_supabase_client()
    if not client:
        return False

    try:
        client.table("user_completions").delete().eq("user_id", user_id).eq("task_id", task_id).execute()
        with _CACHE_LOCK:
            entry = _COMPLETIONS_CACHE.get(user_id)
            if entry is not None:
                entry["ids"].discard(task_id)
                entry["ts"] = time.monotonic()
        return True
    except Exception as e:
        logger.error(f"Error in Supabase unmark_task_done: {e}")
        return False


def _filter_authorized_task_ids_supabase(
    client,
    task_ids: List[int],
    allowed_class: Optional[str] = None,
    is_admin: bool = False,
) -> List[int]:
    clean_ids: List[int] = []
    seen = set()
    for raw in task_ids:
        try:
            tid = int(raw)
        except (TypeError, ValueError):
            continue
        if tid > 0 and tid not in seen:
            seen.add(tid)
            clean_ids.append(tid)
        if len(clean_ids) >= 200:
            break
    if not clean_ids:
        return []

    res = client.table("tasks").select("id, class_name").in_("id", clean_ids).execute()
    rows = res.data or []
    norm_cls = normalize_class_name(allowed_class, default="") if allowed_class else ""
    valid_set = set()
    for row in rows:
        tid = int(row.get("id") or 0)
        if tid <= 0:
            continue
        if not is_admin:
            t_cls = normalize_class_name(row.get("class_name"), default="")
            if not t_cls or t_cls != norm_cls:
                raise PermissionError("Нет доступа к заданиям другого класса")
        valid_set.add(tid)
    return [tid for tid in clean_ids if tid in valid_set]


def mark_tasks_done_batch(
    task_ids: List[int],
    user_id: int,
    allowed_class: Optional[str] = None,
    is_admin: bool = False,
) -> List[int]:
    client = get_supabase_client()
    if not client:
        return []
    valid_ids = _filter_authorized_task_ids_supabase(client, task_ids, allowed_class=allowed_class, is_admin=is_admin)
    if not valid_ids:
        return []
    try:
        _ensure_user_exists(user_id)
        payload = [{"user_id": user_id, "task_id": tid} for tid in valid_ids]
        client.table("user_completions").upsert(payload, on_conflict="user_id,task_id").execute()
        with _CACHE_LOCK:
            entry = _COMPLETIONS_CACHE.get(user_id)
            if entry is not None:
                entry["ids"].update(valid_ids)
                entry["ts"] = time.monotonic()
        return valid_ids
    except Exception as e:
        logger.error(f"Error in Supabase mark_tasks_done_batch: {e}")
        return []


def unmark_tasks_done_batch(
    task_ids: List[int],
    user_id: int,
    allowed_class: Optional[str] = None,
    is_admin: bool = False,
) -> List[int]:
    client = get_supabase_client()
    if not client:
        return []
    valid_ids = _filter_authorized_task_ids_supabase(client, task_ids, allowed_class=allowed_class, is_admin=is_admin)
    if not valid_ids:
        return []
    try:
        client.table("user_completions").delete().eq("user_id", user_id).in_("task_id", valid_ids).execute()
        with _CACHE_LOCK:
            entry = _COMPLETIONS_CACHE.get(user_id)
            if entry is not None:
                entry["ids"].difference_update(valid_ids)
                entry["ts"] = time.monotonic()
        return valid_ids
    except Exception as e:
        logger.error(f"Error in Supabase unmark_tasks_done_batch: {e}")
        return []

_INTERNAL_MATERIAL_PREFIXES = (
    "[ANALYTICS_SNAPSHOT]",
    "[FEEDBACK_SNAPSHOT]",
    "[READ_STATE_SNAPSHOT]",
    "[COMMENT_MEDIA]",
)


def _authorize_task_actor(task: Dict[str, Any], user_id: Optional[int], action_verb: str) -> tuple[bool, int, str]:
    """Fail-closed проверка прав автора, модератора этого же класса или админа над заданием (Supabase)."""
    try:
        uid = int(user_id or 0)
    except (TypeError, ValueError):
        uid = 0
    if uid <= 0:
        return False, 0, f"{action_verb} задание может только авторизованный пользователь"

    actor = get_user(uid) or {"id": uid, "role": "student", "class_name": None, "is_verified": False}
    task_cls = normalize_class_name(task.get("class_name"), default="")
    if is_staff_for_class(actor, task_cls):
        return True, uid, ""

    if not actor.get("is_verified") or not actor.get("class_name") or not task_cls or actor["class_name"] != task_cls:
        return False, uid, "Нет доступа к заданиям другого класса"

    task_author = task.get("user_id")
    try:
        author_uid = int(task_author) if task_author is not None else 0
    except (TypeError, ValueError):
        author_uid = 0

    if author_uid <= 0 or author_uid != uid:
        author_nick = task.get("author_nick") or (f"ID {author_uid}" if author_uid > 0 else "Администратор")
        return False, uid, f"{action_verb} задание может только автор, староста класса или админ ({author_nick})"
    return True, uid, ""


def update_task(task_id: int, subject: str, description: str, due_date: str, user_id: Optional[int] = None, editor_name: Optional[str] = None) -> tuple[bool, str]:
    client = get_supabase_client()
    if not client:
        return False, "Database client unavailable"

    task = get_task_by_id(task_id)
    if not task:
        return False, "Задание не найдено"

    allowed, uid, err_msg = _authorize_task_actor(task, user_id, "Изменять")
    if not allowed:
        return False, err_msg

    import datetime
    now_str = datetime.datetime.now().strftime("%Y-%m-%d %H:%M")
    clean_editor_name = editor_name or task.get("author_name") or task.get("author_nick") or "Редактор"

    try:
        payload = {
            "subject": subject,
            "description": description,
            "due_date": due_date,
            "last_edited_by": uid,
            "last_edited_by_name": clean_editor_name,
            "last_edited_at": now_str
        }
        try:
            client.table("tasks").update(payload).eq("id", task_id).execute()
        except Exception:
            # Fallback if audit columns aren't in Supabase schema cache yet
            client.table("tasks").update({
                "subject": subject,
                "description": description,
                "due_date": due_date
            }).eq("id", task_id).execute()
        invalidate_feed_cache()
        return True, "Задание успешно обновлено"
    except Exception as e:
        logger.error(f"Error in Supabase update_task: {e}")
        return False, "Не удалось обновить задание"

def delete_task(task_id: int, user_id: Optional[int] = None) -> tuple[bool, str]:
    client = get_supabase_client()
    if not client:
        return False, "Database client unavailable"

    task = get_task_by_id(task_id)
    if not task:
        try:
            uid_chk = int(user_id or 0)
        except (TypeError, ValueError):
            uid_chk = 0
        if uid_chk <= 0:
            return False, "Требуется авторизация пользователя"
        return True, "Задание уже удалено"

    allowed, _, err_msg = _authorize_task_actor(task, user_id, "Удалять")
    if not allowed:
        return False, err_msg

    try:
        # Сначала очищаем связанные записи
        try:
            client.table("task_materials").delete().eq("task_id", task_id).execute()
            client.table("user_completions").delete().eq("task_id", task_id).execute()
        except Exception as sub_err:
            logger.warning(f"Cleanup sub-tables warning: {sub_err}")

        client.table("tasks").delete().eq("id", task_id).execute()
        invalidate_feed_cache()
        with _CACHE_LOCK:
            for entry in _COMPLETIONS_CACHE.values():
                entry["ids"].discard(task_id)
        return True, "Задание удалено"
    except Exception as e:
        logger.error(f"Error in Supabase delete_task: {e}")
        return False, "Не удалось удалить задание"

def delete_material(material_id: int, user_id: Optional[int] = None) -> bool:
    client = get_supabase_client()
    if not client:
        return False

    try:
        uid = int(user_id or 0)
    except (TypeError, ValueError):
        uid = 0
    if uid <= 0:
        logger.warning(f"Unauthenticated material deletion attempt for material {material_id}")
        return False

    try:
        mat = get_material_by_id(material_id)
        if not mat:
            return False
        cap = str(mat.get("caption") or "")
        if cap.startswith(_INTERNAL_MATERIAL_PREFIXES) or cap.startswith("[COMMENT]"):
            logger.warning(f"Protected row deletion attempt (material {material_id}) by user {uid}")
            return False

        actor = get_user(uid) or {"id": uid, "role": "student", "class_name": None, "is_verified": False}
        task = get_task_by_id(int(mat.get("task_id") or 0))
        task_cls = normalize_class_name(task.get("class_name"), default="") if isinstance(task, dict) else ""
        if not is_staff_for_class(actor, task_cls):
            if not actor.get("is_verified") or not actor.get("class_name") or not task_cls or actor["class_name"] != task_cls:
                logger.warning(f"Cross-class material deletion attempt ({material_id}) by user {uid}")
                return False
            uploader_id = int(mat.get("uploader_id") or 0)
            if uploader_id != uid:
                task_author = int(task.get("user_id") or 0) if isinstance(task, dict) else 0
                if task_author <= 0 or task_author != uid:
                    logger.warning(f"Unauthorized material deletion attempt ({material_id}) by user {uid}")
                    return False

        client.table("task_materials").delete().eq("id", material_id).execute()
        invalidate_feed_cache()
        return True
    except Exception as e:
        logger.error(f"Error in Supabase delete_material: {e}")
        return False

def add_material(task_id: int, file_id: str, caption: str, uploader_id: int) -> bool:
    return add_materials_batch(task_id, [{"file_id": file_id, "caption": caption}], uploader_id)

def add_materials_batch(task_id: int, items: List[Dict[str, str]], uploader_id: int) -> Any:
    if not items:
        return []
    client = get_supabase_client()
    if not client:
        return False

    try:
        _ensure_user_exists(uploader_id)
        rows = [
            {
                "task_id": task_id,
                "file_id": item["file_id"],
                "caption": item.get("caption", ""),
                "uploader_id": uploader_id
            }
            for item in items
        ]
        res = client.table("task_materials").insert(rows).execute()
        invalidate_feed_cache()
        created_ids = [r["id"] for r in (res.data or []) if "id" in r]
        return created_ids if created_ids else True
    except Exception as e:
        logger.error(f"Error in Supabase add_materials_batch: {e}")
        return False

def get_materials_for_task(task_id: int) -> List[Dict[str, Any]]:
    batch = get_materials_for_tasks_batch([task_id])
    return batch.get(task_id, [])

def build_material_item(
    mat_id: int,
    task_id: int,
    caption: str,
    uploader_id: Any,
    uploader_nick: str,
    uploader_name: str,
    file_id: str = "",
) -> Dict[str, Any]:
    """Формирует нормализованный словарь материала (ссылка, документ или фото) без дублирования логики."""
    cap = caption or ""
    if cap.startswith("[LINK]"):
        raw = cap[6:]
        link_url, link_title = raw.split("::", 1) if "::" in raw else (raw, "")
        link_url = link_url.strip()
        link_title = link_title.strip() or link_url
        return {
            "id": mat_id,
            "task_id": task_id,
            "type": "link",
            "url": link_url,
            "title": link_title,
            "caption": link_title,
            "file_id": link_url,
            "uploader_id": uploader_id,
            "uploader_nick": uploader_nick,
            "uploader_name": uploader_name,
        }
    if file_id.startswith(("http://", "https://")):
        title = cap.strip() or file_id
        return {
            "id": mat_id,
            "task_id": task_id,
            "type": "link",
            "url": file_id,
            "title": title,
            "caption": title,
            "file_id": file_id,
            "uploader_id": uploader_id,
            "uploader_nick": uploader_nick,
            "uploader_name": uploader_name,
        }
    if cap.startswith("[FILE]"):
        raw_f = cap[6:]
        f_size = 0
        if "::" in raw_f:
            fname, size_str = raw_f.rsplit("::", 1)
            try:
                f_size = max(0, int(size_str.strip()))
            except ValueError:
                fname = raw_f
        else:
            fname = raw_f
        fname = fname.strip() or f"file_{mat_id}"
        return {
            "id": mat_id,
            "task_id": task_id,
            "type": "file",
            "file_id": f"/api/materials/{mat_id}",
            "url": f"/api/materials/{mat_id}",
            "download_url": f"/api/materials/{mat_id}/download",
            "filename": fname,
            "title": fname,
            "caption": fname,
            "size": f_size,
            "uploader_id": uploader_id,
            "uploader_nick": uploader_nick,
            "uploader_name": uploader_name,
        }
    return {
        "id": mat_id,
        "task_id": task_id,
        "type": "image",
        "file_id": f"/api/materials/{mat_id}",
        "url": f"/api/materials/{mat_id}",
        "caption": cap,
        "uploader_id": uploader_id,
        "uploader_nick": uploader_nick,
        "uploader_name": uploader_name,
    }

def get_materials_and_comments_batch(task_ids: List[int]) -> Tuple[Dict[int, List[Dict[str, Any]]], Dict[int, int]]:
    """Одним запросом получает материалы и счётчики комментариев для списка заданий."""
    if not task_ids:
        return {}, {}
    now = time.monotonic()
    with _CACHE_LOCK:
        for feed in _TASKS_FEED_CACHE.values():
            if feed and (now - feed["ts"] < FEED_CACHE_TTL) and all(tid in feed["materials"] for tid in task_ids):
                return (
                    {tid: list(feed["materials"].get(tid, [])) for tid in task_ids},
                    {tid: feed["comments_count"].get(tid, 0) for tid in task_ids},
                )

    client = get_supabase_client()
    if not client:
        return {tid: [] for tid in task_ids}, {tid: 0 for tid in task_ids}

    try:
        # Быстрый пакетный запрос БЕЗ огромного base64 file_id!
        res = client.table("task_materials").select(
            "id, task_id, caption, uploader_id, users(telegram_nick, full_name)"
        ).in_("task_id", task_ids).order("id").execute()

        materials: Dict[int, List[Dict[str, Any]]] = {tid: [] for tid in task_ids}
        comment_counts: Dict[int, int] = {tid: 0 for tid in task_ids}

        for row in (res.data or []):
            t_id = row["task_id"]
            caption = row.get("caption") or ""

            if caption.startswith("[COMMENT]"):
                comment_counts[t_id] = comment_counts.get(t_id, 0) + 1
                continue
            if caption.startswith(_INTERNAL_MATERIAL_PREFIXES):
                continue

            u_info = row.get("users") or {}
            mat_item = build_material_item(
                mat_id=row["id"],
                task_id=t_id,
                caption=caption,
                uploader_id=row["uploader_id"],
                uploader_nick=u_info.get("telegram_nick") or f"@ученик_{row['uploader_id']}",
                uploader_name=u_info.get("full_name") or "",
            )
            materials.setdefault(t_id, []).append(mat_item)
        return materials, comment_counts
    except Exception as e:
        logger.error(f"Error in Supabase get_materials_and_comments_batch: {e}")
        return {tid: [] for tid in task_ids}, {tid: 0 for tid in task_ids}

def get_materials_for_tasks_batch(task_ids: List[int]) -> Dict[int, List[Dict[str, Any]]]:
    materials, _ = get_materials_and_comments_batch(task_ids)
    return materials

def get_material_by_id(material_id: int) -> Optional[Dict[str, Any]]:
    client = get_supabase_client()
    if not client:
        return None
    try:
        res = client.table("task_materials").select("id, task_id, file_id, caption, uploader_id").eq("id", material_id).limit(1).execute()
        if res.data and len(res.data) > 0:
            return res.data[0]
        return None
    except Exception as e:
        logger.error(f"Error in Supabase get_material_by_id: {e}")
        return None

# ─────────────────────────────────────────────────────────────
# USER NOTIFICATION PREFERENCES
# Table: user_notification_prefs (user_id BIGINT PK, notify_08 BOOL, notify_16 BOOL, notify_18 BOOL)
# ─────────────────────────────────────────────────────────────

def normalize_time_str(val: Any) -> Optional[str]:
    """Приводит строку времени к стандартному формату HH:MM."""
    if val is None:
        return None
    s = str(val).strip().replace(".", ":")
    if not s:
        return None
    if ":" in s:
        parts = s.split(":")
        if len(parts) == 2 and parts[0].isdigit() and parts[1].isdigit():
            h, m = int(parts[0]), int(parts[1])
            if 0 <= h <= 23 and 0 <= m <= 59:
                return f"{h:02d}:{m:02d}"
    elif s.isdigit():
        h = int(s)
        if 0 <= h <= 23:
            return f"{h:02d}:00"
    return None

def parse_custom_times(custom_time_raw: Any) -> List[str]:
    """Парсит строку или список произвольных времён в отсортированный уникальный список ['07:00', '19:30']."""
    if not custom_time_raw:
        return []
    if isinstance(custom_time_raw, list):
        raw_items = custom_time_raw
    else:
        raw_items = str(custom_time_raw).split(",")
    res: List[str] = []
    for item in raw_items:
        norm = normalize_time_str(item)
        if norm and norm not in res:
            res.append(norm)
    return sorted(res)

_DEFAULT_PREFS = {
    "notify_08": False,
    "notify_16": False,
    "notify_18": True,
    "notify_weekly": False,
    "notify_today": True,
    "notify_tomorrow": True,
    "notify_2days": True,
    "notify_overdue": True,
    "notify_custom": False,
    "custom_time": "",
    "custom_times": [],
}

def get_notification_prefs(user_id: int) -> Optional[Dict[str, Any]]:
    """Return notification preferences for a user from Supabase. Returns None if table/connection fails."""
    client = get_supabase_client()
    if not client:
        return None
    try:
        res = client.table("user_notification_prefs").select("*").eq("user_id", user_id).limit(1).execute()
        if res.data and len(res.data) > 0:
            row = res.data[0]
            raw_custom = str(row.get("custom_time", "") or "")
            c_times = parse_custom_times(raw_custom)
            return {
                "notify_08": False,
                "notify_16": False,
                "notify_18": bool(row.get("notify_18", True)),
                "notify_weekly": False,
                "notify_today": bool(row.get("notify_today", True)),
                "notify_tomorrow": bool(row.get("notify_tomorrow", True)),
                "notify_2days": bool(row.get("notify_2days", True)),
                "notify_overdue": bool(row.get("notify_overdue", True)),
                "notify_custom": bool(row.get("notify_custom", False)) if "notify_custom" in row else bool(c_times),
                "custom_time": ", ".join(c_times),
                "custom_times": c_times,
            }
        return _DEFAULT_PREFS.copy()
    except Exception as e:
        logger.warning(f"Supabase user_notification_prefs unavailable ({e}), using SQLite fallback")
        return None

def upsert_notification_prefs(
    user_id: int,
    notify_08: bool = False,
    notify_16: bool = False,
    notify_18: bool = True,
    notify_2days: bool = True,
    notify_weekly: bool = False,
    notify_today: bool = True,
    notify_tomorrow: bool = True,
    notify_overdue: bool = True,
    notify_custom: bool = False,
    custom_time: Any = "",
    custom_times: Optional[List[str]] = None
) -> bool:
    """Save/update notification preferences for a user in Supabase."""
    client = get_supabase_client()
    if not client:
        return False

    if custom_times is not None:
        c_times = parse_custom_times(custom_times)
    else:
        c_times = parse_custom_times(custom_time)
    formatted_custom = ", ".join(c_times)
    has_custom = notify_custom if c_times else False

    # 1. Попытка записать со всеми новыми полями включая custom_time
    try:
        client.table("user_notification_prefs").upsert({
            "user_id": user_id,
            "notify_08": notify_08,
            "notify_16": notify_16,
            "notify_18": notify_18,
            "notify_2days": notify_2days,
            "notify_weekly": notify_weekly,
            "notify_today": notify_today,
            "notify_tomorrow": notify_tomorrow,
            "notify_overdue": notify_overdue,
            "notify_custom": has_custom,
            "custom_time": formatted_custom,
        }, on_conflict="user_id").execute()
        return True
    except Exception:
        # 2. Фолбэк без custom_time
        try:
            client.table("user_notification_prefs").upsert({
                "user_id": user_id,
                "notify_08": notify_08,
                "notify_16": notify_16,
                "notify_18": notify_18,
                "notify_2days": notify_2days,
                "notify_weekly": notify_weekly,
                "notify_today": notify_today,
                "notify_tomorrow": notify_tomorrow,
                "notify_overdue": notify_overdue,
            }, on_conflict="user_id").execute()
            return True
        except Exception:
            # 3. Фолбэк на базовую схему
            try:
                client.table("user_notification_prefs").upsert({
                    "user_id": user_id,
                    "notify_08": notify_08,
                    "notify_16": notify_16,
                    "notify_18": notify_18,
                    "notify_2days": notify_2days,
                    "notify_weekly": notify_weekly,
                }, on_conflict="user_id").execute()
                return True
            except Exception:
                try:
                    client.table("user_notification_prefs").upsert({
                        "user_id": user_id,
                        "notify_08": notify_08,
                        "notify_16": notify_16,
                        "notify_18": notify_18,
                    }, on_conflict="user_id").execute()
                    return True
                except Exception as e2:
                    logger.warning(f"Supabase upsert_notification_prefs failed ({e2}), using SQLite fallback")
                    return False

# ─────────────────────────────────────────────────────────────
# LEADERBOARD / АКТИВНЫЕ РЕДАКТОРЫ (КЭШИРОВАНИЕ НА 4 ЧАСА)
# ─────────────────────────────────────────────────────────────

import time

# Кэширование таблицы лидеров в памяти на 4 часа (14400 секунд)
# Резко сокращает обращения к Supabase и устраняет лаги / задержки для пользователей
_LEADERBOARD_CACHE: Dict[str, Dict[str, Any]] = {}
LEADERBOARD_CACHE_TTL = 4 * 3600  # 4 часа

def get_leaderboard(class_name: Optional[str] = None, force_refresh: bool = False) -> List[Dict[str, Any]]:
    """
    Calculates class-isolated leaderboard of most active contributors / editors:
    - Added tasks: +5 pts
    - Uploaded materials (photos/files): +3 pts
    - Completed tasks: +1 pt
    """
    norm_cls = normalize_class_name(class_name, default="")
    if not norm_cls:
        return []
    now = time.time()
    cached = _LEADERBOARD_CACHE.get(norm_cls)
    if not force_refresh and cached and (now - cached.get("timestamp", 0) < LEADERBOARD_CACHE_TTL):
        return cached.get("data", [])

    client = get_supabase_client()
    if not client:
        return cached.get("data", []) if cached else []
    try:
        from collections import Counter

        def _q_users():
            try:
                return client.table("users").select("id, telegram_nick, full_name, role, class_name, is_verified").eq("class_name", norm_cls).eq("is_verified", True).execute()
            except Exception as col_err:
                if _is_missing_schema_error(col_err):
                    return client.table("users").select("id, telegram_nick, full_name, role, class_name").eq("class_name", norm_cls).execute()
                raise

        def _q_tasks():
            return client.table("tasks").select("id, user_id, class_name").eq("class_name", norm_cls).execute()

        with ThreadPoolExecutor(max_workers=4) as pool:
            f_users = pool.submit(_q_users)
            f_tasks = pool.submit(_q_tasks)
            f_mats = pool.submit(lambda: client.table("task_materials").select("task_id, uploader_id, caption").execute())
            f_comps = pool.submit(lambda: client.table("user_completions").select("task_id, user_id").execute())
            users_res = f_users.result()
            tasks_res = f_tasks.result()
            materials_res = f_mats.result()
            comps_res = f_comps.result()

        users_map: Dict[int, Dict[str, Any]] = {}
        verified_uids: Set[int] = set()
        for raw_u in (users_res.data or []):
            u = _normalize_user_record(raw_u)
            if not u or not u.get("id"):
                continue
            if u.get("class_name") != norm_cls:
                continue
            uid = int(u["id"])
            if is_excluded_analytics_identity(uid, u.get("telegram_nick"), u.get("role")):
                # Не фильтруем админов, если они реально участвуют в своём классе, но тестовых убираем
                if uid in (12345, 999999999, 1087968824):
                    continue
            if u.get("is_verified"):
                verified_uids.add(uid)
                users_map[uid] = u

        class_tasks = []
        class_task_ids: Set[int] = set()
        for t in (tasks_res.data or []):
            t_cls = normalize_class_name(t.get("class_name"), default="")
            if t_cls and t_cls == norm_cls:
                class_tasks.append(t)
                if t.get("id") is not None:
                    class_task_ids.add(int(t["id"]))

        t_counts = Counter(
            int(t["user_id"]) for t in class_tasks
            if t.get("user_id") and int(t["user_id"]) in verified_uids
        )
        m_counts = Counter(
            int(m["uploader_id"]) for m in (materials_res.data or [])
            if m.get("uploader_id")
            and m.get("task_id") is not None
            and int(m["task_id"]) in class_task_ids
            and int(m["uploader_id"]) in verified_uids
            and not str(m.get("caption") or "").startswith(("[COMMENT]", "[COMMENT_MEDIA]", "[ANALYTICS", "[FEEDBACK", "[READ_STATE"))
        )
        c_counts = Counter(
            int(c["user_id"]) for c in (comps_res.data or [])
            if c.get("user_id")
            and c.get("task_id") is not None
            and int(c["task_id"]) in class_task_ids
            and int(c["user_id"]) in verified_uids
        )

        all_ids = set(users_map.keys()) | set(t_counts.keys()) | set(m_counts.keys()) | set(c_counts.keys())
        leaderboard = []

        for uid in all_ids:
            u = users_map.get(uid, {})
            name = u.get("full_name") or u.get("telegram_nick") or f"Ученик #{uid}"
            nick = u.get("telegram_nick") or ""
            t_cnt = t_counts.get(uid, 0)
            m_cnt = m_counts.get(uid, 0)
            c_cnt = c_counts.get(uid, 0)
            score = (t_cnt * 5) + (m_cnt * 3) + (c_cnt * 1)
            if score > 0:
                leaderboard.append({
                    "user_id": uid,
                    "name": name,
                    "nick": nick,
                    "tasks": t_cnt,
                    "materials": m_cnt,
                    "completions": c_cnt,
                    "score": score
                })

        leaderboard.sort(key=lambda x: (x["score"], x["tasks"], x["materials"]), reverse=True)

        for idx, item in enumerate(leaderboard, 1):
            item["rank"] = idx
            if idx == 1:
                item["badge"] = "Главный редактор"
            elif idx == 2:
                item["badge"] = "Супер-активист"
            elif idx == 3:
                item["badge"] = "Мастер конспектов"
            elif item["score"] >= 15:
                item["badge"] = "Архивариус"
            elif item["score"] >= 5:
                item["badge"] = "Редактор"
            else:
                item["badge"] = "Ученик"

        _LEADERBOARD_CACHE[norm_cls] = {
            "timestamp": now,
            "data": leaderboard
        }
        return leaderboard
    except Exception as e:
        logger.error(f"Error calculating Supabase leaderboard: {e}")
        return cached.get("data", []) if cached else []

# ─────────────────────────────────────────────────────────────
# АВТООЧИСТКА УСТАРЕВШИХ ЗАДАНИЙ (> 30 ДНЕЙ / ЗА МЕСЯЦ)
# ─────────────────────────────────────────────────────────────

def cleanup_old_tasks(days: int = 30) -> int:
    """
    Полная очистка всех заданий, которым уже за месяц (по умолчанию старше 30 дней).
    Удаляет связанные записи в task_materials и user_completions, затем сами задания.
    Возвращает количество удаленных заданий.
    """
    client = get_supabase_client()
    if not client:
        return 0
    try:
        import datetime as _dt
        cutoff_date = (_dt.date.today() - _dt.timedelta(days=days)).isoformat()
        # Поиск заданий с дедлайном старше 30 дней
        res = client.table("tasks").select("id").lt("due_date", cutoff_date).execute()
        old_tasks = res.data or []
        if not old_tasks:
            return 0

        old_task_ids = [t["id"] for t in old_tasks if "id" in t]
        if not old_task_ids:
            return 0

        # 1. Удаляем прикрепленные материалы и отметки выполнения
        try:
            client.table("task_materials").delete().in_("task_id", old_task_ids).execute()
        except Exception as m_err:
            logger.warning(f"Warning cleaning old task_materials: {m_err}")

        try:
            client.table("user_completions").delete().in_("task_id", old_task_ids).execute()
        except Exception as c_err:
            logger.warning(f"Warning cleaning old user_completions: {c_err}")

        # 2. Удаляем сами задания
        del_res = client.table("tasks").delete().in_("id", old_task_ids).execute()
        deleted_count = len(del_res.data or []) if del_res.data else len(old_task_ids)
        logger.info(f"🧹 Supabase: успешно очищено {deleted_count} заданий старше {days} дней (дедлайн до {cutoff_date})")

        # Сбрасываем кэш рейтинга и ленты
        global _LEADERBOARD_CACHE
        _LEADERBOARD_CACHE.clear()
        with _CACHE_LOCK:
            _TASKS_FEED_CACHE.clear()
            _COMPLETIONS_CACHE.clear()

        return deleted_count
    except Exception as e:
        logger.error(f"Error in Supabase cleanup_old_tasks: {e}")
        return 0

# ─────────────────────────────────────────────────────────────
# ГРУППОВЫЕ ЧАТЫ (GROUP CHATS) И ПОИСК ЗАДАНИЙ ДЛЯ КЛАССА
# ─────────────────────────────────────────────────────────────

def _normalize_optional_group_class(class_name: Optional[str]) -> Optional[str]:
    """Нормализует класс группы, сохраняя None для ещё не привязанных чатов."""
    if class_name is None or not str(class_name).strip():
        return None
    norm = normalize_class_name(class_name, default="")
    return norm or None


def upsert_group_chat(chat_id: int, title: str = "", chat_type: str = "group", added_by: Optional[int] = None, is_active: int = 1, remind_time: str = "18:00", class_name: Optional[str] = None) -> bool:
    """Сохраняет или обновляет информацию о групповом чате класса."""
    client = get_supabase_client()
    if not client:
        return False
    try:
        norm_cls = _normalize_optional_group_class(class_name)
        data = {
            "chat_id": chat_id,
            "title": title or "Групповой чат",
            "chat_type": chat_type,
            "class_name": norm_cls,
            "is_active": is_active,
            "remind_time": remind_time,
            "updated_at": datetime.now(timezone.utc).isoformat()
        }
        if added_by is not None:
            data["added_by"] = added_by
        client.table("group_chats").upsert(data, on_conflict="chat_id").execute()
        return True
    except Exception as e:
        logger.error(f"Error in Supabase upsert_group_chat: {e}")
        return False

def get_group_chat(chat_id: int) -> Optional[Dict[str, Any]]:
    """Возвращает информацию о групповом чате."""
    client = get_supabase_client()
    if not client:
        return None
    try:
        res = client.table("group_chats").select("*").eq("chat_id", chat_id).execute()
        if res.data and len(res.data) > 0:
            row = dict(res.data[0])
            row["class_name"] = _normalize_optional_group_class(row.get("class_name"))
            return row
        return None
    except Exception as e:
        logger.error(f"Error in Supabase get_group_chat: {e}")
        return None

def get_active_group_chats() -> List[Dict[str, Any]]:
    """Возвращает список всех активных привязанных групповых чатов для отправки напоминаний."""
    client = get_supabase_client()
    if not client:
        return []
    try:
        res = client.table("group_chats").select("*").eq("is_active", 1).execute()
        out = []
        for row in (res.data or []):
            r = dict(row)
            norm_cls = _normalize_optional_group_class(r.get("class_name"))
            if not norm_cls:
                continue
            r["class_name"] = norm_cls
            out.append(r)
        return out
    except Exception as e:
        logger.error(f"Error in Supabase get_active_group_chats: {e}")
        return []

def set_group_reminder(chat_id: int, is_active: bool, remind_time: Optional[str] = None) -> bool:
    """Включает/выключает напоминания в группе или меняет время отправки."""
    client = get_supabase_client()
    if not client:
        return False
    try:
        data = {
            "is_active": 1 if is_active else 0,
            "updated_at": datetime.now(timezone.utc).isoformat()
        }
        if remind_time:
            data["remind_time"] = remind_time
        client.table("group_chats").update(data).eq("chat_id", chat_id).execute()
        return True
    except Exception as e:
        logger.error(f"Error in Supabase set_group_reminder: {e}")
        return False

def get_all_subjects(class_name: Optional[str] = None) -> List[str]:
    """Возвращает список всех уникальных предметов класса из базы данных."""
    norm_cls = normalize_class_name(class_name, default="")
    if not norm_cls:
        return []
    client = get_supabase_client()
    if not client:
        return []
    try:
        res = client.table("tasks").select("subject, class_name").eq("class_name", norm_cls).execute()
        rows = res.data or []
        subjects = sorted(list({
            r["subject"].strip()
            for r in rows
            if r.get("subject") and normalize_class_name(r.get("class_name"), default="") == norm_cls
        }))
        return subjects
    except Exception as e:
        logger.error(f"Error in Supabase get_all_subjects: {e}")
        return []

def get_class_tasks_for_date(
    date_str: str,
    class_name: Optional[str] = None,
    subject: Any = None
) -> List[Dict[str, Any]]:
    """Возвращает все домашние задания класса на конкретную дату с прикрепленными материалами."""
    norm_cls = normalize_class_name(class_name, default="")
    if not norm_cls:
        return []
    client = get_supabase_client()
    if not client:
        return []
    try:
        query = (
            client.table("tasks")
            .select("*, users!tasks_user_id_fkey(telegram_nick, full_name, role)")
            .eq("due_date", date_str)
            .eq("class_name", norm_cls)
        )

        res = query.order("subject").order("id").execute()
        rows = [
            r for r in (res.data or [])
            if normalize_class_name(r.get("class_name"), default="") == norm_cls
        ]

        # Фильтрация по предмету (поддерживает строку или список родственных предметов)
        if subject:
            if isinstance(subject, str):
                target_subjs = [subject.strip().lower()]
            else:
                target_subjs = [str(s).strip().lower() for s in subject if s and str(s).strip()]

            filtered_rows = []
            for r in rows:
                r_subj = (r.get("subject") or "").strip().lower()
                r_desc = (r.get("description") or "").strip().lower()
                if any(ts in r_subj or (len(ts) >= 4 and ts in r_desc) for ts in target_subjs):
                    filtered_rows.append(r)
            rows = filtered_rows

        tasks = []
        for row in rows:
            u_info = row.get("users") or {}
            author_nick = u_info.get("telegram_nick") or f"@ученик_{row.get('user_id')}"
            author_name = u_info.get("full_name") or ""
            tasks.append({
                "id": row["id"],
                "user_id": row.get("user_id"),
                "subject": row.get("subject"),
                "description": row.get("description"),
                "due_date": str(row.get("due_date")),
                "last_edited_by": row.get("last_edited_by"),
                "last_edited_by_name": row.get("last_edited_by_name"),
                "last_edited_at": row.get("last_edited_at"),
                "author_nick": author_nick,
                "author_name": author_name,
                "role": u_info.get("role", "student"),
                "class_name": norm_cls
            })
        task_ids = [t["id"] for t in tasks]
        materials_batch = get_materials_for_tasks_batch(task_ids)
        for t in tasks:
            t["materials"] = materials_batch.get(t["id"], [])
        return tasks
    except Exception as e:
        logger.error(f"Error in Supabase get_class_tasks_for_date: {e}")
        return []

def get_upcoming_tasks_for_subject(
    subject_query: Any,
    start_date_str: str,
    class_name: Optional[str] = None,
    limit: int = 5
) -> List[Dict[str, Any]]:
    """Возвращает ближайшие задания по предмету (или списку предметов) начиная со start_date_str."""
    norm_cls = normalize_class_name(class_name, default="")
    if not norm_cls:
        return []
    client = get_supabase_client()
    if not client:
        return []
    try:
        query = (
            client.table("tasks")
            .select("*, users!tasks_user_id_fkey(telegram_nick, full_name, role)")
            .gte("due_date", start_date_str)
            .eq("class_name", norm_cls)
            .order("due_date")
            .order("id")
        )

        res = query.execute()
        rows = [
            r for r in (res.data or [])
            if normalize_class_name(r.get("class_name"), default="") == norm_cls
        ]

        if isinstance(subject_query, str):
            target_subjs = [subject_query.strip().lower()]
        else:
            target_subjs = [str(s).strip().lower() for s in subject_query if s and str(s).strip()]

        filtered_rows = []
        for r in rows:
            r_subj = (r.get("subject") or "").strip().lower()
            r_desc = (r.get("description") or "").strip().lower()
            if any(ts in r_subj or (len(ts) >= 4 and ts in r_desc) for ts in target_subjs):
                filtered_rows.append(r)

        rows = filtered_rows[:limit]
        tasks = []
        for row in rows:
            u_info = row.get("users") or {}
            author_nick = u_info.get("telegram_nick") or f"@ученик_{row.get('user_id')}"
            author_name = u_info.get("full_name") or ""
            tasks.append({
                "id": row["id"],
                "user_id": row.get("user_id"),
                "subject": row.get("subject"),
                "description": row.get("description"),
                "due_date": str(row.get("due_date")),
                "last_edited_by": row.get("last_edited_by"),
                "last_edited_by_name": row.get("last_edited_by_name"),
                "last_edited_at": row.get("last_edited_at"),
                "author_nick": author_nick,
                "author_name": author_name,
                "role": u_info.get("role", "student"),
                "class_name": norm_cls
            })
        task_ids = [t["id"] for t in tasks]
        materials_batch = get_materials_for_tasks_batch(task_ids)
        for t in tasks:
            t["materials"] = materials_batch.get(t["id"], [])
        return tasks
    except Exception as e:
        logger.error(f"Error in Supabase get_upcoming_tasks_for_subject: {e}")
        return []

# ─────────────────────────────────────────────────────────────
# КОММЕНТАРИИ К ДОМАШНИМ ЗАДАНИЯМ (TASK COMMENTS)
# ─────────────────────────────────────────────────────────────

def add_task_comment(task_id: int, user_id: int, text: str, author_name: Optional[str] = None, author_nick: Optional[str] = None) -> Optional[Dict[str, Any]]:
    client = get_supabase_client()
    if not client:
        return None
    try:
        from datetime import datetime as _dt, timezone as _tz
        now_iso = _dt.now(_tz.utc).isoformat()
        payload = {
            "text": text.strip(),
            "author_name": (author_name or "").strip(),
            "author_nick": (author_nick or "").strip(),
            "created_at": now_iso
        }
        caption = f"[COMMENT]{json.dumps(payload, ensure_ascii=False)}"
        row = {
            "task_id": task_id,
            "file_id": "comment",
            "caption": caption,
            "uploader_id": user_id
        }
        res = client.table("task_materials").insert(row).execute()
        if res.data and len(res.data) > 0:
            invalidate_feed_cache()
            inserted = res.data[0]
            c_id = inserted["id"]
            return {
                "id": c_id,
                "task_id": task_id,
                "user_id": user_id,
                "text": text.strip(),
                "author_name": author_name or "",
                "author_nick": author_nick or f"@{user_id}",
                "author_role": "student",
                "created_at": now_iso
            }
        return None
    except Exception as e:
        logger.error(f"Error in Supabase add_task_comment: {e}")
        return None

def get_task_comments(task_id: int) -> List[Dict[str, Any]]:
    client = get_supabase_client()
    if not client:
        return []
    try:
        res = client.table("task_materials").select(
            "id, task_id, caption, uploader_id, created_at, users(telegram_nick, full_name, role)"
        ).eq("task_id", task_id).ilike("caption", "[COMMENT]%").order("id").execute()

        comments = []
        for r in (res.data or []):
            caption = r.get("caption") or ""
            raw_json = caption[9:]  # remove "[COMMENT]"
            try:
                data = json.loads(raw_json)
            except Exception:
                data = {"text": raw_json}

            u_info = r.get("users") or {}
            c_nick = u_info.get("telegram_nick") or data.get("author_nick") or f"@ученик_{r['uploader_id']}"
            c_name = u_info.get("full_name") or data.get("author_name") or "Ученик"
            c_role = u_info.get("role") or "student"
            c_time = data.get("created_at") or r.get("created_at") or ""

            comments.append({
                "id": r["id"],
                "task_id": r["task_id"],
                "user_id": r["uploader_id"],
                "text": data.get("text", ""),
                "author_name": c_name,
                "author_nick": c_nick,
                "author_role": c_role,
                "created_at": c_time
            })
        return comments
    except Exception as e:
        logger.error(f"Error in Supabase get_task_comments: {e}")
        return []

def get_comments_count_batch(task_ids: List[int]) -> Dict[int, int]:
    if not task_ids:
        return {}
    client = get_supabase_client()
    if not client:
        return {tid: 0 for tid in task_ids}
    try:
        res = client.table("task_materials").select(
            "id, task_id, caption"
        ).in_("task_id", task_ids).ilike("caption", "[COMMENT]%").execute()

        counts = {tid: 0 for tid in task_ids}
        for r in (res.data or []):
            t_id = r.get("task_id")
            if t_id in counts:
                counts[t_id] += 1
        return counts
    except Exception as e:
        logger.error(f"Error in Supabase get_comments_count_batch: {e}")
        return {tid: 0 for tid in task_ids}

def delete_task_comment(comment_id: Any, user_id: int = 0) -> bool:
    client = get_supabase_client()
    if not client:
        return False
    try:
        if isinstance(comment_id, dict):
            comment_id = comment_id.get("id", 0)
        comment_id = int(comment_id)
        uid = int(user_id or 0)
        if comment_id <= 0 or uid <= 0:
            logger.warning(f"Unauthenticated comment deletion attempt (comment={comment_id}, user={uid})")
            return False

        chk = client.table("task_materials").select("id, task_id, caption, uploader_id").eq("id", comment_id).limit(1).execute()
        if not chk.data:
            return False
        row = chk.data[0]
        if not str(row.get("caption") or "").startswith("[COMMENT]"):
            logger.warning(f"Blocked non-comment row deletion via comments API (id={comment_id}, user={uid})")
            return False

        actor = get_user(uid) or {"id": uid, "role": "student", "class_name": None, "is_verified": False}
        t_row = get_task_by_id(int(row.get("task_id") or 0))
        task_cls = normalize_class_name(t_row.get("class_name"), default="") if isinstance(t_row, dict) else ""
        if not is_staff_for_class(actor, task_cls):
            if not actor.get("is_verified") or not actor.get("class_name") or not task_cls or actor["class_name"] != task_cls:
                logger.warning(f"Cross-class comment deletion attempt by user {uid}")
                return False
            if int(row.get("uploader_id") or 0) != uid:
                logger.warning(f"Unauthorized comment deletion attempt by user {uid}")
                return False

        client.table("task_materials").delete().eq("id", comment_id).execute()
        invalidate_feed_cache()
        return True
    except Exception as e:
        logger.error(f"Error in Supabase delete_task_comment: {e}")
        return False


ANALYTICS_SNAPSHOT_CAPTION = "[ANALYTICS_SNAPSHOT]"
FEEDBACK_SNAPSHOT_CAPTION = "[FEEDBACK_SNAPSHOT]"
READ_STATE_SNAPSHOT_CAPTION = "[READ_STATE_SNAPSHOT]"
_SNAPSHOT_ROW_LOCK = threading.Lock()
_SNAPSHOT_ROW_IDS: Dict[str, Optional[int]] = {}


def _parse_iso_to_epoch(val: Optional[str]) -> float:
    if not val:
        return 0.0
    try:
        from datetime import datetime as _dt
        s = str(val).strip()
        if s.endswith("Z"):
            s = s[:-1] + "+00:00"
        return _dt.fromisoformat(s).timestamp()
    except Exception:
        return 0.0


def _load_material_json_row(caption: str) -> Optional[Dict[str, Any]]:
    """Загружает JSON-снимок служебной строки из task_materials (task_id IS NULL)."""
    client = get_supabase_client()
    if not client:
        return None
    try:
        res = (
            client.table("task_materials")
            .select("id, file_id")
            .eq("caption", caption)
            .is_("task_id", "null")
            .order("id", desc=True)
            .limit(1)
            .execute()
        )
        rows = res.data or []
        if not rows:
            return None
        row = rows[0]
        with _SNAPSHOT_ROW_LOCK:
            _SNAPSHOT_ROW_IDS[caption] = int(row["id"])
        raw_json = row.get("file_id") or ""
        if not raw_json or not raw_json.startswith("{"):
            return None
        parsed = json.loads(raw_json)
        return parsed if isinstance(parsed, dict) else None
    except Exception as e:
        logger.warning(f"_load_material_json_row({caption}) note: {e}")
        return None


def _save_material_json_row(caption: str, raw_str: str) -> bool:
    """Атомарно обновляет или создаёт служебную JSON-строку в task_materials."""
    client = get_supabase_client()
    if not client:
        return False
    try:
        with _SNAPSHOT_ROW_LOCK:
            row_id = _SNAPSHOT_ROW_IDS.get(caption)

        if row_id:
            upd = client.table("task_materials").update({"file_id": raw_str}).eq("id", row_id).execute()
            if upd.data:
                return True

        existing = (
            client.table("task_materials")
            .select("id")
            .eq("caption", caption)
            .is_("task_id", "null")
            .order("id", desc=True)
            .limit(1)
            .execute()
        )
        if existing.data:
            found_id = int(existing.data[0]["id"])
            with _SNAPSHOT_ROW_LOCK:
                _SNAPSHOT_ROW_IDS[caption] = found_id
            client.table("task_materials").update({"file_id": raw_str}).eq("id", found_id).execute()
            return True

        ins = client.table("task_materials").insert({
            "task_id": None,
            "file_id": raw_str,
            "caption": caption,
            "uploader_id": None,
        }).execute()
        if ins.data:
            with _SNAPSHOT_ROW_LOCK:
                _SNAPSHOT_ROW_IDS[caption] = int(ins.data[0]["id"])
        return True
    except Exception as e:
        logger.warning(f"_save_material_json_row({caption}) note: {e}")
        return False


def _delete_material_json_row(caption: str) -> None:
    """Удаляет служебную JSON-строку из task_materials."""
    client = get_supabase_client()
    if not client:
        return
    try:
        client.table("task_materials").delete().eq("caption", caption).is_("task_id", "null").execute()
        with _SNAPSHOT_ROW_LOCK:
            _SNAPSHOT_ROW_IDS.pop(caption, None)
    except Exception as e:
        logger.warning(f"_delete_material_json_row({caption}) note: {e}")


_SB_ANALYTICS_TABLE_SUPPORTED: Optional[bool] = None
_SB_USERS_PRESENCE_SUPPORTED: Optional[bool] = None


def _is_missing_schema_error(err: Exception) -> bool:
    msg = str(err).lower()
    return any(tok in msg for tok in ("42p01", "42703", "pgrst204", "pgrst205", "does not exist", "could not find"))


def _norm_analytics_platform(val: Optional[str]) -> str:
    p = str(val or "Web").strip()
    low = p.lower()
    if low in ("tg", "tg_app", "tg app", "telegram", "webapp"):
        return "TG_APP"
    if low in ("tg_bot", "tg bot", "bot"):
        return "TG_BOT"
    if low == "pwa":
        return "PWA"
    if low == "web":
        return "Web"
    return p[:24] or "Web"


def _epoch_to_iso(ts: Optional[float] = None) -> str:
    val = float(ts) if ts and float(ts) > 0 else time.time()
    return datetime.fromtimestamp(val, tz=timezone.utc).isoformat()


def touch_user_presence_supabase(
    user_id: int,
    platform: str,
    telegram_nick: Optional[str] = None,
    full_name: Optional[str] = None,
    ts: Optional[float] = None,
) -> bool:
    """Throttled helper updating users.last_seen_at & users.last_platform in Supabase."""
    global _SB_USERS_PRESENCE_SUPPORTED
    try:
        uid = int(user_id or 0)
    except (TypeError, ValueError):
        return False
    if uid <= 0 or is_excluded_analytics_identity(user_id=uid, telegram_nick=telegram_nick):
        return False

    client = get_supabase_client()
    if not client:
        return False

    norm_plat = _norm_analytics_platform(platform)
    now_iso = _epoch_to_iso(ts)
    try:
        _ensure_user_exists(uid)
        u_info = get_user(uid) or {}
        if is_excluded_analytics_identity(
            user_id=uid,
            telegram_nick=telegram_nick or u_info.get("telegram_nick"),
            role=u_info.get("role"),
        ):
            return False

        if _SB_USERS_PRESENCE_SUPPORTED is not False:
            try:
                upd_data: Dict[str, Any] = {
                    "last_seen_at": now_iso,
                    "last_platform": norm_plat,
                    "updated_at": now_iso,
                }
                client.table("users").update(upd_data).eq("id", uid).execute()
                _SB_USERS_PRESENCE_SUPPORTED = True
                return True
            except Exception as col_err:
                if _is_missing_schema_error(col_err):
                    _SB_USERS_PRESENCE_SUPPORTED = False
                else:
                    raise

        client.table("users").update({"updated_at": now_iso}).eq("id", uid).execute()
        return True
    except Exception as e:
        logger.debug(f"touch_user_presence_supabase note: {e}")
        return False


def insert_analytics_events_supabase(events: List[Dict[str, Any]]) -> bool:
    """Batch inserts events into public.analytics_events (non-blocking schema-safe)."""
    global _SB_ANALYTICS_TABLE_SUPPORTED
    if _SB_ANALYTICS_TABLE_SUPPORTED is False or not events:
        return False
    client = get_supabase_client()
    if not client:
        return False

    rows: List[Dict[str, Any]] = []
    uids_seen: Set[int] = set()
    for ev in events:
        if not isinstance(ev, dict):
            continue
        try:
            uid = int(ev.get("user_id") or 0)
        except (TypeError, ValueError):
            uid = 0
        if uid <= 0 or is_excluded_analytics_identity(user_id=uid):
            continue
        u_info = get_user(uid) or {}
        if is_excluded_analytics_identity(
            user_id=uid,
            telegram_nick=u_info.get("telegram_nick"),
            role=u_info.get("role"),
        ):
            continue
        uids_seen.add(uid)
        ev_type = str(ev.get("type") or ev.get("event_type") or "click")[:24]
        ev_key = str(ev.get("key") or ev.get("action_key") or ev_type)[:100]
        label = str(ev.get("label") or ev_key)[:140]
        plat = _norm_analytics_platform(ev.get("platform"))
        chat_type = str(ev.get("chat_type") or "").strip()[:16] or None
        rows.append({
            "user_id": uid,
            "platform": plat,
            "event_type": ev_type,
            "action_key": ev_key,
            "label": label,
            "chat_type": chat_type,
            "created_at": _epoch_to_iso(ev.get("ts")),
        })

    if not rows:
        return True

    try:
        for uid in uids_seen:
            if uid not in _KNOWN_USERS:
                _ensure_user_exists(uid)
        client.table("analytics_events").insert(rows).execute()
        _SB_ANALYTICS_TABLE_SUPPORTED = True
        return True
    except Exception as e:
        if _is_missing_schema_error(e):
            _SB_ANALYTICS_TABLE_SUPPORTED = False
        logger.debug(f"insert_analytics_events_supabase note: {e}")
        return False


def _load_analytics_events_table_supabase(limit: int = 1500) -> List[Dict[str, Any]]:
    global _SB_ANALYTICS_TABLE_SUPPORTED
    if _SB_ANALYTICS_TABLE_SUPPORTED is False:
        return []
    client = get_supabase_client()
    if not client:
        return []
    try:
        res = (
            client.table("analytics_events")
            .select("id, user_id, platform, event_type, action_key, label, chat_type, created_at")
            .order("id", desc=True)
            .limit(int(limit))
            .execute()
        )
        _SB_ANALYTICS_TABLE_SUPPORTED = True
        out: List[Dict[str, Any]] = []
        for r in reversed(res.data or []):
            uid = int(r.get("user_id") or 0)
            if uid <= 0:
                continue
            out.append({
                "ts": _parse_iso_to_epoch(r.get("created_at")),
                "user_id": uid,
                "type": str(r.get("event_type") or "click")[:24],
                "key": str(r.get("action_key") or "")[:100],
                "label": str(r.get("label") or "")[:140],
                "platform": _norm_analytics_platform(r.get("platform")),
                "chat_type": str(r.get("chat_type") or "")[:16],
            })
        return out
    except Exception as e:
        if _is_missing_schema_error(e):
            _SB_ANALYTICS_TABLE_SUPPORTED = False
        logger.debug(f"_load_analytics_events_table_supabase note: {e}")
        return []


def load_analytics_snapshot_supabase() -> Tuple[Dict[int, Dict[str, Any]], Dict[str, Dict[str, Any]], List[Dict[str, Any]]]:
    """Загружает сохранённую аналитику из Supabase (таблица analytics_events + [ANALYTICS_SNAPSHOT] + presence в users)."""
    users_map: Dict[int, Dict[str, Any]] = {}
    actions_map: Dict[str, Dict[str, Any]] = {}
    log_events: List[Dict[str, Any]] = []
    data = _load_material_json_row(ANALYTICS_SNAPSHOT_CAPTION)
    if data:
        for u in data.get("users") or []:
            uid = int(u.get("user_id") or 0)
            if uid <= 0:
                continue
            users_map[uid] = {
                "user_id": uid,
                "name": str(u.get("name") or "")[:120],
                "nick": str(u.get("nick") or "")[:80],
                "platform": _norm_analytics_platform(u.get("platform")),
                "visits": int(u.get("visits") or 0),
                "clicks": int(u.get("clicks") or 0),
                "bot_calls": int(u.get("bot_calls") or 0),
                "last_seen": float(u.get("last_seen") or 0.0),
                "first_seen": float(u.get("first_seen") or 0.0),
                "last_action": str(u.get("last_action") or "")[:140],
                "explicit_offline": bool(u.get("explicit_offline")),
            }
        for a in data.get("actions") or []:
            k = str(a.get("key") or "")[:100]
            if not k:
                continue
            actions_map[k] = {
                "key": k,
                "label": str(a.get("label") or k)[:120],
                "clicks": int(a.get("clicks") or 0),
            }
        for ev in data.get("events") or []:
            uid = int(ev.get("user_id") or 0)
            if uid <= 0:
                continue
            log_events.append({
                "ts": float(ev.get("ts") or 0.0),
                "user_id": uid,
                "type": str(ev.get("type") or "click")[:24],
                "key": str(ev.get("key") or "")[:100],
                "label": str(ev.get("label") or "")[:140],
                "platform": _norm_analytics_platform(ev.get("platform")),
                "chat_type": str(ev.get("chat_type") or "")[:16],
            })

    # Подтягиваем реальные строки из public.analytics_events и объединяем без дублей
    table_events = _load_analytics_events_table_supabase(limit=1500)
    if table_events:
        seen = {
            (round(float(e.get("ts") or 0.0), 1), int(e.get("user_id") or 0), str(e.get("type") or ""), str(e.get("key") or ""))
            for e in log_events
        }
        for ev in table_events:
            sig = (round(float(ev.get("ts") or 0.0), 1), int(ev.get("user_id") or 0), str(ev.get("type") or ""), str(ev.get("key") or ""))
            if sig not in seen:
                seen.add(sig)
                log_events.append(ev)
                uid = ev["user_id"]
                u_cur = users_map.setdefault(uid, {
                    "user_id": uid,
                    "name": "",
                    "nick": "",
                    "platform": ev["platform"],
                    "visits": 0,
                    "clicks": 0,
                    "bot_calls": 0,
                    "last_seen": 0.0,
                    "first_seen": ev["ts"],
                    "last_action": "",
                    "explicit_offline": False,
                })
                if ev["ts"] >= float(u_cur.get("last_seen") or 0.0):
                    u_cur["last_seen"] = ev["ts"]
                    u_cur["platform"] = ev["platform"]
                    u_cur["last_action"] = ev["label"]
                if ev["ts"] > 0 and (float(u_cur.get("first_seen") or 0.0) <= 0 or ev["ts"] < float(u_cur["first_seen"])):
                    u_cur["first_seen"] = ev["ts"]
        log_events.sort(key=lambda x: float(x.get("ts") or 0.0))
        log_events = log_events[-1500:]

    return users_map, actions_map, log_events


def save_analytics_snapshot_supabase(
    users_items: List[Dict[str, Any]],
    actions_items: List[Dict[str, Any]],
    events_items: List[Dict[str, Any]],
    new_events: Optional[List[Dict[str, Any]]] = None,
) -> bool:
    """Атомарно сохраняет снимок аналитики и дописывает новые события в public.analytics_events."""
    if new_events:
        insert_analytics_events_supabase(new_events)

    compact_events = events_items[-700:]
    payload = {
        "v": 2,
        "saved_at": time.time(),
        "users": users_items,
        "actions": actions_items,
        "events": compact_events,
    }
    raw_str = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    if len(raw_str) > 850_000:
        payload["events"] = compact_events[-350:]
        raw_str = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    return _save_material_json_row(ANALYTICS_SNAPSHOT_CAPTION, raw_str)


def clear_analytics_snapshot_supabase() -> None:
    """Очищает всю аналитику в Supabase (снимок, public.analytics_events и last_seen_at), не трогая Д/З и отзывы."""
    global _SB_ANALYTICS_TABLE_SUPPORTED, _SB_USERS_PRESENCE_SUPPORTED
    _delete_material_json_row(ANALYTICS_SNAPSHOT_CAPTION)
    client = get_supabase_client()
    if not client:
        return
    if _SB_ANALYTICS_TABLE_SUPPORTED is not False:
        try:
            client.table("analytics_events").delete().neq("id", 0).execute()
            _SB_ANALYTICS_TABLE_SUPPORTED = True
        except Exception as e:
            if _is_missing_schema_error(e):
                _SB_ANALYTICS_TABLE_SUPPORTED = False
            else:
                logger.warning(f"clear analytics_events note: {e}")
    if _SB_USERS_PRESENCE_SUPPORTED is not False:
        try:
            client.table("users").update({"last_seen_at": None, "last_platform": None}).neq("id", 0).execute()
            _SB_USERS_PRESENCE_SUPPORTED = True
        except Exception as e:
            if _is_missing_schema_error(e):
                _SB_USERS_PRESENCE_SUPPORTED = False
            else:
                logger.debug(f"clear users presence note: {e}")


def load_feedback_snapshot_supabase() -> Optional[Dict[str, Any]]:
    """Загружает снимок отзывов/рекомендаций и лимитов антиспама из Supabase."""
    return _load_material_json_row(FEEDBACK_SNAPSHOT_CAPTION)


def save_feedback_snapshot_supabase(snapshot: Dict[str, Any]) -> bool:
    """Сохраняет снимок отзывов/рекомендаций и антиспам-состояние в Supabase."""
    raw_str = json.dumps(snapshot, ensure_ascii=False, separators=(",", ":"))
    if len(raw_str) > 850_000 and isinstance(snapshot.get("items"), list):
        trimmed = dict(snapshot)
        trimmed["items"] = snapshot["items"][-400:]
        raw_str = json.dumps(trimmed, ensure_ascii=False, separators=(",", ":"))
    return _save_material_json_row(FEEDBACK_SNAPSHOT_CAPTION, raw_str)


def clear_feedback_snapshot_supabase() -> None:
    """Удаляет снимок отзывов из Supabase."""
    _delete_material_json_row(FEEDBACK_SNAPSHOT_CAPTION)


def load_read_state_snapshot_supabase() -> Optional[Dict[str, Any]]:
    """Загружает карту прочитанных комментариев пользователей из Supabase (синхронизация между TG, Web и PWA)."""
    return _load_material_json_row(READ_STATE_SNAPSHOT_CAPTION)


def save_read_state_snapshot_supabase(users_read_map: Dict[str, Dict[str, int]]) -> bool:
    """Сохраняет карту прочитанных комментариев в Supabase для синхронизации между устройствами."""
    payload = {
        "v": 1,
        "saved_at": time.time(),
        "users": users_read_map,
    }
    raw_str = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    return _save_material_json_row(READ_STATE_SNAPSHOT_CAPTION, raw_str)


def get_supabase_historical_activity(limit: int = 250) -> Dict[str, Any]:
    """Восстанавливает реальную историю действий из постоянных таблиц Supabase (без админов и тестовых аккаунтов)."""
    global _SB_USERS_PRESENCE_SUPPORTED
    client = get_supabase_client()
    if not client:
        return {"events": [], "users_summary": [], "excluded_uids": []}

    try:
        def _query_users():
            global _SB_USERS_PRESENCE_SUPPORTED
            if _SB_USERS_PRESENCE_SUPPORTED is not False:
                try:
                    res = client.table("users").select("id, telegram_nick, full_name, role, last_seen_at, last_platform, created_at, updated_at").execute()
                    _SB_USERS_PRESENCE_SUPPORTED = True
                    return res
                except Exception as col_err:
                    if _is_missing_schema_error(col_err):
                        _SB_USERS_PRESENCE_SUPPORTED = False
                    else:
                        raise
            return client.table("users").select("id, telegram_nick, full_name, role, created_at, updated_at").execute()

        with ThreadPoolExecutor(max_workers=4) as pool:
            f_u = pool.submit(_query_users)
            f_t = pool.submit(lambda: client.table("tasks").select("id, user_id, subject, created_at").execute())
            f_c = pool.submit(lambda: client.table("user_completions").select("user_id, task_id, completed_at").execute())
            f_m = pool.submit(lambda: client.table("task_materials").select("id, task_id, uploader_id, caption, created_at").execute())
            users_rows = f_u.result().data or []
            tasks_rows = f_t.result().data or []
            comps_rows = f_c.result().data or []
            mats_rows = f_m.result().data or []

        users_by_id = {int(u["id"]): u for u in users_rows if u.get("id")}
        task_subj_by_id = {int(t["id"]): (t.get("subject") or "Д/З") for t in tasks_rows if t.get("id")}

        excluded_uids: Set[int] = set()
        for uid, u in users_by_id.items():
            if is_excluded_analytics_identity(uid, u.get("telegram_nick"), u.get("role")):
                excluded_uids.add(uid)

        events: List[Dict[str, Any]] = []
        user_stats: Dict[int, Dict[str, Any]] = {}

        def _touch(uid: Optional[int], ts: float, label: str, kind: str, is_write: bool = False, plat: str = "") -> None:
            if not uid or ts <= 0:
                return
            u_int = int(uid)
            u_row = users_by_id.get(u_int) or {}
            if u_int in excluded_uids or is_excluded_analytics_identity(u_int, u_row.get("telegram_nick"), u_row.get("role")):
                excluded_uids.add(u_int)
                return
            events.append({"ts": ts, "user_id": u_int, "kind": kind, "label": label, "platform": plat})
            st = user_stats.setdefault(u_int, {"last_seen": 0.0, "last_action": "", "db_actions": 0, "write_actions": 0, "last_platform": ""})
            st["db_actions"] += 1
            if is_write:
                st["write_actions"] += 1
            if ts >= st["last_seen"]:
                st["last_seen"] = ts
                st["last_action"] = label
                if plat:
                    st["last_platform"] = _norm_analytics_platform(plat)

        for u in users_rows:
            uid = int(u.get("id") or 0)
            if uid <= 0:
                continue
            if is_excluded_analytics_identity(uid, u.get("telegram_nick"), u.get("role")):
                excluded_uids.add(uid)
                continue
            cr = _parse_iso_to_epoch(u.get("created_at"))
            up = _parse_iso_to_epoch(u.get("updated_at"))
            ls = _parse_iso_to_epoch(u.get("last_seen_at"))
            l_plat = _norm_analytics_platform(u.get("last_platform")) if u.get("last_platform") else ""
            if cr > 0:
                _touch(uid, cr, "Первый вход / регистрация", "signup")
            if up > cr + 60:
                _touch(uid, up, "Вход / обновление профиля", "sync")
            if ls > 0:
                _touch(uid, ls, f"Был в {l_plat or 'приложении'}", "presence", plat=l_plat)

        for t in tasks_rows:
            ts = _parse_iso_to_epoch(t.get("created_at"))
            subj = t.get("subject") or "Д/З"
            _touch(t.get("user_id"), ts, f"Добавил Д/З: {subj}", "task", is_write=True)

        for c in comps_rows:
            ts = _parse_iso_to_epoch(c.get("completed_at"))
            subj = task_subj_by_id.get(int(c.get("task_id") or 0), "Д/З")
            _touch(c.get("user_id"), ts, f"Отметил выполненным: {subj}", "completion", is_write=True)

        for m in mats_rows:
            cap = str(m.get("caption") or "")
            if cap.startswith(("[COMMENT_MEDIA]", "[ANALYTICS", "[FEEDBACK", "[READ_STATE")):
                continue
            ts = _parse_iso_to_epoch(m.get("created_at"))
            subj = task_subj_by_id.get(int(m.get("task_id") or 0), "Д/З")
            if cap.startswith("[COMMENT]"):
                _touch(m.get("uploader_id"), ts, f"Комментарий к Д/З ({subj})", "comment", is_write=True)
            else:
                _touch(m.get("uploader_id"), ts, f"Загрузил материал к Д/З ({subj})", "material", is_write=True)

        events.sort(key=lambda e: e["ts"])
        if limit > 0:
            events = events[-int(limit):]

        enriched_events = []
        for ev in events:
            u_info = users_by_id.get(ev["user_id"]) or {}
            enriched_events.append({
                "ts": ev["ts"],
                "user_id": ev["user_id"],
                "name": (u_info.get("full_name") or u_info.get("telegram_nick") or f"Ученик #{ev['user_id']}"),
                "nick": u_info.get("telegram_nick") or "",
                "kind": ev["kind"],
                "label": ev["label"],
                "platform": ev.get("platform") or "",
            })

        users_summary = []
        for uid, st in user_stats.items():
            u_info = users_by_id.get(uid) or {}
            users_summary.append({
                "user_id": uid,
                "name": (u_info.get("full_name") or u_info.get("telegram_nick") or f"Ученик #{uid}"),
                "nick": u_info.get("telegram_nick") or "",
                "last_seen": st["last_seen"],
                "last_action": st["last_action"],
                "last_platform": st["last_platform"],
                "db_actions": st["db_actions"],
                "write_actions": st["write_actions"],
            })
        users_summary.sort(key=lambda x: -x["last_seen"])

        return {"events": enriched_events, "users_summary": users_summary, "excluded_uids": sorted(excluded_uids)}
    except Exception as e:
        logger.warning(f"get_supabase_historical_activity note: {e}")
        return {"events": [], "users_summary": [], "excluded_uids": []}


# ─────────────────────────────────────────────────────────────
# МУЛЬТИКЛАСС: РЕЕСТР ШКОЛЫ, ВЕРИФИКАЦИЯ, ЗАЯВКИ И ТОКЕНЫ АВТОРИЗАЦИИ
# ─────────────────────────────────────────────────────────────

def _class_sort_key(cls_name: str):
    import re as _re
    m = _re.match(r"^(\d{1,2})\s*[-–—]?\s*(.*)$", cls_name.strip())
    if m:
        return (0, int(m.group(1)), m.group(2).lower(), cls_name.lower())
    return (1, 999, cls_name.lower(), cls_name.lower())


def get_available_classes_supabase() -> List[str]:
    client = get_supabase_client()
    found: Set[str] = set()
    for base_c in get_default_active_classes():
        norm = normalize_class_name(base_c)
        if norm:
            found.add(norm)
    if client:
        try:
            r_res = client.table("school_roster").select("class_name").execute()
            for row in (r_res.data or []):
                norm = normalize_class_name(row.get("class_name"))
                if norm:
                    found.add(norm)
        except Exception as e:
            if not _is_missing_schema_error(e):
                logger.warning(f"get_available_classes roster note: {e}")
        try:
            try:
                u_res = client.table("users").select("class_name, is_verified").eq("is_verified", True).execute()
            except Exception as col_err:
                if _is_missing_schema_error(col_err):
                    u_res = client.table("users").select("class_name").execute()
                else:
                    raise
            for row in (u_res.data or []):
                norm = normalize_class_name(row.get("class_name"))
                if norm:
                    found.add(norm)
        except Exception as e:
            logger.warning(f"get_available_classes users note: {e}")
        try:
            s_res = client.table("class_schedules").select("class_name").execute()
            for row in (s_res.data or []):
                norm = normalize_class_name(row.get("class_name"))
                if norm:
                    found.add(norm)
        except Exception as e:
            if not _is_missing_schema_error(e):
                logger.warning(f"get_available_classes schedules note: {e}")
    return sorted(found, key=_class_sort_key)


def get_class_moderators_supabase(class_name: str) -> List[Dict[str, Any]]:
    client = get_supabase_client()
    if not client or not class_name:
        return []
    norm_cls = normalize_class_name(class_name)
    if not norm_cls:
        return []
    try:
        res = (
            client.table("users")
            .select("id, telegram_nick, full_name, role, class_name, is_verified")
            .eq("role", "moderator")
            .eq("class_name", norm_cls)
            .eq("is_verified", True)
            .execute()
        )
        return [_normalize_user_record(r) for r in (res.data or []) if r and r.get("id")]
    except Exception as e:
        if not _is_missing_schema_error(e):
            logger.warning(f"get_class_moderators note: {e}")
        return []


def _normalize_join_request_row(row: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    if not isinstance(row, dict):
        return None
    d = dict(row)
    uname = d.get("username") or d.get("telegram_nick") or None
    d["username"] = uname
    d["telegram_nick"] = uname
    return d


def set_user_role_and_class_supabase(
    user_id: int,
    *,
    role: Optional[str] = None,
    class_name: Optional[str] = None,
    is_verified: Optional[bool] = None,
) -> bool:
    client = get_supabase_client()
    if not client or not user_id:
        return False
    uid = int(user_id)
    norm_role = None
    if role is not None:
        r_low = str(role).strip().lower()
        norm_role = "moderator" if r_low == "teacher" else (r_low if r_low in ("student", "moderator", "admin") else "student")
    try:
        existing = get_user(uid)
        upd: Dict[str, Any] = {"updated_at": _epoch_to_iso()}
        if norm_role is not None:
            upd["role"] = norm_role
        if class_name is not None:
            upd["class_name"] = normalize_class_name(class_name, default="") or None
        if is_verified is not None:
            upd["is_verified"] = bool(is_verified)
            if is_verified:
                upd["verified_at"] = _epoch_to_iso()
        if existing:
            client.table("users").update(upd).eq("id", uid).execute()
        else:
            row = {
                "id": uid,
                "role": norm_role or "student",
                "class_name": normalize_class_name(class_name, default="") or None,
                "is_verified": bool(is_verified) if is_verified is not None else is_admin_identity(user_id=uid, role=norm_role),
                "updated_at": _epoch_to_iso(),
            }
            client.table("users").insert(row).execute()
        invalidate_user_cache(uid)
        invalidate_feed_cache()
        _LEADERBOARD_CACHE.clear()
        return True
    except Exception as e:
        logger.error(f"Error in set_user_role_and_class_supabase: {e}")
        return False


def verify_user_by_phone_hash_supabase(
    user_id: int,
    phone_hash: str,
    *,
    telegram_nick: Optional[str] = None,
    full_name: Optional[str] = None,
    bind_only: bool = False,
) -> Dict[str, Any]:
    client = get_supabase_client()
    if not client or not user_id or not phone_hash:
        return {"status": "error", "detail": "Database unavailable"}

    uid = int(user_id)
    clean_nick = (telegram_nick or "").strip()[:64] or None
    if clean_nick and clean_nick.lower() in ("@ученик_10а", "@ник"):
        clean_nick = None
    clean_name = (full_name or "").strip()[:120] or None
    if clean_name == "Ученик":
        clean_name = None

    try:
        existing_user = get_user(uid)
        already_verified = bool(existing_user and existing_user.get("is_verified") and existing_user.get("class_name"))

        # 1. Проверяем, не привязан ли телефон уже к другому Telegram-аккаунту
        try:
            ph_chk = client.table("users").select("id").eq("phone_hash", phone_hash).limit(1).execute()
            if ph_chk.data and int(ph_chk.data[0]["id"]) != uid:
                return {"status": "already_claimed", "detail": "Этот номер уже привязан к другому аккаунту"}
        except Exception as e:
            if _is_missing_schema_error(e):
                return {"status": "error", "detail": "Миграция phone_hash ещё не выполнена"}
            raise

        # 2. Ищем хэш телефона в school_roster (PK = phone_hash)
        roster_row = None
        try:
            r_res = client.table("school_roster").select("*").eq("phone_hash", phone_hash).limit(1).execute()
            if r_res.data:
                roster_row = r_res.data[0]
        except Exception as e:
            if _is_missing_schema_error(e):
                return {"status": "error", "detail": "Таблица school_roster ещё не создана"}
            raise

        now_iso = _epoch_to_iso()

        if roster_row:
            claimed_by = roster_row.get("claimed_by_telegram_id")
            if bool(roster_row.get("is_claimed")) and claimed_by is not None and int(claimed_by) != uid:
                return {"status": "already_claimed", "detail": "Этот номер уже использован другим учеником"}

            roster_cls = normalize_class_name(roster_row.get("class_name"), default="")
            if not roster_cls:
                return {"status": "error", "detail": "В записи реестра не указан класс"}
            roster_name = (roster_row.get("full_name") or "").strip() or None
            final_name = clean_name or (existing_user.get("full_name") if existing_user else None) or roster_name

            # Гарантируем существование строки users до обновления FK
            if not existing_user:
                eff_role = resolve_effective_role(user_id=uid, telegram_nick=clean_nick)
                new_u: Dict[str, Any] = {
                    "id": uid,
                    "role": eff_role,
                    "class_name": roster_cls,
                    "is_verified": True,
                    "phone_hash": phone_hash,
                    "verified_at": now_iso,
                    "updated_at": now_iso,
                }
                if clean_nick:
                    new_u["telegram_nick"] = clean_nick
                if final_name:
                    new_u["full_name"] = final_name
                client.table("users").upsert(new_u, on_conflict="id").execute()
                eff_cls = roster_cls
                result_status = "verified"
            else:
                eff_cls = (
                    normalize_class_name(existing_user.get("class_name"), default="")
                    if already_verified
                    else roster_cls
                ) or roster_cls
                upd_u: Dict[str, Any] = {
                    "phone_hash": phone_hash,
                    "is_verified": True,
                    "class_name": eff_cls,
                    "verified_at": now_iso,
                    "updated_at": now_iso,
                }
                if clean_nick:
                    upd_u["telegram_nick"] = clean_nick
                if final_name and not existing_user.get("full_name"):
                    upd_u["full_name"] = final_name
                client.table("users").update(upd_u).eq("id", uid).execute()
                result_status = "bound" if already_verified else "verified"

            client.table("school_roster").update({
                "is_claimed": True,
                "claimed_by_telegram_id": uid,
                "claimed_at": now_iso,
                "updated_at": now_iso,
            }).eq("phone_hash", phone_hash).execute()

            try:
                client.table("join_requests").update({
                    "status": "approved",
                    "reviewed_at": now_iso,
                }).eq("telegram_id", uid).eq("status", "pending").execute()
            except Exception:
                pass

            invalidate_user_cache(uid)
            invalidate_feed_cache()
            _LEADERBOARD_CACHE.clear()
            return {
                "status": result_status,
                "class_name": eff_cls,
                "full_name": final_name or "",
            }

        # Не найден в school_roster
        if already_verified and existing_user:
            upd_u = {
                "phone_hash": phone_hash,
                "verified_at": now_iso,
                "updated_at": now_iso,
            }
            if clean_nick:
                upd_u["telegram_nick"] = clean_nick
            client.table("users").update(upd_u).eq("id", uid).execute()
            invalidate_user_cache(uid)
            return {
                "status": "bound",
                "class_name": normalize_class_name(existing_user.get("class_name"), default="") or None,
                "full_name": existing_user.get("full_name") or clean_name or "",
            }

        # Новый неверифицированный пользователь: создаём запись с class_name=NULL для возможной заявки
        if not existing_user:
            upsert_user(uid, telegram_nick=clean_nick, full_name=clean_name, class_name=None, is_verified=False)
        return {"status": "not_found"}
    except Exception as e:
        logger.error(f"Error in verify_user_by_phone_hash_supabase: {e}")
        return {"status": "error", "detail": "Ошибка проверки номера телефона"}


def create_access_request_supabase(
    telegram_id: int,
    full_name: str,
    requested_class: str,
    telegram_nick: Optional[str] = None,
) -> Dict[str, Any]:
    client = get_supabase_client()
    if not client or not telegram_id:
        return {"created": False, "detail": "Database unavailable"}

    uid = int(telegram_id)
    cls_norm = normalize_class_name(requested_class, default="")
    clean_name = (full_name or "").strip()[:120]
    clean_nick = (telegram_nick or "").strip()[:64] or None
    if not cls_norm or not clean_name:
        return {"created": False, "detail": "Укажите ФИО и класс"}

    try:
        # Гарантируем строку в users (FK для join_requests), сохраняя class_name=NULL и is_verified=False до одобрения
        existing = get_user(uid)
        if not existing:
            upsert_user(uid, telegram_nick=clean_nick, full_name=clean_name, class_name=None, is_verified=False)

        pending_res = (
            client.table("join_requests")
            .select("*")
            .eq("telegram_id", uid)
            .eq("status", "pending")
            .order("created_at", desc=True)
            .limit(1)
            .execute()
        )
        if pending_res.data:
            req_row = pending_res.data[0]
            upd = client.table("join_requests").update({
                "full_name": clean_name,
                "requested_class": cls_norm,
                "username": clean_nick or req_row.get("username"),
            }).eq("id", req_row["id"]).execute()
            saved = upd.data[0] if upd.data else {**req_row, "full_name": clean_name, "requested_class": cls_norm}
            return {"created": True, "updated": True, "request": _normalize_join_request_row(saved)}

        try:
            ins = client.table("join_requests").insert({
                "telegram_id": uid,
                "username": clean_nick,
                "full_name": clean_name,
                "requested_class": cls_norm,
                "status": "pending",
            }).execute()
            saved = ins.data[0] if ins.data else {
                "id": 0,
                "telegram_id": uid,
                "username": clean_nick,
                "full_name": clean_name,
                "requested_class": cls_norm,
                "status": "pending",
            }
            return {"created": True, "updated": False, "request": _normalize_join_request_row(saved)}
        except Exception as ins_err:
            if "23505" in str(ins_err) or "duplicate key" in str(ins_err).lower():
                dup_res = (
                    client.table("join_requests")
                    .select("*")
                    .eq("telegram_id", uid)
                    .eq("status", "pending")
                    .limit(1)
                    .execute()
                )
                if dup_res.data:
                    return {"created": True, "updated": True, "request": _normalize_join_request_row(dup_res.data[0])}
            raise
    except Exception as e:
        logger.error(f"Error in create_access_request_supabase: {e}")
        return {"created": False, "detail": "Не удалось сохранить заявку"}


def get_pending_access_request_supabase(telegram_id: int) -> Optional[Dict[str, Any]]:
    client = get_supabase_client()
    if not client or not telegram_id:
        return None
    try:
        res = (
            client.table("join_requests")
            .select("*")
            .eq("telegram_id", int(telegram_id))
            .eq("status", "pending")
            .order("created_at", desc=True)
            .limit(1)
            .execute()
        )
        return _normalize_join_request_row(res.data[0]) if res.data else None
    except Exception as e:
        if not _is_missing_schema_error(e):
            logger.warning(f"get_pending_access_request note: {e}")
        return None


def get_access_request_by_id_supabase(request_id: int) -> Optional[Dict[str, Any]]:
    client = get_supabase_client()
    if not client or not request_id:
        return None
    try:
        res = client.table("join_requests").select("*").eq("id", int(request_id)).limit(1).execute()
        return _normalize_join_request_row(res.data[0]) if res.data else None
    except Exception as e:
        if not _is_missing_schema_error(e):
            logger.warning(f"get_access_request_by_id note: {e}")
        return None


def list_access_requests_supabase(
    class_name: Optional[str] = None,
    status: str = "pending",
    limit: int = 100,
) -> List[Dict[str, Any]]:
    client = get_supabase_client()
    if not client:
        return []
    norm_cls = normalize_class_name(class_name, default="") if class_name else ""
    st = (status or "").strip().lower()
    lim = max(1, min(500, int(limit or 100)))
    try:
        q = client.table("join_requests").select("*")
        if norm_cls:
            q = q.eq("requested_class", norm_cls)
        if st and st != "all":
            q = q.eq("status", st)
        res = q.order("created_at", desc=True).limit(lim).execute()
        return [r for r in (_normalize_join_request_row(x) for x in (res.data or [])) if r]
    except Exception as e:
        if not _is_missing_schema_error(e):
            logger.warning(f"list_access_requests_supabase note: {e}")
        return []


def resolve_access_request_supabase(request_id: int, approve: bool, reviewer_id: int) -> Optional[Dict[str, Any]]:
    client = get_supabase_client()
    if not client or not request_id:
        return None
    now_iso = _epoch_to_iso()
    new_status = "approved" if approve else "rejected"
    try:
        res = (
            client.table("join_requests")
            .update({
                "status": new_status,
                "reviewed_by": int(reviewer_id) if reviewer_id else None,
                "reviewed_at": now_iso,
            })
            .eq("id", int(request_id))
            .eq("status", "pending")
            .execute()
        )
        if not res.data:
            return None
        row = res.data[0]
        uid = int(row["telegram_id"])
        cls_norm = normalize_class_name(row.get("requested_class"), default="")
        if approve:
            if not cls_norm:
                return None
            client.table("users").update({
                "is_verified": True,
                "class_name": cls_norm,
                "full_name": row.get("full_name") or None,
                "verified_at": now_iso,
                "updated_at": now_iso,
            }).eq("id", uid).execute()
            invalidate_user_cache(uid)
            invalidate_feed_cache()
            _LEADERBOARD_CACHE.clear()
        return _normalize_join_request_row(row)
    except Exception as e:
        logger.error(f"Error in resolve_access_request_supabase: {e}")
        return None


def get_class_schedule_supabase(class_name: Optional[str]) -> Optional[Dict[str, Any]]:
    norm_cls = normalize_class_name(class_name, default="")
    client = get_supabase_client()
    if not client or not norm_cls:
        return None
    try:
        res = (
            client.table("class_schedules")
            .select("class_name, days_json, photo_url, updated_by, created_at, updated_at")
            .eq("class_name", norm_cls)
            .limit(1)
            .execute()
        )
        if not res.data:
            return None
        r = res.data[0]
        days = r.get("days_json") if isinstance(r.get("days_json"), dict) else {}
        return {
            "class_name": norm_cls,
            "days": days,
            "photo_url": r.get("photo_url") or None,
            "updated_by": r.get("updated_by"),
            "created_at": r.get("created_at"),
            "updated_at": r.get("updated_at"),
        }
    except Exception as e:
        if not _is_missing_schema_error(e):
            logger.warning(f"get_class_schedule_supabase note: {e}")
        return None


def upsert_class_schedule_supabase(
    class_name: Optional[str],
    days: Dict[str, Any],
    *,
    photo_url: Optional[str] = None,
    updated_by: Optional[int] = None,
) -> Optional[Dict[str, Any]]:
    norm_cls = normalize_class_name(class_name, default="")
    client = get_supabase_client()
    if not client or not norm_cls or not isinstance(days, dict):
        return None
    now_iso = _epoch_to_iso()
    try:
        payload = {
            "class_name": norm_cls,
            "days_json": days,
            "photo_url": photo_url,
            "updated_by": int(updated_by) if updated_by else None,
            "updated_at": now_iso,
        }
        client.table("class_schedules").upsert(payload, on_conflict="class_name").execute()
        return get_class_schedule_supabase(norm_cls)
    except Exception as e:
        logger.error(f"upsert_class_schedule_supabase error: {e}")
        return None


def delete_class_schedule_supabase(class_name: Optional[str]) -> bool:
    norm_cls = normalize_class_name(class_name, default="")
    client = get_supabase_client()
    if not client or not norm_cls:
        return False
    try:
        client.table("class_schedules").delete().eq("class_name", norm_cls).execute()
        return True
    except Exception as e:
        logger.error(f"delete_class_schedule_supabase error: {e}")
        return False


def get_scheduled_classes_supabase() -> List[str]:
    client = get_supabase_client()
    if not client:
        return []
    try:
        res = client.table("class_schedules").select("class_name").execute()
        found = {normalize_class_name(r.get("class_name"), default="") for r in (res.data or []) if r and r.get("class_name")}
        found.discard("")
        return sorted(found, key=_class_sort_key)
    except Exception as e:
        if not _is_missing_schema_error(e):
            logger.warning(f"get_scheduled_classes_supabase note: {e}")
        return []


def create_auth_token_supabase(
    user_id: int,
    token_type: str = "one_time",
    ttl_seconds: int = 600,
    raw_token_override: Optional[str] = None,
) -> Optional[str]:
    client = get_supabase_client()
    if not client or not user_id:
        return None
    raw_token = raw_token_override if raw_token_override is not None else generate_opaque_token(32)
    t_hash = hash_auth_token(raw_token)
    if not t_hash:
        return None
    now_ts = time.time()
    exp_iso = _epoch_to_iso(now_ts + max(60, int(ttl_seconds)))
    try:
        client.table("auth_tokens").insert({
            "token_hash": t_hash,
            "user_id": int(user_id),
            "token_type": token_type,
            "expires_at": exp_iso,
            "created_at": _epoch_to_iso(now_ts),
        }).execute()
        return raw_token
    except Exception as e:
        logger.error(f"Error in create_auth_token_supabase: {e}")
        return None


def create_short_login_code_supabase(user_id: int, ttl_seconds: int = 600) -> Optional[str]:
    for _ in range(3):
        display_code = generate_short_login_code(8)
        norm = normalize_login_code(display_code)
        if not norm:
            continue
        ok = create_auth_token_supabase(
            user_id,
            token_type="one_time",
            ttl_seconds=ttl_seconds,
            raw_token_override=f"CODE:{norm}",
        )
        if ok:
            return display_code
    return None


def consume_short_login_code_supabase(raw_code: str) -> Optional[int]:
    norm = normalize_login_code(raw_code)
    if not norm:
        return None
    return consume_one_time_auth_token_supabase(f"CODE:{norm}")


def consume_one_time_auth_token_supabase(raw_token: str) -> Optional[int]:
    client = get_supabase_client()
    t_hash = hash_auth_token(raw_token)
    if not client or not t_hash:
        return None
    now_iso = _epoch_to_iso()
    try:
        res = (
            client.table("auth_tokens")
            .update({"used_at": now_iso})
            .eq("token_hash", t_hash)
            .eq("token_type", "one_time")
            .is_("used_at", "null")
            .gt("expires_at", now_iso)
            .execute()
        )
        if res.data and len(res.data) > 0:
            return int(res.data[0]["user_id"])
        return None
    except Exception as e:
        logger.error(f"Error in consume_one_time_auth_token_supabase: {e}")
        return None


def get_user_by_session_token_supabase(raw_token: str) -> Optional[int]:
    client = get_supabase_client()
    t_hash = hash_auth_token(raw_token)
    if not client or not t_hash:
        return None
    now_iso = _epoch_to_iso()
    try:
        res = (
            client.table("auth_tokens")
            .select("user_id")
            .eq("token_hash", t_hash)
            .eq("token_type", "session")
            .is_("used_at", "null")
            .gt("expires_at", now_iso)
            .limit(1)
            .execute()
        )
        if res.data and len(res.data) > 0:
            return int(res.data[0]["user_id"])
        return None
    except Exception as e:
        if not _is_missing_schema_error(e):
            logger.warning(f"get_user_by_session_token note: {e}")
        return None


def extend_auth_session_supabase(raw_token: str, ttl_seconds: int = 180 * 86400) -> bool:
    client = get_supabase_client()
    t_hash = hash_auth_token(raw_token)
    if not client or not t_hash:
        return False
    now_ts = time.time()
    exp_iso = _epoch_to_iso(now_ts + max(3600, int(ttl_seconds)))
    try:
        client.table("auth_tokens").update({"expires_at": exp_iso}).eq("token_hash", t_hash).eq("token_type", "session").is_("used_at", "null").gt("expires_at", _epoch_to_iso(now_ts)).execute()
        return True
    except Exception as e:
        if not _is_missing_schema_error(e):
            logger.warning(f"extend_auth_session note: {e}")
        return False


def revoke_auth_token_supabase(raw_token: str) -> bool:
    client = get_supabase_client()
    t_hash = hash_auth_token(raw_token)
    if not client or not t_hash:
        return False
    try:
        client.table("auth_tokens").update({"used_at": _epoch_to_iso()}).eq("token_hash", t_hash).execute()
        return True
    except Exception as e:
        logger.warning(f"revoke_auth_token note: {e}")
        return False


