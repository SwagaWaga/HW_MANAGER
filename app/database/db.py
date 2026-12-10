import json
import sqlite3
import logging
import time
import threading
from typing import Optional, List, Dict, Any, Tuple

try:
    from app.database import supabase_db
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
    import supabase_db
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

logger = logging.getLogger(__name__)

DB_NAME = 'homework.db'

def is_using_supabase() -> bool:
    return supabase_db.is_supabase_configured()

def init_db():
    # Always ensure local SQLite schema exists for seamless fallback
    conn = sqlite3.connect(DB_NAME, timeout=15.0)
    cursor = conn.cursor()
    try:
        cursor.execute("PRAGMA journal_mode=WAL")
        cursor.execute("PRAGMA synchronous=NORMAL")
    except Exception:
        pass
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS users (
        id INTEGER PRIMARY KEY,
        telegram_nick TEXT,
        full_name TEXT,
        role TEXT DEFAULT 'student',
        class_name TEXT,
        is_verified BOOLEAN DEFAULT 0,
        phone_hash TEXT,
        verified_at REAL DEFAULT 0,
        created_at REAL DEFAULT 0
    )
    """)
    for col, col_def in (
        ("created_at", "REAL DEFAULT 0"),
        ("last_seen_at", "REAL DEFAULT 0"),
        ("last_platform", "TEXT DEFAULT 'Web'"),
        ("phone_hash", "TEXT"),
        ("verified_at", "REAL DEFAULT 0"),
    ):
        try:
            cursor.execute(f"ALTER TABLE users ADD COLUMN {col} {col_def}")
        except Exception:
            pass

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS tasks (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        user_id INTEGER NOT NULL,
        subject TEXT NOT NULL,
        description TEXT NOT NULL,
        due_date TEXT NOT NULL,
        class_name TEXT NOT NULL
    )
    """)

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS user_completions (
        user_id INTEGER NOT NULL,
        task_id INTEGER NOT NULL,
        PRIMARY KEY (user_id, task_id)
    )
    """)

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS task_materials (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        task_id INTEGER NOT NULL,
        file_id TEXT NOT NULL,
        caption TEXT,
        uploader_id INTEGER NOT NULL
    )
    """)

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS task_comments (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        task_id INTEGER NOT NULL,
        user_id INTEGER NOT NULL,
        author_name TEXT,
        author_nick TEXT,
        text TEXT NOT NULL,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    )
    """)

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS user_notification_prefs (
        user_id INTEGER PRIMARY KEY,
        notify_08 INTEGER DEFAULT 0,
        notify_16 INTEGER DEFAULT 0,
        notify_18 INTEGER DEFAULT 1,
        notify_2days INTEGER DEFAULT 1,
        notify_weekly INTEGER DEFAULT 0,
        notify_today INTEGER DEFAULT 1,
        notify_tomorrow INTEGER DEFAULT 1,
        notify_overdue INTEGER DEFAULT 1,
        notify_custom INTEGER DEFAULT 0,
        custom_time TEXT DEFAULT ''
    )
    """)
    for col, col_def in (
        ("notify_2days", "INTEGER DEFAULT 1"),
        ("notify_weekly", "INTEGER DEFAULT 0"),
        ("notify_today", "INTEGER DEFAULT 1"),
        ("notify_tomorrow", "INTEGER DEFAULT 1"),
        ("notify_overdue", "INTEGER DEFAULT 1"),
        ("notify_custom", "INTEGER DEFAULT 0"),
        ("custom_time", "TEXT DEFAULT ''")
    ):
        try:
            cursor.execute(f"ALTER TABLE user_notification_prefs ADD COLUMN {col} {col_def}")
        except Exception:
            pass

    for col, col_def in (
        ("last_edited_by", "INTEGER"),
        ("last_edited_by_name", "TEXT"),
        ("last_edited_at", "TEXT")
    ):
        try:
            cursor.execute(f"ALTER TABLE tasks ADD COLUMN {col} {col_def}")
        except Exception:
            pass

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS group_chats (
        chat_id INTEGER PRIMARY KEY,
        title TEXT,
        chat_type TEXT,
        class_name TEXT,
        is_active INTEGER DEFAULT 1,
        remind_time TEXT DEFAULT '18:00',
        added_by INTEGER,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    )
    """)
    for col, col_def in (
        ("class_name", "TEXT"),
        ("is_active", "INTEGER DEFAULT 1"),
        ("remind_time", "TEXT DEFAULT '18:00'"),
        ("added_by", "INTEGER")
    ):
        try:
            cursor.execute(f"ALTER TABLE group_chats ADD COLUMN {col} {col_def}")
        except Exception:
            pass

    for idx_sql in (
        "CREATE INDEX IF NOT EXISTS idx_tasks_due_date ON tasks(due_date)",
        "CREATE INDEX IF NOT EXISTS idx_materials_task_id ON task_materials(task_id)",
        "CREATE INDEX IF NOT EXISTS idx_comments_task_id ON task_comments(task_id)",
    ):
        try:
            cursor.execute(idx_sql)
        except Exception:
            pass

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS analytics_users (
        user_id INTEGER PRIMARY KEY,
        name TEXT,
        nick TEXT,
        platform TEXT DEFAULT 'Web',
        visits INTEGER DEFAULT 0,
        clicks INTEGER DEFAULT 0,
        bot_calls INTEGER DEFAULT 0,
        last_seen REAL DEFAULT 0,
        first_seen REAL DEFAULT 0,
        last_action TEXT DEFAULT '',
        status TEXT DEFAULT 'offline'
    )
    """)
    try:
        cursor.execute("ALTER TABLE analytics_users ADD COLUMN bot_calls INTEGER DEFAULT 0")
    except Exception:
        pass

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS analytics_actions (
        action_key TEXT PRIMARY KEY,
        label TEXT,
        clicks INTEGER DEFAULT 0
    )
    """)

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS analytics_events (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        ts REAL NOT NULL,
        user_id INTEGER NOT NULL,
        event_type TEXT NOT NULL,
        action_key TEXT NOT NULL,
        label TEXT NOT NULL,
        platform TEXT DEFAULT 'Web',
        chat_type TEXT DEFAULT ''
    )
    """)
    try:
        cursor.execute("ALTER TABLE analytics_events ADD COLUMN chat_type TEXT DEFAULT ''")
    except Exception:
        pass
    try:
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_analytics_events_ts ON analytics_events(ts DESC)")
    except Exception:
        pass

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS feedback_items (
        id INTEGER PRIMARY KEY,
        user_id INTEGER NOT NULL,
        name TEXT DEFAULT '',
        nick TEXT DEFAULT '',
        category TEXT DEFAULT 'idea',
        rating INTEGER DEFAULT 0,
        text TEXT NOT NULL,
        text_hash TEXT DEFAULT '',
        platform TEXT DEFAULT 'Web',
        verified_tg INTEGER DEFAULT 0,
        status TEXT DEFAULT 'new',
        admin_note TEXT DEFAULT '',
        created_at REAL NOT NULL,
        updated_at REAL NOT NULL
    )
    """)

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS feedback_meta (
        meta_key TEXT PRIMARY KEY,
        meta_value TEXT NOT NULL
    )
    """)

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS comment_read_state (
        user_id INTEGER NOT NULL,
        task_id INTEGER NOT NULL,
        seen_count INTEGER NOT NULL DEFAULT 0,
        updated_at REAL DEFAULT 0,
        PRIMARY KEY (user_id, task_id)
    )
    """)

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS school_roster (
        phone_hash TEXT PRIMARY KEY,
        class_name TEXT NOT NULL,
        full_name TEXT,
        is_claimed INTEGER NOT NULL DEFAULT 0,
        claimed_by_telegram_id INTEGER,
        claimed_at REAL DEFAULT 0,
        created_at REAL DEFAULT 0,
        updated_at REAL DEFAULT 0
    )
    """)

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS join_requests (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        telegram_id INTEGER NOT NULL,
        username TEXT,
        full_name TEXT NOT NULL,
        requested_class TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT 'pending',
        reviewed_by INTEGER,
        reviewed_at REAL DEFAULT 0,
        created_at REAL DEFAULT 0
    )
    """)

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS class_schedules (
        class_name TEXT PRIMARY KEY,
        days_json TEXT NOT NULL DEFAULT '{}',
        photo_url TEXT,
        updated_by INTEGER,
        created_at REAL DEFAULT 0,
        updated_at REAL DEFAULT 0
    )
    """)

    try:
        cursor.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='access_requests'")
        if cursor.fetchone():
            cursor.execute("""
                INSERT INTO join_requests (telegram_id, username, full_name, requested_class, status, reviewed_by, reviewed_at, created_at)
                SELECT ar.telegram_id, ar.telegram_nick, ar.full_name, ar.requested_class, ar.status, ar.reviewed_by, COALESCE(ar.reviewed_at, 0), COALESCE(ar.created_at, 0)
                FROM access_requests ar
                WHERE NOT EXISTS (
                    SELECT 1 FROM join_requests jr
                    WHERE jr.telegram_id = ar.telegram_id AND COALESCE(jr.created_at, 0) = COALESCE(ar.created_at, 0)
                )
            """)
    except Exception:
        pass

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS auth_tokens (
        token_hash TEXT PRIMARY KEY,
        user_id INTEGER NOT NULL,
        token_type TEXT NOT NULL,
        expires_at REAL NOT NULL,
        used_at REAL DEFAULT 0,
        created_at REAL DEFAULT 0
    )
    """)

    for idx_sql in (
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_sqlite_users_phone_hash ON users(phone_hash) WHERE phone_hash IS NOT NULL",
        "CREATE INDEX IF NOT EXISTS idx_sqlite_users_class_role ON users(class_name, role)",
        "CREATE INDEX IF NOT EXISTS idx_sqlite_tasks_class_due ON tasks(class_name, due_date)",
        "CREATE INDEX IF NOT EXISTS idx_sqlite_roster_class ON school_roster(class_name)",
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_sqlite_join_req_one_pending ON join_requests(telegram_id) WHERE status = 'pending'",
        "CREATE INDEX IF NOT EXISTS idx_sqlite_join_req_status ON join_requests(status, created_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_sqlite_auth_user ON auth_tokens(user_id, token_type)",
    ):
        try:
            cursor.execute(idx_sql)
        except Exception:
            pass

    conn.commit()
    conn.close()

    if is_using_supabase():
        logger.info("⚡ Using Supabase as primary database backend")
    else:
        logger.info("📁 Using local SQLite database (homework.db)")

def _is_sqlite_admin(cursor, user_id: Optional[int]) -> bool:
    if not user_id:
        return False
    if is_admin_identity(user_id=user_id):
        return True
    cursor.execute("SELECT role, telegram_nick FROM users WHERE id = ?", (user_id,))
    row = cursor.fetchone()
    return bool(row and is_admin_identity(user_id=user_id, role=row[0], telegram_nick=row[1]))


def _normalize_sqlite_user(row_dict: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    if not isinstance(row_dict, dict):
        return None
    out = dict(row_dict)
    norm_cls = normalize_class_name(out.get("class_name"), default="") or None
    out["class_name"] = norm_cls
    is_adm = is_admin_identity(
        user_id=out.get("id"),
        telegram_nick=out.get("telegram_nick"),
        role=out.get("role"),
    )
    out["role"] = resolve_effective_role(
        user_id=out.get("id"),
        telegram_nick=out.get("telegram_nick"),
        existing_role=out.get("role"),
    )
    # Неверифицированный пользователь или пользователь с class_name IS NULL не считается допущенным (кроме админа)
    out["is_verified"] = bool(is_adm or (bool(out.get("is_verified")) and bool(norm_cls)))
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
):
    if telegram_nick and telegram_nick.strip().lower() in ("@ученик_10а", "@ник"):
        telegram_nick = None
    if full_name and full_name.strip() == "Ученик":
        full_name = None

    if is_using_supabase():
        return supabase_db.upsert_user(
            user_id,
            telegram_nick=telegram_nick,
            full_name=full_name,
            role=role,
            class_name=class_name,
            is_verified=is_verified,
            overwrite_class=overwrite_class,
            allow_clear_nick=allow_clear_nick,
        )

    conn = sqlite3.connect(DB_NAME, timeout=15.0)
    cursor = conn.cursor()
    cursor.execute("SELECT role, telegram_nick, full_name, class_name, is_verified FROM users WHERE id = ?", (user_id,))
    existing_row = cursor.fetchone()
    existing_role = existing_row[0] if existing_row else None
    existing_nick = existing_row[1] if existing_row else None
    existing_class = existing_row[3] if existing_row else None
    existing_verified = bool(existing_row[4]) if existing_row and existing_row[4] is not None else None

    effective_role = resolve_effective_role(
        user_id=user_id,
        telegram_nick=telegram_nick if allow_clear_nick else (telegram_nick or existing_nick),
        requested_role=role,
        existing_role=existing_role,
    )

    if existing_row:
        if overwrite_class:
            eff_class = normalize_class_name(class_name, default="") or None
        else:
            eff_class = normalize_class_name(existing_class, default="") or None
            if not eff_class and class_name:
                eff_class = normalize_class_name(class_name, default="") or None
        eff_verified = bool(is_verified) if is_verified is not None else bool(existing_verified)
    else:
        eff_class = normalize_class_name(class_name, default="") or None
        if is_verified is not None:
            eff_verified = bool(is_verified)
        else:
            eff_verified = is_admin_identity(user_id=user_id, telegram_nick=telegram_nick, role=effective_role)

    if is_admin_identity(user_id=user_id, telegram_nick=telegram_nick or existing_nick, role=effective_role):
        eff_verified = True
    elif not eff_class:
        eff_verified = False

    if allow_clear_nick:
        nick_update_sql = "telegram_nick = excluded.telegram_nick,"
    else:
        nick_update_sql = "telegram_nick = COALESCE(excluded.telegram_nick, users.telegram_nick),"

    cursor.execute(f"""
    INSERT INTO users (id, telegram_nick, full_name, role, class_name, is_verified, created_at)
    VALUES (?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(id) DO UPDATE SET
        {nick_update_sql}
        full_name = COALESCE(excluded.full_name, users.full_name),
        role = excluded.role,
        class_name = excluded.class_name,
        is_verified = excluded.is_verified
    """, (user_id, telegram_nick, full_name, effective_role, eff_class, 1 if eff_verified else 0, time.time()))
    conn.commit()
    conn.close()
    return True

def get_user(user_id: int) -> Optional[Dict[str, Any]]:
    if is_using_supabase():
        return supabase_db.get_user(user_id)
    conn = sqlite3.connect(DB_NAME, timeout=15.0)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()
    cursor.execute(
        "SELECT id, telegram_nick, full_name, role, class_name, is_verified, phone_hash, COALESCE(created_at, 0) AS created_at FROM users WHERE id = ?",
        (user_id,),
    )
    row = cursor.fetchone()
    conn.close()
    return _normalize_sqlite_user(dict(row)) if row else None

def get_all_users(class_name: Optional[str] = None, verified_only: bool = False) -> List[Dict[str, Any]]:
    if is_using_supabase():
        return supabase_db.get_all_users(class_name, verified_only=verified_only)

    conn = sqlite3.connect(DB_NAME, timeout=15.0)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()
    clauses = []
    params: List[Any] = []
    if class_name is not None:
        norm_cls = normalize_class_name(class_name, default="")
        if not norm_cls:
            conn.close()
            return []
        clauses.append("class_name = ?")
        params.append(norm_cls)
    if verified_only:
        clauses.append("is_verified = 1")
        clauses.append("class_name IS NOT NULL")
        clauses.append("TRIM(class_name) != ''")
    where_sql = ("WHERE " + " AND ".join(clauses)) if clauses else ""
    cursor.execute(f"SELECT id, telegram_nick, full_name, role, class_name, is_verified, phone_hash, COALESCE(created_at, 0) AS created_at FROM users {where_sql}", params)
    rows = cursor.fetchall()
    conn.close()
    out: List[Dict[str, Any]] = []
    for r in rows:
        nu = _normalize_sqlite_user(dict(r))
        if nu:
            if verified_only and not (nu.get("is_verified") and nu.get("class_name")):
                continue
            out.append(nu)
    return out

def add_task(user_id: int, subject: str, description: str, due_date: str, class_name: str = '', telegram_nick: Optional[str] = None, full_name: Optional[str] = None) -> int:
    norm_cls = normalize_class_name(class_name, default="")
    if not norm_cls:
        raise ValueError("class_name is required when creating a task")
    if is_using_supabase():
        res = supabase_db.add_task(user_id, subject, description, due_date, norm_cls, telegram_nick, full_name)
        if res is not None:
            return res

    conn = sqlite3.connect(DB_NAME, timeout=15.0)
    cursor = conn.cursor()
    if telegram_nick or full_name:
        upsert_user(user_id, telegram_nick=telegram_nick, full_name=full_name)

    sql = """
    INSERT INTO tasks (user_id, subject, description, due_date, class_name)
    VALUES (?, ?, ?, ?, ?)
    """
    cursor.execute(sql, (user_id, subject, description, due_date, norm_cls))
    new_id = cursor.lastrowid
    conn.commit()
    conn.close()
    return new_id

def get_task_by_id(task_id: int) -> Optional[Dict[str, Any]]:
    if is_using_supabase():
        return supabase_db.get_task_by_id(task_id)

    conn = sqlite3.connect(DB_NAME, timeout=15.0)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()
    sql = """
    SELECT t.*,
           COALESCE(u.telegram_nick, '@ученик_' || t.user_id) as author_nick,
           COALESCE(u.full_name, '') as author_name,
           COALESCE(u.role, 'student') as role
    FROM tasks t
    LEFT JOIN users u ON t.user_id = u.id
    WHERE t.id = ?
    """
    cursor.execute(sql, (task_id,))
    row = cursor.fetchone()
    conn.close()
    if not row:
        return None
    d = dict(row)
    d["class_name"] = normalize_class_name(d.get("class_name"), default="") or None
    return d

def get_pending_tasks(user_id: int, class_name: Optional[str] = None, include_completed: bool = False) -> List[Dict[str, Any]]:
    norm_cls = normalize_class_name(class_name, default="")
    if not norm_cls:
        return []
    if is_using_supabase():
        return supabase_db.get_pending_tasks(user_id, norm_cls)

    conn = sqlite3.connect(DB_NAME, timeout=15.0)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()

    if include_completed:
        where_clause = "WHERE t.class_name = ?"
        params: Tuple[Any, ...] = (user_id, norm_cls)
    else:
        where_clause = "WHERE t.class_name = ? AND t.id NOT IN (SELECT task_id FROM user_completions WHERE user_id = ?)"
        params = (user_id, norm_cls, user_id)

    sql = f"""
    SELECT t.id, t.user_id, t.subject, t.description, t.due_date,
           t.class_name as class_name,
           t.last_edited_by, t.last_edited_by_name, t.last_edited_at,
           COALESCE(u.telegram_nick, '@ученик_' || t.user_id) as author_nick,
           COALESCE(u.full_name, '') as author_name,
           COALESCE(u.role, 'student') as role,
           EXISTS(SELECT 1 FROM user_completions uc WHERE uc.user_id = ? AND uc.task_id = t.id) as completed
    FROM tasks t
    LEFT JOIN users u ON t.user_id = u.id
    {where_clause}
    ORDER BY t.due_date ASC
    """
    cursor.execute(sql, params)
    rows = cursor.fetchall()
    tasks = [dict(r) for r in rows]
    for t in tasks:
        t["completed"] = bool(t.get("completed"))
        t["class_name"] = normalize_class_name(t.get("class_name"), default="") or None
    conn.close()
    return tasks

def is_feed_temporarily_unavailable() -> bool:
    if is_using_supabase():
        return supabase_db.was_last_feed_unavailable()
    return False


def get_tasks_with_details(user_id: int, class_name: Optional[str] = None, include_completed: bool = False) -> List[Dict[str, Any]]:
    norm_cls = normalize_class_name(class_name, default="")
    if not norm_cls:
        return []
    if is_using_supabase():
        return supabase_db.get_pending_tasks_with_details(user_id, norm_cls, include_completed=include_completed)

    rows = get_pending_tasks(user_id, norm_cls, include_completed=include_completed)
    if not rows:
        return []
    task_ids = [r["id"] for r in rows]
    materials_by_task, comments_count_by_task = get_materials_and_comments_batch(task_ids)
    last_comments_by_task = get_last_comments_batch(task_ids)
    results = []
    for row in rows:
        task_dict = dict(row)
        task_dict["materials"] = materials_by_task.get(row["id"], [])
        task_dict["comments_count"] = comments_count_by_task.get(row["id"], 0)
        task_dict["last_comment"] = last_comments_by_task.get(row["id"])
        results.append(task_dict)
    return results

def mark_task_done(task_id: int, user_id: int):
    if is_using_supabase():
        return supabase_db.mark_task_done(task_id, user_id)

    conn = sqlite3.connect(DB_NAME, timeout=15.0)
    cursor = conn.cursor()
    sql = "INSERT OR IGNORE INTO user_completions (user_id, task_id) VALUES (?, ?)"
    cursor.execute(sql, (user_id, task_id))
    conn.commit()
    conn.close()

def unmark_task_done(task_id: int, user_id: int) -> bool:
    if is_using_supabase():
        return supabase_db.unmark_task_done(task_id, user_id)

    conn = sqlite3.connect(DB_NAME, timeout=15.0)
    cursor = conn.cursor()
    cursor.execute("DELETE FROM user_completions WHERE user_id = ? AND task_id = ?", (user_id, task_id))
    conn.commit()
    conn.close()
    return True


def _filter_authorized_task_ids_sqlite(
    cursor,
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

    placeholders = ",".join("?" for _ in clean_ids)
    cursor.execute(f"SELECT id, class_name FROM tasks WHERE id IN ({placeholders})", tuple(clean_ids))
    rows = cursor.fetchall()
    norm_cls = normalize_class_name(allowed_class, default="") if allowed_class else ""
    valid_set = set()
    for row_id, raw_cls in rows:
        if not is_admin:
            t_cls = normalize_class_name(raw_cls, default="")
            if not t_cls or t_cls != norm_cls:
                raise PermissionError("Нет доступа к заданиям другого класса")
        valid_set.add(int(row_id))
    return [tid for tid in clean_ids if tid in valid_set]


def mark_tasks_done_batch(
    task_ids: List[int],
    user_id: int,
    allowed_class: Optional[str] = None,
    is_admin: bool = False,
) -> List[int]:
    if is_using_supabase():
        return supabase_db.mark_tasks_done_batch(task_ids, user_id, allowed_class=allowed_class, is_admin=is_admin)

    conn = sqlite3.connect(DB_NAME, timeout=15.0)
    try:
        cursor = conn.cursor()
        valid_ids = _filter_authorized_task_ids_sqlite(cursor, task_ids, allowed_class=allowed_class, is_admin=is_admin)
        if valid_ids:
            cursor.executemany(
                "INSERT OR IGNORE INTO user_completions (user_id, task_id) VALUES (?, ?)",
                [(user_id, tid) for tid in valid_ids],
            )
            conn.commit()
        return valid_ids
    finally:
        conn.close()


def unmark_tasks_done_batch(
    task_ids: List[int],
    user_id: int,
    allowed_class: Optional[str] = None,
    is_admin: bool = False,
) -> List[int]:
    if is_using_supabase():
        return supabase_db.unmark_tasks_done_batch(task_ids, user_id, allowed_class=allowed_class, is_admin=is_admin)

    conn = sqlite3.connect(DB_NAME, timeout=15.0)
    try:
        cursor = conn.cursor()
        valid_ids = _filter_authorized_task_ids_sqlite(cursor, task_ids, allowed_class=allowed_class, is_admin=is_admin)
        if valid_ids:
            placeholders = ",".join("?" for _ in valid_ids)
            cursor.execute(
                f"DELETE FROM user_completions WHERE user_id = ? AND task_id IN ({placeholders})",
                (user_id, *valid_ids),
            )
            conn.commit()
        return valid_ids
    finally:
        conn.close()

_INTERNAL_MATERIAL_PREFIXES = (
    "[ANALYTICS_SNAPSHOT]",
    "[FEEDBACK_SNAPSHOT]",
    "[READ_STATE_SNAPSHOT]",
    "[COMMENT_MEDIA]",
)


def _get_sqlite_actor_row(cursor, user_id: int) -> Dict[str, Any]:
    cursor.execute(
        "SELECT id, telegram_nick, full_name, role, class_name, is_verified FROM users WHERE id = ?",
        (int(user_id),),
    )
    row = cursor.fetchone()
    if not row:
        return {"id": int(user_id), "role": "student", "class_name": None, "is_verified": False}
    return {
        "id": int(row[0]),
        "telegram_nick": row[1],
        "full_name": row[2],
        "role": row[3] or "student",
        "class_name": normalize_class_name(row[4], default="") or None,
        "is_verified": bool(row[5]),
    }


def _authorize_sqlite_task_actor(cursor, task: Dict[str, Any], user_id: Optional[int], action_verb: str) -> tuple[bool, int, str]:
    """Fail-closed проверка прав автора, модератора этого же класса или админа над заданием (SQLite)."""
    try:
        uid = int(user_id or 0)
    except (TypeError, ValueError):
        uid = 0
    if uid <= 0:
        return False, 0, f"{action_verb} задание может только авторизованный пользователь"

    actor = _get_sqlite_actor_row(cursor, uid)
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
    if is_using_supabase():
        return supabase_db.update_task(task_id, subject, description, due_date, user_id, editor_name)

    task = get_task_by_id(task_id)
    if not task:
        return False, "Задание не найдено"

    conn = sqlite3.connect(DB_NAME, timeout=15.0)
    cursor = conn.cursor()

    allowed, uid, err_msg = _authorize_sqlite_task_actor(cursor, task, user_id, "Изменять")
    if not allowed:
        conn.close()
        return False, err_msg

    import datetime
    now_str = datetime.datetime.now().strftime("%Y-%m-%d %H:%M")
    clean_editor_name = editor_name or task.get("author_name") or task.get("author_nick") or "Редактор"
    cursor.execute("""
        UPDATE tasks
        SET subject = ?, description = ?, due_date = ?,
            last_edited_by = ?, last_edited_by_name = ?, last_edited_at = ?
        WHERE id = ?
    """, (subject, description, due_date, uid, clean_editor_name, now_str, task_id))
    conn.commit()
    conn.close()
    return True, "Задание успешно обновлено"

def delete_task(task_id: int, user_id: Optional[int] = None) -> tuple[bool, str]:
    if is_using_supabase():
        return supabase_db.delete_task(task_id, user_id)

    try:
        uid_chk = int(user_id or 0)
    except (TypeError, ValueError):
        uid_chk = 0
    if uid_chk <= 0:
        return False, "Требуется авторизация пользователя"

    task = get_task_by_id(task_id)
    if not task:
        return True, "Задание уже удалено"

    conn = sqlite3.connect(DB_NAME, timeout=15.0)
    cursor = conn.cursor()

    allowed, _, err_msg = _authorize_sqlite_task_actor(cursor, task, uid_chk, "Удалять")
    if not allowed:
        conn.close()
        return False, err_msg

    cursor.execute("DELETE FROM task_materials WHERE task_id = ?", (task_id,))
    cursor.execute("DELETE FROM user_completions WHERE task_id = ?", (task_id,))
    cursor.execute("DELETE FROM tasks WHERE id = ?", (task_id,))
    conn.commit()
    conn.close()
    return True, "Задание удалено"

def delete_material(material_id: int, user_id: Optional[int] = None) -> bool:
    if is_using_supabase():
        return supabase_db.delete_material(material_id, user_id)

    try:
        uid = int(user_id or 0)
    except (TypeError, ValueError):
        uid = 0
    if uid <= 0:
        return False

    conn = sqlite3.connect(DB_NAME, timeout=15.0)
    cursor = conn.cursor()
    cursor.execute(
        "SELECT id, task_id, uploader_id, caption FROM task_materials WHERE id = ?",
        (material_id,),
    )
    row = cursor.fetchone()
    if not row:
        conn.close()
        return False

    _, task_id, uploader_id, caption = row
    cap = str(caption or "")
    if cap.startswith(_INTERNAL_MATERIAL_PREFIXES) or cap.startswith("[COMMENT]"):
        conn.close()
        return False

    actor = _get_sqlite_actor_row(cursor, uid)
    cursor.execute("SELECT user_id, class_name FROM tasks WHERE id = ?", (task_id,))
    t_row = cursor.fetchone()
    task_cls = normalize_class_name(t_row[1], default="") if t_row else ""
    if not is_staff_for_class(actor, task_cls):
        if not actor.get("is_verified") or not actor.get("class_name") or not task_cls or actor["class_name"] != task_cls:
            conn.close()
            return False
        if int(uploader_id or 0) != uid and (not t_row or int(t_row[0] or 0) != uid):
            conn.close()
            return False

    cursor.execute("DELETE FROM task_materials WHERE id = ?", (material_id,))
    conn.commit()
    conn.close()
    return True

def delete_all_tasks(user_id: int):
    conn = sqlite3.connect(DB_NAME, timeout=15.0)
    cursor = conn.cursor()
    sql = "DELETE FROM tasks WHERE user_id = ?"
    cursor.execute(sql, (user_id,))
    conn.commit()
    conn.close()

def get_today_tasks(user_id: int, date_str: str, class_name: Optional[str] = None) -> List[Dict[str, Any]]:
    norm_cls = normalize_class_name(class_name, default="")
    if not norm_cls:
        return []
    tasks = [t for t in get_pending_tasks(user_id, class_name=norm_cls) if str(t.get('due_date')) == str(date_str)]
    task_ids = [t['id'] for t in tasks if 'id' in t]
    if task_ids:
        materials_batch = get_materials_for_tasks_batch(task_ids)
        for t in tasks:
            t['materials'] = materials_batch.get(t['id'], [])
    return tasks

def get_overdue_tasks(user_id: int, today_str: str, class_name: Optional[str] = None) -> List[Dict[str, Any]]:
    norm_cls = normalize_class_name(class_name, default="")
    if not norm_cls:
        return []
    tasks = get_pending_tasks(user_id, class_name=norm_cls)
    return [t for t in tasks if str(t.get('due_date')) < str(today_str)]

def add_material(task_id: int, file_id: str, caption: str, uploader_id: int):
    return add_materials_batch(task_id, [{"file_id": file_id, "caption": caption}], uploader_id)

def add_materials_batch(task_id: int, items: List[Dict[str, str]], uploader_id: int):
    if not items:
        return []
    if is_using_supabase():
        return supabase_db.add_materials_batch(task_id, items, uploader_id)

    conn = sqlite3.connect(DB_NAME, timeout=15.0)
    cursor = conn.cursor()
    created_ids = []
    for item in items:
        cursor.execute("INSERT OR IGNORE INTO task_materials (task_id, file_id, caption, uploader_id) VALUES (?, ?, ?, ?)",
                       (task_id, item["file_id"], item.get("caption", ""), uploader_id))
        created_ids.append(cursor.lastrowid)
    conn.commit()
    conn.close()
    return created_ids

def get_materials_and_comments_batch(task_ids: List[int]) -> Tuple[Dict[int, List[Dict[str, Any]]], Dict[int, int]]:
    """Возвращает материалы и счётчики комментариев для списка заданий за минимальное число запросов."""
    if not task_ids:
        return {}, {}
    if is_using_supabase():
        return supabase_db.get_materials_and_comments_batch(task_ids)
    return get_materials_for_tasks_batch(task_ids), get_comments_count_batch(task_ids)

def get_materials_for_task(task_id: int) -> List[Dict[str, Any]]:
    batch = get_materials_for_tasks_batch([task_id])
    return batch.get(task_id, [])

def get_materials_for_tasks_batch(task_ids: List[int]) -> Dict[int, List[Dict[str, Any]]]:
    if not task_ids:
        return {}
    if is_using_supabase():
        return supabase_db.get_materials_for_tasks_batch(task_ids)

    conn = sqlite3.connect(DB_NAME, timeout=15.0)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()
    placeholders = ",".join("?" for _ in task_ids)
    sql = f"""
        SELECT m.id, m.task_id, m.file_id, m.caption, m.uploader_id,
               COALESCE(u.telegram_nick, '@ученик_' || m.uploader_id) as uploader_nick,
               COALESCE(u.full_name, '') as uploader_name
        FROM task_materials m
        LEFT JOIN users u ON m.uploader_id = u.id
        WHERE m.task_id IN ({placeholders})
        ORDER BY m.id ASC
    """
    cursor.execute(sql, task_ids)
    rows = cursor.fetchall()
    conn.close()

    result: Dict[int, List[Dict[str, Any]]] = {tid: [] for tid in task_ids}
    for r in rows:
        t_id = r["task_id"]
        caption = r["caption"] or ""
        if caption.startswith("[COMMENT]") or caption.startswith(_INTERNAL_MATERIAL_PREFIXES):
            continue
        item = supabase_db.build_material_item(
            mat_id=r["id"],
            task_id=t_id,
            caption=caption,
            uploader_id=r["uploader_id"],
            uploader_nick=r["uploader_nick"],
            uploader_name=r["uploader_name"],
            file_id=r["file_id"] or "",
        )
        result.setdefault(t_id, []).append(item)
    return result

def get_material_by_id(material_id: int) -> Optional[Dict[str, Any]]:
    if is_using_supabase():
        return supabase_db.get_material_by_id(material_id)

    conn = sqlite3.connect(DB_NAME, timeout=15.0)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()
    cursor.execute("SELECT id, task_id, file_id, caption, uploader_id FROM task_materials WHERE id = ?", (material_id,))
    row = cursor.fetchone()
    conn.close()
    return dict(row) if row else None

# ─────────────────────────────────────────────────────────────
# USER NOTIFICATION PREFERENCES (SQLite fallback)
# ─────────────────────────────────────────────────────────────

def normalize_time_str(val: Any) -> Optional[str]:
    """Приводит строку времени к стандартному формату HH:MM (например: '7' -> '07:00', '18:30' -> '18:30')."""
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

def get_notification_prefs(user_id: int) -> Dict[str, Any]:
    if is_using_supabase():
        prefs = supabase_db.get_notification_prefs(user_id)
        if prefs is not None:
            return prefs
    conn = sqlite3.connect(DB_NAME, timeout=15.0)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()
    try:
        cursor.execute("SELECT * FROM user_notification_prefs WHERE user_id = ?", (user_id,))
        row = cursor.fetchone()
        conn.close()
        if row:
            keys = row.keys()
            raw_custom = str(row["custom_time"] or "") if "custom_time" in keys else ""
            c_times = parse_custom_times(raw_custom)
            return {
                "notify_08": False,
                "notify_16": False,
                "notify_18": bool(row["notify_18"]) if "notify_18" in keys else True,
                "notify_weekly": False,
                "notify_today": bool(row["notify_today"]) if "notify_today" in keys else True,
                "notify_tomorrow": bool(row["notify_tomorrow"]) if "notify_tomorrow" in keys else True,
                "notify_2days": bool(row["notify_2days"]) if "notify_2days" in keys else True,
                "notify_overdue": bool(row["notify_overdue"]) if "notify_overdue" in keys else True,
                "notify_custom": bool(row["notify_custom"]) if "notify_custom" in keys else bool(c_times),
                "custom_time": ", ".join(c_times),
                "custom_times": c_times,
            }
    except Exception:
        if conn:
            try:
                conn.close()
            except Exception:
                pass
    return _DEFAULT_PREFS.copy()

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
    if custom_times is not None:
        c_times = parse_custom_times(custom_times)
    else:
        c_times = parse_custom_times(custom_time)
    formatted_custom = ", ".join(c_times)
    has_custom = notify_custom if c_times else False

    saved = False
    if is_using_supabase():
        saved = supabase_db.upsert_notification_prefs(
            user_id, notify_08, notify_16, notify_18, notify_2days, notify_weekly,
            notify_today, notify_tomorrow, notify_overdue, has_custom, formatted_custom, c_times
        )
    if not saved:
        conn = sqlite3.connect(DB_NAME, timeout=15.0)
        cursor = conn.cursor()
        try:
            cursor.execute("""
                INSERT INTO user_notification_prefs (
                    user_id, notify_08, notify_16, notify_18, notify_2days, notify_weekly,
                    notify_today, notify_tomorrow, notify_overdue, notify_custom, custom_time
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(user_id) DO UPDATE SET
                    notify_08 = excluded.notify_08,
                    notify_16 = excluded.notify_16,
                    notify_18 = excluded.notify_18,
                    notify_2days = excluded.notify_2days,
                    notify_weekly = excluded.notify_weekly,
                    notify_today = excluded.notify_today,
                    notify_tomorrow = excluded.notify_tomorrow,
                    notify_overdue = excluded.notify_overdue,
                    notify_custom = excluded.notify_custom,
                    custom_time = excluded.custom_time
            """, (
                user_id,
                int(notify_08), int(notify_16), int(notify_18),
                int(notify_2days), int(notify_weekly),
                int(notify_today), int(notify_tomorrow), int(notify_overdue),
                int(has_custom), str(formatted_custom)
            ))
            conn.commit()
        except Exception:
            try:
                cursor.execute("""
                    INSERT INTO user_notification_prefs (
                        user_id, notify_08, notify_16, notify_18, notify_2days, notify_weekly,
                        notify_today, notify_tomorrow, notify_overdue
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(user_id) DO UPDATE SET
                        notify_08 = excluded.notify_08,
                        notify_16 = excluded.notify_16,
                        notify_18 = excluded.notify_18,
                        notify_2days = excluded.notify_2days,
                        notify_weekly = excluded.notify_weekly,
                        notify_today = excluded.notify_today,
                        notify_tomorrow = excluded.notify_tomorrow,
                        notify_overdue = excluded.notify_overdue
                """, (
                    user_id,
                    int(notify_08), int(notify_16), int(notify_18),
                    int(notify_2days), int(notify_weekly),
                    int(notify_today), int(notify_tomorrow), int(notify_overdue)
                ))
                conn.commit()
            except Exception:
                pass
        finally:
            conn.close()
    return True

# ─────────────────────────────────────────────────────────────
# LEADERBOARD / RATING (КЭШИРОВАНИЕ НА 4 ЧАСА)
# ─────────────────────────────────────────────────────────────

import time
import datetime
import os

_LEADERBOARD_CACHE: Dict[str, Dict[str, Any]] = {}
LEADERBOARD_CACHE_TTL = 4 * 3600  # 4 часа (14400 секунд)

def get_leaderboard(class_name: Optional[str] = None, force_refresh: bool = False) -> List[Dict[str, Any]]:
    norm_cls = normalize_class_name(class_name, default="")
    if not norm_cls:
        return []
    if is_using_supabase():
        res = supabase_db.get_leaderboard(norm_cls, force_refresh=force_refresh)
        if res is not None:
            return res

    now = time.time()
    cached = _LEADERBOARD_CACHE.get(norm_cls)
    if not force_refresh and cached and (now - cached.get("timestamp", 0) < LEADERBOARD_CACHE_TTL):
        return cached.get("data", [])

    try:
        from collections import Counter
        conn = sqlite3.connect(DB_NAME, timeout=15.0)
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        cursor.execute(
            "SELECT id, telegram_nick, full_name, role, class_name, is_verified FROM users WHERE class_name = ? AND is_verified = 1",
            (norm_cls,),
        )
        users_map = {}
        for row in cursor.fetchall():
            uid = int(row["id"])
            if uid in (12345, 999999999, 1087968824):
                continue
            users_map[uid] = dict(row)
        verified_uids = set(users_map.keys())

        cursor.execute("SELECT id, user_id FROM tasks WHERE class_name = ?", (norm_cls,))
        task_rows = cursor.fetchall()
        class_task_ids = {int(r["id"]) for r in task_rows}
        t_counts = Counter(int(r["user_id"]) for r in task_rows if r["user_id"] and int(r["user_id"]) in verified_uids)

        m_counts = Counter()
        c_counts = Counter()
        if class_task_ids:
            ph = ",".join("?" for _ in class_task_ids)
            t_id_tuple = tuple(class_task_ids)
            cursor.execute(f"SELECT uploader_id FROM task_materials WHERE uploader_id IS NOT NULL AND task_id IN ({ph})", t_id_tuple)
            m_counts = Counter(int(r["uploader_id"]) for r in cursor.fetchall() if int(r["uploader_id"]) in verified_uids)

            cursor.execute(f"SELECT user_id FROM user_completions WHERE task_id IN ({ph})", t_id_tuple)
            c_counts = Counter(int(r["user_id"]) for r in cursor.fetchall() if int(r["user_id"]) in verified_uids)
        conn.close()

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
        logger.error(f"Error calculating SQLite leaderboard: {e}")
        return cached.get("data", []) if cached else []

# ─────────────────────────────────────────────────────────────
# АВТООЧИСТКА УСТАРЕВШИХ ЗАДАНИЙ (> 30 ДНЕЙ / ЗА МЕСЯЦ)
# ─────────────────────────────────────────────────────────────

def cleanup_old_tasks(days: int = 30) -> int:
    """
    Полная очистка всех заданий, которым уже за месяц (по умолчанию старше 30 дней).
    Удаляет дочерние записи (материалы, отметки выполнения), сами задания и файлы на диске.
    Поддерживает как Supabase, так и локальный SQLite.
    Возвращает количество удаленных заданий.
    """
    deleted_count = 0
    if is_using_supabase():
        deleted_count = supabase_db.cleanup_old_tasks(days=days)

    try:
        cutoff_date = (datetime.date.today() - datetime.timedelta(days=days)).isoformat()
        conn = sqlite3.connect(DB_NAME, timeout=15.0)
        cursor = conn.cursor()
        cursor.execute("SELECT id FROM tasks WHERE due_date < ?", (cutoff_date,))
        old_ids = [row[0] for row in cursor.fetchall()]
        if old_ids:
            placeholders = ",".join("?" * len(old_ids))
            cursor.execute(f"DELETE FROM task_materials WHERE task_id IN ({placeholders})", old_ids)
            cursor.execute(f"DELETE FROM user_completions WHERE task_id IN ({placeholders})", old_ids)
            cursor.execute(f"DELETE FROM tasks WHERE id IN ({placeholders})", old_ids)
            conn.commit()
            if not is_using_supabase():
                deleted_count = len(old_ids)
            logger.info(f"🧹 SQLite: очищено {len(old_ids)} заданий старше {days} дней (дедлайн до {cutoff_date})")
        conn.close()

        # Очищаем связанные файлы фото из uploads/
        if old_ids and os.path.exists("uploads"):
            prefixes = tuple(f"{tid}_" for tid in old_ids)
            for fname in os.listdir("uploads"):
                if fname.startswith(prefixes):
                    try:
                        os.remove(os.path.join("uploads", fname))
                    except Exception:
                        pass
    except Exception as e:
        logger.error(f"Error in SQLite cleanup_old_tasks: {e}")

    global _LEADERBOARD_CACHE
    _LEADERBOARD_CACHE.clear()
    return deleted_count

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
    norm_cls = _normalize_optional_group_class(class_name)
    if is_using_supabase():
        res = supabase_db.upsert_group_chat(chat_id, title, chat_type, added_by, is_active, remind_time, norm_cls)
        if res:
            return True

    try:
        conn = sqlite3.connect(DB_NAME, timeout=15.0)
        cursor = conn.cursor()
        sql = """
        INSERT INTO group_chats (chat_id, title, chat_type, class_name, is_active, remind_time, added_by, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
        ON CONFLICT(chat_id) DO UPDATE SET
            title = excluded.title,
            chat_type = excluded.chat_type,
            class_name = excluded.class_name,
            is_active = excluded.is_active,
            updated_at = CURRENT_TIMESTAMP
        """
        cursor.execute(sql, (chat_id, title or "Групповой чат", chat_type, norm_cls, is_active, remind_time, added_by))
        conn.commit()
        conn.close()
        return True
    except Exception as e:
        logger.error(f"Error in upsert_group_chat: {e}")
        return False

def get_group_chat(chat_id: int) -> Optional[Dict[str, Any]]:
    """Возвращает информацию о групповом чате."""
    if is_using_supabase():
        res = supabase_db.get_group_chat(chat_id)
        if res is not None:
            return res

    try:
        conn = sqlite3.connect(DB_NAME, timeout=15.0)
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM group_chats WHERE chat_id = ?", (chat_id,))
        row = cursor.fetchone()
        conn.close()
        if not row:
            return None
        d = dict(row)
        d["class_name"] = _normalize_optional_group_class(d.get("class_name"))
        return d
    except Exception as e:
        logger.error(f"Error in get_group_chat: {e}")
        return None

def get_active_group_chats() -> List[Dict[str, Any]]:
    """Возвращает список всех активных привязанных групповых чатов для отправки напоминаний."""
    if is_using_supabase():
        res = supabase_db.get_active_group_chats()
        if res:
            return res

    try:
        conn = sqlite3.connect(DB_NAME, timeout=15.0)
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM group_chats WHERE is_active = 1 AND class_name IS NOT NULL AND TRIM(class_name) != ''")
        rows = cursor.fetchall()
        conn.close()
        out = []
        for r in rows:
            d = dict(r)
            norm_cls = _normalize_optional_group_class(d.get("class_name"))
            if not norm_cls:
                continue
            d["class_name"] = norm_cls
            out.append(d)
        return out
    except Exception as e:
        logger.error(f"Error in get_active_group_chats: {e}")
        return []

def set_group_reminder(chat_id: int, is_active: bool, remind_time: Optional[str] = None) -> bool:
    """Включает/выключает напоминания в группе или меняет время отправки."""
    if is_using_supabase():
        res = supabase_db.set_group_reminder(chat_id, is_active, remind_time)
        if res:
            return True

    try:
        conn = sqlite3.connect(DB_NAME, timeout=15.0)
        cursor = conn.cursor()
        if remind_time:
            norm_time = normalize_time_str(remind_time) or remind_time
            cursor.execute("UPDATE group_chats SET is_active = ?, remind_time = ?, updated_at = CURRENT_TIMESTAMP WHERE chat_id = ?",
                           (1 if is_active else 0, norm_time, chat_id))
        else:
            cursor.execute("UPDATE group_chats SET is_active = ?, updated_at = CURRENT_TIMESTAMP WHERE chat_id = ?",
                           (1 if is_active else 0, chat_id))
        conn.commit()
        conn.close()
        return True
    except Exception as e:
        logger.error(f"Error in set_group_reminder: {e}")
        return False

def get_all_subjects(class_name: Optional[str] = None) -> List[str]:
    """Возвращает список всех уникальных предметов класса из базы данных."""
    norm_cls = normalize_class_name(class_name, default="")
    if not norm_cls:
        return []
    if is_using_supabase():
        res = supabase_db.get_all_subjects(norm_cls)
        if res:
            return res

    try:
        conn = sqlite3.connect(DB_NAME, timeout=15.0)
        cursor = conn.cursor()
        cursor.execute("SELECT DISTINCT subject FROM tasks WHERE class_name = ? ORDER BY subject ASC", (norm_cls,))
        rows = cursor.fetchall()
        conn.close()
        return [r[0] for r in rows if r[0]]
    except Exception as e:
        logger.error(f"Error in get_all_subjects: {e}")
        return []

def get_class_tasks_for_date(
    date_str: str,
    class_name: Optional[str] = None,
    subject: Union[str, List[str], None] = None
) -> List[Dict[str, Any]]:
    """Возвращает все домашние задания класса на конкретную дату с прикрепленными материалами."""
    norm_cls = normalize_class_name(class_name, default="")
    if not norm_cls:
        return []
    if is_using_supabase():
        res = supabase_db.get_class_tasks_for_date(date_str, norm_cls, subject)
        if res is not None:
            return res

    try:
        conn = sqlite3.connect(DB_NAME, timeout=15.0)
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        sql = """
        SELECT t.*,
               COALESCE(u.telegram_nick, '@ученик_' || t.user_id) as author_nick,
               COALESCE(u.full_name, '') as author_name,
               COALESCE(u.role, 'student') as role
        FROM tasks t
        LEFT JOIN users u ON t.user_id = u.id
        WHERE t.due_date = ? AND t.class_name = ?
        ORDER BY t.subject ASC, t.id ASC
        """
        cursor.execute(sql, (date_str, norm_cls))
        rows = cursor.fetchall()
        tasks = [dict(r) for r in rows]
        conn.close()

        if subject:
            if isinstance(subject, str):
                target_subjs = [subject.strip().lower()]
            else:
                target_subjs = [str(s).strip().lower() for s in subject if s and str(s).strip()]
            tasks = [
                t for t in tasks
                if any(ts in (t.get("subject") or "").lower() or (len(ts) >= 4 and ts in (t.get("description") or "").lower()) for ts in target_subjs)
            ]

        task_ids = [t["id"] for t in tasks]
        materials_batch = get_materials_for_tasks_batch(task_ids)
        for t in tasks:
            t["materials"] = materials_batch.get(t["id"], [])
        return tasks
    except Exception as e:
        logger.error(f"Error in get_class_tasks_for_date: {e}")
        return []

def get_upcoming_tasks_for_subject(
    subject_query: Union[str, List[str]],
    start_date_str: str,
    class_name: Optional[str] = None,
    limit: int = 5
) -> List[Dict[str, Any]]:
    """Возвращает ближайшие задания по предмету начиная со start_date_str."""
    norm_cls = normalize_class_name(class_name, default="")
    if not norm_cls:
        return []
    if is_using_supabase():
        res = supabase_db.get_upcoming_tasks_for_subject(subject_query, start_date_str, norm_cls, limit)
        if res is not None:
            return res

    try:
        conn = sqlite3.connect(DB_NAME, timeout=15.0)
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        sql = """
        SELECT t.*,
               COALESCE(u.telegram_nick, '@ученик_' || t.user_id) as author_nick,
               COALESCE(u.full_name, '') as author_name,
               COALESCE(u.role, 'student') as role
        FROM tasks t
        LEFT JOIN users u ON t.user_id = u.id
        WHERE t.due_date >= ? AND t.class_name = ?
        ORDER BY t.due_date ASC, t.id ASC
        """
        cursor.execute(sql, (start_date_str, norm_cls))
        rows = cursor.fetchall()
        tasks = [dict(r) for r in rows]
        conn.close()

        if subject_query:
            if isinstance(subject_query, str):
                target_subjs = [subject_query.strip().lower()]
            else:
                target_subjs = [str(s).strip().lower() for s in subject_query if s and str(s).strip()]
            tasks = [
                t for t in tasks
                if any(ts in (t.get("subject") or "").lower() or (len(ts) >= 4 and ts in (t.get("description") or "").lower()) for ts in target_subjs)
            ]

        tasks = tasks[:limit]
        task_ids = [t["id"] for t in tasks]
        materials_batch = get_materials_for_tasks_batch(task_ids)
        for t in tasks:
            t["materials"] = materials_batch.get(t["id"], [])
        return tasks
    except Exception as e:
        logger.error(f"Error in get_upcoming_tasks_for_subject: {e}")
        return []

# ─────────────────────────────────────────────────────────────
# КОММЕНТАРИИ К ДОМАШНИМ ЗАДАНИЯМ (TASK COMMENTS)
# ─────────────────────────────────────────────────────────────

def _normalize_comment_ts(val: Optional[str]) -> str:
    s = str(val or "").strip()
    if not s:
        return ""
    if len(s) == 19 and s[10] == " ":
        return s.replace(" ", "T") + "Z"
    return s


def add_task_comment(task_id: int, user_id: int, text: str, author_name: Optional[str] = None, author_nick: Optional[str] = None) -> Optional[Dict[str, Any]]:
    """Добавляет новый комментарий к заданию."""
    res_supa = None
    if is_using_supabase():
        res_supa = supabase_db.add_task_comment(task_id, user_id, text, author_name, author_nick)

    from datetime import datetime as _dt, timezone as _tz
    now_iso = (res_supa or {}).get("created_at") or _dt.now(_tz.utc).isoformat()
    try:
        conn = sqlite3.connect(DB_NAME, timeout=15.0)
        cursor = conn.cursor()
        cursor.execute(
            "INSERT INTO task_comments (task_id, user_id, author_name, author_nick, text, created_at) VALUES (?, ?, ?, ?, ?, ?)",
            (task_id, user_id, author_name or "", author_nick or "", text.strip(), now_iso)
        )
        local_id = cursor.lastrowid
        conn.commit()
        conn.close()

        if res_supa:
            return res_supa

        return {
            "id": local_id,
            "task_id": task_id,
            "user_id": user_id,
            "text": text.strip(),
            "author_name": author_name or "",
            "author_nick": author_nick or f"@{user_id}",
            "author_role": "student",
            "created_at": now_iso
        }
    except Exception as e:
        logger.error(f"Error in SQLite add_task_comment: {e}")
        return res_supa

def get_task_comments(task_id: int) -> List[Dict[str, Any]]:
    """Возвращает все комментарии к заданию."""
    if is_using_supabase():
        supa_comments = supabase_db.get_task_comments(task_id)
        if supa_comments is not None and len(supa_comments) > 0:
            return supa_comments

    try:
        conn = sqlite3.connect(DB_NAME, timeout=15.0)
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        sql = """
            SELECT c.id, c.task_id, c.user_id, c.text, c.created_at,
                   COALESCE(NULLIF(u.full_name, ''), NULLIF(c.author_name, ''), 'Ученик') as author_name,
                   COALESCE(NULLIF(u.telegram_nick, ''), NULLIF(c.author_nick, ''), '@ученик_' || c.user_id) as author_nick,
                   COALESCE(u.role, 'student') as author_role
            FROM task_comments c
            LEFT JOIN users u ON c.user_id = u.id
            WHERE c.task_id = ?
            ORDER BY c.id ASC
        """
        cursor.execute(sql, (task_id,))
        rows = cursor.fetchall()
        comments = []
        for r in rows:
            item = dict(r)
            item["created_at"] = _normalize_comment_ts(item.get("created_at"))
            comments.append(item)
        conn.close()
        return comments
    except Exception as e:
        logger.error(f"Error in SQLite get_task_comments: {e}")
        return []

def get_comments_count_batch(task_ids: List[int]) -> Dict[int, int]:
    """Возвращает количество комментариев для списка заданий {task_id: count}."""
    if not task_ids:
        return {}
    if is_using_supabase():
        return supabase_db.get_comments_count_batch(task_ids)

    try:
        conn = sqlite3.connect(DB_NAME, timeout=15.0)
        cursor = conn.cursor()
        placeholders = ",".join("?" for _ in task_ids)
        sql = f"""
            SELECT task_id, COUNT(*) as cnt
            FROM task_comments
            WHERE task_id IN ({placeholders})
            GROUP BY task_id
        """
        cursor.execute(sql, task_ids)
        rows = cursor.fetchall()
        counts = {tid: 0 for tid in task_ids}
        for tid, cnt in rows:
            counts[tid] = cnt
        conn.close()
        return counts
    except Exception as e:
        logger.error(f"Error in SQLite get_comments_count_batch: {e}")
        return {tid: 0 for tid in task_ids}


def get_last_comments_batch(task_ids: List[int]) -> Dict[int, Optional[Dict[str, Any]]]:
    """Возвращает последний комментарий для каждого task_id для превью и сортировки в обсуждениях."""
    if not task_ids:
        return {}
    result: Dict[int, Optional[Dict[str, Any]]] = {tid: None for tid in task_ids}
    try:
        conn = sqlite3.connect(DB_NAME, timeout=15.0)
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        placeholders = ",".join("?" for _ in task_ids)
        sql = f"""
            SELECT c.id, c.task_id, c.user_id, c.text, c.created_at,
                   COALESCE(NULLIF(u.full_name, ''), u.telegram_nick, NULLIF(c.author_name, ''), 'Ученик') as author_name
            FROM task_comments c
            LEFT JOIN users u ON c.user_id = u.id
            WHERE c.task_id IN ({placeholders})
            ORDER BY c.id ASC
        """
        cursor.execute(sql, task_ids)
        for r in cursor.fetchall():
            t_id = r["task_id"]
            text_val = str(r["text"] or "").strip()
            has_photo = text_val.startswith(("[PHOTO]", "[PHOTO:", "📷"))
            result[t_id] = {
                "id": r["id"],
                "user_id": r["user_id"],
                "author_name": str(r["author_name"] or "").strip(),
                "text": text_val,
                "has_photo": has_photo,
                "created_at": _normalize_comment_ts(r["created_at"]),
            }
        conn.close()
        return result
    except Exception as e:
        logger.error(f"Error in SQLite get_last_comments_batch: {e}")
        return result

def delete_task_comment(comment_id: Any, user_id: int = 0) -> bool:
    """Удаляет комментарий (с обязательной проверкой авторства/админа)."""
    if isinstance(comment_id, dict):
        comment_id = comment_id.get("id", 0)
    try:
        comment_id = int(comment_id)
        uid = int(user_id or 0)
    except (ValueError, TypeError):
        return False

    if comment_id <= 0 or uid <= 0:
        return False

    if is_using_supabase():
        res = supabase_db.delete_task_comment(comment_id, uid)
        if res:
            try:
                conn = sqlite3.connect(DB_NAME, timeout=15.0)
                cursor = conn.cursor()
                cursor.execute("DELETE FROM task_comments WHERE id = ?", (comment_id,))
                conn.commit()
                conn.close()
            except Exception:
                pass
            return True
        return False

    try:
        conn = sqlite3.connect(DB_NAME, timeout=15.0)
        cursor = conn.cursor()
        actor = _get_sqlite_actor_row(cursor, uid)
        cursor.execute(
            """
            SELECT c.user_id, t.class_name
            FROM task_comments c
            LEFT JOIN tasks t ON c.task_id = t.id
            WHERE c.id = ?
            """,
            (comment_id,),
        )
        c_row = cursor.fetchone()
        if not c_row:
            conn.close()
            return False
        author_uid = int(c_row[0] or 0)
        task_cls = normalize_class_name(c_row[1], default="")
        if not is_staff_for_class(actor, task_cls):
            if not actor.get("is_verified") or not actor.get("class_name") or actor["class_name"] != task_cls:
                conn.close()
                return False
            if author_uid != uid:
                conn.close()
                return False
        cursor.execute("DELETE FROM task_comments WHERE id = ?", (comment_id,))
        conn.commit()
        conn.close()
        return True
    except Exception as e:
        logger.error(f"Error in SQLite delete_task_comment: {e}")
        return False

def _merge_analytics_maps(
    base_users: Dict[int, Dict[str, Any]],
    extra_users: Dict[int, Dict[str, Any]],
    base_actions: Dict[str, Dict[str, Any]],
    extra_actions: Dict[str, Dict[str, Any]],
    base_events: List[Dict[str, Any]],
    extra_events: List[Dict[str, Any]],
    event_limit: int = 1500,
) -> Tuple[Dict[int, Dict[str, Any]], Dict[str, Dict[str, Any]], List[Dict[str, Any]]]:
    for uid, u in extra_users.items():
        cur = base_users.get(uid)
        if not cur:
            base_users[uid] = dict(u)
            continue
        cur["visits"] = max(int(cur.get("visits") or 0), int(u.get("visits") or 0))
        cur["clicks"] = max(int(cur.get("clicks") or 0), int(u.get("clicks") or 0))
        cur["bot_calls"] = max(int(cur.get("bot_calls") or 0), int(u.get("bot_calls") or 0))
        if float(u.get("last_seen") or 0.0) >= float(cur.get("last_seen") or 0.0):
            cur["last_seen"] = float(u.get("last_seen") or 0.0)
            if u.get("last_action"):
                cur["last_action"] = u["last_action"]
            cur["explicit_offline"] = bool(u.get("explicit_offline"))
            if u.get("platform"):
                cur["platform"] = u["platform"]
        f_cur = float(cur.get("first_seen") or 0.0)
        f_ext = float(u.get("first_seen") or 0.0)
        if f_ext > 0 and (f_cur <= 0 or f_ext < f_cur):
            cur["first_seen"] = f_ext
        if u.get("name") and not cur.get("name"):
            cur["name"] = u["name"]
        if u.get("nick") and not cur.get("nick"):
            cur["nick"] = u["nick"]

    for k, a in extra_actions.items():
        cur_a = base_actions.get(k)
        if not cur_a:
            base_actions[k] = dict(a)
        else:
            cur_a["clicks"] = max(int(cur_a.get("clicks") or 0), int(a.get("clicks") or 0))
            if a.get("label") and not cur_a.get("label"):
                cur_a["label"] = a["label"]

    seen = set()
    merged: List[Dict[str, Any]] = []
    for ev in base_events + extra_events:
        sig = (round(float(ev.get("ts") or 0.0), 2), int(ev.get("user_id") or 0), str(ev.get("type") or ""), str(ev.get("key") or ""))
        if sig in seen:
            continue
        seen.add(sig)
        merged.append(ev)
    merged.sort(key=lambda x: float(x.get("ts") or 0.0))
    return base_users, base_actions, merged[-int(event_limit):]


def load_analytics_snapshot(event_limit: int = 1500) -> Tuple[Dict[int, Dict[str, Any]], Dict[str, Dict[str, Any]], List[Dict[str, Any]]]:
    """Загружает аналитику из WAL SQLite и постоянного хранилища Supabase (чтобы переживать деплои)."""
    users_map: Dict[int, Dict[str, Any]] = {}
    actions_map: Dict[str, Dict[str, Any]] = {}
    log_events: List[Dict[str, Any]] = []
    try:
        conn = sqlite3.connect(DB_NAME, timeout=10.0)
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()
        cur.execute("SELECT user_id, name, nick, platform, visits, clicks, COALESCE(bot_calls, 0) as bot_calls, last_seen, first_seen, last_action, status FROM analytics_users")
        for r in cur.fetchall():
            uid = int(r["user_id"])
            users_map[uid] = {
                "user_id": uid,
                "name": r["name"] or "",
                "nick": r["nick"] or "",
                "platform": r["platform"] or "Web",
                "visits": int(r["visits"] or 0),
                "clicks": int(r["clicks"] or 0),
                "bot_calls": int(r["bot_calls"] or 0),
                "last_seen": float(r["last_seen"] or 0.0),
                "first_seen": float(r["first_seen"] or 0.0),
                "last_action": r["last_action"] or "",
                "explicit_offline": (r["status"] == "offline"),
            }
        cur.execute("SELECT action_key, label, clicks FROM analytics_actions")
        for r in cur.fetchall():
            k = str(r["action_key"])
            actions_map[k] = {
                "key": k,
                "label": r["label"] or k,
                "clicks": int(r["clicks"] or 0),
            }
        cur.execute(
            "SELECT ts, user_id, event_type, action_key, label, platform, COALESCE(chat_type, '') as chat_type FROM analytics_events ORDER BY id DESC LIMIT ?",
            (int(event_limit),),
        )
        rows = cur.fetchall()
        for r in reversed(rows):
            log_events.append({
                "ts": float(r["ts"] or 0.0),
                "user_id": int(r["user_id"] or 0),
                "type": r["event_type"] or "click",
                "key": r["action_key"] or "",
                "label": r["label"] or "",
                "platform": r["platform"] or "Web",
                "chat_type": r["chat_type"] or "",
            })
        conn.close()
    except Exception as e:
        logger.warning(f"load_analytics_snapshot note: {e}")

    if is_using_supabase():
        try:
            sb_u, sb_a, sb_e = supabase_db.load_analytics_snapshot_supabase()
            users_map, actions_map, log_events = _merge_analytics_maps(
                users_map, sb_u, actions_map, sb_a, log_events, sb_e, event_limit=event_limit
            )
        except Exception as e:
            logger.warning(f"Supabase analytics hydrate note: {e}")

    return users_map, actions_map, log_events


def touch_user_presence(
    user_id: int,
    platform: str,
    telegram_nick: Optional[str] = None,
    full_name: Optional[str] = None,
    ts: Optional[float] = None,
) -> bool:
    """Обновляет last_seen_at и last_platform пользователя в SQLite и Supabase."""
    try:
        uid = int(user_id or 0)
    except (TypeError, ValueError):
        return False
    if uid <= 0 or is_excluded_analytics_identity(user_id=uid, telegram_nick=telegram_nick):
        return False
    ts_val = float(ts) if ts and float(ts) > 0 else time.time()
    plat = str(platform or "Web")[:24]
    try:
        conn = sqlite3.connect(DB_NAME, timeout=10.0)
        cur = conn.cursor()
        cur.execute(
            "UPDATE users SET last_seen_at = ?, last_platform = ? WHERE id = ?",
            (ts_val, plat, uid),
        )
        conn.commit()
        conn.close()
    except Exception:
        pass
    if is_using_supabase():
        return supabase_db.touch_user_presence_supabase(
            uid, plat, telegram_nick=telegram_nick, full_name=full_name, ts=ts_val
        )
    return True


def save_analytics_snapshot(
    users_items: List[Dict[str, Any]],
    actions_items: List[Dict[str, Any]],
    new_events: Optional[List[Dict[str, Any]]] = None,
    all_events: Optional[List[Dict[str, Any]]] = None,
) -> None:
    """Атомарно сохраняет статистику в локальную WAL SQLite и постоянное хранилище Supabase (вне HTTP-потока)."""
    if not users_items and not actions_items and not new_events:
        return
    try:
        conn = sqlite3.connect(DB_NAME, timeout=10.0)
        cur = conn.cursor()
        if users_items:
            cur.executemany(
                """
                INSERT INTO analytics_users (user_id, name, nick, platform, visits, clicks, bot_calls, last_seen, first_seen, last_action, status)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(user_id) DO UPDATE SET
                    name = CASE WHEN excluded.name != '' THEN excluded.name ELSE analytics_users.name END,
                    nick = CASE WHEN excluded.nick != '' THEN excluded.nick ELSE analytics_users.nick END,
                    platform = COALESCE(NULLIF(excluded.platform, ''), analytics_users.platform),
                    visits = MAX(analytics_users.visits, excluded.visits),
                    clicks = MAX(analytics_users.clicks, excluded.clicks),
                    bot_calls = MAX(COALESCE(analytics_users.bot_calls, 0), excluded.bot_calls),
                    last_seen = MAX(analytics_users.last_seen, excluded.last_seen),
                    first_seen = CASE
                        WHEN analytics_users.first_seen <= 0 THEN excluded.first_seen
                        WHEN excluded.first_seen <= 0 THEN analytics_users.first_seen
                        ELSE MIN(analytics_users.first_seen, excluded.first_seen)
                    END,
                    last_action = CASE WHEN excluded.last_action != '' THEN excluded.last_action ELSE analytics_users.last_action END,
                    status = excluded.status
                """,
                [
                    (
                        int(u["user_id"]),
                        str(u.get("name") or "")[:120],
                        str(u.get("nick") or "")[:80],
                        str(u.get("platform") or "Web")[:24],
                        int(u.get("visits") or 0),
                        int(u.get("clicks") or 0),
                        int(u.get("bot_calls") or 0),
                        float(u.get("last_seen") or 0.0),
                        float(u.get("first_seen") or 0.0),
                        str(u.get("last_action") or "")[:140],
                        "offline" if u.get("explicit_offline") else "online",
                    )
                    for u in users_items
                ],
            )
        if actions_items:
            cur.executemany(
                """
                INSERT INTO analytics_actions (action_key, label, clicks)
                VALUES (?, ?, ?)
                ON CONFLICT(action_key) DO UPDATE SET
                    label = CASE WHEN excluded.label != '' THEN excluded.label ELSE analytics_actions.label END,
                    clicks = MAX(analytics_actions.clicks, excluded.clicks)
                """,
                [
                    (str(a["key"])[:100], str(a.get("label") or a["key"])[:120], int(a.get("clicks") or 0))
                    for a in actions_items
                ],
            )
        if new_events:
            cur.executemany(
                """
                INSERT INTO analytics_events (ts, user_id, event_type, action_key, label, platform, chat_type)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        float(ev.get("ts") or 0.0),
                        int(ev.get("user_id") or 0),
                        str(ev.get("type") or "click")[:24],
                        str(ev.get("key") or "")[:100],
                        str(ev.get("label") or "")[:140],
                        str(ev.get("platform") or "Web")[:24],
                        str(ev.get("chat_type") or "")[:16],
                    )
                    for ev in new_events
                    if int(ev.get("user_id") or 0) > 0
                ],
            )
            cur.execute("SELECT COUNT(*) FROM analytics_events")
            total_rows = cur.fetchone()[0]
            if total_rows > 2500:
                cur.execute(
                    "DELETE FROM analytics_events WHERE id NOT IN (SELECT id FROM analytics_events ORDER BY id DESC LIMIT 2000)"
                )
        conn.commit()
        conn.close()
    except Exception as e:
        logger.warning(f"save_analytics_snapshot note: {e}")

    if is_using_supabase():
        try:
            events_for_sb = all_events if all_events is not None else (new_events or [])
            supabase_db.save_analytics_snapshot_supabase(
                users_items, actions_items, events_for_sb, new_events=new_events
            )
        except Exception as e:
            logger.warning(f"Supabase analytics save note: {e}")


_DB_ANALYTICS_DEDUP: Dict[Tuple[Any, ...], float] = {}
_DB_ANALYTICS_DEDUP_LOCK = threading.Lock()


def clear_analytics_snapshot() -> None:
    """Полностью очищает локальную аналитику и данные аналитики в Supabase для нового периода сбора."""
    with _DB_ANALYTICS_DEDUP_LOCK:
        _DB_ANALYTICS_DEDUP.clear()
    try:
        conn = sqlite3.connect(DB_NAME, timeout=10.0)
        cur = conn.cursor()
        cur.execute("DELETE FROM analytics_users")
        cur.execute("DELETE FROM analytics_actions")
        cur.execute("DELETE FROM analytics_events")
        try:
            cur.execute("UPDATE users SET last_seen_at = 0, last_platform = NULL")
        except Exception:
            pass
        conn.commit()
        conn.close()
    except Exception as e:
        logger.warning(f"clear_analytics_snapshot note: {e}")
    if is_using_supabase():
        try:
            supabase_db.clear_analytics_snapshot_supabase()
        except Exception as e:
            logger.warning(f"Supabase clear analytics note: {e}")


def record_analytics_events_batch(events: List[Dict[str, Any]]) -> None:
    """Записывает пачку событий аналитики в SQLite и Supabase с защитой от дублей (3 сек)."""
    if not events:
        return
    clean_events: List[Dict[str, Any]] = []
    with _DB_ANALYTICS_DEDUP_LOCK:
        for ev in events:
            if not isinstance(ev, dict):
                continue
            uid = int(ev.get("user_id") or 0)
            if uid <= 0 or is_excluded_analytics_identity(user_id=uid):
                continue
            ev_ts = float(ev.get("ts") or time.time())
            ev_type = str(ev.get("type") or "click").strip().lower()[:24]
            ev_key = str(ev.get("key") or ev.get("action_key") or ev_type).strip().lower()[:100]
            ev_lbl = str(ev.get("label") or ev_key).strip().lower()[:140]
            plat = str(ev.get("platform") or "Web").strip()
            if ev_type == "heartbeat":
                continue
            if ev_type in ("visit", "app_opened"):
                dkey: Tuple[Any, ...] = (uid, "visit_any")
            elif plat.upper() == "TG_BOT" or ev_type in ("bot_command", "bot_callback"):
                dkey = (uid, "bot", ev_key or ev_lbl)
            else:
                dkey = (uid, ev_type, ev_key or ev_lbl)
            prev_ts = _DB_ANALYTICS_DEDUP.get(dkey)
            if prev_ts is not None and 0.0 <= (ev_ts - prev_ts) <= 3.0:
                continue
            if len(_DB_ANALYTICS_DEDUP) > 4000:
                cutoff = ev_ts - 60.0
                stale = [k for k, t_val in _DB_ANALYTICS_DEDUP.items() if t_val < cutoff][:1000]
                for k in stale:
                    _DB_ANALYTICS_DEDUP.pop(k, None)
            _DB_ANALYTICS_DEDUP[dkey] = ev_ts
            clean_events.append(ev)
    if not clean_events:
        return
    try:
        conn = sqlite3.connect(DB_NAME, timeout=10.0)
        cur = conn.cursor()
        cur.executemany(
            """
            INSERT INTO analytics_events (ts, user_id, event_type, action_key, label, platform, chat_type)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    float(ev.get("ts") or time.time()),
                    int(ev.get("user_id") or 0),
                    str(ev.get("type") or "click")[:24],
                    str(ev.get("key") or "")[:100],
                    str(ev.get("label") or "")[:140],
                    str(ev.get("platform") or "Web")[:24],
                    str(ev.get("chat_type") or "")[:16],
                )
                for ev in clean_events
            ],
        )
        conn.commit()
        conn.close()
    except Exception:
        pass
    if is_using_supabase():
        try:
            supabase_db.insert_analytics_events_supabase(clean_events)
        except Exception:
            pass


def get_historical_activity(limit: int = 250) -> Dict[str, Any]:
    """Возвращает историческую активность учеников из постоянных таблиц Supabase или SQLite."""
    if is_using_supabase():
        return supabase_db.get_supabase_historical_activity(limit=limit)

    events: List[Dict[str, Any]] = []
    users_summary: List[Dict[str, Any]] = []
    excluded_uids: List[int] = []
    try:
        conn = sqlite3.connect(DB_NAME, timeout=10.0)
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()
        cur.execute("SELECT id, telegram_nick, full_name, role, COALESCE(last_seen_at, 0) as last_seen_at, COALESCE(last_platform, '') as last_platform FROM users")
        users_by_id = {int(r["id"]): dict(r) for r in cur.fetchall()}
        stats: Dict[int, Dict[str, Any]] = {}
        for uid, u in users_by_id.items():
            if is_excluded_analytics_identity(uid, u.get("telegram_nick"), u.get("role")):
                excluded_uids.append(uid)
                continue
            ls = float(u.get("last_seen_at") or 0.0)
            lp = str(u.get("last_platform") or "")
            if ls > 0:
                stats[uid] = {
                    "user_id": uid,
                    "name": (u.get("full_name") or u.get("telegram_nick") or f"Ученик #{uid}"),
                    "nick": u.get("telegram_nick") or "",
                    "last_seen": ls,
                    "last_action": f"Был в {lp or 'приложении'}",
                    "last_platform": lp,
                    "db_actions": 1,
                    "write_actions": 0,
                }
        cur.execute("SELECT user_id, subject FROM tasks")
        for r in cur.fetchall():
            uid = int(r["user_id"] or 0)
            u = users_by_id.get(uid) or {}
            if uid <= 0 or is_excluded_analytics_identity(uid, u.get("telegram_nick"), u.get("role")):
                continue
            st = stats.setdefault(uid, {
                "user_id": uid,
                "name": (u.get("full_name") or u.get("telegram_nick") or f"Ученик #{uid}"),
                "nick": u.get("telegram_nick") or "",
                "last_seen": 0.0,
                "last_action": f"Добавил Д/З: {r['subject']}",
                "last_platform": "",
                "db_actions": 0,
                "write_actions": 0,
            })
            st["db_actions"] += 1
            st["write_actions"] += 1
        cur.execute("SELECT user_id FROM user_completions")
        for r in cur.fetchall():
            uid = int(r["user_id"] or 0)
            u = users_by_id.get(uid) or {}
            if uid <= 0 or is_excluded_analytics_identity(uid, u.get("telegram_nick"), u.get("role")):
                continue
            st = stats.setdefault(uid, {
                "user_id": uid,
                "name": (u.get("full_name") or u.get("telegram_nick") or f"Ученик #{uid}"),
                "nick": u.get("telegram_nick") or "",
                "last_seen": 0.0,
                "last_action": "Отметил Д/З выполненным",
                "last_platform": "",
                "db_actions": 0,
                "write_actions": 0,
            })
            st["db_actions"] += 1
            st["write_actions"] += 1
        conn.close()
        users_summary = sorted(stats.values(), key=lambda x: -float(x["last_seen"] or 0.0))
    except Exception:
        pass
    return {"events": events, "users_summary": users_summary, "excluded_uids": excluded_uids}

def _default_feedback_snapshot() -> Dict[str, Any]:
    return {
        "v": 1,
        "next_id": 1,
        "items": [],
        "user_submissions": {},
        "blocked_users": [],
        "spam_blocked": 0,
    }


def _normalize_feedback_snapshot(raw: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    snap = _default_feedback_snapshot()
    if not isinstance(raw, dict):
        return snap

    items_out: List[Dict[str, Any]] = []
    max_id = 0
    for it in raw.get("items") or []:
        if not isinstance(it, dict):
            continue
        fid = int(it.get("id") or 0)
        uid = int(it.get("user_id") or 0)
        txt = str(it.get("text") or "").strip()
        if fid <= 0 or uid <= 0 or not txt:
            continue
        max_id = max(max_id, fid)
        items_out.append({
            "id": fid,
            "user_id": uid,
            "name": str(it.get("name") or "")[:120],
            "nick": str(it.get("nick") or "")[:80],
            "category": str(it.get("category") or "idea")[:24],
            "rating": max(0, min(5, int(it.get("rating") or 0))),
            "text": txt[:800],
            "text_hash": str(it.get("text_hash") or "")[:64],
            "platform": str(it.get("platform") or "Web")[:24],
            "verified_tg": bool(it.get("verified_tg")),
            "status": str(it.get("status") or "new")[:24],
            "admin_note": str(it.get("admin_note") or "")[:300],
            "created_at": float(it.get("created_at") or 0.0),
            "updated_at": float(it.get("updated_at") or 0.0),
        })

    snap["items"] = items_out[-500:]
    snap["next_id"] = max(int(raw.get("next_id") or 1), max_id + 1)

    us_clean: Dict[str, List[float]] = {}
    cutoff = time.time() - 172800.0
    for k, ts_list in (raw.get("user_submissions") or {}).items():
        if not str(k).isdigit() or not isinstance(ts_list, list):
            continue
        valid_ts = sorted(float(x) for x in ts_list if isinstance(x, (int, float)) and float(x) > cutoff)[-20:]
        if valid_ts:
            us_clean[str(k)] = valid_ts
    snap["user_submissions"] = us_clean

    blocked = []
    for u in raw.get("blocked_users") or []:
        try:
            ui = int(u)
            if ui > 0 and ui not in blocked:
                blocked.append(ui)
        except (TypeError, ValueError):
            pass
    snap["blocked_users"] = blocked
    snap["spam_blocked"] = max(0, int(raw.get("spam_blocked") or 0))
    return snap


def load_feedback_snapshot() -> Dict[str, Any]:
    """Загружает отзывы и антиспам-историю из SQLite и Supabase (с автослиянием по ID)."""
    local_raw: Dict[str, Any] = _default_feedback_snapshot()
    try:
        conn = sqlite3.connect(DB_NAME, timeout=10.0)
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()
        cur.execute(
            "SELECT id, user_id, name, nick, category, rating, text, text_hash, platform, verified_tg, status, admin_note, created_at, updated_at FROM feedback_items ORDER BY id ASC"
        )
        local_raw["items"] = [dict(r) for r in cur.fetchall()]
        cur.execute("SELECT meta_key, meta_value FROM feedback_meta")
        for r in cur.fetchall():
            mk = r["meta_key"]
            mv = r["meta_value"]
            if mk in ("next_id", "spam_blocked"):
                try:
                    local_raw[mk] = int(mv)
                except ValueError:
                    pass
            elif mk in ("user_submissions", "blocked_users"):
                try:
                    local_raw[mk] = json.loads(mv)
                except Exception:
                    pass
        conn.close()
    except Exception as e:
        logger.warning(f"load_feedback_snapshot sqlite note: {e}")

    local_norm = _normalize_feedback_snapshot(local_raw)
    if is_using_supabase():
        try:
            sb_raw = supabase_db.load_feedback_snapshot_supabase()
            if sb_raw is not None:
                return _normalize_feedback_snapshot(sb_raw)
        except Exception as e:
            logger.warning(f"load_feedback_snapshot supabase note: {e}")
    return local_norm


def save_feedback_snapshot(snapshot: Dict[str, Any]) -> bool:
    """Атомарно сохраняет отзывы и антиспам-данные в локальную SQLite и постоянный снимок Supabase."""
    norm = _normalize_feedback_snapshot(snapshot)
    ok_sqlite = False
    try:
        conn = sqlite3.connect(DB_NAME, timeout=10.0)
        cur = conn.cursor()
        cur.execute("DELETE FROM feedback_items")
        if norm["items"]:
            cur.executemany(
                """
                INSERT INTO feedback_items (id, user_id, name, nick, category, rating, text, text_hash, platform, verified_tg, status, admin_note, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        int(it["id"]),
                        int(it["user_id"]),
                        it["name"],
                        it["nick"],
                        it["category"],
                        int(it["rating"]),
                        it["text"],
                        it["text_hash"],
                        it["platform"],
                        1 if it["verified_tg"] else 0,
                        it["status"],
                        it["admin_note"],
                        float(it["created_at"]),
                        float(it["updated_at"]),
                    )
                    for it in norm["items"]
                ],
            )
        meta_rows = [
            ("next_id", str(norm["next_id"])),
            ("spam_blocked", str(norm["spam_blocked"])),
            ("user_submissions", json.dumps(norm["user_submissions"], ensure_ascii=False)),
            ("blocked_users", json.dumps(norm["blocked_users"], ensure_ascii=False)),
        ]
        cur.executemany(
            """
            INSERT INTO feedback_meta (meta_key, meta_value) VALUES (?, ?)
            ON CONFLICT(meta_key) DO UPDATE SET meta_value = excluded.meta_value
            """,
            meta_rows,
        )
        conn.commit()
        conn.close()
        ok_sqlite = True
    except Exception as e:
        logger.warning(f"save_feedback_snapshot sqlite note: {e}")

    ok_sb = True
    if is_using_supabase():
        try:
            ok_sb = supabase_db.save_feedback_snapshot_supabase(norm)
        except Exception as e:
            logger.warning(f"save_feedback_snapshot supabase note: {e}")
            ok_sb = False

    return ok_sqlite or ok_sb


def load_read_state_snapshot() -> Dict[int, Dict[int, int]]:
    """Загружает статусы прочитанных комментариев из SQLite и Supabase для синхронизации между устройствами."""
    out: Dict[int, Dict[int, int]] = {}
    try:
        conn = sqlite3.connect(DB_NAME, timeout=10.0)
        cur = conn.cursor()
        cur.execute("SELECT user_id, task_id, seen_count FROM comment_read_state")
        for r in cur.fetchall():
            uid, tid, cnt = int(r[0]), int(r[1]), max(0, int(r[2]))
            if uid > 0 and tid > 0:
                out.setdefault(uid, {})[tid] = cnt
        conn.close()
    except Exception as e:
        logger.warning(f"load_read_state_snapshot sqlite note: {e}")

    if is_using_supabase():
        try:
            sb_raw = supabase_db.load_read_state_snapshot_supabase()
            users_obj = sb_raw.get("users") if isinstance(sb_raw, dict) else None
            if isinstance(users_obj, dict):
                merged: Dict[int, Dict[int, int]] = {}
                for uid_s, tmap in users_obj.items():
                    if not str(uid_s).isdigit() or not isinstance(tmap, dict):
                        continue
                    uid = int(uid_s)
                    if uid <= 0:
                        continue
                    cleaned: Dict[int, int] = {}
                    for tid_s, cnt_v in tmap.items():
                        if not str(tid_s).isdigit():
                            continue
                        tid = int(tid_s)
                        if tid > 0:
                            cleaned[tid] = max(0, int(cnt_v or 0))
                    if cleaned:
                        merged[uid] = cleaned
                if merged:
                    return merged
        except Exception as e:
            logger.warning(f"load_read_state_snapshot supabase note: {e}")
    return out


def save_read_state_snapshot(state: Dict[int, Dict[int, int]]) -> bool:
    """Атомарно сохраняет карту прочитанных комментариев в SQLite и постоянный снимок Supabase."""
    rows_sqlite = []
    sb_users: Dict[str, Dict[str, int]] = {}
    now_ts = time.time()
    for uid, tmap in (state or {}).items():
        try:
            u_int = int(uid)
        except (TypeError, ValueError):
            continue
        if u_int <= 0 or not isinstance(tmap, dict):
            continue
        str_tmap: Dict[str, int] = {}
        for tid, cnt in tmap.items():
            try:
                t_int = int(tid)
                c_int = max(0, int(cnt or 0))
            except (TypeError, ValueError):
                continue
            if t_int > 0:
                rows_sqlite.append((u_int, t_int, c_int, now_ts))
                str_tmap[str(t_int)] = c_int
        if str_tmap:
            sb_users[str(u_int)] = str_tmap

    ok_sqlite = False
    try:
        conn = sqlite3.connect(DB_NAME, timeout=10.0)
        cur = conn.cursor()
        cur.execute("DELETE FROM comment_read_state")
        if rows_sqlite:
            cur.executemany(
                "INSERT INTO comment_read_state (user_id, task_id, seen_count, updated_at) VALUES (?, ?, ?, ?)",
                rows_sqlite,
            )
        conn.commit()
        conn.close()
        ok_sqlite = True
    except Exception as e:
        logger.warning(f"save_read_state_snapshot sqlite note: {e}")

    ok_sb = True
    if is_using_supabase():
        try:
            ok_sb = supabase_db.save_read_state_snapshot_supabase(sb_users)
        except Exception as e:
            logger.warning(f"save_read_state_snapshot supabase note: {e}")
            ok_sb = False

    return ok_sqlite or ok_sb


# ─────────────────────────────────────────────────────────────
# МУЛЬТИКЛАСС: РЕЕСТР ШКОЛЫ, ВЕРИФИКАЦИЯ, ЗАЯВКИ И ТОКЕНЫ АВТОРИЗАЦИИ
# ─────────────────────────────────────────────────────────────

def _class_sort_key(cls_name: str):
    import re as _re
    m = _re.match(r"^(\d{1,2})\s*[-–—]?\s*(.*)$", cls_name.strip())
    if m:
        return (0, int(m.group(1)), m.group(2).lower(), cls_name.lower())
    return (1, 999, cls_name.lower(), cls_name.lower())


def upsert_school_roster_batch(records: List[Dict[str, Any]]) -> int:
    if not records:
        return 0
    now_ts = time.time()
    conn = sqlite3.connect(DB_NAME, timeout=15.0)
    cur = conn.cursor()
    cnt = 0
    for rec in records:
        p_hash = str(rec.get("phone_hash") or "").strip()
        cls_norm = normalize_class_name(rec.get("class_name"))
        f_name = (rec.get("full_name") or "").strip() or None
        if not p_hash or not cls_norm:
            continue
        cur.execute(
            """
            INSERT INTO school_roster (phone_hash, class_name, full_name, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(phone_hash) DO UPDATE SET
                class_name = excluded.class_name,
                full_name = COALESCE(excluded.full_name, school_roster.full_name),
                updated_at = excluded.updated_at
            """,
            (p_hash, cls_norm, f_name, now_ts, now_ts),
        )
        cnt += 1
    conn.commit()
    conn.close()
    return cnt


def get_available_classes() -> List[str]:
    if is_using_supabase():
        return supabase_db.get_available_classes_supabase()

    found = set()
    for base_c in get_default_active_classes():
        norm = normalize_class_name(base_c)
        if norm:
            found.add(norm)
    try:
        conn = sqlite3.connect(DB_NAME, timeout=10.0)
        cur = conn.cursor()
        cur.execute("SELECT DISTINCT class_name FROM school_roster")
        for (c,) in cur.fetchall():
            norm = normalize_class_name(c)
            if norm:
                found.add(norm)
        cur.execute("SELECT DISTINCT class_name FROM users WHERE is_verified = 1")
        for (c,) in cur.fetchall():
            norm = normalize_class_name(c)
            if norm:
                found.add(norm)
        cur.execute("SELECT DISTINCT class_name FROM class_schedules")
        for (c,) in cur.fetchall():
            norm = normalize_class_name(c)
            if norm:
                found.add(norm)
        conn.close()
    except Exception as e:
        logger.warning(f"get_available_classes sqlite note: {e}")
    return sorted(found, key=_class_sort_key)


def get_class_moderators(class_name: str) -> List[Dict[str, Any]]:
    if is_using_supabase():
        return supabase_db.get_class_moderators_supabase(class_name)
    norm_cls = normalize_class_name(class_name)
    if not norm_cls:
        return []
    try:
        conn = sqlite3.connect(DB_NAME, timeout=10.0)
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()
        cur.execute(
            "SELECT id, telegram_nick, full_name, role, class_name, is_verified, phone_hash FROM users WHERE role = 'moderator' AND class_name = ? AND is_verified = 1",
            (norm_cls,),
        )
        rows = [_normalize_sqlite_user(dict(r)) for r in cur.fetchall()]
        conn.close()
        return [r for r in rows if r]
    except Exception as e:
        logger.warning(f"get_class_moderators sqlite note: {e}")
        return []


def _normalize_join_request_row(row: Any) -> Optional[Dict[str, Any]]:
    if not row:
        return None
    d = dict(row)
    uname = d.get("username") or d.get("telegram_nick") or None
    d["username"] = uname
    d["telegram_nick"] = uname
    return d


def set_user_role_and_class(
    user_id: int,
    *,
    role: Optional[str] = None,
    class_name: Optional[str] = None,
    is_verified: Optional[bool] = None,
) -> bool:
    if is_using_supabase():
        return supabase_db.set_user_role_and_class_supabase(
            user_id, role=role, class_name=class_name, is_verified=is_verified
        )
    if not user_id:
        return False
    uid = int(user_id)
    now_ts = time.time()
    norm_role = None
    if role is not None:
        r_low = str(role).strip().lower()
        norm_role = "moderator" if r_low == "teacher" else (r_low if r_low in ("student", "moderator", "admin") else "student")
    try:
        existing = get_user(uid)
        conn = sqlite3.connect(DB_NAME, timeout=15.0)
        cur = conn.cursor()
        if existing:
            sets = []
            vals: List[Any] = []
            if norm_role is not None:
                sets.append("role = ?")
                vals.append(norm_role)
            if class_name is not None:
                sets.append("class_name = ?")
                vals.append(normalize_class_name(class_name, default="") or None)
            if is_verified is not None:
                sets.append("is_verified = ?")
                vals.append(1 if is_verified else 0)
                if is_verified:
                    sets.append("verified_at = ?")
                    vals.append(now_ts)
            if sets:
                vals.append(uid)
                cur.execute(f"UPDATE users SET {', '.join(sets)} WHERE id = ?", vals)
        else:
            eff_cls = normalize_class_name(class_name, default="") or None
            eff_ver = 1 if (is_verified if is_verified is not None else is_admin_identity(user_id=uid, role=norm_role)) else 0
            cur.execute(
                "INSERT INTO users (id, role, class_name, is_verified, verified_at, created_at) VALUES (?, ?, ?, ?, ?, ?)",
                (uid, norm_role or "student", eff_cls, eff_ver, now_ts if eff_ver else 0.0, now_ts),
            )
        conn.commit()
        conn.close()
        _LEADERBOARD_CACHE.clear()
        return True
    except Exception as e:
        logger.error(f"set_user_role_and_class sqlite error: {e}")
        return False


def verify_user_by_phone_hash(
    user_id: int,
    phone_hash: str,
    *,
    telegram_nick: Optional[str] = None,
    full_name: Optional[str] = None,
    bind_only: bool = False,
) -> Dict[str, Any]:
    if is_using_supabase():
        return supabase_db.verify_user_by_phone_hash_supabase(
            user_id,
            phone_hash,
            telegram_nick=telegram_nick,
            full_name=full_name,
            bind_only=bind_only,
        )

    if not user_id or not phone_hash:
        return {"status": "error", "detail": "Invalid verification data"}
    uid = int(user_id)
    now_ts = time.time()
    clean_nick = (telegram_nick or "").strip()[:64] or None
    if clean_nick and clean_nick.lower() in ("@ученик_10а", "@ник"):
        clean_nick = None
    clean_name = (full_name or "").strip()[:120] or None
    if clean_name == "Ученик":
        clean_name = None

    try:
        conn = sqlite3.connect(DB_NAME, timeout=15.0)
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()

        cur.execute("SELECT id FROM users WHERE phone_hash = ?", (phone_hash,))
        other = cur.fetchone()
        if other and int(other["id"]) != uid:
            conn.close()
            return {"status": "already_claimed", "detail": "Этот номер уже привязан к другому аккаунту"}

        cur.execute("SELECT * FROM users WHERE id = ?", (uid,))
        existing_row = cur.fetchone()
        existing_user = _normalize_sqlite_user(dict(existing_row)) if existing_row else None
        already_verified = bool(existing_user and existing_user.get("is_verified") and existing_user.get("class_name"))

        cur.execute("SELECT * FROM school_roster WHERE phone_hash = ?", (phone_hash,))
        roster_row = cur.fetchone()

        if roster_row:
            claimed_by = roster_row["claimed_by_telegram_id"]
            if bool(roster_row["is_claimed"]) and claimed_by is not None and int(claimed_by) != uid:
                conn.close()
                return {"status": "already_claimed", "detail": "Этот номер уже использован другим учеником"}

            roster_cls = normalize_class_name(roster_row["class_name"], default="")
            if not roster_cls:
                conn.close()
                return {"status": "error", "detail": "В записи реестра не указан класс"}
            roster_name = (roster_row["full_name"] or "").strip() or None
            final_name = clean_name or (existing_user.get("full_name") if existing_user else None) or roster_name

            if not existing_user:
                eff_role = resolve_effective_role(user_id=uid, telegram_nick=clean_nick)
                cur.execute(
                    """
                    INSERT INTO users (id, telegram_nick, full_name, role, class_name, is_verified, phone_hash, verified_at, created_at)
                    VALUES (?, ?, ?, ?, ?, 1, ?, ?, ?)
                    """,
                    (uid, clean_nick, final_name, eff_role, roster_cls, phone_hash, now_ts, now_ts),
                )
                eff_cls = roster_cls
                status_out = "verified"
            else:
                eff_cls = (
                    normalize_class_name(existing_user.get("class_name"), default="")
                    if already_verified
                    else roster_cls
                )
                if not eff_cls:
                    eff_cls = roster_cls
                cur.execute(
                    """
                    UPDATE users
                    SET phone_hash = ?,
                        is_verified = 1,
                        class_name = ?,
                        verified_at = ?,
                        telegram_nick = COALESCE(?, telegram_nick),
                        full_name = COALESCE(NULLIF(full_name, ''), ?)
                    WHERE id = ?
                    """,
                    (phone_hash, eff_cls, now_ts, clean_nick, final_name, uid),
                )
                status_out = "bound" if already_verified else "verified"

            cur.execute(
                "UPDATE school_roster SET is_claimed = 1, claimed_by_telegram_id = ?, claimed_at = ?, updated_at = ? WHERE phone_hash = ?",
                (uid, now_ts, now_ts, phone_hash),
            )
            cur.execute(
                "UPDATE join_requests SET status = 'approved', reviewed_at = ? WHERE telegram_id = ? AND status = 'pending'",
                (now_ts, uid),
            )
            conn.commit()
            conn.close()
            _LEADERBOARD_CACHE.clear()
            return {"status": status_out, "class_name": eff_cls, "full_name": final_name or ""}

        if already_verified and existing_user:
            cur.execute(
                "UPDATE users SET phone_hash = ?, verified_at = ?, telegram_nick = COALESCE(?, telegram_nick) WHERE id = ?",
                (phone_hash, now_ts, clean_nick, uid),
            )
            conn.commit()
            conn.close()
            return {
                "status": "bound",
                "class_name": normalize_class_name(existing_user.get("class_name"), default="") or None,
                "full_name": existing_user.get("full_name") or clean_name or "",
            }

        if not existing_user:
            upsert_user(uid, telegram_nick=clean_nick, full_name=clean_name, class_name=None, is_verified=False)
        conn.close()
        return {"status": "not_found"}
    except Exception as e:
        logger.error(f"verify_user_by_phone_hash sqlite error: {e}")
        return {"status": "error", "detail": "Ошибка проверки номера телефона"}


def create_access_request(
    telegram_id: int,
    full_name: str,
    requested_class: str,
    telegram_nick: Optional[str] = None,
) -> Dict[str, Any]:
    if is_using_supabase():
        return supabase_db.create_access_request_supabase(
            telegram_id, full_name, requested_class, telegram_nick=telegram_nick
        )

    uid = int(telegram_id or 0)
    cls_norm = normalize_class_name(requested_class, default="")
    clean_name = (full_name or "").strip()[:120]
    clean_nick = (telegram_nick or "").strip()[:64] or None
    if uid <= 0 or not cls_norm or not clean_name:
        return {"created": False, "detail": "Укажите ФИО и класс"}

    # Пользователь остаётся с class_name = NULL, is_verified = False до одобрения заявки
    if not get_user(uid):
        upsert_user(uid, telegram_nick=clean_nick, full_name=clean_name, class_name=None, is_verified=False)

    now_ts = time.time()
    conn = sqlite3.connect(DB_NAME, timeout=15.0)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()
    cur.execute(
        "SELECT * FROM join_requests WHERE telegram_id = ? AND status = 'pending' ORDER BY id DESC LIMIT 1",
        (uid,),
    )
    existing = cur.fetchone()
    if existing:
        cur.execute(
            "UPDATE join_requests SET full_name = ?, requested_class = ?, username = COALESCE(?, username) WHERE id = ?",
            (clean_name, cls_norm, clean_nick, existing["id"]),
        )
        conn.commit()
        cur.execute("SELECT * FROM join_requests WHERE id = ?", (existing["id"],))
        saved = _normalize_join_request_row(cur.fetchone())
        conn.close()
        return {"created": True, "updated": True, "request": saved}

    try:
        cur.execute(
            """
            INSERT INTO join_requests (telegram_id, username, full_name, requested_class, status, created_at)
            VALUES (?, ?, ?, ?, 'pending', ?)
            """,
            (uid, clean_nick, clean_name, cls_norm, now_ts),
        )
        req_id = cur.lastrowid
        conn.commit()
    except sqlite3.IntegrityError:
        conn.rollback()
        cur.execute(
            "SELECT * FROM join_requests WHERE telegram_id = ? AND status = 'pending' ORDER BY id DESC LIMIT 1",
            (uid,),
        )
        row_dup = _normalize_join_request_row(cur.fetchone())
        conn.close()
        if row_dup:
            return {"created": True, "updated": True, "request": row_dup}
        return {"created": False, "detail": "У вас уже есть активная заявка на рассмотрении"}

    cur.execute("SELECT * FROM join_requests WHERE id = ?", (req_id,))
    saved = _normalize_join_request_row(cur.fetchone())
    conn.close()
    return {"created": True, "updated": False, "request": saved}


def get_pending_access_request(telegram_id: int) -> Optional[Dict[str, Any]]:
    if is_using_supabase():
        return supabase_db.get_pending_access_request_supabase(telegram_id)
    if not telegram_id:
        return None
    conn = sqlite3.connect(DB_NAME, timeout=10.0)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()
    cur.execute(
        "SELECT * FROM join_requests WHERE telegram_id = ? AND status = 'pending' ORDER BY id DESC LIMIT 1",
        (int(telegram_id),),
    )
    row = cur.fetchone()
    conn.close()
    return _normalize_join_request_row(row)


def get_access_request_by_id(request_id: int) -> Optional[Dict[str, Any]]:
    if is_using_supabase():
        return supabase_db.get_access_request_by_id_supabase(request_id)
    if not request_id:
        return None
    conn = sqlite3.connect(DB_NAME, timeout=10.0)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()
    cur.execute("SELECT * FROM join_requests WHERE id = ?", (int(request_id),))
    row = cur.fetchone()
    conn.close()
    return _normalize_join_request_row(row)


def list_access_requests(
    class_name: Optional[str] = None,
    status: str = "pending",
    limit: int = 100,
) -> List[Dict[str, Any]]:
    if is_using_supabase():
        return supabase_db.list_access_requests_supabase(class_name=class_name, status=status, limit=limit)
    norm_cls = normalize_class_name(class_name, default="") if class_name else ""
    st = (status or "").strip().lower()
    lim = max(1, min(500, int(limit or 100)))
    try:
        conn = sqlite3.connect(DB_NAME, timeout=10.0)
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()
        clauses = []
        params: List[Any] = []
        if norm_cls:
            clauses.append("requested_class = ?")
            params.append(norm_cls)
        if st and st != "all":
            clauses.append("status = ?")
            params.append(st)
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(lim)
        cur.execute(
            f"SELECT * FROM join_requests {where_sql} ORDER BY id DESC LIMIT ?",
            tuple(params),
        )
        rows = cur.fetchall() or []
        conn.close()
        return [r for r in (_normalize_join_request_row(x) for x in rows) if r]
    except Exception as e:
        logger.warning(f"list_access_requests sqlite note: {e}")
        return []


def resolve_access_request(request_id: int, approve: bool, reviewer_id: int) -> Optional[Dict[str, Any]]:
    if is_using_supabase():
        return supabase_db.resolve_access_request_supabase(request_id, approve, reviewer_id)
    if not request_id:
        return None
    now_ts = time.time()
    new_status = "approved" if approve else "rejected"
    conn = sqlite3.connect(DB_NAME, timeout=15.0)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()
    cur.execute("SELECT * FROM join_requests WHERE id = ? AND status = 'pending'", (int(request_id),))
    row = cur.fetchone()
    if not row:
        conn.close()
        return None
    cls_norm = normalize_class_name(row["requested_class"], default="")
    if approve and not cls_norm:
        conn.close()
        return None
    cur.execute(
        "UPDATE join_requests SET status = ?, reviewed_by = ?, reviewed_at = ? WHERE id = ?",
        (new_status, int(reviewer_id) if reviewer_id else None, now_ts, int(request_id)),
    )
    uid = int(row["telegram_id"])
    if approve:
        cur.execute(
            "UPDATE users SET is_verified = 1, class_name = ?, full_name = COALESCE(NULLIF(?, ''), full_name), verified_at = ? WHERE id = ?",
            (cls_norm, row["full_name"], now_ts, uid),
        )
    conn.commit()
    cur.execute("SELECT * FROM join_requests WHERE id = ?", (int(request_id),))
    updated = _normalize_join_request_row(cur.fetchone())
    conn.close()
    _LEADERBOARD_CACHE.clear()
    return updated


def get_class_schedule(class_name: Optional[str]) -> Optional[Dict[str, Any]]:
    norm_cls = normalize_class_name(class_name, default="")
    if not norm_cls:
        return None
    if is_using_supabase():
        return supabase_db.get_class_schedule_supabase(norm_cls)
    try:
        conn = sqlite3.connect(DB_NAME, timeout=10.0)
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()
        cur.execute("SELECT class_name, days_json, photo_url, updated_by, created_at, updated_at FROM class_schedules WHERE class_name = ?", (norm_cls,))
        row = cur.fetchone()
        conn.close()
        if not row:
            return None
        try:
            days = json.loads(row["days_json"] or "{}")
            if not isinstance(days, dict):
                days = {}
        except Exception:
            days = {}
        return {
            "class_name": norm_cls,
            "days": days,
            "photo_url": row["photo_url"] or None,
            "updated_by": row["updated_by"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }
    except Exception as e:
        logger.warning(f"get_class_schedule sqlite note: {e}")
        return None


def upsert_class_schedule(
    class_name: Optional[str],
    days: Dict[str, Any],
    *,
    photo_url: Optional[str] = None,
    updated_by: Optional[int] = None,
) -> Optional[Dict[str, Any]]:
    norm_cls = normalize_class_name(class_name, default="")
    if not norm_cls or not isinstance(days, dict):
        return None
    if is_using_supabase():
        return supabase_db.upsert_class_schedule_supabase(norm_cls, days, photo_url=photo_url, updated_by=updated_by)
    now_ts = time.time()
    raw_json = json.dumps(days, ensure_ascii=False)
    try:
        conn = sqlite3.connect(DB_NAME, timeout=15.0)
        cur = conn.cursor()
        cur.execute(
            """
            INSERT INTO class_schedules (class_name, days_json, photo_url, updated_by, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(class_name) DO UPDATE SET
                days_json = excluded.days_json,
                photo_url = excluded.photo_url,
                updated_by = excluded.updated_by,
                updated_at = excluded.updated_at
            """,
            (norm_cls, raw_json, photo_url, int(updated_by) if updated_by else None, now_ts, now_ts),
        )
        conn.commit()
        conn.close()
        return get_class_schedule(norm_cls)
    except Exception as e:
        logger.error(f"upsert_class_schedule sqlite error: {e}")
        return None


def delete_class_schedule(class_name: Optional[str]) -> bool:
    norm_cls = normalize_class_name(class_name, default="")
    if not norm_cls:
        return False
    if is_using_supabase():
        return supabase_db.delete_class_schedule_supabase(norm_cls)
    try:
        conn = sqlite3.connect(DB_NAME, timeout=15.0)
        cur = conn.cursor()
        cur.execute("DELETE FROM class_schedules WHERE class_name = ?", (norm_cls,))
        conn.commit()
        conn.close()
        return True
    except Exception as e:
        logger.error(f"delete_class_schedule sqlite error: {e}")
        return False


def get_scheduled_classes() -> List[str]:
    if is_using_supabase():
        return supabase_db.get_scheduled_classes_supabase()
    try:
        conn = sqlite3.connect(DB_NAME, timeout=10.0)
        cur = conn.cursor()
        cur.execute("SELECT DISTINCT class_name FROM class_schedules")
        rows = cur.fetchall() or []
        conn.close()
        found = {normalize_class_name(r[0], default="") for r in rows if r and r[0]}
        found.discard("")
        return sorted(found, key=_class_sort_key)
    except Exception as e:
        logger.warning(f"get_scheduled_classes sqlite note: {e}")
        return []


def create_auth_token(
    user_id: int,
    token_type: str = "one_time",
    ttl_seconds: int = 600,
    raw_token_override: Optional[str] = None,
) -> Optional[str]:
    if is_using_supabase():
        return supabase_db.create_auth_token_supabase(
            user_id,
            token_type=token_type,
            ttl_seconds=ttl_seconds,
            raw_token_override=raw_token_override,
        )
    if not user_id:
        return None
    raw_token = raw_token_override if raw_token_override is not None else generate_opaque_token(32)
    t_hash = hash_auth_token(raw_token)
    if not t_hash:
        return None
    now_ts = time.time()
    exp_ts = now_ts + max(60, int(ttl_seconds))
    conn = sqlite3.connect(DB_NAME, timeout=15.0)
    cur = conn.cursor()
    cur.execute(
        "INSERT INTO auth_tokens (token_hash, user_id, token_type, expires_at, used_at, created_at) VALUES (?, ?, ?, ?, 0, ?)",
        (t_hash, int(user_id), token_type, exp_ts, now_ts),
    )
    conn.commit()
    conn.close()
    return raw_token


def create_short_login_code(user_id: int, ttl_seconds: int = 600) -> Optional[str]:
    if is_using_supabase():
        return supabase_db.create_short_login_code_supabase(user_id, ttl_seconds=ttl_seconds)
    for _ in range(3):
        display_code = generate_short_login_code(8)
        norm = normalize_login_code(display_code)
        if not norm:
            continue
        ok = create_auth_token(
            user_id,
            token_type="one_time",
            ttl_seconds=ttl_seconds,
            raw_token_override=f"CODE:{norm}",
        )
        if ok:
            return display_code
    return None


def consume_short_login_code(raw_code: str) -> Optional[int]:
    if is_using_supabase():
        return supabase_db.consume_short_login_code_supabase(raw_code)
    norm = normalize_login_code(raw_code)
    if not norm:
        return None
    return consume_one_time_auth_token(f"CODE:{norm}")


def consume_one_time_auth_token(raw_token: str) -> Optional[int]:
    if is_using_supabase():
        return supabase_db.consume_one_time_auth_token_supabase(raw_token)
    t_hash = hash_auth_token(raw_token)
    if not t_hash:
        return None
    now_ts = time.time()
    conn = sqlite3.connect(DB_NAME, timeout=15.0)
    cur = conn.cursor()
    cur.execute(
        "SELECT user_id FROM auth_tokens WHERE token_hash = ? AND token_type = 'one_time' AND (used_at IS NULL OR used_at = 0) AND expires_at > ?",
        (t_hash, now_ts),
    )
    row = cur.fetchone()
    if not row:
        conn.close()
        return None
    cur.execute(
        "UPDATE auth_tokens SET used_at = ? WHERE token_hash = ? AND (used_at IS NULL OR used_at = 0)",
        (now_ts, t_hash),
    )
    changed = cur.rowcount
    conn.commit()
    conn.close()
    return int(row[0]) if changed > 0 else None


def get_user_by_session_token(raw_token: str) -> Optional[int]:
    if is_using_supabase():
        return supabase_db.get_user_by_session_token_supabase(raw_token)
    t_hash = hash_auth_token(raw_token)
    if not t_hash:
        return None
    now_ts = time.time()
    conn = sqlite3.connect(DB_NAME, timeout=10.0)
    cur = conn.cursor()
    cur.execute(
        "SELECT user_id FROM auth_tokens WHERE token_hash = ? AND token_type = 'session' AND (used_at IS NULL OR used_at = 0) AND expires_at > ?",
        (t_hash, now_ts),
    )
    row = cur.fetchone()
    conn.close()
    return int(row[0]) if row else None


def extend_auth_session(raw_token: str, ttl_seconds: int = 180 * 86400) -> bool:
    if is_using_supabase():
        return supabase_db.extend_auth_session_supabase(raw_token, ttl_seconds=ttl_seconds)
    t_hash = hash_auth_token(raw_token)
    if not t_hash:
        return False
    now_ts = time.time()
    exp_ts = now_ts + max(3600, int(ttl_seconds))
    conn = sqlite3.connect(DB_NAME, timeout=10.0)
    cur = conn.cursor()
    cur.execute(
        "UPDATE auth_tokens SET expires_at = ? WHERE token_hash = ? AND token_type = 'session' AND (used_at IS NULL OR used_at = 0) AND expires_at > ?",
        (exp_ts, t_hash, now_ts),
    )
    conn.commit()
    conn.close()
    return True


def revoke_auth_token(raw_token: str) -> bool:
    if is_using_supabase():
        return supabase_db.revoke_auth_token_supabase(raw_token)
    t_hash = hash_auth_token(raw_token)
    if not t_hash:
        return False
    conn = sqlite3.connect(DB_NAME, timeout=10.0)
    cur = conn.cursor()
    cur.execute("UPDATE auth_tokens SET used_at = ? WHERE token_hash = ?", (time.time(), t_hash))
    conn.commit()
    conn.close()
    return True


init_db()
