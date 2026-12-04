import os
from typing import Optional

DEFAULT_ADMIN_IDS: set[int] = set()
DEFAULT_ADMIN_NICKS: set[str] = set()
TEST_ANALYTICS_IDS = {12345, 999999999, 1087968824}
TEST_ANALYTICS_NICKS = {"guest", "student123", "groupanonymousbot", "ученик_10а", "ник"}
EXCLUDED_OWNER_ANALYTICS_NICKS: set[str] = {
    part.strip().lstrip("@").lower()
    for part in os.getenv("ANALYTICS_EXCLUDED_NICKS", "").split(",")
    if part.strip()
}
VALID_USER_ROLES = {"student", "moderator", "admin"}


def normalize_nick(nick: Optional[str]) -> str:
    """Normalizes a Telegram username for case-insensitive matching."""
    return (nick or "").strip().lstrip("@").lower()


def get_admin_ids() -> set[int]:
    """Returns configured administrator Telegram user IDs."""
    ids = set(DEFAULT_ADMIN_IDS)
    raw = os.getenv("ADMIN_IDS", "")
    for part in raw.split(","):
        part = part.strip()
        if part.isdigit():
            ids.add(int(part))
    return ids


def get_admin_nicks() -> set[str]:
    """Returns explicitly configured admin Telegram usernames from env (empty by default)."""
    nicks = set(DEFAULT_ADMIN_NICKS)
    raw = os.getenv("ADMIN_NICKS", "")
    for part in raw.split(","):
        clean = normalize_nick(part)
        if clean:
            nicks.add(clean)
    return nicks


def is_admin_identity(
    user_id: Optional[int] = None,
    telegram_nick: Optional[str] = None,
    role: Optional[str] = None,
) -> bool:
    """Checks whether a user is an admin strictly by numeric Telegram ID or explicit DB admin role."""
    try:
        uid = int(user_id or 0)
    except (TypeError, ValueError):
        uid = 0
    if uid > 0 and uid in get_admin_ids():
        return True
    if (role or "").strip().lower() == "admin":
        return True
    clean_nick = normalize_nick(telegram_nick)
    return bool(clean_nick and clean_nick in get_admin_nicks())


def resolve_effective_role(
    user_id: Optional[int] = None,
    telegram_nick: Optional[str] = None,
    requested_role: Optional[str] = None,
    existing_role: Optional[str] = None,
) -> str:
    """Resolves persistent DB role ('student', 'moderator', 'admin') without downgrading admins or moderators."""
    if is_admin_identity(user_id=user_id, telegram_nick=telegram_nick, role=existing_role):
        return "admin"
    req_low = (requested_role or "").strip().lower()
    ex_low = (existing_role or "").strip().lower()
    if req_low == "admin":
        return "admin"
    if req_low in ("moderator", "teacher"):
        return "moderator"
    if ex_low in ("moderator", "teacher"):
        return "moderator"
    return "student"


def is_staff_for_class(
    user: Optional[dict],
    target_class: Optional[str] = None,
) -> bool:
    """Returns True if user is global admin or moderator assigned strictly to target_class."""
    if not isinstance(user, dict):
        return False
    if is_admin_identity(
        user_id=user.get("id"),
        telegram_nick=user.get("telegram_nick"),
        role=user.get("role"),
    ):
        return True
    role_low = str(user.get("role") or "").strip().lower()
    if role_low != "moderator":
        return False
    if not bool(user.get("is_verified")):
        return False
    if not target_class:
        return bool(str(user.get("class_name") or "").strip())
    u_cls = str(user.get("class_name") or "").strip().lower()
    return bool(u_cls and u_cls == str(target_class).strip().lower())


def is_excluded_analytics_identity(
    user_id: Optional[int] = None,
    telegram_nick: Optional[str] = None,
    role: Optional[str] = None,
) -> bool:
    """Returns True for admins, owner, test accounts, or anonymous/bot service IDs."""
    if is_admin_identity(user_id=user_id, telegram_nick=telegram_nick, role=role):
        return True
    try:
        uid = int(user_id or 0)
    except (TypeError, ValueError):
        uid = 0
    if uid in TEST_ANALYTICS_IDS:
        return True
    clean_nick = normalize_nick(telegram_nick)
    return bool(clean_nick and (clean_nick in TEST_ANALYTICS_NICKS or clean_nick in EXCLUDED_OWNER_ANALYTICS_NICKS))
