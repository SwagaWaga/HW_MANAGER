import hashlib
import hmac
import os
import re
import secrets
from typing import Any, List, Optional

DEFAULT_CLASS_NAME = "10-А"
DEFAULT_ACTIVE_CLASSES = ("10-А",)

_LATIN_TO_CYR_LETTER = {
    "A": "А",
    "B": "В",
    "C": "С",
    "E": "Е",
    "H": "Н",
    "K": "К",
    "M": "М",
    "O": "О",
    "P": "Р",
    "T": "Т",
    "X": "Х",
}

_CLASS_PREFIX_RE = re.compile(r"^(\d{1,2})\s*[-–—]?\s*([А-ЯЁA-Z])(?:\s+(.*))?$", re.IGNORECASE)


def normalize_class_name(raw: Optional[str], default: str = "") -> str:
    """
    Canonicalizes school class names (e.g. '10a', '10-A', '10 А' -> '10-А',
    while preserving optional profile suffixes like '10-А инж').
    """
    s = re.sub(r"\s+", " ", str(raw or "").strip())
    if not s:
        return default
    m = _CLASS_PREFIX_RE.match(s)
    if m:
        grade = m.group(1)
        raw_letter = m.group(2).upper()
        letter = _LATIN_TO_CYR_LETTER.get(raw_letter, raw_letter)
        suffix = (m.group(3) or "").strip()
        if suffix:
            return f"{grade}-{letter} {suffix}"[:48]
        return f"{grade}-{letter}"
    return s[:48]


def _coerce_phone_text(raw_phone: Any) -> str:
    if raw_phone is None:
        return ""
    if isinstance(raw_phone, bool):
        return ""
    if isinstance(raw_phone, int):
        return str(raw_phone)
    if isinstance(raw_phone, float):
        if raw_phone != raw_phone:  # NaN
            return ""
        return str(int(round(raw_phone))) if raw_phone.is_integer() else str(raw_phone)
    s = str(raw_phone).strip()
    if re.fullmatch(r"\d+\.0+", s):
        s = s.split(".", 1)[0]
    return s


def normalize_phone(raw_phone: Any) -> str:
    """
    Normalizes phone number without storing or logging it:
    1) Keeps digits only.
    2) Exactly 9 digits (local Uzbekistan format) -> prepends '998'.
    3) > 9 digits -> kept as-is (international E.164 digits).
    4) < 9 or > 15 digits -> raises ValueError.
    """
    raw_text = _coerce_phone_text(raw_phone)
    digits = re.sub(r"\D", "", raw_text)
    if len(digits) == 9:
        digits = "998" + digits
    if len(digits) < 9 or len(digits) > 15:
        raise ValueError("Invalid phone number length")
    return digits


def get_phone_hash_secret() -> str:
    return (os.getenv("PHONE_HASH_SECRET") or "").strip()


def is_phone_hash_configured() -> bool:
    return bool(get_phone_hash_secret())


def hash_phone(raw_phone: Any, secret: Optional[str] = None) -> str:
    """Computes HMAC-SHA256 hex digest of normalized phone number."""
    clean_phone = normalize_phone(raw_phone)
    key = (secret if secret is not None else get_phone_hash_secret()).strip()
    if not key:
        raise RuntimeError("PHONE_HASH_SECRET is not configured")
    return hmac.new(key.encode("utf-8"), clean_phone.encode("utf-8"), hashlib.sha256).hexdigest()


def get_default_active_classes() -> List[str]:
    """Returns fallback list of active classes before school_roster is populated."""
    raw = (os.getenv("ACTIVE_CLASSES") or "").strip()
    items: List[str] = []
    if raw:
        for part in re.split(r"[,;\n]+", raw):
            norm = normalize_class_name(part)
            if norm and norm not in items:
                items.append(norm)
    for base in DEFAULT_ACTIVE_CLASSES:
        norm_base = normalize_class_name(base)
        if norm_base and norm_base not in items:
            items.append(norm_base)
    return items or [DEFAULT_CLASS_NAME]


def generate_opaque_token(nbytes: int = 32) -> str:
    """Generates a cryptographically secure URL-safe token."""
    return secrets.token_urlsafe(nbytes)


_LOGIN_CODE_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"


def generate_short_login_code(length: int = 8) -> str:
    """Generates an unambiguous 8-char login code (formatted as XXXX-XXXX) for PWA/iOS."""
    n = max(6, int(length))
    chars = "".join(secrets.choice(_LOGIN_CODE_ALPHABET) for _ in range(n))
    if n == 8:
        return f"{chars[:4]}-{chars[4:]}"
    return chars


def normalize_login_code(raw_code: Optional[str]) -> str:
    """Normalizes a user-typed login code (strips dashes/spaces, uppercases); returns '' if invalid."""
    clean = re.sub(r"[^A-Z0-9]", "", str(raw_code or "").strip().upper())
    if len(clean) != 8:
        return ""
    return clean


def hash_auth_token(raw_token: Optional[str]) -> str:
    """Hashes an opaque auth/session token with SHA-256 before DB storage/lookup."""
    clean = str(raw_token or "").strip()
    if not clean:
        return ""
    return hashlib.sha256(clean.encode("utf-8")).hexdigest()
