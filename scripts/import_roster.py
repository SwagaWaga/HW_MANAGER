"""
Локальный скрипт импорта списка учеников от администрации школы (CSV / Excel)
в Supabase `public.school_roster` (или локальную SQLite через --sqlite).

Хэширует номера телефонов локально через PHONE_HASH_SECRET (HMAC-SHA256) и
НЕ отправляет и НЕ сохраняет открытые номера телефонов.

Использование:
    python scripts/import_roster.py roster.xlsx
    python scripts/import_roster.py roster.csv --dry-run
    python scripts/import_roster.py roster.csv --phone-col phone --class-col class --name-col full_name
"""

from __future__ import annotations

import argparse
import csv
import os
import sys
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple

from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from app.database.roster_utils import (  # noqa: E402
    hash_phone,
    is_phone_hash_configured,
    normalize_class_name,
)

PHONE_ALIASES = ("phone", "phone_number", "mobile", "tel", "телефон", "номер", "номер телефона", "моб")
CLASS_ALIASES = ("class", "class_name", "grade", "класс", "название класса")
NAME_ALIASES = ("full_name", "name", "fio", "фио", "имя", "ученик", "фамилия имя")


def _detect_column(headers: List[str], explicit: Optional[str], aliases: Tuple[str, ...]) -> Optional[str]:
    clean_map = {str(h).strip().lower(): str(h) for h in headers if h is not None and str(h).strip()}
    if explicit:
        key = explicit.strip().lower()
        if key in clean_map:
            return clean_map[key]
        if explicit in headers:
            return explicit
        raise ValueError(f"Column '{explicit}' not found in headers: {headers}")
    for alias in aliases:
        if alias in clean_map:
            return clean_map[alias]
    for low_h, orig_h in clean_map.items():
        if any(alias in low_h for alias in aliases):
            return orig_h
    return None


def _read_csv_rows(path: Path) -> List[Dict[str, Any]]:
    raw_bytes = path.read_bytes()
    text: Optional[str] = None
    for enc in ("utf-8-sig", "utf-8", "cp1251", "latin-1"):
        try:
            text = raw_bytes.decode(enc)
            break
        except UnicodeDecodeError:
            continue
    if text is None:
        raise ValueError(f"Could not decode CSV file: {path}")

    sample = text[:4096]
    delimiter = ","
    try:
        dialect = csv.Sniffer().sniff(sample, delimiters=",;\t|")
        delimiter = dialect.delimiter
    except Exception:
        if sample.count(";") > sample.count(","):
            delimiter = ";"

    reader = csv.DictReader(text.splitlines(), delimiter=delimiter)
    return [dict(row) for row in reader if row]


def _read_xlsx_rows(path: Path) -> List[Dict[str, Any]]:
    try:
        import openpyxl  # type: ignore
    except ImportError as exc:
        raise RuntimeError(
            "Для чтения Excel (.xlsx) установите openpyxl: pip install openpyxl (или сохраните файл как .csv)"
        ) from exc

    wb = openpyxl.load_workbook(filename=str(path), read_only=True, data_only=True)
    try:
        ws = wb.active
        it = ws.iter_rows(values_only=True)
        headers_row = next(it, None)
        if not headers_row:
            return []
        headers = [str(h).strip() if h is not None else f"col_{idx}" for idx, h in enumerate(headers_row)]
        rows: List[Dict[str, Any]] = []
        for vals in it:
            if not vals or all(v is None or str(v).strip() == "" for v in vals):
                continue
            row_dict = {headers[idx]: vals[idx] if idx < len(vals) else None for idx in range(len(headers))}
            rows.append(row_dict)
        return rows
    finally:
        wb.close()


def load_roster_records(
    file_path: Path,
    *,
    phone_col: Optional[str] = None,
    class_col: Optional[str] = None,
    name_col: Optional[str] = None,
    default_class: Optional[str] = None,
    secret: Optional[str] = None,
) -> Tuple[List[Dict[str, Any]], int, int]:
    """
    Reads CSV/XLSX rows, normalizes classes, hashes phones with HMAC-SHA256,
    and deduplicates by phone_hash without keeping plaintext numbers.
    Returns (deduped_records, skipped_invalid_phone, skipped_missing_class).
    """
    suffix = file_path.suffix.lower()
    if suffix == ".csv":
        raw_rows = _read_csv_rows(file_path)
    elif suffix in (".xlsx", ".xlsm", ".xltx", ".xltm"):
        raw_rows = _read_xlsx_rows(file_path)
    else:
        raise ValueError(f"Unsupported file format '{suffix}'. Use .csv or .xlsx")

    if not raw_rows:
        return [], 0, 0

    headers = list(raw_rows[0].keys())
    p_col = _detect_column(headers, phone_col, PHONE_ALIASES)
    c_col = _detect_column(headers, class_col, CLASS_ALIASES)
    n_col = _detect_column(headers, name_col, NAME_ALIASES)

    if not p_col:
        raise ValueError(f"Could not detect phone column in headers {headers}. Pass --phone-col explicitly.")
    if not c_col and not default_class:
        raise ValueError(f"Could not detect class column in headers {headers}. Pass --class-col or --default-class.")

    dedup: Dict[str, Dict[str, Any]] = {}
    skipped_phone = 0
    skipped_class = 0

    for row in raw_rows:
        raw_p = row.get(p_col)
        raw_c = row.get(c_col) if c_col else default_class
        cls_norm = normalize_class_name(str(raw_c or default_class or ""))
        if not cls_norm:
            skipped_class += 1
            continue
        try:
            p_hash = hash_phone(raw_p, secret=secret)
        except ValueError:
            skipped_phone += 1
            continue

        raw_name = str(row.get(n_col) or "").strip()[:120] if n_col else ""
        dedup[p_hash] = {
            "phone_hash": p_hash,
            "class_name": cls_norm,
            "full_name": raw_name or None,
        }

    return list(dedup.values()), skipped_phone, skipped_class


def _chunked(items: List[Dict[str, Any]], size: int) -> Iterable[List[Dict[str, Any]]]:
    for i in range(0, len(items), size):
        yield items[i : i + size]


def upsert_to_supabase(records: List[Dict[str, Any]], url: str, key: str) -> int:
    from supabase import create_client

    client = create_client(url, key)
    uploaded = 0
    for batch in _chunked(records, 200):
        # ВАЖНО: не передаём is_claimed / claimed_by_telegram_id, чтобы не затирать уже привязанные аккаунты
        client.table("school_roster").upsert(batch, on_conflict="phone_hash").execute()
        uploaded += len(batch)
    return uploaded


def upsert_to_sqlite(records: List[Dict[str, Any]]) -> int:
    from app.database import db

    db.init_db()
    return db.upsert_school_roster_batch(records)


def main() -> int:
    load_dotenv(ROOT_DIR / ".env")
    parser = argparse.ArgumentParser(description="Import school roster (CSV/XLSX) into school_roster using HMAC phone hashes.")
    parser.add_argument("file", help="Path to CSV or XLSX file")
    parser.add_argument("--phone-col", help="Phone column name")
    parser.add_argument("--class-col", help="Class column name")
    parser.add_argument("--name-col", help="Full name column name")
    parser.add_argument("--default-class", help="Fallback class if file has no class column")
    parser.add_argument("--dry-run", action="store_true", help="Validate and count records without writing to DB")
    parser.add_argument("--sqlite", action="store_true", help="Write to local SQLite homework.db instead of Supabase")
    args = parser.parse_args()

    file_path = Path(args.file).expanduser().resolve()
    if not file_path.is_file():
        print(f"ERROR: File not found: {file_path}", file=sys.stderr)
        return 1

    if not is_phone_hash_configured():
        print("ERROR: PHONE_HASH_SECRET is not set in environment or .env", file=sys.stderr)
        return 1

    records, skipped_phone, skipped_class = load_roster_records(
        file_path,
        phone_col=args.phone_col,
        class_col=args.class_col,
        name_col=args.name_col,
        default_class=args.default_class,
    )

    by_class: Dict[str, int] = {}
    for rec in records:
        by_class[rec["class_name"]] = by_class.get(rec["class_name"], 0) + 1

    print(f"Parsed {len(records)} unique valid records (skipped invalid phones: {skipped_phone}, missing class: {skipped_class}).")
    for cls_name in sorted(by_class):
        print(f"  - {cls_name}: {by_class[cls_name]}")

    if args.dry_run or not records:
        print("Dry run complete. No database changes made." if args.dry_run else "Nothing to upload.")
        return 0

    if args.sqlite:
        cnt = upsert_to_sqlite(records)
        print(f"Upserted {cnt} records into local SQLite school_roster.")
        return 0

    sb_url = (os.getenv("SUPABASE_URL") or "").strip()
    sb_key = (
        os.getenv("SUPABASE_SERVICE_KEY")
        or os.getenv("SUPABASE_SERVICE_ROLE_KEY")
        or os.getenv("SUPABASE_KEY")
        or ""
    ).strip()
    if not sb_url or not sb_key:
        print("ERROR: SUPABASE_URL / SUPABASE_SERVICE_KEY (or SUPABASE_KEY) missing in .env (or pass --sqlite).", file=sys.stderr)
        return 1

    cnt = upsert_to_supabase(records, sb_url, sb_key)
    print(f"Successfully upserted {cnt} hashed records into Supabase public.school_roster.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
