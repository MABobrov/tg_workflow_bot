from __future__ import annotations

import os
import re
from pathlib import Path


def _safe_stem(invoice_number: str) -> str:
    stem = re.sub(r"[^\w.\-]+", "_", (invoice_number or "").strip(), flags=re.UNICODE)
    stem = stem.strip("._")
    return stem or "invoice"


def montazh_pdf_dir() -> Path:
    configured = (os.getenv("MONTAZH_PDF_DIR") or "").strip()
    if configured:
        root = Path(configured)
    else:
        db_path = (os.getenv("DB_PATH") or "/app/data/bot.sqlite3").strip()
        root = Path(db_path).resolve().parent / "montazh_pdfs"
    root.mkdir(parents=True, exist_ok=True)
    return root


def montazh_pdf_path(invoice_number: str) -> Path:
    return montazh_pdf_dir() / f"{_safe_stem(invoice_number)}.pdf"


def _address_label(address: str | None) -> str:
    """Название файла по адресу — правило карточек бота (card_addr): Москва → улица,
    не Москва → город; пусто/непарсимо → пустая строка (тогда имя по номеру счёта)."""
    raw = (address or "").strip()
    if not raw:
        return ""
    try:
        from ..utils import card_addr

        label = card_addr(raw, 80)
    except Exception:
        return ""
    label = re.sub(r'[\\/:*?"<>|\x00-\x1f]+', " ", label)
    label = re.sub(r"\s+", " ", label).strip(" .")
    return "" if label in ("", "—", "?") else label


def montazh_pdf_filename(invoice_number: str, address: str | None = None) -> str:
    # Слово владельца 31.12.2026: имя PDF у монтажника — по адресу, как принято в боте.
    label = _address_label(address)
    if label:
        return f"КП_{label}.pdf"
    return f"КП_{_safe_stem(invoice_number)}.pdf"


def save_montazh_pdf(invoice_number: str, content: bytes) -> Path:
    path = montazh_pdf_path(invoice_number)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_bytes(content)
    tmp.replace(path)
    return path


def find_montazh_pdf(invoice_number: str) -> Path | None:
    path = montazh_pdf_path(invoice_number)
    return path if path.is_file() else None


def delete_montazh_pdf(invoice_number: str) -> None:
    try:
        montazh_pdf_path(invoice_number).unlink(missing_ok=True)
    except OSError:
        pass
