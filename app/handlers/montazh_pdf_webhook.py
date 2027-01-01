"""Приём PDF «первый лист КП + зона чертежей» из ЛК сотрудника при запуске в работу.

Сайт при запуске КП собирает один PDF в браузере и передаёт его сюда до/около
записи строки Invoices. Если счёт уже в базе и назначен монтажнику — файл
уходит Игорю сразу отдельным сообщением; если счёта ещё нет или он не назначен —
лежит до авт/ручного назначения и приходит вместе с карточкой «Новый счёт».
"""
from __future__ import annotations

import base64
import binascii
import logging
import secrets
from typing import Any

from aiohttp import web
from aiogram import Bot
from aiogram.types import FSInputFile

from ..services.montazh_pdf import (
    delete_montazh_pdf,
    find_montazh_pdf,
    montazh_pdf_filename,
    save_montazh_pdf,
)

log = logging.getLogger(__name__)

MAX_PDF_BYTES = 20 * 1024 * 1024


def _caption(invoice_number: str) -> str:
    return f"📄 КП к счёту №{invoice_number} — первый лист и чертежи"


async def _send_pdf_now(bot: Bot, db: Any, invoice_number: str, address: str | None = None) -> bool:
    installers = await db.find_users_by_role("installer")
    if not installers:
        return False
    path = find_montazh_pdf(invoice_number)
    if not path:
        return False
    try:
        await bot.send_document(
            installers[0].telegram_id,
            FSInputFile(str(path), filename=montazh_pdf_filename(invoice_number, address)),
            caption=_caption(invoice_number),
        )
    except Exception:
        log.warning("Montazh PDF: не удалось отправить файл по счёту %s", invoice_number, exc_info=True)
        return False
    delete_montazh_pdf(invoice_number)
    return True


async def handle_montazh_pdf_webhook(
    request: web.Request,
    *,
    secret: str,
    db: Any,
    bot: Bot,
) -> web.Response:
    supplied = request.headers.get("X-Webhook-Secret", "")
    if not secret or not secrets.compare_digest(supplied, secret):
        log.warning("Montazh PDF webhook: forbidden request from %s", request.remote)
        return web.json_response({"status": "forbidden"}, status=403)

    try:
        payload = await request.json()
    except Exception:
        return web.json_response({"status": "ignored", "reason": "bad json"}, status=400)
    if not isinstance(payload, dict):
        return web.json_response({"status": "ignored", "reason": "payload must be object"}, status=400)

    invoice_number = str(payload.get("invoice_number") or "").strip()
    if not invoice_number:
        return web.json_response({"status": "ignored", "reason": "invoice_number required"}, status=400)

    raw_base64 = payload.get("pdf_base64")
    if not isinstance(raw_base64, str) or not raw_base64.strip():
        return web.json_response({"status": "ignored", "reason": "pdf_base64 required"}, status=400)
    encoded = raw_base64.strip()
    if encoded.startswith("data:"):
        cut = encoded.find(";base64,")
        if cut >= 0:
            encoded = encoded[cut + len(";base64,"):]
    try:
        content = base64.b64decode(encoded, validate=True)
    except (binascii.Error, ValueError):
        return web.json_response({"status": "ignored", "reason": "bad base64"}, status=400)
    if not content.startswith(b"%PDF-"):
        return web.json_response({"status": "ignored", "reason": "not a pdf"}, status=400)
    if len(content) > MAX_PDF_BYTES:
        return web.json_response({"status": "ignored", "reason": "pdf too large"}, status=413)

    save_montazh_pdf(invoice_number, content)

    # Счёт уже мог быть назначен (редкая гонка с 30-секундным авто-циклом или
    # ручной отправкой РП) — тогда карточка уже ушла, досылаем PDF следом.
    inv = await db.get_invoice_by_number(invoice_number)
    stage = str((inv or {}).get("montazh_stage") or "none")
    if inv and stage not in ("none", ""):
        await _send_pdf_now(bot, db, invoice_number, (inv or {}).get("object_address"))
        log.info("Montazh PDF: счёт %s уже назначен — файл отправлен монтажнику", invoice_number)
    else:
        log.info("Montazh PDF: счёт %s — файл сохранён до назначения", invoice_number)

    return web.json_response({"status": "ok"})
