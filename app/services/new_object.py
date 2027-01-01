"""Карточка монтажнику «🏗 Новый объект» (слово владельца 31.12.2026).

После «✅ Подтвердить оплату» ГД (счёт ушёл в работу) Игорю, помимо карточки
auto_montazh «🔨 Новый счёт» + PDF, приходит отдельная карточка «Новый объект»
с кнопкой «⏳ Взять в работу» (callback instwork:take:<invoice_id>, обработчик
в handlers/installer_new.py). Нажатие: отметка new_object_taken_at, audit
`installer_took_work`, уведомление РП и ГД, кнопка → «✅ В работе».
"""
from __future__ import annotations

import logging
from typing import Any

from aiogram.utils.keyboard import InlineKeyboardBuilder

from ..db import Database
from ..utils import card_addr, format_card_section, get_initiator_label, to_iso, utcnow

log = logging.getLogger(__name__)

NEW_OBJECT_TAKE_PREFIX = "instwork:take:"
NEW_OBJECT_TAKEN_PREFIX = "instwork:taken:"


def new_object_card_text(inv: dict[str, Any], manager_label: str = "") -> str:
    inv_id = int(inv["id"])
    num = inv.get("invoice_number") or f"#{inv_id}"
    items: list[tuple[str, str]] = [
        ("Счёт", f"№{num}"),
        ("Адрес", card_addr(inv.get("object_address"))),
    ]
    client = inv.get("client_name") or inv.get("client_contact") or ""
    if client:
        items.append(("Клиент", str(client)))
    try:
        amount = float(inv.get("amount") or 0)
    except (TypeError, ValueError):
        amount = 0.0
    if amount:
        items.append(("Сумма", f"{amount:,.0f}₽".replace(",", " ")))
    if manager_label:
        items.append(("Менеджер", manager_label))
    return format_card_section(
        emoji="🏗",
        title="Новый объект",
        items=items,
        width=32,
        compact=True,
    )


def new_object_kb(invoice_id: int) -> Any:
    b = InlineKeyboardBuilder()
    b.button(text="⏳ Взять в работу", callback_data=f"{NEW_OBJECT_TAKE_PREFIX}{invoice_id}")
    b.adjust(1)
    return b.as_markup()


async def notify_new_object(
    db: Database,
    notifier: Any,
    inv: dict[str, Any],
) -> list[int]:
    """Разослать карточку «Новый объект» активным монтажникам. Вернуть id доставленных."""
    try:
        installers = await db.find_users_by_role("installer")
    except Exception:
        log.exception("new_object: find_users_by_role failed inv=%s", inv.get("id"))
        return []
    if not installers:
        return []
    inv_id = int(inv["id"])
    manager_label = ""
    if inv.get("created_by"):
        try:
            manager_label = await get_initiator_label(db, int(inv["created_by"]))
        except Exception:
            log.debug("new_object: manager label failed inv=%s", inv_id, exc_info=True)
    text = new_object_card_text(inv, manager_label) + "\n\nНажмите «Взять в работу», когда приняли объект."
    kb = new_object_kb(inv_id)
    sent: list[int] = []
    for inst in installers:
        uid = int(inst.telegram_id)
        try:
            await notifier.bot.send_message(chat_id=uid, text=text, reply_markup=kb)
            sent.append(uid)
        except Exception:
            log.warning("new_object: send to %s failed inv=%s", uid, inv_id, exc_info=True)
    if sent:
        try:
            await db.update_invoice(inv_id, new_object_notified_at=to_iso(utcnow()))
        except Exception:
            log.debug("new_object: notified_at failed inv=%s", inv_id, exc_info=True)
    return sent
