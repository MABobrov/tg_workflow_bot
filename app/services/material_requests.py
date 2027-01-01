"""Автозаявки на материалы «Металл» и «Стекло» (слово владельца 31.12.2026).

Когда ГД нажал «✅ Подтвердить оплату» (счёт ушёл в работу), РП и ГД вдвоём
получают заявки на два материала:
  • РП — карточка «📦 Заявка на материалы» с кнопкой «📎 Счёт ГД» (поток
    rp_new с предзаполненным типом материала);
  • ГД — задача INVOICE_PAYMENT с source='material_request' (карточка-заявка
    без кнопок оплаты: оплачивать нечего, пока РП не пришлёт счёт).

Присланный РП счёт заменяет заявку ГД молча (rp_new._rp_sinv_finalize).
Дедуп: не создаём заявку, если по счёту уже есть открытый счёт ГД той же
статьи (заявка или настоящий счёт) или материал уже оплачен.
"""
from __future__ import annotations

import logging
from typing import Any

from aiogram.utils.keyboard import InlineKeyboardBuilder

from ..db import Database
from ..enums import MATERIAL_TYPE_LABELS, MaterialType, Role, TaskStatus, TaskType
from ..utils import (
    card_addr,
    find_open_gd_invoice_tasks,
    format_card_section,
    refresh_recipient_keyboard,
    try_json_loads,
)
from .assignment import resolve_default_assignee

log = logging.getLogger(__name__)

MATERIAL_REQUEST_SOURCE = "material_request"

# (код материала, типы supplier_payments, которые его закрывают)
MATERIAL_REQUEST_TYPES: tuple[tuple[str, tuple[str, ...]], ...] = (
    (MaterialType.METAL, ("metal", "profile")),
    (MaterialType.GLASS, ("glass",)),
)


def _request_card_text(inv: dict[str, Any], mat_code: str) -> str:
    num = inv.get("invoice_number") or f"#{inv.get('id', '?')}"
    items: list[tuple[str, str]] = [
        ("Счёт", f"№{num}"),
        ("Тип", MATERIAL_TYPE_LABELS.get(mat_code, mat_code)),
        ("Адрес", card_addr(inv.get("object_address"))),
    ]
    client = inv.get("client_name") or inv.get("client_contact") or ""
    if client:
        items.append(("Клиент", str(client)))
    return format_card_section(
        emoji="📦",
        title="Заявка на материалы",
        items=items,
        width=32,
        compact=True,
    )


async def create_material_requests(
    db: Database,
    config: Any,
    notifier: Any,
    inv: dict[str, Any],
    *,
    actor_id: int,
    rp_id: int | None = None,
) -> list[str]:
    """Создать заявки «Металл» и «Стекло» по счёту. Вернуть типы созданных."""
    inv_id = int(inv["id"])
    num = inv.get("invoice_number") or f"#{inv_id}"
    gd_id = await resolve_default_assignee(db, config, Role.GD)
    if not rp_id:
        rp_id = await resolve_default_assignee(db, config, Role.RP)
    created: list[str] = []

    try:
        payments = await db.list_supplier_payments_for_invoice(inv_id)
    except Exception:
        log.debug("material_requests: payments failed for %s", inv_id, exc_info=True)
        payments = []

    for mat_code, pay_types in MATERIAL_REQUEST_TYPES:
        if any((p.get("material_type") or "") in pay_types for p in payments):
            continue  # материал уже оплачен — заявка не нужна
        try:
            pending: list[dict[str, Any]] = []
            for _pay_mt in pay_types:
                pending.extend(await find_open_gd_invoice_tasks(db, inv_id, _pay_mt))
        except Exception:
            log.debug("material_requests: dedup failed for %s/%s", inv_id, mat_code, exc_info=True)
            pending = []
        if pending:
            continue  # уже есть открытая заявка или счёт ГД по этой статье

        task: dict[str, Any] | None = None
        if gd_id:
            try:
                task = await db.create_task(
                    project_id=inv.get("project_id"),
                    type_=TaskType.INVOICE_PAYMENT,
                    status=TaskStatus.OPEN,
                    created_by=actor_id,
                    assigned_to=int(gd_id),
                    due_at_iso=None,
                    payload={
                        "invoice_id": inv_id,
                        "parent_invoice_id": inv_id,
                        "invoice_number": num,
                        "material_type": mat_code,
                        "source": MATERIAL_REQUEST_SOURCE,
                        "comment": "",
                        "sender_id": actor_id,
                        "sender_username": "",
                    },
                )
            except Exception:
                log.exception(
                    "material_requests: create_task failed inv=%s mat=%s", inv_id, mat_code,
                )

        card_text = _request_card_text(inv, mat_code)

        # Карточка РП с кнопкой «📎 Счёт ГД» — предзаполненный тип материала.
        if rp_id:
            try:
                kb = InlineKeyboardBuilder()
                kb.button(
                    text="📎 Счёт ГД",
                    callback_data=f"rp_work:send_inv_gd_mat:{inv_id}:{mat_code}",
                )
                await notifier.safe_send(
                    int(rp_id),
                    card_text
                    + "\n\nНажмите «📎 Счёт ГД», когда счёт от поставщика будет на руках.",
                    reply_markup=kb.as_markup(),
                )
                await refresh_recipient_keyboard(notifier, db, config, int(rp_id))
            except Exception:
                log.exception(
                    "material_requests: RP card failed inv=%s mat=%s", inv_id, mat_code,
                )

        # Карточка-заявка ГД (задача INVOICE_PAYMENT, source=material_request).
        if gd_id and task is not None:
            try:
                from ..keyboards import task_actions_kb

                await notifier.safe_send(
                    int(gd_id),
                    card_text
                    + "\n\n⏳ Ждём счёт от РП — оплата откроется после «📎 Счёт ГД».",
                    reply_markup=task_actions_kb(task),
                )
                await refresh_recipient_keyboard(notifier, db, config, int(gd_id))
            except Exception:
                log.exception(
                    "material_requests: GD card failed inv=%s mat=%s", inv_id, mat_code,
                )

        created.append(mat_code)

    return created


def request_codes_for_payment(material_type: str | None) -> tuple[str, ...]:
    """Какие заявки закрывает оплата этой статьи (metal/profile → metal)."""
    mt = (material_type or "").strip().lower()
    if not mt:
        return ()
    return tuple(code for code, pay_types in MATERIAL_REQUEST_TYPES if mt in pay_types)


async def close_material_requests_for_payment(
    db: Database,
    invoice_id: Any,
    material_type: str | None,
    *,
    actor_id: int,
    note: str = "Заявка закрыта — оплата поставщику проведена",
    reason: str = "supplier_payment_recorded",
    replaced_by_task_id: int | None = None,
) -> list[int]:
    """Закрыть открытые заявки-«материалы» по счёту, закрытые этой оплатой.

    Нужна ручному пути оплаты ГД/ТД (supplier_pay_finalize): он не проходит
    через «📎 Счёт ГД», поэтому заявка осталась бы висеть открытой.
    """
    codes = request_codes_for_payment(material_type)
    if not codes:
        return []
    from ..utils import close_gd_invoice_task

    closed: list[int] = []
    for code in codes:
        try:
            tasks = await find_open_gd_invoice_tasks(db, invoice_id, code)
        except Exception:
            log.debug(
                "material_requests: find pending failed inv=%s code=%s", invoice_id, code, exc_info=True,
            )
            continue
        for t in tasks:
            p = try_json_loads(t.get("payload_json"))
            if not isinstance(p, dict) or p.get("source") != MATERIAL_REQUEST_SOURCE:
                continue
            extra = {"replaced_by_task_id": int(replaced_by_task_id)} if replaced_by_task_id else None
            try:
                res = await close_gd_invoice_task(
                    db, int(t["id"]), note=note, reason=reason, actor_id=actor_id, extra=extra,
                )
            except Exception:
                log.warning(
                    "material_requests: close failed task=%s", t.get("id"), exc_info=True,
                )
                continue
            if res is not None:
                closed.append(int(t["id"]))
    return closed
