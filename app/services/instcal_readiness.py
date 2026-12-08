"""№347 (owner 30.11): детектор готовности материалов для Игоря.

Проверка при синхронизации (daily_sync, 09:00 МСК, после импорта/экспорта
листов — слово владельца 30.11: «не нужно каждые 30 минут, сделай так же при
синхронизации»): если в мосте «экспортОРГ объекты» (I=металл, M=стекло)
появилась дата готовности, где раньше её не было (или изменилась), — Игорю
приходит информационная карточка эталонного дизайна: объект, № счёта, адрес,
даты готовности металла и стекла, с двумя кнопками: «🕓 Отложить» (сейчас
неудобно — напомнит на следующей синхронизации, т.е. назавтра) и
«🗓 Внести дату монтажа» (открывает общий календарь №347).

Дедуп: одна карточка на объект за одну синхронизацию, пока дни монтажа не
внесены; при изменении дат — новая карточка. Когда дни монтажа внесены —
объект больше не дёргается.
"""

from __future__ import annotations

import logging
from datetime import date

from aiogram.utils.keyboard import InlineKeyboardBuilder

from ..db import Database
from ..enums import Role
from ..services.integration_hub import IntegrationHub
from ..services.notifier import Notifier
from ..utils import format_card_section, has_any_role

log = logging.getLogger(__name__)

_ACTIVE_STAGES = ("in_work", "razmery_ok")


def _readiness_card(inv: dict, metal: str, glass: str) -> tuple[str, InlineKeyboardBuilder]:
    num = inv.get("invoice_number") or f"#{inv['id']}"
    addr = (inv.get("address") or "").strip() or "—"
    text = format_card_section(
        emoji="🔩", title="Материалы готовы",
        items=[
            ("📄 Счёт", num),
            ("📍 Адрес", addr[:36]),
            ("🔩 Металл", metal or "—"),
            ("🔷 Стекло", glass or "—"),
        ],
        total="Внесите дату монтажа в календарь",
        total_label="Далее",
    )
    b = InlineKeyboardBuilder()
    b.button(text="🕓 Отложить", callback_data=f"instcal_ready:snooze:{inv['id']}")
    b.button(text="🗓 Внести дату монтажа", callback_data="instcal:open")
    b.adjust(1)
    return text, b


async def _send_card(
    notifier: Notifier, uid: int, text: str, kb: InlineKeyboardBuilder,
) -> str | None:
    """Отправить карточку и вернуть «chat_id:message_id» (None — не дошло).

    safe_send отдаёт только «дошло / нет» и теряет id сообщения, а он нужен,
    чтобы потом пометить карточку выполненной. Поэтому прямой вызов бота: сбой
    одной карточки не должен ронять проход детектора.
    """
    try:
        msg = await notifier.bot.send_message(
            chat_id=uid, text=text, reply_markup=kb.as_markup(),
            disable_web_page_preview=True,
        )
        return f"{uid}:{msg.message_id}"
    except Exception as e:
        log.warning("instcal readiness: send to %s failed: %s", uid, e)
        return None


async def _installer_recipients(db: Database) -> list[int]:
    """Активные пользователи-монтажники (Игорь)."""
    out: list[int] = []
    try:
        for u in await db.list_users(limit=1000):
            if u.is_active and has_any_role(u.role, {Role.INSTALLER}):
                out.append(int(u.telegram_id))
    except Exception as e:
        log.warning("instcal readiness: list_users failed: %s", e)
    return out


async def check_instcal_readiness(
    db: Database, notifier: Notifier, integrations: IntegrationHub,
    *, force: bool = False,
) -> list[str]:
    """Один проход детектора: сверка моста с сохранённым состоянием.

    force=True — отправить карточки повторно в тот же день (слово владельца
    08.12.2026: «отправь Игорю свежие карточки»). Дедуп «раз в сутки» в этом
    режиме не действует, но внесённые дни монтажа по-прежнему не дёргаем.
    Возвращает номера счетов, по которым карточка ушла.
    """
    sent: list[str] = []
    if not integrations or not integrations.sheets:
        return sent
    invoices = await db.list_invoices(limit=200)
    active = [
        i for i in invoices
        if i.get("montazh_stage") in _ACTIVE_STAGES
        and not i.get("parent_invoice_id")
    ]
    if not active:
        return sent
    recipients = await _installer_recipients(db)
    if not recipients:
        return sent
    today = date.today().isoformat()

    for inv in active:
        num = (inv.get("invoice_number") or "").strip()
        if not num:
            continue
        try:
            metal, glass = await integrations.sheets.read_op_material_dates(num)
        except Exception as e:
            log.warning("instcal readiness: read_op_material_dates %s failed: %s", num, e)
            continue
        metal = (metal or "").strip()
        glass = (glass or "").strip()
        prev_metal = (inv.get("readiness_metal") or "").strip()
        prev_glass = (inv.get("readiness_glass") or "").strip()
        notified_day = (inv.get("readiness_notified_day") or "").strip()

        if not metal and not glass:
            # Даты сняли в мосте — сброс состояния, чтобы новое появление
            # снова триггернуло карточку.
            if prev_metal or prev_glass:
                await db.set_readiness_state(inv["id"], "", "", "")
            continue

        changed = metal != prev_metal or glass != prev_glass
        if changed:
            await db.set_readiness_state(inv["id"], metal, glass, notified_day)

        days_set = await db.get_montazh_days(inv["id"])
        if days_set:
            # Дни монтажа уже внесены — не дёргаем Игоря.
            continue
        if not changed and notified_day == today and not force:
            # Уже отправляли сегодня (дедуп / «Отложить») — до завтра.
            continue

        text, kb = _readiness_card(inv, metal, glass)
        delivered = False
        for uid in recipients:
            ref = await _send_card(notifier, uid, text, kb)
            if ref:
                delivered = True
                # Слово владельца 08.12.2026: после выбора дней карточку надо
                # пометить «✅ Выполнено» — значит, надо знать, где она лежит.
                await db.add_readiness_card_msg(inv["id"], ref)
        await db.set_readiness_state(inv["id"], metal, glass, today)
        if delivered:
            sent.append(num)

    return sent
