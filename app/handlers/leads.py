"""Handlers for lead claiming (managers) and lead assignment (RP/GD).

Inline buttons are attached to messages published by the lead_poller service.
"""

from __future__ import annotations

import logging
from datetime import timedelta

from aiogram import F, Router
from aiogram.types import CallbackQuery
from aiogram.utils.keyboard import InlineKeyboardBuilder

from ..callbacks import LeadAssignCb, LeadCardCb, LeadCb, LeadSourceCb
from ..config import Config
from ..db import Database
from ..enums import MANAGER_ROLES, Role, TaskStatus, TaskType
from ..integrations.amocrm import AmoCRMService
from ..services.integration_hub import IntegrationHub
from ..services.lead_poller import (
    _assignee_kb,
    _call_kb,
    _fmt_phone,
    _is_avito,
    _lead_card_items,
    _lead_card_state_kb,
    _lead_card_text,
    _parse_site_note,
    _phone_digits,
    _redistribute_kb,
)
from ..services.notifier import Notifier
from ..utils import ROLE_LABELS, parse_roles, refresh_recipient_keyboard, to_iso, utcnow

log = logging.getLogger(__name__)
router = Router()

LEAD_MANAGER_ROLES = {Role.MANAGER, *MANAGER_ROLES}


# ==================== MANAGER: CLAIM LEAD ====================

@router.callback_query(LeadCb.filter(F.action == "claim"))
async def lead_claim(
    cb: CallbackQuery,
    callback_data: LeadCb,
    db: Database,
    config: Config,
    notifier: Notifier,
    integrations: IntegrationHub,
) -> None:
    """A manager clicks '🙋 Взять лид в работу' in work chat."""
    u = cb.from_user
    if not u:
        return

    # Check that user is a manager
    user_row = await db.get_user_optional(u.id)
    if not user_row:
        await cb.answer("Вы не зарегистрированы в боте.", show_alert=True)
        return
    if not user_row.is_active:
        await cb.answer("Ваш доступ к боту заблокирован.", show_alert=True)
        return
    user_roles = parse_roles(user_row.role)
    if not any(role in LEAD_MANAGER_ROLES for role in user_roles):
        await cb.answer("Только менеджер может взять лид.", show_alert=True)
        return

    lead_id = callback_data.lead_id

    # Atomic claim
    success = await db.claim_lead(lead_id, u.id)
    if not success:
        # Already claimed — find out by whom
        try:
            lead_row = await db.get_lead(lead_id)
        except KeyError:
            await cb.answer("Лид не найден.", show_alert=True)
            return
        claimer_id = lead_row.get("claimed_by")
        if claimer_id:
            claimer = await db.get_user_optional(int(claimer_id))
            name = f"@{claimer.username}" if claimer and claimer.username else str(claimer_id)
            await cb.answer(f"Лид уже взят: {name}", show_alert=True)
        else:
            await cb.answer("Не удалось взять лид. Попробуйте ещё раз.", show_alert=True)
        return

    await cb.answer("✅ Лид взят в работу!")

    # Update message in work chat — remove claim button, show who claimed
    lead_row = await db.get_lead(lead_id)
    manager_label = f"@{u.username}" if u.username else (u.full_name or str(u.id))
    new_text = (
        f"✅ <b>Лид взят в работу</b>\n\n"
        f"📝 Название: {lead_row.get('name') or '—'}\n"
        f"🆔 amoCRM ID: <code>{lead_row.get('amo_lead_id')}</code>\n"
        f"👤 Менеджер: {manager_label}\n"
    )
    try:
        if cb.message:
            await cb.message.edit_text(new_text, reply_markup=None)
    except Exception:
        log.warning("Failed to edit lead claim message in work chat")

    # Assign in amoCRM
    if integrations.amocrm:
        amo_lead_id = lead_row.get("amo_lead_id")
        if amo_lead_id:
            # Look up the amoCRM user_id for this manager
            amo_user_id = await _resolve_amo_user_id(db, integrations.amocrm, u.id)
            if amo_user_id:
                try:
                    await integrations.amocrm.update_lead(
                        int(amo_lead_id),
                        {"responsible_user_id": amo_user_id},
                    )
                    log.info("Assigned amoCRM lead %s to amo_user %s", amo_lead_id, amo_user_id)
                except Exception:
                    log.exception("Failed to assign amoCRM lead %s", amo_lead_id)
            else:
                log.warning("No amoCRM user mapping for telegram_id=%s", u.id)

    # Notify the manager in private chat
    await notifier.safe_send(
        u.id,
        f"✅ Вы взяли лид <b>{lead_row.get('name') or '—'}</b> "
        f"(amoCRM #{lead_row.get('amo_lead_id')}).\n"
        f"Для создания проекта используйте «Проверить КП / Запросить документы».",
    )

    log.info("Lead %s claimed by manager %s (@%s)", lead_id, u.id, u.username)


# ==================== RP/GD: ASSIGN LEAD TO MANAGER ====================

@router.callback_query(LeadAssignCb.filter())
async def lead_assign(
    cb: CallbackQuery,
    callback_data: LeadAssignCb,
    db: Database,
    config: Config,
    notifier: Notifier,
    integrations: IntegrationHub,
) -> None:
    """RP or GD assigns an unclaimed lead to a specific manager."""
    u = cb.from_user
    if not u:
        return

    # Check that user is RP or GD or admin
    user_row = await db.get_user_optional(u.id)
    if not user_row:
        await cb.answer("Вы не зарегистрированы.", show_alert=True)
        return
    if not user_row.is_active:
        await cb.answer("Ваш доступ к боту заблокирован.", show_alert=True)
        return
    user_roles = parse_roles(user_row.role)
    is_authorized = (
        Role.RP in user_roles or
        Role.GD in user_roles or
        u.id in (config.admin_ids or set())
    )
    if not is_authorized:
        await cb.answer("Только РП или ГД могут назначать лиды.", show_alert=True)
        return

    lead_id = callback_data.lead_id
    manager_id = callback_data.manager_id

    # Force assign
    await db.assign_lead(lead_id, manager_id)
    await cb.answer("✅ Лид назначен!")

    lead_row = await db.get_lead(lead_id)
    manager = await db.get_user_optional(manager_id)
    manager_label = f"@{manager.username}" if manager and manager.username else str(manager_id)
    assigner_label = f"@{u.username}" if u.username else str(u.id)

    # Edit the escalation message to show assignment
    try:
        if cb.message:
            await cb.message.edit_text(
                f"✅ <b>Лид назначен</b>\n\n"
                f"📝 Название: {lead_row.get('name') or '—'}\n"
                f"🆔 amoCRM ID: <code>{lead_row.get('amo_lead_id')}</code>\n"
                f"👤 Менеджер: {manager_label}\n"
                f"🔧 Назначил: {assigner_label}",
                reply_markup=None,
            )
    except Exception:
        log.warning("Failed to edit lead assign message")

    # Also update the original work-chat message if it exists
    workchat_msg_id = lead_row.get("workchat_message_id")
    if workchat_msg_id and notifier.work_chat_id and notifier.workchat_events_enabled:
        try:
            await notifier.bot.edit_message_text(
                chat_id=int(notifier.work_chat_id),
                message_id=int(workchat_msg_id),
                text=(
                    f"✅ <b>Лид назначен</b>\n\n"
                    f"📝 Название: {lead_row.get('name') or '—'}\n"
                    f"🆔 amoCRM ID: <code>{lead_row.get('amo_lead_id')}</code>\n"
                    f"👤 Менеджер: {manager_label}\n"
                    f"🔧 Назначил: {assigner_label}"
                ),
                reply_markup=None,
            )
        except Exception:
            log.warning("Failed to edit original workchat lead message")

    # Assign in amoCRM
    if integrations.amocrm:
        amo_lead_id = lead_row.get("amo_lead_id")
        if amo_lead_id:
            amo_user_id = await _resolve_amo_user_id(db, integrations.amocrm, manager_id)
            if amo_user_id:
                try:
                    await integrations.amocrm.update_lead(
                        int(amo_lead_id),
                        {"responsible_user_id": amo_user_id},
                    )
                except Exception:
                    log.exception("Failed to assign amoCRM lead %s", amo_lead_id)

    # Notify the assigned manager
    await notifier.safe_send(
        manager_id,
        f"📋 Вам назначен лид: <b>{lead_row.get('name') or '—'}</b> "
        f"(amoCRM #{lead_row.get('amo_lead_id')}).\n"
        f"Назначил: {assigner_label}\n"
        f"Для создания проекта используйте «Проверить КП / Запросить документы».",
    )

    log.info(
        "Lead %s assigned to manager %s by %s (@%s)",
        lead_id, manager_id, u.id, u.username,
    )


# ==================== HELPER: resolve amoCRM user ID ====================

async def _resolve_amo_user_id(
    db: Database,
    amocrm: AmoCRMService,
    telegram_id: int,
) -> int | None:
    """Try to find the amoCRM user_id for a given Telegram user.

    Strategy:
    1. Check DB setting `amo_user_map:{telegram_id}`
    2. Try to match by email/name from amoCRM users list (cache in DB)
    """
    # 1. Direct mapping from settings
    key = f"amo_user_map:{telegram_id}"
    val = await db.get_setting(key)
    if val:
        try:
            return int(val)
        except ValueError:
            pass

    # 2. If no mapping exists, we can't auto-resolve without additional data.
    #    Admin can set it via: /setsetting amo_user_map:<tg_id> <amo_user_id>
    #    For now, return None.
    return None


# ==================== RP/GD: SET LEAD SOURCE ====================

AMOCRM_SOURCE_FIELD_ID = 1063391

# Same mapping as in lead_poller.py SOURCE_OPTIONS
_SOURCE_LABELS = {
    "avito": "Авито",
    "avito2": "Авито 2",
    "avito_zv": "Авито зв",
    "avito2zv": "Авито 2 зв",
    "site": "Сайт",
    "ton": "тон",
    "sab": "от САБ",
    "kv": "от КВ",
    "petra": "от Петралюма",
    "kia": "от КИА",
    "sarafan": "Сарафан",
    "other": "Др.Источник",
}


@router.callback_query(LeadSourceCb.filter())
async def lead_set_source(
    cb: CallbackQuery,
    callback_data: LeadSourceCb,
    db: Database,
    integrations: IntegrationHub,
) -> None:
    """RP/GD clicks a source button on a lead card in work chat."""
    u = cb.from_user
    if not u:
        return

    lead_id = callback_data.lead_id
    source_key = callback_data.source
    source_label = _SOURCE_LABELS.get(source_key, source_key)

    # Update DB
    try:
        lead_row = await db.get_lead(lead_id)
    except KeyError:
        await cb.answer("Лид не найден", show_alert=True)
        return

    amo_lead_id = lead_row.get("amo_lead_id")
    await db.update_lead_source(int(amo_lead_id), source_label)

    # Update amoCRM custom field
    if integrations.amocrm and amo_lead_id:
        try:
            await integrations.amocrm.update_lead(int(amo_lead_id), {
                "custom_fields_values": [
                    {
                        "field_id": AMOCRM_SOURCE_FIELD_ID,
                        "values": [{"value": source_label}],
                    }
                ]
            })
        except Exception:
            log.exception("Failed to update amoCRM source for lead %s", amo_lead_id)

    # Edit message: add source info, keep only claim button
    if cb.message:
        old_text = cb.message.text or cb.message.html_text or ""
        new_text = old_text.rstrip() + f"\n🏷 Источник: {source_label}"

        # Rebuild keyboard with only the claim button (remove source buttons)
        from aiogram.utils.keyboard import InlineKeyboardBuilder
        b = InlineKeyboardBuilder()
        b.button(
            text="🙋 Взять лид в работу",
            callback_data=LeadCb(lead_id=lead_id, action="claim").pack(),
        )
        b.adjust(1)

        try:
            await cb.message.edit_text(new_text, reply_markup=b.as_markup())
        except Exception:
            log.warning("Failed to edit lead source message")

    await cb.answer(f"Источник: {source_label}")
    log.info("Lead %s source set to '%s' by @%s", lead_id, source_label, u.username)


# ==================== LEAD CARD: CALL / LEAD TO CALC ====================

LEAD_CARD_ROLES = {Role.GD, Role.RP}

CALL_TARGETS = {
    "gd": Role.GD,
    "rp": Role.RP,
    "kv": Role.MANAGER_KV,
    "kia": Role.MANAGER_KIA,
}

CALL_TASK_TYPES = {
    "gd": TaskType.GD_TASK,
    "rp": TaskType.LEAD_TO_PROJECT,
    "kv": TaskType.ASSIGN_LEAD,
    "kia": TaskType.ASSIGN_LEAD,
}

CALL_TARGET_LABELS = {
    "gd": "ГД",
    "rp": "РП",
    "kv": "Менеджер КВ",
    "kia": "Менеджер КИА",
}

ASSIGN_EMPLOYEE_ROLES = (
    Role.GD,
    Role.RP,
    Role.MANAGER_KV,
    Role.MANAGER_KIA,
    Role.MANAGER_NPN,
    Role.MANAGER,
)


async def _assign_employee_list(db: Database) -> list[object]:
    """Активные сотрудники, которым можно распределить заявку."""
    seen: dict[int, object] = {}
    for role in ASSIGN_EMPLOYEE_ROLES:
        for user in await db.find_users_by_role(role, limit=50):
            if user.is_active and user.telegram_id not in seen:
                seen[user.telegram_id] = user
    return list(seen.values())


def _employee_button_label(user: object) -> str:
    name = (getattr(user, "full_name", None) or "").strip()
    if not name:
        username = getattr(user, "username", None)
        name = f"@{username}" if username else str(getattr(user, "telegram_id", "—"))
    roles = parse_roles(getattr(user, "role", None))
    role_label = next(
        (ROLE_LABELS[r] for r in roles if r in ROLE_LABELS and r != "manager"),
        "",
    )
    return f"{name} — {role_label}" if role_label else name


def _employees_kb(lead_id: int, users: list[object]) -> object:
    b = InlineKeyboardBuilder()
    for user in users:
        b.button(
            text=f"👤 {_employee_button_label(user)}",
            callback_data=LeadCardCb(
                lead_id=lead_id, action="assign", target=str(user.telegram_id),
            ).pack(),
        )
    b.button(
        text="🗑 Удалить",
        callback_data=LeadCardCb(lead_id=lead_id, action="delete").pack(),
    )
    b.button(
        text="← Назад",
        callback_data=LeadCardCb(lead_id=lead_id, action="card").pack(),
    )
    b.adjust(1)
    return b.as_markup()


def _role_target_for_user(user: object) -> str:
    roles = parse_roles(getattr(user, "role", None))
    if Role.GD in roles:
        return "gd"
    if Role.RP in roles:
        return "rp"
    if Role.MANAGER_KIA in roles and Role.MANAGER_KV not in roles:
        return "kia"
    if Role.MANAGER_KV in roles:
        return "kv"
    if any(r in MANAGER_ROLES for r in roles):
        return "kv"
    if Role.MANAGER in roles:
        return "kv"
    return ""


def _user_label(user: object | None) -> str:
    if user is None:
        return "—"
    username = getattr(user, "username", None)
    if username:
        return f"@{username}"
    return getattr(user, "full_name", None) or str(getattr(user, "telegram_id", "—"))


async def _lead_card_allowed(cb: CallbackQuery, db: Database, config: Config) -> bool:
    """Карточку лида с кнопками видят и нажимают только ГД и РП."""
    u = cb.from_user
    if not u:
        return False
    if u.id in (config.admin_ids or set()):
        return True
    row = await db.get_user_optional(u.id)
    if not row or not row.is_active:
        await cb.answer("Нет доступа к боту.", show_alert=True)
        return False
    if not (set(parse_roles(row.role)) & LEAD_CARD_ROLES):
        await cb.answer("Карточку видят только ГД и РП.", show_alert=True)
        return False
    return True


@router.callback_query(LeadCardCb.filter(F.action.in_({"call", "calc", "redist", "card"})))
async def lead_card_menu(
    cb: CallbackQuery,
    callback_data: LeadCardCb,
    db: Database,
    config: Config,
) -> None:
    """Переключение клавиатуры карточки: звонок / выбор сотрудника / назад."""
    if not await _lead_card_allowed(cb, db, config):
        return
    try:
        lead = await db.get_lead(callback_data.lead_id)
    except KeyError:
        await cb.answer("Лид не найден.", show_alert=True)
        return
    if lead.get("deleted_at"):
        await cb.answer("Заявка удалена.", show_alert=True)
        try:
            if cb.message:
                await cb.message.edit_reply_markup(reply_markup=None)
        except Exception:
            pass
        return

    action = callback_data.action
    if action == "call":
        kb = _call_kb(callback_data.lead_id)
    elif action in ("calc", "redist"):
        users = await _assign_employee_list(db)
        if not users:
            await cb.answer("Нет активных сотрудников для распределения.", show_alert=True)
            return
        kb = _employees_kb(callback_data.lead_id, users)
    else:
        kb = _lead_card_state_kb(lead)

    try:
        if cb.message:
            await cb.message.edit_reply_markup(reply_markup=kb)
    except Exception:
        log.warning("Failed to switch lead card keyboard (lead %s)", callback_data.lead_id)
    await cb.answer()


@router.callback_query(LeadCardCb.filter(F.action == "chan"))
async def lead_card_channel(
    cb: CallbackQuery,
    callback_data: LeadCardCb,
    db: Database,
    config: Config,
    notifier: Notifier,
) -> None:
    """Канал связи с клиентом: телефон, Telegram, WhatsApp, MAX."""
    if not await _lead_card_allowed(cb, db, config):
        return
    u = cb.from_user
    if not u:
        return
    try:
        lead = await db.get_lead(callback_data.lead_id)
    except KeyError:
        await cb.answer("Лид не найден.", show_alert=True)
        return
    if lead.get("deleted_at"):
        await cb.answer("Заявка удалена.", show_alert=True)
        return

    note = _parse_site_note(lead.get("last_note"))
    raw_phone = note.get("phone") or lead.get("phone") or ""
    digits = _phone_digits(raw_phone)
    if not digits:
        await cb.answer("В заявке нет телефона.", show_alert=True)
        return

    pretty = _fmt_phone(raw_phone)
    target = callback_data.target

    if target == "phone":
        tel = f"+{digits}"
        display = pretty or tel
        try:
            sent = await notifier.safe_send(
                u.id,
                f"📞 <b>Позвонить клиенту</b>\n"
                f"<a href=\"tel:{tel}\">{display}</a>\n"
                f"Нажмите на номер — откроется набор телефона.",
            )
        except Exception:
            log.exception("Failed to send call link to %s", u.id)
            sent = False
        if not sent:
            await cb.answer(f"Телефон: {pretty}", show_alert=True)
            return
        await cb.answer(f"📞 {display}")
        return

    if target in ("tg", "wa"):
        label = "Telegram" if target == "tg" else "WhatsApp"
        url = f"https://t.me/+{digits}" if target == "tg" else f"https://wa.me/{digits}"
        b = InlineKeyboardBuilder()
        b.button(text=f"Открыть {label}", url=url)
        b.adjust(1)
        await notifier.safe_send(
            u.id,
            f"{label}: <code>{pretty}</code>",
            reply_markup=b.as_markup(),
        )
        await cb.answer()
        return

    # MAX: публичной ссылки «позвонить по номеру» нет — отдаём номер для копирования.
    b = InlineKeyboardBuilder()
    b.button(text="Открыть MAX", url="https://max.ru")
    b.adjust(1)
    await notifier.safe_send(
        u.id,
        f"MAX: <code>{pretty}</code>\n"
        "Прямой ссылки по номеру у MAX нет: скопируйте номер и найдите клиента в MAX.",
        reply_markup=b.as_markup(),
    )
    await cb.answer()


@router.callback_query(LeadCardCb.filter(F.action == "assign"))
async def lead_card_assign(
    cb: CallbackQuery,
    callback_data: LeadCardCb,
    db: Database,
    config: Config,
    notifier: Notifier,
    integrations: IntegrationHub,
) -> None:
    """Распределение заявки выбранному сотруднику: ему — карточка «Взять/Отказ»,
    РП и ГД — карточка «кому распределена» с кнопкой «Перераспределить»."""
    if not await _lead_card_allowed(cb, db, config):
        return
    u = cb.from_user
    if not u:
        return
    lead_id = callback_data.lead_id

    try:
        lead = await db.get_lead(lead_id)
    except KeyError:
        await cb.answer("Лид не найден.", show_alert=True)
        return
    if lead.get("deleted_at"):
        await cb.answer("Заявка удалена.", show_alert=True)
        return

    target_raw = callback_data.target
    assignee = None
    role_key = ""
    if target_raw in CALL_TARGETS:
        role = CALL_TARGETS[target_raw]
        users = [x for x in await db.find_users_by_role(role, limit=10) if x.is_active]
        if not users:
            await cb.answer(f"Нет активного сотрудника: {CALL_TARGET_LABELS[target_raw]}.", show_alert=True)
            return
        assignee = next((x for x in users if x.telegram_id == u.id), users[0])
        role_key = target_raw
    elif target_raw.isdigit():
        employee = await db.get_user_optional(int(target_raw))
        if not employee or not employee.is_active:
            await cb.answer("Сотрудник не найден или доступ заблокирован.", show_alert=True)
            return
        role_key = _role_target_for_user(employee)
        if not role_key:
            await cb.answer("Сотруднику нельзя назначить заявку.", show_alert=True)
            return
        assignee = employee
    else:
        await cb.answer()
        return

    role = CALL_TARGETS[role_key]
    task_type = CALL_TASK_TYPES[role_key]
    target = role_key

    # Слово владельца 04.12: ошибочную передачу можно исправить — ГД и РП
    # передают заявку повторно, прежний держатель получает уведомление.
    prev_owner_id: int | None = None
    if lead.get("claimed_by"):
        try:
            prev_owner_id = int(lead["claimed_by"])
        except (TypeError, ValueError):
            prev_owner_id = None

    if prev_owner_id == assignee.telegram_id:
        await cb.answer(
            f"Лид уже в работе: {_user_label(assignee)}", show_alert=True,
        )
        return

    items = dict(_lead_card_items(lead))
    where = "Авито" if _is_avito(lead) else "сайта"
    description = (
        f"Лид с {where}: {items.get('Имя', '—')}, {items.get('Телефон', '—')}"
    )
    due = utcnow() + timedelta(hours=4)
    task = await db.create_task(
        project_id=None,
        type_=task_type,
        status=TaskStatus.OPEN,
        created_by=u.id,
        assigned_to=assignee.telegram_id,
        due_at_iso=to_iso(due),
        payload={
            "name": items.get("Имя", ""),
            "phone": items.get("Телефон", ""),
            "address": items.get("Страница", ""),
            "source": items.get("Источник", "Авито" if _is_avito(lead) else "Сайт"),
            "description": description,
            "comment": "",
            "rp_id": u.id,
            "rp_username": u.username or "",
            "assigned_role": str(role),
            "lead_row_id": int(lead_id),
        },
    )
    await db.assign_lead(lead_id, assignee.telegram_id)
    lead = await db.get_lead(lead_id)

    assignee_label = _user_label(assignee)
    assigner_label = _user_label(await db.get_user_optional(u.id))
    distributed_text = (
        f"{_lead_card_text(lead, emoji='✅', claimer_name=assignee_label)}\n"
        f"👤 Распределена: {assignee_label}\n"
        f"📥 Передал: {assigner_label}"
    )
    decision_text = (
        f"{_lead_card_text(lead, emoji='🔔', claimer_name=assignee_label)}\n"
        f"📥 Передал: {assigner_label}\n"
        f"Выберите: ✅ Взять или ❌ Отказ"
    )

    # Прежний держатель узнаёт, что заявку забрали (ошибочная передача исправлена).
    if prev_owner_id and prev_owner_id not in (u.id, assignee.telegram_id):
        await notifier.safe_send(
            prev_owner_id,
            f"↩️ Заявка передана другому: {assignee_label}\n"
            f"📝 {lead.get('name') or '—'} (amoCRM #{lead.get('amo_lead_id')})",
        )

    workchat_msg_id = lead.get("workchat_message_id")
    clicked_is_workchat = bool(
        cb.message
        and workchat_msg_id
        and notifier.work_chat_id
        and getattr(getattr(cb.message, "chat", None), "id", None) == int(notifier.work_chat_id)
        and getattr(cb.message, "message_id", None) == int(workchat_msg_id)
    )

    if assignee.telegram_id == u.id:
        # Распределил себе — текущая карточка становится карточкой сотрудника.
        try:
            if cb.message:
                await cb.message.edit_text(decision_text, reply_markup=_assignee_kb(lead_id))
        except Exception:
            log.warning("Failed to edit self-assigned lead card (lead %s)", lead_id)
    else:
        await notifier.safe_send(
            assignee.telegram_id,
            decision_text,
            reply_markup=_assignee_kb(lead_id),
        )
        try:
            if cb.message:
                await cb.message.edit_text(
                    distributed_text, reply_markup=_redistribute_kb(lead_id),
                )
        except Exception:
            log.warning("Failed to edit lead card after assignment (lead %s)", lead_id)

    # Вторая карточка после распределения — РП и ГД: кому распределена заявка.
    notified: set[int] = {u.id, assignee.telegram_id}
    for notify_role in (Role.RP, Role.GD):
        for manager in await db.find_users_by_role(notify_role, limit=10):
            if not manager.is_active or manager.telegram_id in notified:
                continue
            notified.add(manager.telegram_id)
            await notifier.safe_send(
                manager.telegram_id,
                distributed_text,
                reply_markup=_redistribute_kb(lead_id),
            )

    if workchat_msg_id and notifier.work_chat_id and not clicked_is_workchat:
        try:
            await notifier.bot.edit_message_text(
                chat_id=int(notifier.work_chat_id),
                message_id=int(workchat_msg_id),
                text=distributed_text,
                reply_markup=_redistribute_kb(lead_id),
                disable_web_page_preview=True,
            )
        except Exception:
            log.warning("Failed to update workchat lead card (lead %s)", lead_id)

    try:
        await refresh_recipient_keyboard(notifier, db, config, assignee.telegram_id)
    except Exception:
        log.warning("Failed to refresh menu for %s", assignee.telegram_id)

    try:
        await integrations.sync_task(task, project_code="")
    except Exception:
        log.exception("Failed to sync lead task %s", task.get("id"))

    if target in ("kv", "kia", "rp") and integrations.amocrm:
        amo_lead_id = lead.get("amo_lead_id")
        if amo_lead_id:
            amo_user_id = await _resolve_amo_user_id(db, integrations.amocrm, assignee.telegram_id)
            if amo_user_id:
                try:
                    await integrations.amocrm.update_lead(
                        int(amo_lead_id),
                        {"responsible_user_id": amo_user_id},
                    )
                except Exception:
                    log.exception("Failed to assign amoCRM lead %s", amo_lead_id)

    await cb.answer(f"Передано: {assignee_label}")
    log.info(
        "Lead %s handed to %s (%s) by %s (@%s)",
        lead_id, assignee.telegram_id, target, u.id, u.username,
    )


@router.callback_query(LeadCardCb.filter(F.action == "accept"))
async def lead_card_accept(
    cb: CallbackQuery,
    callback_data: LeadCardCb,
    db: Database,
    notifier: Notifier,
) -> None:
    """Сотрудник взял распределённую ему заявку."""
    u = cb.from_user
    if not u:
        return
    user_row = await db.get_user_optional(u.id)
    if not user_row or not user_row.is_active:
        await cb.answer("Нет доступа к боту.", show_alert=True)
        return
    try:
        lead = await db.get_lead(callback_data.lead_id)
    except KeyError:
        await cb.answer("Лид не найден.", show_alert=True)
        return
    if lead.get("deleted_at"):
        await cb.answer("Заявка удалена.", show_alert=True)
        return
    try:
        holder = int(lead.get("claimed_by") or 0)
    except (TypeError, ValueError):
        holder = 0
    if holder != u.id:
        await cb.answer("Эта заявка уже не за вами.", show_alert=True)
        return

    label = _user_label(user_row)
    text = f"{_lead_card_text(lead, emoji='✅', claimer_name=label)}\n✅ В работе: {label}"
    try:
        if cb.message:
            await cb.message.edit_text(text, reply_markup=None)
    except Exception:
        log.warning("Failed to edit lead card on accept (lead %s)", callback_data.lead_id)
    await cb.answer("✅ Заявка взята в работу!")


@router.callback_query(LeadCardCb.filter(F.action == "reject"))
async def lead_card_reject(
    cb: CallbackQuery,
    callback_data: LeadCardCb,
    db: Database,
    notifier: Notifier,
) -> None:
    """Сотрудник отказался от заявки — она возвращается в распределение."""
    u = cb.from_user
    if not u:
        return
    user_row = await db.get_user_optional(u.id)
    if not user_row or not user_row.is_active:
        await cb.answer("Нет доступа к боту.", show_alert=True)
        return
    try:
        lead = await db.get_lead(callback_data.lead_id)
    except KeyError:
        await cb.answer("Лид не найден.", show_alert=True)
        return
    if lead.get("deleted_at"):
        await cb.answer("Заявка удалена.", show_alert=True)
        return
    try:
        holder = int(lead.get("claimed_by") or 0)
    except (TypeError, ValueError):
        holder = 0
    if holder != u.id:
        await cb.answer("Эта заявка уже не за вами.", show_alert=True)
        return

    label = _user_label(user_row)
    await db.release_lead(callback_data.lead_id)
    await db.reject_open_lead_tasks(callback_data.lead_id, u.id)
    try:
        if cb.message:
            await cb.message.edit_text(
                f"{_lead_card_text(lead, emoji='❌')}\n"
                f"❌ Отказ: {label} вернул заявку в распределение.",
                reply_markup=None,
            )
    except Exception:
        log.warning("Failed to edit lead card on reject (lead %s)", callback_data.lead_id)
    await cb.answer("❌ Отказ принят.")

    fresh = await db.get_lead(callback_data.lead_id)
    card = (
        f"{_lead_card_text(fresh, emoji='❌')}\n"
        f"❌ {label} отказался от заявки — распределите другому сотруднику."
    )
    notified: set[int] = {u.id}
    for notify_role in (Role.RP, Role.GD):
        for manager in await db.find_users_by_role(notify_role, limit=10):
            if not manager.is_active or manager.telegram_id in notified:
                continue
            notified.add(manager.telegram_id)
            await notifier.safe_send(
                manager.telegram_id,
                card,
                reply_markup=_redistribute_kb(callback_data.lead_id),
            )
    log.info("Lead %s rejected by %s (@%s)", callback_data.lead_id, u.id, u.username)


@router.callback_query(LeadCardCb.filter(F.action == "delete"))
async def lead_card_delete(
    cb: CallbackQuery,
    callback_data: LeadCardCb,
    db: Database,
    config: Config,
    notifier: Notifier,
) -> None:
    """Удалить заявку (реклама / мусор): карточка убирается, заявка помечается удалённой."""
    if not await _lead_card_allowed(cb, db, config):
        return
    try:
        lead = await db.get_lead(callback_data.lead_id)
    except KeyError:
        await cb.answer("Лид не найден.", show_alert=True)
        return
    if lead.get("deleted_at"):
        await cb.answer("Заявка уже удалена.", show_alert=True)
        return

    await db.mark_lead_deleted(callback_data.lead_id)
    await db.reject_open_lead_tasks(callback_data.lead_id)

    workchat_msg_id = lead.get("workchat_message_id")
    if workchat_msg_id and notifier.work_chat_id:
        try:
            await notifier.bot.delete_message(
                chat_id=int(notifier.work_chat_id), message_id=int(workchat_msg_id),
            )
        except Exception:
            log.warning("Failed to delete workchat card for lead %s", callback_data.lead_id)

    clicked_is_workchat = bool(
        cb.message
        and workchat_msg_id
        and notifier.work_chat_id
        and getattr(getattr(cb.message, "chat", None), "id", None) == int(notifier.work_chat_id)
        and getattr(cb.message, "message_id", None) == int(workchat_msg_id)
    )
    if cb.message and not clicked_is_workchat:
        try:
            await cb.message.delete()
        except Exception:
            log.warning("Failed to delete lead card message for lead %s", callback_data.lead_id)

    await cb.answer("🗑 Заявка удалена.")
    log.info("Lead %s deleted from bot by %s (@%s)", callback_data.lead_id, cb.from_user.id if cb.from_user else "?",
             cb.from_user.username if cb.from_user else "")

