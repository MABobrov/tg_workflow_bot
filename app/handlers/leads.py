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
    _call_kb,
    _call_only_kb,
    _calc_kb,
    _fmt_phone,
    _is_avito,
    _lead_card_items,
    _lead_card_kb,
    _lead_card_text,
    _lead_name,
    _parse_site_note,
    _phone_digits,
)
from ..services.notifier import Notifier
from ..utils import parse_roles, refresh_recipient_keyboard, to_iso, utcnow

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
    if not (parse_roles(row.role) & LEAD_CARD_ROLES):
        await cb.answer("Карточку видят только ГД и РП.", show_alert=True)
        return False
    return True


@router.callback_query(LeadCardCb.filter(F.action.in_({"call", "calc", "card"})))
async def lead_card_menu(
    cb: CallbackQuery,
    callback_data: LeadCardCb,
    db: Database,
    config: Config,
) -> None:
    """Переключение клавиатуры карточки: звонок / выбор абонента / назад."""
    if not await _lead_card_allowed(cb, db, config):
        return
    builder = {"call": _call_kb, "calc": _calc_kb}.get(callback_data.action, _lead_card_kb)
    try:
        if cb.message:
            await cb.message.edit_reply_markup(reply_markup=builder(callback_data.lead_id))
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

    note = _parse_site_note(lead.get("last_note"))
    raw_phone = note.get("phone") or lead.get("phone") or ""
    digits = _phone_digits(raw_phone)
    if not digits:
        await cb.answer("В заявке нет телефона.", show_alert=True)
        return

    pretty = _fmt_phone(raw_phone)
    target = callback_data.target

    if target == "phone":
        name = _lead_name(lead, note, _is_avito(lead)) or "Клиент"
        try:
            await notifier.bot.send_contact(
                chat_id=u.id,
                phone_number=f"+{digits}",
                first_name=name[:60],
            )
        except Exception:
            log.exception("Failed to send lead contact to %s", u.id)
            await cb.answer(f"Телефон: {pretty}", show_alert=True)
            return
        await cb.answer("Контакт отправлен — нажмите на него и выберите «Позвонить».")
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
    """«Лид на расчет»: ГД/РП берут себе, менеджерам уходит задача с карточкой."""
    if not await _lead_card_allowed(cb, db, config):
        return
    u = cb.from_user
    if not u:
        return

    target = callback_data.target
    role = CALL_TARGETS.get(target)
    task_type = CALL_TASK_TYPES.get(target)
    if not role or not task_type:
        await cb.answer()
        return

    try:
        lead = await db.get_lead(callback_data.lead_id)
    except KeyError:
        await cb.answer("Лид не найден.", show_alert=True)
        return

    # Слово владельца 04.12: ошибочную передачу можно исправить — ГД и РП
    # передают заявку повторно, прежний держатель получает уведомление.
    prev_owner_id: int | None = None
    if lead.get("claimed_by"):
        try:
            prev_owner_id = int(lead["claimed_by"])
        except (TypeError, ValueError):
            prev_owner_id = None

    users = [x for x in await db.find_users_by_role(role, limit=10) if x.is_active]
    if not users:
        await cb.answer(f"Нет активного сотрудника: {CALL_TARGET_LABELS[target]}.", show_alert=True)
        return
    assignee = next((x for x in users if x.telegram_id == u.id), users[0])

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
            "lead_row_id": int(callback_data.lead_id),
        },
    )
    await db.assign_lead(callback_data.lead_id, assignee.telegram_id)

    assignee_label = _user_label(assignee)
    # Прежний держатель узнаёт, что заявку забрали (ошибочная передача исправлена).
    if prev_owner_id and prev_owner_id not in (u.id, assignee.telegram_id):
        await notifier.safe_send(
            prev_owner_id,
            f"↩️ Заявка передана другому: {assignee_label}\n"
            f"📝 {lead.get('name') or '—'} (amoCRM #{lead.get('amo_lead_id')})",
        )
    if assignee.telegram_id != u.id:
        await notifier.safe_send(
            assignee.telegram_id,
            f"{_lead_card_text(lead)}\n📥 Передал: {_user_label(await db.get_user_optional(u.id))}",
            reply_markup=_call_only_kb(callback_data.lead_id),
        )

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

    try:
        if cb.message:
            await cb.message.edit_text(
                f"{_lead_card_text(lead)}\n✅ В работе: {assignee_label}",
                reply_markup=None,
            )
    except Exception:
        log.warning("Failed to edit lead card after assignment (lead %s)", callback_data.lead_id)

    await cb.answer(f"Передано: {assignee_label}")
    log.info(
        "Lead %s handed to %s (%s) by %s (@%s)",
        callback_data.lead_id, assignee.telegram_id, target, u.id, u.username,
    )

