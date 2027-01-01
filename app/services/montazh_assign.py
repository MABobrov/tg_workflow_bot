from __future__ import annotations

import json
import logging
from datetime import datetime as _dt
from typing import Any

from aiogram import Bot
from aiogram.types import FSInputFile
from aiogram.utils.keyboard import InlineKeyboardBuilder

from ..enums import MontazhStage
from ..utils import card_addr, format_card_section
from .montazh_pdf import delete_montazh_pdf, find_montazh_pdf, montazh_pdf_filename

log = logging.getLogger(__name__)


async def assign_invoice_to_installer(
    db: Any,
    bot: Bot,
    invoice_id: int,
    attachments: list[dict] | None = None,
    integrations: Any = None,
) -> tuple[bool, str]:
    """Назначить счёт штатному монтажнику и отправить ему карточку «Новый счёт».

    Возвращает (ok, текст_ответа). Текст при ok=False/True — тот же, что видел РП
    при ручной отправке через «Монтажная гр. → ➕ Счёт в монтаж».
    """
    attachments = attachments or []
    inv = await db.get_invoice(invoice_id)
    if not inv:
        return False, "❌ Счёт не найден."

    installers = await db.find_users_by_role("installer")
    if not installers:
        return False, "❌ Нет активных монтажников."
    installer = installers[0]
    installer_uid = installer.telegram_id

    att_json = json.dumps(attachments, ensure_ascii=False) if attachments else None
    _now = _dt.now().isoformat()
    # №83: оптимистичный гард стадии в самом UPDATE (зеркало фильтра списка
    # «➕ Счёт в работу») — старая кнопка/гонка не перезапишет работающий счёт.
    cur = await db.conn.execute(
        "UPDATE invoices SET assigned_to = ?, edo_task_id = NULL, montazh_stage = ?, "
        "montazh_assign_attachments_json = ?, montazh_assigned_at = ?, updated_at = ? "
        "WHERE id = ? AND (montazh_stage IS NULL OR montazh_stage IN ('none','assigned'))",
        (installer_uid, MontazhStage.ASSIGNED, att_json, _now, _now, invoice_id),
    )
    await db.conn.commit()
    if cur.rowcount == 0:
        return (
            False,
            f"⚠️ Счёт №{inv.get('invoice_number', '?')} уже в работе у монтажной группы — "
            "повторное назначение не выполнено.",
        )
    if integrations:
        await integrations.sync_invoice_row(invoice_id)

    num = inv.get("invoice_number", "?")
    addr = card_addr(inv.get("object_address"))

    # Тип менеджера из номера
    if "КИА" in num:
        mgr_label = "КИА"
        lead_name = inv.get("lead_kia_name") or ""
        lead_phone = inv.get("lead_kia_phone") or ""
    elif "НПН" in num:
        mgr_label = "НПН"
        lead_name = inv.get("lead_npn_name") or ""
        lead_phone = inv.get("lead_npn_phone") or ""
    elif "САБ" in num:
        # Счёт ГД: лид-колонок у САБ нет — ниже fallback на client_name.
        mgr_label = "САБ"
        lead_name = ""
        lead_phone = ""
    else:
        mgr_label = "КВ"
        lead_name = inv.get("lead_kv_name") or ""
        lead_phone = inv.get("lead_kv_phone") or ""
    if not lead_name:
        lead_name = inv.get("client_name") or ""

    # Монтаж — расч. сумма по коэффициентам (б/н ×0.67 +10% надбавка, кредит ×0.95
    # без надбавки), как в карточке монтажника «В работу». Lazy-import (circular import).
    from ..handlers.installer_new import _is_credit, _price_ok_target

    # Карточка — эталон-v2 через format_card_section (1-в-1 с карточкой монтажника
    # из списка «🔨 В Работу», installer_work_view_card): итог строкой «Итого» в
    # теле, разделитель пробелами, Монтаж двумя строками (б/н) / одной (кредит).
    def _f(n: float) -> str:
        return f"{float(n):,.0f}₽".replace(",", " ")

    items: list[tuple[str, str]] = [
        ("Менеджер", mgr_label),
        ("Адрес", addr),
    ]
    if lead_name:
        items.append(("Клиент", lead_name))
    # телефон скрыт для монтажника
    # 07.12 (owner): Игорю не просрочка, а ориентировочная дата готовности
    # металла из органайзера (дата оплаты металла + 4 раб. дня, как мост K).
    metal_ready = ""
    _mr = str(inv.get("readiness_metal") or "").strip()
    if _mr:
        try:
            from ..services.sheets_sync import _add_business_days
            from datetime import date as _d2
            metal_ready = _d2.fromisoformat(_add_business_days(_mr[:10], 4)).strftime("%d.%m.%Y")
        except (ValueError, TypeError):
            metal_ready = ""
    if metal_ready:
        items.append(("Металл (ориент.)", metal_ready))
    _glass = str(inv.get("readiness_glass") or "").strip()[:10]
    if _glass:
        try:
            items.append(("Стекло готово", _dt.fromisoformat(_glass).strftime("%d.%m.%Y")))
        except (ValueError, TypeError):
            items.append(("Стекло готово", _glass))
    else:
        items.append(("Стекло готово", "нет данных"))
    _days = []
    try:
        _rd = inv.get("montazh_days_json")
        if isinstance(_rd, str) and _rd.strip():
            _rd = json.loads(_rd)
        if isinstance(_rd, list):
            for _x in sorted(str(x)[:10] for x in _rd if str(x or "").strip()):
                try:
                    _days.append(_dt.fromisoformat(_x).strftime("%d.%m.%Y"))
                except (ValueError, TypeError):
                    _days.append(_x)
    except (ValueError, TypeError):
        _days = []
    items.append(("Дни монтажа", ", ".join(_days) if _days else "не выбраны"))
    # 07.12 (owner): по стоимости ЗП монтаж — согласованная сумма (расчёт −30%)
    # и для б.н. ещё строка «+10%» (= кнопке «🔨 В работу»); кредит — без +10%.
    _agreed = _price_ok_target(inv)
    if _agreed:
        if _is_credit(inv):
            items.append(("ЗП монтаж", _f(_agreed)))
        else:
            items.append(("ЗП монтаж", _f(_agreed / 1.10)))
            items.append(("ЗП монтаж +10%", _f(_agreed)))
    # 07.12 (owner): суть работ — комментарий из счёта (не прочерк/пусто)
    comment = (inv.get("description") or "").strip()
    if comment and set(comment) - set("-—–_. "):
        items.append(("Комментарий", comment))
    card_text = format_card_section(
        emoji="🔨",
        title=f"Новый счёт: №{num}",
        items=items,
        total=None,
        width=32,
        compact=True,
    ) + "\n\nНажмите «🔨 В Работу» для подтверждения."

    # 07.12: кнопки принятия сразу под карточкой (1-в-1 с карточкой из списка
    # «🔨 В Работу»), а не только через меню.
    _target = int(round(_price_ok_target(inv)))
    kb = InlineKeyboardBuilder()
    kb.button(text=f"🔨 В работу ({_target:,}₽)", callback_data=f"inst_work:price_ok:{invoice_id}")
    kb.button(text="✏️ Изменить сумму", callback_data=f"inst_work:price_edit:{invoice_id}")
    kb.adjust(1)

    # Уведомление монтажнику
    try:
        await bot.send_message(installer_uid, card_text, reply_markup=kb.as_markup())
        # Отправить вложения
        for a in attachments:
            try:
                ft = a.get("file_type", "")
                fid = a.get("file_id", "")
                cap = a.get("caption", "")
                if ft == "photo":
                    await bot.send_photo(installer_uid, fid, caption=cap or None)
                elif ft == "video":
                    await bot.send_video(installer_uid, fid, caption=cap or None)
                elif ft == "document":
                    await bot.send_document(installer_uid, fid, caption=cap or None)
                elif ft == "text" and cap:
                    await bot.send_message(installer_uid, f"💬 {cap}")
            except Exception:
                pass
        pdf_path = find_montazh_pdf(str(num))
        if pdf_path:
            try:
                await bot.send_document(
                    installer_uid,
                    FSInputFile(str(pdf_path), filename=montazh_pdf_filename(str(num), inv.get("object_address"))),
                    caption=f"📄 КП к счёту №{num} — первый лист и чертежи",
                )
                delete_montazh_pdf(str(num))
            except Exception:
                log.warning("Не удалось отправить PDF КП монтажнику по счёту %s", invoice_id, exc_info=True)
    except Exception:
        log.warning("Не удалось отправить карточку монтажнику по счёту %s", invoice_id, exc_info=True)

    installer_name = installer.username or installer.full_name or str(installer_uid)
    att_note = f" с {len(attachments)} вложениями" if attachments else ""
    return True, f"✅ Счёт №{num} отправлен монтажнику @{installer_name}{att_note}"
