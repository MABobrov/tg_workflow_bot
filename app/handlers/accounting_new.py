"""
Handlers for Accounting (Бухгалтерия) role — new menu.

Covers:
- Входящие задачи (EDO requests)
- Не срочно ГД (reuses existing)
- Найти Счет №
- Закрытые Счета (list of ended invoices)
- EDO Response (EdoResponseSG)
"""
from __future__ import annotations

import json
import logging
from datetime import date, datetime, timedelta
from typing import Any

from aiogram import Router, F
from aiogram.fsm.context import FSMContext
from aiogram.types import CallbackQuery, InlineKeyboardMarkup, Message
from aiogram.utils.keyboard import InlineKeyboardBuilder

from ..config import Config
from ..db import Database
from ..enums import InvoiceStatus, Role, TaskStatus
from ..integrations.minio_storage import MinioStorage
from ..keyboards import (
    ACC_BTN_INVOICE_END,
    ACC_BTN_INVOICES_WORK,
    ACC_BTN_SYNC,
    main_menu,
)
from ..services.assignment import resolve_default_assignee
from ..services.menu_scope import resolve_active_menu_role, resolve_menu_scope
from ..services.notifier import Notifier
from ..services.integration_hub import IntegrationHub
from ..states import (
    AccAttachDocSG,
    AccDocCommentSG,
    AccQuestionSG,
    AccRequestToManagerSG,
    EdoResponseSG,
)
from ..utils import answer_service, fmt_money, format_invoice_card_standard, get_initiator_label, private_only_reply_markup, tail_note
from ._mirror import collect_attachment
from .auth import require_role_callback, require_role_message

log = logging.getLogger(__name__)
router = Router()
router.message.filter(F.chat.type == "private")
router.callback_query.filter(F.message.chat.type == "private")


async def _current_role(db: Database, user_id: int) -> str | None:
    user = await db.get_user_optional(user_id)
    return resolve_active_menu_role(user_id, user.role if user else None)


async def _current_menu(db: Database, user_id: int) -> tuple[str | None, bool]:
    user = await db.get_user_optional(user_id)
    return resolve_menu_scope(user_id, user.role if user else None)


# =====================================================================
# ВХОДЯЩИЕ ЗАДАЧИ (бухгалтерия — только непринятые)
# =====================================================================

# №154: регистрация «📥 Входящие задачи» удалена — текст раньше перехватывает
# общий роутер common.inbox_tasks_universal, который сам делегирует сюда
# бухгалтерии; прямая регистрация была недостижимым дублём.
async def acc_inbox_tasks(message: Message, db: Database) -> None:
    """Входящие задачи бухгалтерии — только без подтверждения получения."""
    if not message.from_user:
        return
    if not await require_role_message(message, db, roles=[Role.ACCOUNTING]):
        return
    tasks = await db.list_tasks_for_user(message.from_user.id, limit=30)
    # Только непринятые (accepted_at IS NULL)
    unconfirmed = [t for t in tasks if not t.get("accepted_at")]
    if not unconfirmed:
        await answer_service(message, "📥 Нет новых задач ✅", delay_seconds=60)
        return

    await message.answer(
        f"📥 <b>Входящие задачи</b> ({len(unconfirmed)}):"
        + tail_note(len(unconfirmed), 15)
    )

    # #13: Batch-загрузка счетов для карточек (вместо N+1 запросов)
    _payloads: list[dict] = []
    _inv_ids: set[int] = set()
    for t in unconfirmed[:15]:
        p = {}
        if t.get("payload_json"):
            try:
                p = json.loads(t["payload_json"]) if isinstance(t["payload_json"], str) else t["payload_json"]
            except (json.JSONDecodeError, TypeError, ValueError):
                pass
        _payloads.append(p)
        iid = p.get("invoice_id")
        if iid:
            _inv_ids.add(int(iid))

    # Один запрос на все счета
    _inv_cache: dict[int, dict] = {}
    for iid in _inv_ids:
        inv_row = await db.get_invoice(iid)
        if inv_row:
            _inv_cache[iid] = inv_row

    for idx, t in enumerate(unconfirmed[:15]):
        tid = int(t["id"])
        payload = _payloads[idx]
        inv_num = payload.get("invoice_number", "")
        inv_id = payload.get("invoice_id")
        req_text = str(payload.get("request_text") or payload.get("comment") or "")[:100]

        # #13: Структурированная карточка с суммой и долгом на одной строке
        # owner 01.11: номер задачи убран — суть в заголовке (счёт/текст запроса)
        text = "📋 <b>Счёт на оплату</b>\n" if inv_num else "📋 <b>Задача</b>\n"
        if inv_num:
            text += f"📄 Счёт: <b>{inv_num}</b>\n"
        # Данные счёта из кеша
        if inv_id and int(inv_id) in _inv_cache:
            _inv = _inv_cache[int(inv_id)]
            mgr = _inv.get("creator_role") or ""
            text += f"👤 Менеджер: {mgr}\n"
            rd = (_inv.get("receipt_date") or "")[:10]
            dd = _inv.get("deadline_days") or ""
            if rd:
                text += f"📅 Сроки: {rd}"
                if dd:
                    text += f" ({dd} дн.)"
                text += "\n"
            amt = float(_inv.get("amount") or 0)
            debt = float(_inv.get("outstanding_debt") or 0)
            text += f"💰 Сумма: {amt:,.0f}₽ | Долг: {debt:,.0f}₽\n"
            if _inv.get("edo_signed"):
                text += f"📝 ЭДО: подписан\n"
        text += f"💬 {req_text}\n" if req_text else ""
        text += f"📅 {(t.get('created_at') or '-')[:10]}"

        from ..callbacks import TaskCb
        b = InlineKeyboardBuilder()
        # Кнопка "Взять в работу" (получена + в работе одним тапом, owner 24.11:
        # отдельное подтверждение получения убрано) + "Документы" + "Вопрос"
        b.button(text="⏳ Взять в работу", callback_data=TaskCb(task_id=tid, action="accept_take").pack())
        inv_id = payload.get("invoice_id")
        if inv_id:
            b.button(text="✏️ Документы", callback_data=f"acc_doc:menu:{inv_id}")
        b.button(text="❓ Вопрос", callback_data=f"acc_q:{tid}")
        b.adjust(2, 1)
        await message.answer(text, reply_markup=b.as_markup())

    footer = InlineKeyboardBuilder()
    footer.button(text="⬅️ Назад", callback_data="nav:home")
    footer.adjust(1)
    await message.answer("—", reply_markup=footer.as_markup())


# =====================================================================
# СИНХРОНИЗАЦИЯ ДАННЫХ (обновление меню + сводка для бухгалтерии)
# =====================================================================

@router.message(F.text == ACC_BTN_SYNC)
async def acc_sync_data(
    message: Message, db: Database, config: Config,
    integrations: IntegrationHub, notifier: Notifier,
) -> None:
    """Синхронизация данных для бухгалтерии — обновить меню + показать сводку."""
    if not await require_role_message(message, db, roles=[Role.ACCOUNTING]):
        return
    user_id = message.from_user.id  # type: ignore[union-attr]

    # №347 (owner 30.11): детектор готовности металл/стекло — карточка Игорю
    # «Материалы готовы» при нажатии «Синхронизация» любой роли (слово владельца).
    try:
        from ..services.instcal_readiness import check_instcal_readiness
        await check_instcal_readiness(db, notifier, integrations)
    except Exception as e:
        log.error("acc_sync: instcal readiness check failed: %s", e)

    # Стартовая карточка бухгалтерии (эталон) — единый вид с /start и /menu.
    # Read-only витрина; «Синхронизация» = обновить меню + показать сводку. user 2026-06-14.
    text = await build_acc_start_card_text(db, user_id)

    is_admin = user_id in (config.admin_ids or set())
    unread = await db.count_unread_tasks(user_id)
    role, isolated_role = await _current_menu(db, user_id)
    await message.answer(
        text,
        reply_markup=private_only_reply_markup(
            message,
            main_menu(
                role,
                is_admin=is_admin,
                unread=unread,
                isolated_role=isolated_role,
            ),
        ),
    )


# =====================================================================
# СЧЕТА В РАБОТЕ (list in-work invoices, excluding credit)
# =====================================================================

@router.message(F.text == ACC_BTN_INVOICES_WORK)
async def acc_invoices_work(message: Message, state: FSMContext, db: Database) -> None:
    """Список счетов в работе (без кредитных) с возможностью отправить запрос менеджеру."""
    if not await require_role_message(message, db, roles=[Role.ACCOUNTING]):
        return
    await state.clear()
    await _show_acc_invoices_work(message, db)


def _deadline_indicator(deadline_end_date: str | None) -> str:
    """Return deadline indicator string like ' | Срок: 20.03.2026 ✅' or '' if no date."""
    if not deadline_end_date:
        return ""
    try:
        end = datetime.fromisoformat(deadline_end_date).date()
    except (ValueError, TypeError):
        return ""
    delta = (end - date.today()).days
    if delta < 0:
        icon = "🔴"
    elif delta <= 7:
        icon = "⚠️"
    else:
        icon = "✅"
    return f" | Срок: {end.strftime('%d.%m.%Y')} {icon}"


def _doc_status_line(edo_signed: bool, originals_holder: str | None) -> str:
    """Format document status indicators (compact)."""
    edo = "✅" if edo_signed else "⏳"
    if originals_holder == "gd":
        orig = "✅ГД"
    elif originals_holder == "manager":
        orig = "✅Мнж"
    else:
        orig = "⏳"
    return f"{edo}эдо {orig}ориг"


async def _format_acc_card(inv: dict[str, Any], db: Database) -> str:
    """Карточка счёта для бухгалтерии — эталон card-template-standard + блок «Документы».

    Используется в «Счета в работе» (acc_invoices_work_view) и в acc_work:incomplete.
    """
    creator_label = "—"
    if inv.get("created_by"):
        base = await get_initiator_label(db, int(inv["created_by"]))
        role_short = {
            "manager_kv": "КВ", "manager_kia": "КИА", "manager_npn": "НПН", "gd": "САБ",
        }.get(inv.get("creator_role", ""), "")
        creator_label = f"{base} ({role_short})" if role_short else base

    extra_meta: list[str] = []

    debt_val = inv.get("outstanding_debt")
    try:
        debt_f = float(debt_val) if debt_val else 0.0
    except (ValueError, TypeError):
        debt_f = 0.0
    if debt_f > 0:
        extra_meta.append(f"💸 Долг: {fmt_money(debt_f)}")

    dl_end = inv.get("deadline_end_date")
    if dl_end:
        try:
            end = datetime.fromisoformat(dl_end).date()
            delta = (end - date.today()).days
            icon = "🔴" if delta < 0 else ("⚠️" if delta <= 7 else "✅")
            extra_meta.append(f"📅 Срок: {end.strftime('%d.%m.%Y')} {icon}")
        except (ValueError, TypeError):
            pass

    # Документы — показываем только заполненные пункты.
    doc_lines: list[str] = []
    if inv.get("docs_edo_signed"):
        doc_lines.append("✅ Первичка ЭДО")
    if inv.get("docs_paper_signed"):
        doc_lines.append("✅ Первичка бумага")
    p_h = inv.get("docs_originals_holder")
    if p_h:
        doc_lines.append(f"✅ Первичка оригиналы — {_HOLDER_LABELS.get(p_h, '?')}")
    if inv.get("edo_signed"):
        doc_lines.append("✅ Вторичка ЭДО")
    c_h = inv.get("closing_originals_holder")
    if c_h:
        doc_lines.append(f"✅ Вторичка оригиналы — {_HOLDER_LABELS.get(c_h, '?')}")
    c_status = inv.get("closing_docs_status")
    if c_status:
        doc_lines.append(f"📋 Статус закр. документов: {c_status}")
    if inv.get("no_debts"):
        doc_lines.append("✅ Долгов нет")

    section = ("Документы", doc_lines) if doc_lines else None

    return format_invoice_card_standard(
        inv=inv,
        creator_label=creator_label,
        section=section,
        comment=inv.get("description") or None,
        extra_meta=extra_meta or None,
    )


def _is_fully_documented(inv: dict[str, Any]) -> bool:
    """True if invoice has all documents signed and no debts."""
    return bool(
        inv.get("docs_edo_signed")
        and inv.get("edo_signed")
        and inv.get("docs_originals_holder")
        and inv.get("closing_originals_holder")
        and inv.get("no_debts")
    )


def _build_acc_summary(
    invoices: list[dict[str, Any]],
    title: str = "📊 Счета в работе — сводка",
) -> str:
    """Build accounting summary card."""
    cnt = len(invoices)
    total_amount = sum(float(inv.get("amount") or 0) for inv in invoices)
    total_debt = sum(float(inv.get("outstanding_debt") or 0) for inv in invoices)

    # Первичка
    prim_edo_ok = sum(1 for inv in invoices if inv.get("docs_edo_signed"))
    prim_edo_wait = cnt - prim_edo_ok
    prim_gd = sum(1 for inv in invoices if inv.get("docs_originals_holder") == "gd")
    prim_mgr = sum(1 for inv in invoices if inv.get("docs_originals_holder") == "manager")
    prim_none = cnt - prim_gd - prim_mgr

    # Вторичка
    clos_edo_ok = sum(1 for inv in invoices if inv.get("edo_signed"))
    clos_edo_wait = cnt - clos_edo_ok
    clos_gd = sum(1 for inv in invoices if inv.get("closing_originals_holder") == "gd")
    clos_mgr = sum(1 for inv in invoices if inv.get("closing_originals_holder") == "manager")
    clos_none = cnt - clos_gd - clos_mgr

    # Просрочки
    overdue = 0
    for inv in invoices:
        dl = inv.get("deadline_end_date")
        if dl:
            try:
                end = datetime.fromisoformat(dl).date()
                if (end - date.today()).days < 0:
                    overdue += 1
            except (ValueError, TypeError):
                pass

    # Документы не заполнены
    docs_pending = sum(
        1 for inv in invoices
        if not (inv.get("docs_edo_signed") and inv.get("edo_signed")
                and inv.get("docs_originals_holder") and inv.get("closing_originals_holder"))
    )

    lines = [
        f"<b>{title}</b> ({cnt})",
        "",
        "<pre>",
        f"{'Всего счетов':22s} {cnt:>5}",
        f"{'Сумма':22s} {total_amount:>12,.0f}₽",
        f"{'Долг':22s} {total_debt:>12,.0f}₽",
        f"{'─' * 14}",
        "Первичка",
        f"  {'ЭДО ✅':22s} {prim_edo_ok:>5}",
        f"  {'ЭДО ⏳':22s} {prim_edo_wait:>5}",
        f"  {'Ориг. у ГД':22s} {prim_gd:>5}",
        f"  {'Ориг. у менеджера':22s} {prim_mgr:>5}",
        f"  {'Без оригиналов':22s} {prim_none:>5}",
        f"{'─' * 14}",
        "Вторичка",
        f"  {'ЭДО ✅':22s} {clos_edo_ok:>5}",
        f"  {'ЭДО ⏳':22s} {clos_edo_wait:>5}",
        f"  {'Закр. у ГД':22s} {clos_gd:>5}",
        f"  {'Закр. у менеджера':22s} {clos_mgr:>5}",
        f"  {'Без закрывающих':22s} {clos_none:>5}",
        f"{'─' * 14}",
        f"{'🔴 Просрочено':22s} {overdue:>5}",
        f"{'📋 Док. не заполнены':22s} {docs_pending:>5}",
        "</pre>",
    ]
    return "\n".join(lines)


def _build_acc_work_list_card(
    invoices: list[dict[str, Any]], title_label: str = "📊 Счета в работе"
) -> str:
    """Карточка-список «Счета в работе» — эталон <pre> (user 2026-06-14).

    Колонки: № · Сумма · Адрес(сокр) · Долг. Заменяет прежнюю агрегатную сводку
    (убрана по требованию user — «старая карточка не нужна»). Read-only витрина.
    ⛔ Себестоимость/прибыль роли ACCOUNTING запрещены
    ([[feedback_accounting_no_cost_profit_visibility]]) — здесь только сумма счёта
    и долг по нему. «Долг» — ПОСЛЕДНЯЯ колонка: «—»/числа переменной ширины не
    должны сдвигать «Адрес» ([[feedback_card_telegram_pre_alignment]]). Per-row
    сумма компактна (к/М) как в build_acc_start_card_text; итоги — полным числом.
    """
    INDENT = "  "
    W_NUM, W_SUM, W_ADDR = 7, 5, 6

    def _k(v: float) -> str:
        if v >= 1_000_000:
            return f"{v / 1_000_000:.1f}".rstrip("0").rstrip(".") + "М"
        if v >= 1000:
            return f"{v / 1000:.0f}к"
        return f"{v:.0f}"

    def _full(v: float) -> str:
        return f"{v:,.0f}".replace(",", " ")

    total_amount = 0.0
    total_debt = 0.0
    rows: list[str] = []
    for inv in invoices:
        try:
            amt = float(inv.get("amount") or 0)
        except (ValueError, TypeError):
            amt = 0.0
        try:
            debt = float(inv.get("outstanding_debt") or 0)
        except (ValueError, TypeError):
            debt = 0.0
        total_amount += amt
        total_debt += debt
        num = (str(inv.get("invoice_number") or f"#{inv['id']}")[:W_NUM]).rstrip("-")
        addr = _acc_addr(inv.get("object_address"))
        debt_s = _k(debt) if debt > 0 else "—"
        rows.append(
            INDENT + f"{num:<{W_NUM}} {_k(amt):<{W_SUM}} {addr:<{W_ADDR}} {debt_s}"
        )

    title = f"<b>{title_label} ━━━ {_full(total_amount)} ₽</b>"
    head = INDENT + f"{'№':<{W_NUM}} {'Сумма':<{W_SUM}} {'Адрес':<{W_ADDR}} Долг"
    body = [head] + rows
    body.append(INDENT + "━" * 30)
    if total_debt > 0:
        body.append(f"{INDENT}Итого: {len(invoices)} · долг {_full(total_debt)} ₽")
    else:
        body.append(f"{INDENT}Итого: {len(invoices)}")
    return title + "\n<pre>" + "\n".join(body) + "</pre>"


async def _show_acc_invoices_work(
    target: Message | CallbackQuery,
    db: Database,
) -> None:
    """Показать карточку-список + inline-кнопки счетов в работе для бухгалтерии.

    Includes ended invoices whose documents are not fully signed.
    Агрегатная сводка убрана (user 2026-06-14) — на её месте карточка-список.
    """
    invoices = await db.list_invoices_in_work(limit=50, only_regular=True)

    # Добавить ended-счета с незаполненными документами
    ended = await db.list_invoices(status=InvoiceStatus.ENDED, limit=50, only_regular=True)
    ended_ids = {inv["id"] for inv in invoices}
    for inv in ended:
        if inv["id"] not in ended_ids and not _is_fully_documented(inv):
            invoices.append(inv)

    msg = target.message if isinstance(target, CallbackQuery) else target
    if not invoices:
        await msg.answer("✅ Нет счетов в работе.")  # type: ignore[union-attr]
        return

    # Карточка-список счетов (эталон <pre>); агрегатная сводка убрана (user 2026-06-14).
    # ⛔ Без себестоимости/прибыли ([[feedback_accounting_no_cost_profit_visibility]]).
    await msg.answer(_build_acc_work_list_card(invoices))  # type: ignore[union-attr]

    # Inline-кнопки счетов
    b = InlineKeyboardBuilder()
    for inv in invoices[:20]:
        num = inv.get("invoice_number") or f"#{inv['id']}"
        status_icon = {
            "pending": "⏳", "in_progress": "🔄", "paid": "✅",
            "on_hold": "⏸", "closing": "📌",
        }.get(inv.get("status", ""), "❓")
        try:
            amt = f"{float(inv.get('amount', 0)):,.0f}₽"
        except (ValueError, TypeError):
            amt = ""
        b.button(
            text=f"{status_icon} {num} · {amt}",
            callback_data=f"acc_work:card:{inv['id']}",
        )
    b.adjust(1)
    await msg.answer(  # type: ignore[union-attr]
        "Нажмите на счёт для просмотра:",
        reply_markup=b.as_markup(),
    )

    footer = InlineKeyboardBuilder()
    footer.button(text="💰 Оплата за месяц", callback_data="acc_pay:month")
    footer.button(text="🔄 Обновить", callback_data="acc_work:refresh")
    footer.button(text="⬅️ Назад", callback_data="nav:home")
    footer.adjust(2)
    await msg.answer("—", reply_markup=footer.as_markup())  # type: ignore[union-attr]


# =====================================================================
# 💰 ОПЛАТА ЗА МЕСЯЦ (№128): сумма оплат поставщикам за текущий месяц
# =====================================================================

_RU_MONTHS = [
    "январь", "февраль", "март", "апрель", "май", "июнь",
    "июль", "август", "сентябрь", "октябрь", "ноябрь", "декабрь",
]


@router.callback_query(F.data == "acc_pay:month")
async def acc_pay_month(cb: CallbackQuery, db: Database) -> None:
    """Сумма оплат поставщикам за текущий месяц (МСК), кредитные скрыты (№128)."""
    if not await require_role_callback(cb, db, roles=[Role.ACCOUNTING]):
        return
    await cb.answer()
    now_msk = datetime.utcnow() + timedelta(hours=3)
    stats = await db.sum_supplier_payments_month(
        now_msk.year, now_msk.month, only_regular=True,
    )
    title = f"💰 Оплата за этот месяц · {_RU_MONTHS[now_msk.month - 1]} {now_msk.year}"
    lines = [
        title,
        "",
        f"Сумма оплат:     {fmt_money(stats['total'])}",
        f"Платежей:        {stats['payments']}",
        f"Счетов оплачено: {stats['invoices']}",
        "",
        "🙈 Кредитные счета скрыты",
    ]
    # №181: второй await cb.answer() удалён — повторный ответ на тот же callback
    # даёт TelegramBadRequest в логах на каждый клик
    await cb.message.answer("<pre>" + "\n".join(lines) + "</pre>")


# =====================================================================
# СТАРТОВАЯ (WELCOME) КАРТОЧКА БУХГАЛТЕРИИ
# Показывается при /start, /menu, «🔄 Обновить меню» и кнопке «Синхронизация»
# (единообразно с менеджером/РП/монтажником). user 2026-06-14.
# =====================================================================

_RU_VOWELS = set("аеёиоуыэюяАЕЁИОУЫЭЮЯ")


def _clip_addr_consonant(name: str) -> str:
    """Обрезать название улицы до 5–6 букв, ЗАканчивая на согласной (user 2026-06-14).

    Улицы ≤6 букв — целиком. Длиннее: берём 6 букв, если 6-я согласная; иначе 5,
    если 5-я согласная; иначе ближайшую согласную слева. Гласные на конце избегаем —
    читаемее («Орджон»/«Гагар»/«Люблин», а не «Орджо»/«Гагари»/«Любли»).
    """
    name = (name or "").strip()
    if len(name) <= 6:
        return name
    for L in (6, 5):
        ch = name[L - 1]
        if ch.isalpha() and ch not in _RU_VOWELS:
            return name[:L]
    for L in (4, 3, 2, 1):
        ch = name[L - 1]
        if ch.isalpha() and ch not in _RU_VOWELS:
            return name[:L]
    return name[:6]


def _acc_addr(addr: Any) -> str:
    """Улица для карточек бухгалтера: сокр.+согласная; пустую/непарсимую → «—».

    _street(...) для непарсимого адреса возвращает «?» (rp_start_card). В карточках
    бухгалтера показываем «—» вместо «?» (user 2026-06-14, счёт 26416-1 без
    распознаваемой улицы). Общий _street НЕ трогаем — его делят карточки РП.
    """
    from ..utils import card_addr

    s = _clip_addr_consonant(card_addr(addr, 99))
    return s if s and s != "—" else "—"


async def build_acc_start_card_text(db: Database, user_id: int) -> str:
    """Стартовая карточка бухгалтерии — таблица счетов в эталонном дизайне (user 2026-06-14).

    Компоновка строки: № счёта · Сумма · Адрес(сокр) · Первичка(значок) · Вторичка
    (значок) · Менеджер. Значок документов — статусный (✅ готово / ⏳ ждёт):
    первичка ✅ при docs_edo_signed И docs_originals_holder; вторичка ✅ при
    edo_signed И closing_originals_holder. Менеджер — имя (Кирилл/Павел/Илья) по
    created_by, fallback — код роли (КВ/КИА/НПН). Заголовок-эталон + <pre>-тело
    + легенда снизу.

    Read-only витрина ([[feedback_card_display_only_no_data_writes]]): только читает.
    Кредит ИСКЛЮЧЁН (only_regular=True, [[feedback_credit_filter_accounting_only]]).
    Множество счетов = in_work (only_regular) + ended-счета с незаполненными
    документами (как _show_acc_invoices_work / acc_sync_data). Текст слева,
    значки-эмодзи ≈ 2 кол ([[feedback_card_telegram_pre_alignment]]).
    """
    from ..rp_start_card import _month_now

    invoices = await db.list_invoices_in_work(limit=500, only_regular=True)
    ended = await db.list_invoices(status=InvoiceStatus.ENDED, limit=500, only_regular=True)
    work_ids = {inv["id"] for inv in invoices}
    for inv in ended:
        if inv["id"] not in work_ids and not _is_fully_documented(inv):
            invoices.append(inv)

    title = f"<b>📋  Документооборот · {_month_now()}</b>"
    if not invoices:
        return title + "\n<pre>   Нет счетов в работе ✅</pre>"

    INDENT = "  "
    # Край строки = 32 (единый стандарт owner 15.11): 2+7+1+5+1+6+1+5+1+док(3).
    W_NUM, W_SUM, W_ADDR, W_MGR = 7, 5, 6, 5

    # Имена менеджеров — один batch-запрос (created_by → first name), без N+1.
    creator_ids = {int(inv["created_by"]) for inv in invoices if inv.get("created_by")}
    names: dict[int, str] = {}
    if creator_ids:
        ph = ",".join("?" * len(creator_ids))
        cur = await db.conn.execute(
            f"SELECT telegram_id, full_name FROM users WHERE telegram_id IN ({ph})",
            tuple(creator_ids),
        )
        for r in await cur.fetchall():
            fn = (r["full_name"] or "").strip()
            names[int(r["telegram_id"])] = fn.split()[0] if fn else ""

    # Запросы документов бухгалтера менеджерам (EDO_REQUEST, source=accounting_request) —
    # один batch-запрос по всем счетам сразу, без N+1. req_open = есть открытая задача
    # (менеджер ещё не закрыл); req_any = запрос когда-либо ставился (стадия «подтверждение»).
    inv_ids = [int(inv["id"]) for inv in invoices]
    req_open: set[int] = set()
    req_any: set[int] = set()
    if inv_ids:
        ph2 = ",".join("?" * len(inv_ids))
        cur2 = await db.conn.execute(
            "SELECT CAST(json_extract(payload_json,'$.invoice_id') AS INTEGER) AS inv_id, status "
            "FROM tasks "
            "WHERE type = 'edo_request' "
            "AND json_extract(payload_json,'$.source') = 'accounting_request' "
            f"AND CAST(json_extract(payload_json,'$.invoice_id') AS INTEGER) IN ({ph2})",
            tuple(inv_ids),
        )
        for r in await cur2.fetchall():
            iid = r["inv_id"]
            if iid is None:
                continue
            iid = int(iid)
            req_any.add(iid)
            if r["status"] in ("open", "in_progress"):
                req_open.add(iid)

    _ROLE_CODE = {"manager_kv": "КВ", "manager_kia": "КИА", "manager_npn": "НПН", "gd": "САБ"}

    def _mgr(inv: dict[str, Any]) -> str:
        cb = inv.get("created_by")
        if cb and names.get(int(cb)):
            return names[int(cb)][:W_MGR]
        return _ROLE_CODE.get(inv.get("creator_role", ""), "—")

    def _doc_prim(inv: dict[str, Any]) -> str:
        return "✅" if (inv.get("docs_edo_signed") and inv.get("docs_originals_holder")) else "⏳"

    def _doc_clos(inv: dict[str, Any]) -> str:
        return "✅" if (inv.get("edo_signed") and inv.get("closing_originals_holder")) else "⏳"

    def _sum(inv: dict[str, Any]) -> str:
        try:
            v = float(inv.get("amount") or 0)
        except (ValueError, TypeError):
            v = 0.0
        if v >= 1_000_000:
            return f"{v / 1_000_000:.1f}".rstrip("0").rstrip(".") + "М"
        if v >= 1000:
            return f"{v / 1000:.0f}к"
        return f"{v:.0f}"

    def _doc_state(inv: dict[str, Any]) -> str:
        """Статус документооборота бухгалтера по счёту — 3 стадии (user 2026-06-14).

        1) открытая задача-запрос менеджеру (ещё не закрыта) → 📨;
        2) идёт подтверждение (запрос ставился ИЛИ отмечен ≥1 документ) →
           значки первички+вторички ✅/⏳ (как прежние колонки 1ч/2ч);
        3) бухгалтер не делал по счёту ничего → —.
        """
        iid = int(inv["id"])
        if iid in req_open:
            return "📨"
        any_doc = bool(
            inv.get("docs_edo_signed")
            or inv.get("docs_originals_holder")
            or inv.get("edo_signed")
            or inv.get("closing_originals_holder")
        )
        if iid in req_any or any_doc:
            return f"{_doc_prim(inv)} {_doc_clos(inv)}"
        return "—"

    # Колонки: № · Сумма · Адрес · Менеджер · Док (статус б-ра).
    # «Док» — ПОСЛЕДНЯЯ колонка: её значки переменной ширины (📨 / ✅⏳ / —)
    # не должны сдвигать «Менеджер» ([[feedback_card_telegram_pre_alignment]]).
    head = INDENT + f"{'№':<{W_NUM}} {'Сумма':<{W_SUM}} {'Адрес':<{W_ADDR}} {'Менедж':<{W_MGR}} Док"
    body = [head]
    for inv in invoices:
        num = (str(inv.get("invoice_number") or f"#{inv['id']}")[:W_NUM]).rstrip("-")
        addr = _acc_addr(inv.get("object_address"))
        body.append(
            INDENT
            + f"{num:<{W_NUM}} {_sum(inv):<{W_SUM}} {addr:<{W_ADDR}} "
            + f"{_mgr(inv):<{W_MGR}} {_doc_state(inv)}"
        )

    body.append(INDENT + "━" * 30)
    body.append(f"{INDENT}Итого: {len(invoices)}")

    legend = (
        f"{INDENT}<i>📨 запрошено у менеджера · — действий нет</i>\n"
        f"{INDENT}<i>✅/⏳ 1ч первичка · 2ч вторичка (закрывающие)</i>"
    )
    return title + "\n<pre>" + "\n".join(body) + "</pre>\n" + legend


@router.callback_query(F.data == "acc_work:refresh")
async def acc_invoices_work_refresh(cb: CallbackQuery, db: Database) -> None:
    if not await require_role_callback(cb, db, roles=[Role.ACCOUNTING]):
        return
    await cb.answer("🔄 Обновлено")
    await _show_acc_invoices_work(cb, db)


@router.callback_query(F.data.regexp(r"^acc_work:card:\d+$"))
async def acc_invoices_work_card(cb: CallbackQuery, db: Database) -> None:
    """Карточка конкретного счёта — бухгалтерия."""
    if not await require_role_callback(cb, db, roles=[Role.ACCOUNTING]):
        return
    await cb.answer()

    invoice_id = int(cb.data.split(":")[-1])  # type: ignore[union-attr]
    inv = await db.get_invoice(invoice_id)
    if not inv:
        await cb.message.answer("❌ Счёт не найден.")  # type: ignore[union-attr]
        return

    text = await _format_acc_card(inv, db)
    b = InlineKeyboardBuilder()
    b.button(text="📨 Запрос менеджеру", callback_data=f"acc_work:req:{inv['id']}")
    b.button(text="✏️ Документы", callback_data=f"acc_doc:menu:{inv['id']}")
    b.adjust(2)
    await cb.message.answer(text, reply_markup=b.as_markup())  # type: ignore[union-attr]


# №182: мёртвый legacy-хендлер acc_invoices_work_view (acc_work:view:N) удалён —
# кнопка нигде не эмитится (карточка счёта строится на месте, строка выше).


# =====================================================================
# РЕДАКТИРОВАНИЕ СТАТУСА ДОКУМЕНТОВ (✏️ Документы)
# =====================================================================

_HOLDER_LABELS = {"gd": "у ГД", "manager": "у менеджера"}


def _build_doc_menu_text(inv: dict[str, Any]) -> str:
    """Text for the document editing menu."""
    num = inv.get("invoice_number") or f"#{inv['id']}"
    prim_edo = "✅" if inv.get("docs_edo_signed") else "⏳"
    prim_paper = "✅" if inv.get("docs_paper_signed") else "⏳"
    prim_h = inv.get("docs_originals_holder")
    prim_orig = f"✅({_HOLDER_LABELS.get(prim_h, '?')})" if prim_h else "⏳"
    prim_comment = inv.get("docs_originals_comment") or ""
    clos_edo = "✅" if inv.get("edo_signed") else "⏳"
    clos_h = inv.get("closing_originals_holder")
    clos_orig = f"✅({_HOLDER_LABELS.get(clos_h, '?')})" if clos_h else "⏳"
    clos_comment = inv.get("closing_originals_comment") or ""
    clos_status = inv.get("closing_docs_status") or "—"
    no_debts = "✅" if inv.get("no_debts") else "❌"
    lines = [
        f"📋 <b>Статус документов №{num}</b>\n",
        f"<b>Первичка:</b>",
        f"  ЭДО: {prim_edo}  Бумага: {prim_paper}  Ориг: {prim_orig}",
    ]
    if prim_comment:
        lines.append(f"  💬 {prim_comment}")
    lines += [
        f"\n<b>Вторичка:</b>",
        f"  ЭДО: {clos_edo}  Ориг: {clos_orig}",
        f"  Статус: {clos_status}",
    ]
    if clos_comment:
        lines.append(f"  💬 {clos_comment}")
    lines += [
        f"\n<b>Долги:</b> {no_debts}",
        "\nНажмите для изменения:",
    ]
    return "\n".join(lines)


def _build_doc_menu_kb(inv: dict[str, Any]) -> InlineKeyboardMarkup:
    """Inline keyboard for the document editing menu."""
    inv_id = inv["id"]
    prim_edo = "✅" if inv.get("docs_edo_signed") else "⏳"
    prim_paper = "✅" if inv.get("docs_paper_signed") else "⏳"
    prim_h = inv.get("docs_originals_holder")
    prim_orig = f"✅{_HOLDER_LABELS.get(prim_h, '')}" if prim_h else "⏳"
    clos_edo = "✅" if inv.get("edo_signed") else "⏳"
    clos_h = inv.get("closing_originals_holder")
    clos_orig = f"✅{_HOLDER_LABELS.get(clos_h, '')}" if clos_h else "⏳"
    no_debts = "✅" if inv.get("no_debts") else "❌"
    b = InlineKeyboardBuilder()
    b.button(text=f"📋 Первичка ЭДО: {prim_edo}", callback_data=f"acc_doc:prim_edo:{inv_id}")
    b.button(text=f"📄 Первичка бумага: {prim_paper}", callback_data=f"acc_doc:prim_paper:{inv_id}")
    b.button(text=f"📁 Первичка Ориг: {prim_orig}", callback_data=f"acc_doc:prim_orig:{inv_id}")
    b.button(text="💬 Коммент. первичка", callback_data=f"acc_doc:prim_comment:{inv_id}")
    b.button(text=f"📋 Вторичка ЭДО: {clos_edo}", callback_data=f"acc_doc:clos_edo:{inv_id}")
    b.button(text=f"📁 Вторичка Ориг: {clos_orig}", callback_data=f"acc_doc:clos_orig:{inv_id}")
    b.button(text="💬 Коммент. вторичка", callback_data=f"acc_doc:clos_comment:{inv_id}")
    b.button(text="📊 Статус закр.док", callback_data=f"acc_doc:clos_status:{inv_id}")
    b.button(text=f"💰 Долгов нет: {no_debts}", callback_data=f"acc_doc:no_debts:{inv_id}")
    b.button(text="⬅️ Назад", callback_data="acc_work:refresh")
    b.adjust(1)
    return b.as_markup()


async def _notify_manager_doc_change(
    db: Database, notifier: Notifier, inv: dict[str, Any], field: str, new_label: str,
) -> None:
    """Send notification to the invoice manager about doc status change.
    Also auto-closes any pending doc-status tasks (EDO_REQUEST) for this invoice."""
    manager_id = inv.get("created_by")
    if not manager_id:
        return
    num = inv.get("invoice_number") or f"#{inv['id']}"
    inv_id = inv.get("id") or inv.get("invoice_id")
    try:
        await notifier.safe_send(
            int(manager_id),
            f"📋 <b>Статус документов изменён</b>\n"
            f"Счёт №{num}\n"
            f"Бухгалтерия: {field} → {new_label}\n\n"
            f"✅ Задача по документам выполнена.",
        )
    except Exception:
        log.exception("Failed to notify manager %s about doc change", manager_id)
    # Auto-close pending EDO_REQUEST tasks for this invoice
    if inv_id:
        try:
            from ..enums import TaskType
            await db.close_tasks_by_invoice(int(inv_id), TaskType.EDO_REQUEST)
        except Exception:
            log.exception("Failed to close doc tasks for invoice %s", inv_id)


@router.callback_query(F.data.regexp(r"^acc_doc:menu:\d+$"))
async def acc_doc_menu(cb: CallbackQuery, db: Database) -> None:
    """Show document status editing menu."""
    if not await require_role_callback(cb, db, roles=[Role.ACCOUNTING]):
        return
    await cb.answer()
    inv_id = int(cb.data.split(":")[-1])  # type: ignore[union-attr]
    inv = await db.get_invoice(inv_id)
    if not inv:
        await cb.message.answer("❌ Счёт не найден.")  # type: ignore[union-attr]
        return
    await cb.message.answer(  # type: ignore[union-attr]
        _build_doc_menu_text(inv),
        reply_markup=_build_doc_menu_kb(inv),
    )


# Аудит №68: флаги/комментарии документов бухгалтерии не меняются у полностью
# закрытого счёта (ended) — снятие ✅ возвращало счёт в «Счета в работе» и
# дёргало данные без подтверждения. Меню остаётся читаемым, меняется только запись.
def _acc_doc_edit_blocked(inv: dict[str, Any]) -> bool:
    """True, если счёт закрыт (ended) — правки документов заблокированы."""
    return inv.get("status") == "ended"


@router.callback_query(F.data.regexp(r"^acc_doc:prim_edo:\d+$"))
async def acc_doc_toggle_prim_edo(cb: CallbackQuery, db: Database, notifier: Notifier) -> None:
    """Toggle primary docs EDO status."""
    if not await require_role_callback(cb, db, roles=[Role.ACCOUNTING]):
        return
    await cb.answer()
    inv_id = int(cb.data.split(":")[-1])  # type: ignore[union-attr]
    inv = await db.get_invoice(inv_id)
    if not inv:
        return
    new_val = 0 if inv.get("docs_edo_signed") else 1
    if _acc_doc_edit_blocked(inv):
        await cb.answer("⛔ Счёт закрыт (End) — флаг «Первичка ЭДО» не меняется.", show_alert=True)
        return
    await db.set_invoice_docs_edo_signed(inv_id, bool(new_val), actor_id=cb.from_user.id)
    inv = await db.get_invoice(inv_id)
    label = "✅ подписано" if new_val else "⏳ не подписано"
    await _notify_manager_doc_change(db, notifier, inv, "Первичка ЭДО", label)
    try:
        await cb.message.edit_text(  # type: ignore[union-attr]
            _build_doc_menu_text(inv), reply_markup=_build_doc_menu_kb(inv),
        )
    except Exception:
        pass


@router.callback_query(F.data.regexp(r"^acc_doc:clos_edo:\d+$"))
async def acc_doc_toggle_clos_edo(cb: CallbackQuery, db: Database, notifier: Notifier) -> None:
    """Toggle closing docs EDO status."""
    if not await require_role_callback(cb, db, roles=[Role.ACCOUNTING]):
        return
    await cb.answer()
    inv_id = int(cb.data.split(":")[-1])  # type: ignore[union-attr]
    inv = await db.get_invoice(inv_id)
    if not inv:
        return
    new_val = 0 if inv.get("edo_signed") else 1
    if _acc_doc_edit_blocked(inv):
        await cb.answer("⛔ Счёт закрыт (End) — флаг «Вторичка ЭДО» не меняется.", show_alert=True)
        return
    await db.set_invoice_edo_signed(inv_id, signed=bool(new_val), actor_id=cb.from_user.id)
    inv = await db.get_invoice(inv_id)
    label = "✅ подписано" if new_val else "⏳ не подписано"
    await _notify_manager_doc_change(db, notifier, inv, "Вторичка ЭДО", label)
    try:
        await cb.message.edit_text(  # type: ignore[union-attr]
            _build_doc_menu_text(inv), reply_markup=_build_doc_menu_kb(inv),
        )
    except Exception:
        pass


@router.callback_query(F.data.regexp(r"^acc_doc:prim_orig:\d+$"))
async def acc_doc_prim_orig_choose(cb: CallbackQuery, db: Database) -> None:
    """Show originals holder choice for primary docs."""
    if not await require_role_callback(cb, db, roles=[Role.ACCOUNTING]):
        return
    await cb.answer()
    inv_id = int(cb.data.split(":")[-1])  # type: ignore[union-attr]
    b = InlineKeyboardBuilder()
    b.button(text="У ГД", callback_data=f"acc_doc:prim_orig_set:{inv_id}:gd")
    b.button(text="У менеджера", callback_data=f"acc_doc:prim_orig_set:{inv_id}:manager")
    b.button(text="Нет", callback_data=f"acc_doc:prim_orig_set:{inv_id}:none")
    b.button(text="⬅️ Назад", callback_data=f"acc_doc:menu:{inv_id}")
    b.adjust(3, 1)
    try:
        await cb.message.edit_text(  # type: ignore[union-attr]
            "📁 <b>Оригиналы первичных документов</b>\nУ кого находятся?",
            reply_markup=b.as_markup(),
        )
    except Exception:
        pass


@router.callback_query(F.data.regexp(r"^acc_doc:clos_orig:\d+$"))
async def acc_doc_clos_orig_choose(cb: CallbackQuery, db: Database) -> None:
    """Show originals holder choice for closing docs."""
    if not await require_role_callback(cb, db, roles=[Role.ACCOUNTING]):
        return
    await cb.answer()
    inv_id = int(cb.data.split(":")[-1])  # type: ignore[union-attr]
    b = InlineKeyboardBuilder()
    b.button(text="У ГД", callback_data=f"acc_doc:clos_orig_set:{inv_id}:gd")
    b.button(text="У менеджера", callback_data=f"acc_doc:clos_orig_set:{inv_id}:manager")
    b.button(text="Нет", callback_data=f"acc_doc:clos_orig_set:{inv_id}:none")
    b.button(text="⬅️ Назад", callback_data=f"acc_doc:menu:{inv_id}")
    b.adjust(3, 1)
    try:
        await cb.message.edit_text(  # type: ignore[union-attr]
            "📁 <b>Оригиналы закрывающих документов</b>\nУ кого находятся?",
            reply_markup=b.as_markup(),
        )
    except Exception:
        pass


@router.callback_query(F.data.regexp(r"^acc_doc:prim_orig_set:\d+:(gd|manager|none)$"))
async def acc_doc_prim_orig_set(cb: CallbackQuery, db: Database, notifier: Notifier) -> None:
    """Set originals holder for primary docs."""
    if not await require_role_callback(cb, db, roles=[Role.ACCOUNTING]):
        return
    await cb.answer()
    parts = cb.data.split(":")  # type: ignore[union-attr]
    inv_id = int(parts[3])
    val = parts[4]
    holder = None if val == "none" else val
    inv = await db.get_invoice(inv_id)
    if inv and _acc_doc_edit_blocked(inv):
        await cb.answer("⛔ Счёт закрыт (End) — «Оригиналы первички» не меняются.", show_alert=True)
        return
    await db.set_docs_originals_holder(inv_id, holder, actor_id=cb.from_user.id)
    inv = await db.get_invoice(inv_id)
    if not inv:
        return
    label = _HOLDER_LABELS.get(val, "нет")
    await _notify_manager_doc_change(db, notifier, inv, "Первичка оригинал", label)
    try:
        await cb.message.edit_text(  # type: ignore[union-attr]
            _build_doc_menu_text(inv), reply_markup=_build_doc_menu_kb(inv),
        )
    except Exception:
        pass


@router.callback_query(F.data.regexp(r"^acc_doc:clos_orig_set:\d+:(gd|manager|none)$"))
async def acc_doc_clos_orig_set(cb: CallbackQuery, db: Database, notifier: Notifier) -> None:
    """Set originals holder for closing docs."""
    if not await require_role_callback(cb, db, roles=[Role.ACCOUNTING]):
        return
    await cb.answer()
    parts = cb.data.split(":")  # type: ignore[union-attr]
    inv_id = int(parts[3])
    val = parts[4]
    holder = None if val == "none" else val
    inv = await db.get_invoice(inv_id)
    if inv and _acc_doc_edit_blocked(inv):
        await cb.answer("⛔ Счёт закрыт (End) — «Оригиналы вторички» не меняются.", show_alert=True)
        return
    await db.set_closing_originals_holder(inv_id, holder, actor_id=cb.from_user.id)
    inv = await db.get_invoice(inv_id)
    if not inv:
        return
    label = _HOLDER_LABELS.get(val, "нет")
    await _notify_manager_doc_change(db, notifier, inv, "Вторичка оригинал", label)
    try:
        await cb.message.edit_text(  # type: ignore[union-attr]
            _build_doc_menu_text(inv), reply_markup=_build_doc_menu_kb(inv),
        )
    except Exception:
        pass


# =====================================================================
# TOGGLE: ПЕРВИЧКА БУМАГА
# =====================================================================

@router.callback_query(F.data.regexp(r"^acc_doc:prim_paper:\d+$"))
async def acc_doc_toggle_prim_paper(cb: CallbackQuery, db: Database, notifier: Notifier) -> None:
    """Toggle primary docs paper signature status."""
    if not await require_role_callback(cb, db, roles=[Role.ACCOUNTING]):
        return
    await cb.answer()
    inv_id = int(cb.data.split(":")[-1])  # type: ignore[union-attr]
    inv = await db.get_invoice(inv_id)
    if not inv:
        return
    new_val = 0 if inv.get("docs_paper_signed") else 1
    if _acc_doc_edit_blocked(inv):
        await cb.answer("⛔ Счёт закрыт (End) — флаг «Первичка бумага» не меняется.", show_alert=True)
        return
    await db.set_invoice_docs_paper_signed(inv_id, bool(new_val), actor_id=cb.from_user.id)
    inv = await db.get_invoice(inv_id)
    label = "✅ подписано" if new_val else "⏳ не подписано"
    await _notify_manager_doc_change(db, notifier, inv, "Первичка бумага", label)
    try:
        await cb.message.edit_text(  # type: ignore[union-attr]
            _build_doc_menu_text(inv), reply_markup=_build_doc_menu_kb(inv),
        )
    except Exception:
        pass


# =====================================================================
# TOGGLE: ДОЛГОВ НЕТ
# =====================================================================

@router.callback_query(F.data.regexp(r"^acc_doc:no_debts:\d+$"))
async def acc_doc_toggle_no_debts(cb: CallbackQuery, db: Database, notifier: Notifier) -> None:
    """Toggle no_debts flag."""
    if not await require_role_callback(cb, db, roles=[Role.ACCOUNTING]):
        return
    await cb.answer()
    inv_id = int(cb.data.split(":")[-1])  # type: ignore[union-attr]
    inv = await db.get_invoice(inv_id)
    if not inv:
        return
    new_val = 0 if inv.get("no_debts") else 1
    if _acc_doc_edit_blocked(inv):
        await cb.answer("⛔ Счёт закрыт (End) — флаг «Долгов нет» не меняется.", show_alert=True)
        return
    await db.set_invoice_no_debts(inv_id, bool(new_val), actor_id=cb.from_user.id)
    inv = await db.get_invoice(inv_id)
    label = "✅ долгов нет" if new_val else "❌ есть долги"
    await _notify_manager_doc_change(db, notifier, inv, "Долги", label)
    try:
        await cb.message.edit_text(  # type: ignore[union-attr]
            _build_doc_menu_text(inv), reply_markup=_build_doc_menu_kb(inv),
        )
    except Exception:
        pass


# =====================================================================
# КОММЕНТАРИИ + СТАТУС ЗАКР.ДОК (FSM: AccDocCommentSG)
# =====================================================================

@router.callback_query(F.data.regexp(r"^acc_doc:prim_comment:\d+$"))
async def acc_doc_prim_comment_start(cb: CallbackQuery, state: FSMContext, db: Database) -> None:
    """Start entering comment for primary docs."""
    if not await require_role_callback(cb, db, roles=[Role.ACCOUNTING]):
        return
    await cb.answer()
    inv_id = int(cb.data.split(":")[-1])  # type: ignore[union-attr]
    inv = await db.get_invoice(inv_id)
    if inv and _acc_doc_edit_blocked(inv):
        await cb.answer("⛔ Счёт закрыт (End) — комментарий первички не меняется.", show_alert=True)
        return
    await state.clear()
    await state.set_state(AccDocCommentSG.waiting_text)
    await state.update_data(inv_id=inv_id, field="docs_originals_comment")
    current = (await db.get_invoice(inv_id) or {}).get("docs_originals_comment") or "—"
    await cb.message.answer(  # type: ignore[union-attr]
        f"💬 <b>Комментарий к первичке</b>\n\nТекущий: {current}\n\n"
        "Введите новый комментарий (или «—» для очистки):",
    )


@router.callback_query(F.data.regexp(r"^acc_doc:clos_comment:\d+$"))
async def acc_doc_clos_comment_start(cb: CallbackQuery, state: FSMContext, db: Database) -> None:
    """Start entering comment for closing docs."""
    if not await require_role_callback(cb, db, roles=[Role.ACCOUNTING]):
        return
    await cb.answer()
    inv_id = int(cb.data.split(":")[-1])  # type: ignore[union-attr]
    inv = await db.get_invoice(inv_id)
    if inv and _acc_doc_edit_blocked(inv):
        await cb.answer("⛔ Счёт закрыт (End) — комментарий вторички не меняется.", show_alert=True)
        return
    await state.clear()
    await state.set_state(AccDocCommentSG.waiting_text)
    await state.update_data(inv_id=inv_id, field="closing_originals_comment")
    current = (await db.get_invoice(inv_id) or {}).get("closing_originals_comment") or "—"
    await cb.message.answer(  # type: ignore[union-attr]
        f"💬 <b>Комментарий к вторичке</b>\n\nТекущий: {current}\n\n"
        "Введите новый комментарий (или «—» для очистки):",
    )


@router.callback_query(F.data.regexp(r"^acc_doc:clos_status:\d+$"))
async def acc_doc_clos_status_start(cb: CallbackQuery, state: FSMContext, db: Database) -> None:
    """Start entering closing docs status."""
    if not await require_role_callback(cb, db, roles=[Role.ACCOUNTING]):
        return
    await cb.answer()
    inv_id = int(cb.data.split(":")[-1])  # type: ignore[union-attr]
    inv = await db.get_invoice(inv_id)
    if inv and _acc_doc_edit_blocked(inv):
        await cb.answer("⛔ Счёт закрыт (End) — статус закр.док не меняется.", show_alert=True)
        return
    await state.clear()
    await state.set_state(AccDocCommentSG.waiting_text)
    await state.update_data(inv_id=inv_id, field="closing_docs_status")
    current = (await db.get_invoice(inv_id) or {}).get("closing_docs_status") or "—"
    await cb.message.answer(  # type: ignore[union-attr]
        f"📊 <b>Статус закрывающих документов</b>\n\nТекущий: {current}\n\n"
        "Введите новый статус (или «—» для очистки):",
    )


@router.message(AccDocCommentSG.waiting_text, F.text)
async def acc_doc_comment_save(message: Message, state: FSMContext, db: Database) -> None:
    """Save comment/status text from FSM."""
    data = await state.get_data()
    inv_id = data.get("inv_id")
    field = data.get("field")
    await state.clear()
    if not inv_id or not field:
        await message.answer("❌ Сессия устарела. Пожалуйста, введите данные заново.")
        return
    text = message.text.strip()  # type: ignore[union-attr]
    value = None if text == "—" else text
    inv = await db.get_invoice(int(inv_id))
    if inv and _acc_doc_edit_blocked(inv):
        await message.answer("⛔ Счёт уже закрыт (End) — правка документов заблокирована.")
        return
    actor_id = message.from_user.id if message.from_user else None
    await db.set_invoice_doc_text_field(int(inv_id), field, value, actor_id=actor_id)
    inv = await db.get_invoice(int(inv_id))
    if inv:
        await message.answer(
            _build_doc_menu_text(inv),
            reply_markup=_build_doc_menu_kb(inv),
        )
    else:
        await message.answer("✅ Сохранено.")


# =====================================================================
# ВОПРОС ИНИЦИАТОРУ ЗАДАЧИ
# =====================================================================

@router.callback_query(F.data.regexp(r"^acc_q:\d+$"))
async def acc_question_start(cb: CallbackQuery, state: FSMContext, db: Database) -> None:
    """Бухгалтер задаёт вопрос инициатору входящей задачи."""
    if not await require_role_callback(cb, db, roles=[Role.ACCOUNTING]):
        return
    await cb.answer()

    task_id = int(cb.data.split(":")[-1])  # type: ignore[union-attr]
    task = await db.get_task(task_id)
    if not task:
        await cb.message.answer("❌ Задача не найдена.")  # type: ignore[union-attr]
        return

    creator_id = task.get("created_by")
    if not creator_id:
        await cb.message.answer("⚠️ Инициатор задачи не определён.")  # type: ignore[union-attr]
        return

    creator = await db.get_user_optional(int(creator_id))
    creator_label = f"@{creator.username}" if creator and creator.username else str(creator_id)

    await state.clear()
    await state.set_state(AccQuestionSG.text)
    await state.update_data(task_id=task_id, creator_id=int(creator_id))

    await cb.message.answer(  # type: ignore[union-attr]
        f"❓ <b>Вопрос по задаче #{task_id}</b>\n"
        f"Инициатор: {creator_label}\n\n"
        "Введите текст вопроса:",
    )


@router.message(AccQuestionSG.text, F.text)
async def acc_question_text(message: Message, state: FSMContext) -> None:
    """Получить текст вопроса, перейти к вложениям."""
    question_text = (message.text or "").strip()  # type: ignore[union-attr]
    if len(question_text) < 3:
        await message.answer("⚠️ Минимум 3 символа.")
        return

    await state.update_data(question_text=question_text, attachments=[])
    await state.set_state(AccQuestionSG.attachments)

    b = InlineKeyboardBuilder()
    b.button(text="✅ Отправить", callback_data="acc_q:send")
    b.button(text="❌ Отмена", callback_data="acc_q:cancel")
    b.adjust(1)
    await message.answer(
        "📎 Прикрепите файлы (фото/документ) или нажмите «Отправить»:",
        reply_markup=b.as_markup(),
    )


@router.message(AccQuestionSG.attachments)
async def acc_question_attach(
    message: Message,
    state: FSMContext,
    storage: MinioStorage | None = None,
) -> None:
    """Получить вложения к вопросу."""
    uid = message.from_user.id if message.from_user else "anon"
    att, count = await collect_attachment(message, state, storage, prefix=f"accounting/{uid}")
    if att is None:
        await message.answer("📎 Прикрепите фото/документ или нажмите «Отправить».")
        return

    b = InlineKeyboardBuilder()
    b.button(text=f"✅ Отправить ({count} файл.)", callback_data="acc_q:send")
    b.button(text="❌ Отмена", callback_data="acc_q:cancel")
    b.adjust(1)
    await message.answer(
        f"📎 Файлов: <b>{count}</b>. Ещё файлы или «Отправить»:",
        reply_markup=b.as_markup(),
    )


# 🔴 Оба хендлера acc_q:* зарегистрированы БЕЗ StateFilter и безусловно чистили
# состояние, а ключ `task_id` в него кладут ДВА разных потока: AccQuestionSG (:1132)
# и EdoResponseSG (:1545). Бухгалтер, начавший ответ на ЭДО и нажавший старую
# «❌ Отмена» от давнего вопроса, молча терял ЭДО-поток. Тот же класс, что закрывали
# 03.08 в taskcomplete_finalize: обработчик обязан убедиться, что владеет состоянием,
# которое разрушает. Гард стоит в ТЕЛЕ, а не в StateFilter, — catch-all для
# неопознанных callback'ов в проекте нет, и фильтр оставил бы кнопку молча висеть.
# Пустое состояние пропускаем: разрушать нечего, поведение остаётся прежним.
def _acc_q_button_is_stale(current_state: str | None) -> bool:
    """Кнопка вопроса пришла, когда человек находится в ЧУЖОМ потоке."""
    return current_state is not None and current_state != AccQuestionSG.attachments.state


@router.callback_query(F.data == "acc_q:cancel")
async def acc_question_cancel(cb: CallbackQuery, state: FSMContext) -> None:
    if _acc_q_button_is_stale(await state.get_state()):
        await cb.answer(
            "Эта кнопка — от другого вопроса (устаревшее сообщение). "
            "Текущий поток не тронут.",
            show_alert=True,
        )
        return
    await state.clear()
    await cb.answer("❌ Отменено")
    await cb.message.answer("Отменено.")  # type: ignore[union-attr]


@router.callback_query(F.data == "acc_q:send")
async def acc_question_send(cb: CallbackQuery, state: FSMContext, db: Database, notifier: Notifier) -> None:
    """Создать задачу ACC_QUESTION для инициатора + отправить уведомление."""
    # Тот же гард, что у acc_q:cancel (см. _acc_q_button_is_stale): здесь state.clear()
    # стоял ВЫШЕ проверки данных, поэтому устаревшая кнопка «✅ Отправить» успевала
    # снести чужой поток раньше, чем выяснялось, что отправлять нечего.
    if _acc_q_button_is_stale(await state.get_state()):
        await cb.answer(
            "Эта кнопка — от другого вопроса (устаревшее сообщение). "
            "Текущий поток не тронут.",
            show_alert=True,
        )
        return
    data = await state.get_data()
    await state.clear()
    await cb.answer()

    task_id = data.get("task_id")
    creator_id = data.get("creator_id")
    question_text = data.get("question_text", "")
    attachments: list[dict[str, Any]] = data.get("attachments", [])

    if not task_id or not creator_id:
        await cb.message.answer("❌ Сессия устарела. Пожалуйста, введите данные заново.")  # type: ignore[union-attr]
        return

    # Контекст исходной задачи
    orig_task = await db.get_task(int(task_id))
    payload = {}
    if orig_task and orig_task.get("payload_json"):
        try:
            payload = json.loads(orig_task["payload_json"]) if isinstance(orig_task["payload_json"], str) else orig_task["payload_json"]
        except (json.JSONDecodeError, TypeError):
            pass
    inv_num = payload.get("invoice_number", "")
    inv_id = payload.get("invoice_id")

    acc_user = cb.from_user
    acc_label = f"@{acc_user.username}" if acc_user.username else "Бухгалтерия"

    # Создаём задачу для инициатора
    from ..enums import TaskType
    from datetime import timedelta
    new_payload = {
        "question_text": question_text,
        "source_task_id": task_id,
        "from_label": acc_label,
    }
    if inv_num:
        new_payload["invoice_number"] = inv_num
    if inv_id:
        new_payload["invoice_id"] = inv_id
    if attachments:
        new_payload["attachments"] = attachments

    due = datetime.now() + timedelta(hours=24)
    new_task = await db.create_task(
        project_id=orig_task.get("project_id") if orig_task else None,
        type_=TaskType.ACC_QUESTION,
        status="pending",
        created_by=acc_user.id,
        assigned_to=creator_id,
        due_at_iso=due.isoformat(),
        payload=new_payload,
    )
    new_tid = new_task["id"]

    # Уведомление инициатору (owner 01.11: без номера задачи — суть + текст)
    from ..keyboards import task_actions_kb
    text = "❓ <b>Вопрос от бухгалтерии</b>"
    if inv_num:
        text += f" · Счёт {inv_num}"
    text += f"\nОт: {acc_label}\n\n💬 {question_text}"

    try:
        await notifier.safe_send(creator_id, text, reply_markup=task_actions_kb(new_task))
        for att in attachments:
            await notifier.safe_send_media(
                creator_id, att["file_type"], att["file_id"], caption=att.get("caption"),
            )
        n_files = f" + {len(attachments)} файл." if attachments else ""
        kb = InlineKeyboardBuilder()
        kb.button(text="📎 Приложить документ", callback_data=f"acc_attach:start:{new_tid}")
        kb.adjust(1)
        await cb.message.answer(
            f"✅ Задача #{new_tid} создана для инициатора.{n_files}",
            reply_markup=kb.as_markup(),
        )  # type: ignore[union-attr]
    except Exception:
        log.exception("Failed to send question task to user %s", creator_id)
        await cb.message.answer("❌ Не удалось отправить вопрос.")  # type: ignore[union-attr]


# =====================================================================
# 📎 ПРИЛОЖИТЬ ДОКУМЕНТ К УЖЕ СОЗДАННОЙ ЗАДАЧЕ (№128)
# Бухгалтер после отправки задачи (Срочно/Не срочно/Вопрос) может
# дозакрепить файлы. FSM: AccAttachDocSG.attachments.
# =====================================================================

def _acc_attach_button_is_stale(current_state: str | None) -> bool:
    return current_state is not None and current_state != AccAttachDocSG.attachments.state


def _acc_attach_kb() -> InlineKeyboardBuilder:
    kb = InlineKeyboardBuilder()
    kb.button(text="✅ Готово", callback_data="acc_attach:done")
    kb.button(text="❌ Отмена", callback_data="acc_attach:cancel")
    kb.adjust(1)
    return kb


@router.callback_query(F.data.regexp(r"^acc_attach:start:\d+$"))
async def acc_attach_start(cb: CallbackQuery, state: FSMContext, db: Database) -> None:
    """Начать приём вложений для уже созданной задачи (№128)."""
    if not await require_role_callback(cb, db, roles=[Role.ACCOUNTING]):
        return
    if _acc_attach_button_is_stale(await state.get_state()):
        await cb.answer("⚠️ Завершите текущее действие или отмените его.", show_alert=True)
        return
    await cb.answer()

    task_id = int(cb.data.split(":")[-1])  # type: ignore[union-attr]
    task = await db.get_task(task_id)
    if not task or int(task["created_by"]) != cb.from_user.id or task.get("status") in ("done", "rejected"):
        await cb.message.answer("❌ К этой задаче приложить документ нельзя.")  # type: ignore[union-attr]
        return

    await state.clear()
    await state.set_state(AccAttachDocSG.attachments)
    await state.update_data(task_id=task_id, target_id=task.get("assigned_to"), attachments=[])
    await cb.message.answer(  # type: ignore[union-attr]
        "📎 Отправьте файлы (фото или документы) сообщениями.\n"
        "Когда закончите — нажмите «✅ Готово».",
        reply_markup=_acc_attach_kb().as_markup(),
    )


@router.message(AccAttachDocSG.attachments, F.content_type.in_({"photo", "document"}))
async def acc_attach_files(
    message: Message, state: FSMContext, db: Database, storage: MinioStorage | None = None,
) -> None:
    """Принять файл в режим приёма вложений (№128)."""
    if not message.from_user:
        return
    if not await require_role_message(message, db, roles=[Role.ACCOUNTING]):
        return
    uid = message.from_user.id
    att, count = await collect_attachment(
        message, state, storage, prefix=f"acc_attach/{uid}",
    )
    if att is None:
        await message.answer(
            "📎 Не удалось принять файл. Отправьте фото или документ.",
            reply_markup=_acc_attach_kb().as_markup(),
        )
        return
    await message.answer(
        f"📎 Файлов: <b>{count}</b>. Ещё файлы или «✅ Готово»:",
        reply_markup=_acc_attach_kb().as_markup(),
    )


@router.callback_query(F.data == "acc_attach:done")
async def acc_attach_done(
    cb: CallbackQuery, state: FSMContext, db: Database, notifier: Notifier,
) -> None:
    """Закрепить принятые файлы за задачей и уведомить получателя (№128)."""
    if not await require_role_callback(cb, db, roles=[Role.ACCOUNTING]):
        return
    if _acc_attach_button_is_stale(await state.get_state()):
        await cb.answer("⚠️ Кнопка недоступна.", show_alert=True)
        return
    await cb.answer()

    data = await state.get_data()
    attachments = data.get("attachments") or []
    task_id = int(data.get("task_id") or 0)
    target_id = data.get("target_id")
    if not attachments or not task_id:
        await cb.message.answer("❌ Нет принятых файлов — отправьте хотя бы один.")  # type: ignore[union-attr]
        return

    for att in attachments:
        await db.add_attachment(
            task_id=task_id,
            file_id=att["file_id"],
            file_unique_id=att.get("file_unique_id", ""),
            file_type=att.get("file_type", "document"),
            caption=att.get("caption"),
        )
    if target_id:
        try:
            await notifier.safe_send(
                target_id,
                f"📎 Бухгалтерия приложила {len(attachments)} файл(ов) к задаче #{task_id}.",
            )
            for att in attachments:
                await notifier.safe_send_media(
                    target_id, att.get("file_type", "document"), att["file_id"],
                    caption=att.get("caption"),
                )
        except Exception:
            log.exception("acc_attach: failed to notify target %s", target_id)
    await state.clear()
    await cb.message.answer(f"✅ Вложение добавлено к задаче #{task_id}.")  # type: ignore[union-attr]


@router.callback_query(F.data == "acc_attach:cancel")
async def acc_attach_cancel(cb: CallbackQuery, state: FSMContext) -> None:
    """Отменить приём вложений (№128)."""
    if _acc_attach_button_is_stale(await state.get_state()):
        await cb.answer("⚠️ Кнопка недоступна.", show_alert=True)
        return
    await cb.answer()
    await state.clear()
    await cb.message.answer("❌ Приём файлов отменён.")  # type: ignore[union-attr]


# =====================================================================
# ЗАПРОС МЕНЕДЖЕРУ
# =====================================================================

@router.callback_query(F.data.regexp(r"^acc_work:req:\d+$"))
async def acc_work_request_start(
    cb: CallbackQuery, state: FSMContext, db: Database,
) -> None:
    """Начать отправку запроса менеджеру счёта."""
    if not await require_role_callback(cb, db, roles=[Role.ACCOUNTING]):
        return
    await cb.answer()

    invoice_id = int(cb.data.split(":")[-1])  # type: ignore[union-attr]
    inv = await db.get_invoice(invoice_id)
    if not inv:
        await cb.message.answer("❌ Счёт не найден.")  # type: ignore[union-attr]
        return

    manager_id = inv.get("created_by")
    if not manager_id:
        await cb.message.answer("⚠️ У счёта нет привязанного менеджера.")  # type: ignore[union-attr]
        return

    await state.clear()
    await state.set_state(AccRequestToManagerSG.text)
    await state.update_data(
        invoice_id=invoice_id,
        manager_id=int(manager_id),
        attachments=[],
    )

    num = inv.get("invoice_number") or f"#{invoice_id}"
    mgr_label = await get_initiator_label(db, int(manager_id))
    await cb.message.answer(  # type: ignore[union-attr]
        f"📨 <b>Запрос менеджеру</b>\n"
        f"Счёт: №{num}\n"
        f"Менеджер: {mgr_label}\n\n"
        "Введите текст запроса:"
    )


@router.message(AccRequestToManagerSG.text)
async def acc_work_request_text(message: Message, state: FSMContext) -> None:
    """Получить текст запроса."""
    text = (message.text or "").strip()
    if not text:
        await message.answer("Введите текст запроса:")
        return
    await state.update_data(request_text=text)
    await state.set_state(AccRequestToManagerSG.attachments)

    b = InlineKeyboardBuilder()
    b.button(text="✅ Отправить запрос", callback_data="acc_req:send")
    b.button(text="❌ Отмена", callback_data="acc_req:cancel")
    b.adjust(1)
    await message.answer(
        "Прикрепите файлы (необязательно) или нажмите «Отправить»:",
        reply_markup=b.as_markup(),
    )


@router.message(AccRequestToManagerSG.attachments)
async def acc_work_request_attach(
    message: Message,
    state: FSMContext,
    storage: MinioStorage | None = None,
) -> None:
    """Получить вложения."""
    uid = message.from_user.id if message.from_user else "anon"
    att, count = await collect_attachment(message, state, storage, prefix=f"accounting/{uid}")
    if att is None:
        await message.answer("📎 Прикрепите файл/фото или нажмите кнопку отправки.")
        return

    b = InlineKeyboardBuilder()
    b.button(text=f"✅ Отправить ({count} файл.)", callback_data="acc_req:send")
    b.button(text="❌ Отмена", callback_data="acc_req:cancel")
    b.adjust(1)
    await message.answer(
        f"📎 Файлов: <b>{count}</b>. Ещё файлы или нажмите «Отправить»:",
        reply_markup=b.as_markup(),
    )


def _acc_req_button_is_stale(current_state: str | None) -> bool:
    """Кнопка запроса менеджеру пришла, когда человек находится в ЧУЖОМ потоке."""
    return current_state is not None and current_state != AccRequestToManagerSG.attachments.state


@router.callback_query(F.data == "acc_req:send")
async def acc_work_request_send(
    cb: CallbackQuery,
    state: FSMContext,
    db: Database,
    config: Config,
    notifier: Notifier,
) -> None:
    """Отправить запрос менеджеру."""
    # Тот же stale-гард, что у acc_q:send (см. _acc_q_button_is_stale): устаревшая
    # кнопка «Отправить» не должна сносить чужой поток и слать пустой запрос.
    if _acc_req_button_is_stale(await state.get_state()):
        await cb.answer(
            "Эта кнопка — от другого запроса менеджеру (устаревшее сообщение). "
            "Текущий поток не тронут.",
            show_alert=True,
        )
        return
    await cb.answer()
    data = await state.get_data()
    await state.clear()

    invoice_id = data.get("invoice_id")
    manager_id = data.get("manager_id")
    request_text = data.get("request_text", "")
    attachments: list[dict[str, Any]] = data.get("attachments", [])

    if not manager_id:
        await cb.message.answer("⚠️ Менеджер не найден.")  # type: ignore[union-attr]
        return

    inv = await db.get_invoice(invoice_id) if invoice_id else None
    num = (inv.get("invoice_number") if inv else None) or f"#{invoice_id}"

    # Аудит №68: дедуп — не плодить повторные EDO_REQUEST по счёту, пока
    # открыт предыдущий запрос бухгалтерии (раньше можно было слать сколько угодно).
    if invoice_id:
        from ..enums import TaskType
        existing = await db.list_tasks_by_invoice(int(invoice_id), limit=30)
        dup = any(
            t.get("type") == TaskType.EDO_REQUEST
            and t.get("status") in ("open", "in_progress")
            and t.get("assigned_to") == int(manager_id)
            for t in existing
        )
        if dup:
            await cb.answer(
                f"⚠️ Менеджеру уже отправлен открытый запрос по счёту №{num}.",
                show_alert=True,
            )
            return

    from ..enums import TaskType
    from ..utils import utcnow, to_iso
    from datetime import timedelta

    sender_id = cb.from_user.id if cb.from_user else 0
    task = await db.create_task(
        project_id=inv.get("project_id") if inv else None,
        type_=TaskType.EDO_REQUEST,
        status=TaskStatus.OPEN,
        created_by=sender_id,
        assigned_to=int(manager_id),
        due_at_iso=to_iso(utcnow() + timedelta(hours=24)),
        payload={
            "invoice_id": invoice_id,
            "invoice_number": num,
            "request_text": request_text,
            "sender_id": sender_id,
            "source": "accounting_request",
            "assigned_role": inv.get("creator_role") if inv else None,
        },
    )

    for a in attachments:
        await db.add_attachment(
            task_id=int(task["id"]),
            file_id=a["file_id"],
            file_unique_id=a.get("file_unique_id"),
            file_type=a["file_type"],
            caption=a.get("caption"),
            minio_object_key=a.get("minio_object_key"),
        )

    initiator = await get_initiator_label(db, sender_id)
    mgr_text = (
        f"📨 <b>Запрос от бухгалтерии</b>\n"
        f"👤 От: {initiator}\n"
        f"📄 Счёт: №{num}\n"
    )
    if inv and inv.get("object_address"):
        mgr_text += f"📍 {inv['object_address'][:50]}\n"
    mgr_text += f"\n💬 {request_text}\n"
    if attachments:
        mgr_text += f"\n📎 Вложений: {len(attachments)}"

    from ..keyboards import task_actions_kb
    await notifier.safe_send(int(manager_id), mgr_text, reply_markup=task_actions_kb(task))
    for a in attachments:
        try:
            if a.get("file_type") == "document":
                await notifier.bot.send_document(int(manager_id), a["file_id"])
            elif a.get("file_type") == "photo":
                await notifier.bot.send_photo(int(manager_id), a["file_id"])
        except Exception:
            log.warning("Failed to send attachment to manager %s", manager_id, exc_info=True)

    u = cb.from_user
    role, isolated_role = await _current_menu(db, u.id) if u else (Role.ACCOUNTING, False)
    await cb.message.answer(  # type: ignore[union-attr]
        f"✅ Запрос отправлен менеджеру (счёт №{num}).",
        reply_markup=private_only_reply_markup(
            cb.message,
            main_menu(
                role,
                is_admin=u.id in (config.admin_ids or set()) if u else False,
                unread=await db.count_unread_tasks(u.id) if u else 0,
                isolated_role=isolated_role,
            ),
        ),
    )


@router.callback_query(F.data == "acc_req:cancel")
async def acc_work_request_cancel(
    cb: CallbackQuery, state: FSMContext, db: Database, config: Config,
) -> None:
    # Тот же stale-гард, что у acc_req:send: устаревшая «❌ Отмена» не должна
    # чистить состояние ЧУЖОГО активного потока бухгалтера.
    if _acc_req_button_is_stale(await state.get_state()):
        await cb.answer(
            "Эта кнопка — от другого запроса менеджеру (устаревшее сообщение). "
            "Текущий поток не тронут.",
            show_alert=True,
        )
        return
    await cb.answer("❌ Отменено")
    await state.clear()
    u = cb.from_user
    role, isolated_role = await _current_menu(db, u.id) if u else (Role.ACCOUNTING, False)
    await cb.message.answer(  # type: ignore[union-attr]
        "❌ Запрос отменён.",
        reply_markup=private_only_reply_markup(
            cb.message,
            main_menu(
                role,
                is_admin=u.id in (config.admin_ids or set()) if u else False,
                unread=await db.count_unread_tasks(u.id) if u else 0,
                isolated_role=isolated_role,
            ),
        ),
    )


# =====================================================================
# ЗАКРЫТЫЕ СЧЕТА (list ended invoices)
# =====================================================================

@router.message(F.text == ACC_BTN_INVOICE_END)
async def acc_invoice_end(message: Message, db: Database) -> None:
    if not await require_role_message(message, db, roles=[Role.ACCOUNTING]):
        return
    all_ended = await db.list_invoices(status=InvoiceStatus.ENDED, limit=200, only_regular=True)
    invoices = [inv for inv in all_ended if _is_fully_documented(inv)]
    if not invoices:
        await answer_service(message, "🏁 Нет полностью закрытых счетов.", delay_seconds=60)
        return

    # Карточка-список закрытых счетов — тот же формат, что «Счета в работе» (user 2026-06-14).
    card = _build_acc_work_list_card(invoices, title_label="🏁 Закрытые счета")
    await message.answer(card)

    # Inline-кнопки счетов
    b = InlineKeyboardBuilder()
    for inv in invoices[:20]:
        num = inv.get("invoice_number") or f"#{inv['id']}"
        try:
            amt = f"{float(inv.get('amount', 0)):,.0f}₽"
        except (ValueError, TypeError):
            amt = ""
        b.button(
            text=f"🏁 {num} · {amt}",
            callback_data=f"acc_work:card:{inv['id']}",
        )
    b.adjust(1)
    await message.answer(
        "Нажмите на счёт для просмотра:",
        reply_markup=b.as_markup(),
    )

    footer = InlineKeyboardBuilder()
    footer.button(text="⬅️ Назад", callback_data="nav:home")
    footer.adjust(1)
    await message.answer("—", reply_markup=footer.as_markup())


# =====================================================================
# НАЙТИ СЧЕТ № — обрабатывается в manager_new.py (принимает Role.ACCOUNTING)
# =====================================================================


# =====================================================================
# EDO RESPONSE (бухгалтер отвечает на ЭДО-запрос)
# =====================================================================

@router.callback_query(F.data.regexp(r"^edo_respond:\d+$"))
async def edo_respond_start(cb: CallbackQuery, state: FSMContext, db: Database) -> None:
    """Accountant starts responding to an EDO request."""
    if not await require_role_callback(cb, db, roles=[Role.ACCOUNTING]):
        return
    await cb.answer()

    task_id = int(cb.data.split(":")[-1])  # type: ignore[union-attr]
    await state.clear()
    await state.set_state(EdoResponseSG.response_type)
    await state.update_data(task_id=task_id, attachments=[])

    b = InlineKeyboardBuilder()
    b.button(text="✅ Подписано", callback_data="edo_resp_type:signed")
    b.button(text="⏳ Ожидание", callback_data="edo_resp_type:waiting")
    b.button(text="📨 Запрос документов", callback_data="edo_resp_type:docs_needed")
    b.adjust(1)

    await cb.message.answer(  # type: ignore[union-attr]
        "📄 <b>Ответ на ЭДО-запрос</b>\n\n"
        "Выберите статус:",
        reply_markup=b.as_markup(),
    )


@router.callback_query(F.data.startswith("edo_resp_type:"))
async def edo_respond_type(cb: CallbackQuery, state: FSMContext) -> None:
    await cb.answer()
    resp_type = cb.data.split(":")[-1]  # type: ignore[union-attr]
    await state.update_data(response_type=resp_type)
    await state.set_state(EdoResponseSG.comment)
    b = InlineKeyboardBuilder()
    b.button(text="⏭ Пропустить", callback_data="edo_resp_skip_comment")
    await cb.message.answer(  # type: ignore[union-attr]
        "Напишите <b>комментарий</b> текстом или нажмите «Пропустить»:",
        reply_markup=b.as_markup(),
    )


@router.callback_query(F.data == "edo_resp_skip_comment", EdoResponseSG.comment)
async def edo_resp_skip_comment(cb: CallbackQuery, state: FSMContext) -> None:
    await cb.answer()
    await state.update_data(comment="")
    await state.set_state(EdoResponseSG.attachments)
    b = InlineKeyboardBuilder()
    b.button(text="✅ Отправить", callback_data="edo_respond:send")
    b.button(text="⏭ Без вложений", callback_data="edo_respond:send")
    b.adjust(1)
    await cb.message.answer(  # type: ignore[union-attr]
        "Прикрепите файлы или нажмите «Отправить»:",
        reply_markup=b.as_markup(),
    )


@router.message(EdoResponseSG.comment)
async def edo_respond_comment(message: Message, state: FSMContext) -> None:
    comment = (message.text or "").strip()
    if comment == "—":
        comment = ""
    await state.update_data(comment=comment)
    await state.set_state(EdoResponseSG.attachments)

    b = InlineKeyboardBuilder()
    b.button(text="✅ Отправить", callback_data="edo_respond:send")
    b.button(text="⏭ Без вложений", callback_data="edo_respond:send")
    b.adjust(1)
    await message.answer(
        "Прикрепите файлы или нажмите «Отправить»:",
        reply_markup=b.as_markup(),
    )


@router.message(EdoResponseSG.attachments)
async def edo_respond_attachments(
    message: Message,
    state: FSMContext,
    storage: MinioStorage | None = None,
) -> None:
    uid = message.from_user.id if message.from_user else "anon"
    att, count = await collect_attachment(message, state, storage, prefix=f"accounting/{uid}")
    if att is None:
        await message.answer("Пришлите файл/фото или нажмите кнопку.")
        return
    suffix = " (☁️ зеркало)" if att.get("minio_object_key") else ""
    await answer_service(message, f"📎 Принял. Файлов: <b>{count}</b>.{suffix}")


@router.callback_query(F.data == "edo_respond:send")
async def edo_respond_finalize(
    cb: CallbackQuery,
    state: FSMContext,
    db: Database,
    config: Config,
    notifier: Notifier,
) -> None:
    if not await require_role_callback(cb, db, roles=[Role.ACCOUNTING]):
        return
    await cb.answer()
    u = cb.from_user
    if not u:
        return

    # Stale-гард (класс acc_q:*/acc_req:*): кнопка «Отправить» валидна только
    # внутри потока EdoResponseSG; вне потока data пуст — раньше data["task_id"]
    # падал с KeyError, теперь вежливый отказ без разрушения чужого состояния.
    if await state.get_state() != EdoResponseSG.attachments.state:
        await cb.answer(
            "Эта кнопка — от другого ответа ЭДО (устаревшее сообщение). "
            "Текущий поток не тронут.",
            show_alert=True,
        )
        return

    data = await state.get_data()
    task_id = data.get("task_id")
    response_type = data.get("response_type")
    if not task_id or not response_type:
        await cb.answer("⚠️ Ответ ЭДО устарел — начните заново.", show_alert=True)
        await state.clear()
        return
    comment = data.get("comment", "")
    attachments = data.get("attachments", [])

    task = await db.get_task(task_id)
    if not task:
        await cb.message.answer("❌ Задача не найдена.")  # type: ignore[union-attr]
        await state.clear()
        return

    payload = json.loads(task.get("payload_json", "{}"))
    edo_id = payload.get("edo_id")
    requester_id = payload.get("requester_id")
    invoice_number = payload.get("invoice_number", "")
    edo_type = payload.get("edo_type", "")

    # Complete EDO request
    if edo_id:
        await db.complete_edo_request(
            edo_id=edo_id,
            response_type=response_type,
            responder_id=u.id,
            response_comment=comment,
            response_attachments_json=json.dumps(attachments, ensure_ascii=False) if attachments else None,
        )

    # Mark task as done
    await db.update_task_status(task_id, TaskStatus.DONE)

    resp_label = {
        "signed": "✅ Подписано",
        "waiting": "⏳ Ожидание",
        "docs_needed": "📨 Запрос документов",
    }.get(response_type, response_type)

    # Время обработки
    processing_time_str = ""
    if edo_id:
        edo_rec = await db.get_edo_request(edo_id)
        if edo_rec and edo_rec.get("processing_time_minutes") is not None:
            mins = edo_rec["processing_time_minutes"]
            if mins < 60:
                processing_time_str = f"⏱ Время обработки: {mins} мин.\n"
            else:
                h, m = divmod(mins, 60)
                processing_time_str = f"⏱ Время обработки: {h}ч {m}мин.\n"

    # Notify requester
    if requester_id:
        initiator = await get_initiator_label(db, u.id)
        msg = (
            f"📄 <b>Ответ бухгалтерии на ЭДО</b>\n"
            f"👤 От: {initiator}\n\n"
            f"Статус: {resp_label}\n"
        )
        if invoice_number:
            msg += f"Счёт №: <code>{invoice_number}</code>\n"
        if comment:
            msg += f"Комментарий: {comment}\n"
        if processing_time_str:
            msg += processing_time_str

        await notifier.safe_send(int(requester_id), msg)
        for a in attachments:
            await notifier.safe_send_media(int(requester_id), a["file_type"], a["file_id"], caption=a.get("caption"))

    # Update invoice EDO flags so downstream close conditions and originals flow stay consistent.
    if response_type == "signed" and invoice_number:
        inv = await db.get_invoice_by_number(invoice_number)
        if inv:
            # №65: закрыть ОТКРЫТЫЕ EDO_REQUEST-задачи по этому счёту — зеркало
            # _notify_manager_doc_change, иначе запрос менеджеру висит выполненным.
            try:
                from ..enums import TaskType
                await db.close_tasks_by_invoice(int(inv["id"]), TaskType.EDO_REQUEST)
            except Exception:
                log.exception(
                    "edo_respond_finalize: close EDO_REQUEST tasks failed inv=%s",
                    inv["id"],
                )
            if edo_type == "sign_closing":
                await db.set_invoice_edo_signed(inv["id"], True, actor_id=u.id)
            elif edo_type == "sign_invoice":
                await db.set_invoice_docs_edo_signed(inv["id"], True, actor_id=u.id)

            if edo_type in {"sign_closing", "sign_invoice"}:
                signed_label = (
                    "Закрывающие по ЭДО подписаны"
                    if edo_type == "sign_closing"
                    else "Первичные документы по ЭДО подписаны"
                )
                notify_msg = f"✅ <b>{signed_label}</b>\n\nСчёт №: <code>{invoice_number}</code>"
                gd_id = await resolve_default_assignee(db, config, Role.GD)
                rp_id = await resolve_default_assignee(db, config, Role.RP)
                seen_targets: set[int] = set()
                for target in [gd_id, rp_id, requester_id]:
                    if target and int(target) not in seen_targets:
                        seen_targets.add(int(target))
                        await notifier.safe_send(int(target), notify_msg)

    role, isolated_role = await _current_menu(db, u.id)
    await state.clear()
    await cb.message.answer(  # type: ignore[union-attr]
        f"✅ Ответ отправлен ({resp_label}).",
        reply_markup=private_only_reply_markup(
            cb.message,
            main_menu(
                role,
                is_admin=u.id in (config.admin_ids or set()),
                unread=await db.count_unread_tasks(u.id),
                isolated_role=isolated_role,
            ),
        ),
    )
