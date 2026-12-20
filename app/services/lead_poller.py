from __future__ import annotations

import asyncio
import json
import logging
import re
import time
from datetime import timedelta
from typing import Any
from dataclasses import dataclass

from aiogram.utils.keyboard import InlineKeyboardBuilder

from ..callbacks import LeadCardCb
from ..config import load_config
from ..db import Database
from ..enums import Role
from ..integrations.amocrm import AmoCRMService
from ..services.notifier import Notifier
from ..utils import format_card_section, format_dt_iso, to_iso, utcnow

log = logging.getLogger(__name__)

ESCALATION_MINUTES = 15
EXCLUDED_STATUS_IDS = {143}  # закрыт не реализован — не импортируем
TERMINAL_STATUS_IDS = {142, 143}  # успешно / закрыт — статус не обновляем
STATUS_SYNC_INTERVAL = 1800  # 30 minutes

# Оповещения в чат только для этих status_id (Неразобранное + лиды от робота + Первичный контакт)
NOTIFY_STATUS_IDS = {58140186, 62065726, 58140190}


AVITO_SOURCES = {"Авито", "Авито зв", "Авито 2", "Авито 2 зв"}

# Форма, с которой пришла заявка сайта (utm lead_source в заметке amoCRM).
FORM_LABELS = {
    "product_quiz": "Квиз",
    "calculator": "Калькулятор",
    "calculator_cabinet": "Калькулятор (кабинет)",
    "exit_intent": "Всплывающее окно",
    "test": "Тест",
}

_NOTE_FIELDS = {
    "Имя": "name",
    "Телефон": "phone",
    "Город": "city",
    "Ответить": "reply",
    "Страница": "page",
}


def _parse_site_note(note: str | None) -> dict[str, str]:
    """Поля заявки сайта из заметки «Новая заявка с сайта …»."""
    out: dict[str, str] = {}
    if not note:
        return out
    for raw in note.splitlines():
        line = raw.strip()
        if ":" not in line:
            continue
        label, _, value = line.partition(":")
        field = _NOTE_FIELDS.get(label.strip())
        value = value.strip()
        if field and value and value != "-":
            out[field] = value
    m = re.search(r"lead_source=([A-Za-z0-9_]+)", note)
    if m:
        out["lead_source"] = m.group(1)
    return out


def _is_avito(lead_data: dict[str, Any]) -> bool:
    if (lead_data.get("source") or "").strip() in AVITO_SOURCES:
        return True
    # 01.12: сделки Авито, созданные ботом Анны, приходят без source/тегов —
    # распознаём по ID объявления (amo «URL объявления», поле 837671).
    if str(lead_data.get("avito_item_id") or "").strip():
        return True
    try:
        tags = json.loads(lead_data.get("tags_json") or "[]")
    except (TypeError, ValueError):
        return False
    return any(str(t).strip() in AVITO_SOURCES for t in tags)


_AVITO_STUB_NAME_RE = re.compile(r"^Сделка #\d+$")


def _is_avito_stub(lead_row: dict[str, Any]) -> bool:
    """Сделка-«болванка» из параллельного чата amo.ext («Сделка #N»/«Клиент»).

    Рождается рядом с настоящим Авито-лидом от нативной интеграции Avito.
    У болванки нет ни ID объявления, ни source, ни тегов, ни заметки.
    """
    return (
        bool(_AVITO_STUB_NAME_RE.match((lead_row.get("name") or "").strip()))
        and not str(lead_row.get("avito_item_id") or "").strip()
        and not (lead_row.get("source") or "").strip()
        and not (lead_row.get("tags_json") or "").strip()
        and not (lead_row.get("last_note") or "").strip()
    )


def _has_real_avito_sibling(rows: list[dict[str, Any]], exclude_amo_id: Any) -> bool:
    for row in rows:
        if row.get("amo_lead_id") == exclude_amo_id:
            continue
        if str(row.get("avito_item_id") or "").strip():
            return True
    return False


def _lead_name(lead_data: dict[str, Any], note: dict[str, str], avito: bool) -> str:
    if note.get("name"):
        return note["name"]
    raw = (lead_data.get("contact_name") or "").strip()
    if not raw:
        raw = (lead_data.get("name") or "").strip()
        raw = re.sub(r"^Сайт:\s*", "", raw).split(":")[0].strip()
    if avito:
        raw = re.sub(r"^\d+\.\s*", "", raw)
        raw = re.sub(r"\s+(КВ|КИА|НПН|РП|ГД)$", "", raw)
    return raw or "—"


def _phone_digits(raw: str | None) -> str:
    digits = re.sub(r"\D", "", raw or "")
    if len(digits) == 11 and digits[0] == "8":
        digits = "7" + digits[1:]
    elif len(digits) == 10:
        digits = "7" + digits
    return digits


def _fmt_phone(raw: str | None) -> str:
    digits = _phone_digits(raw)
    if len(digits) == 11 and digits[0] == "7":
        return f"+7 {digits[1:4]} {digits[4:7]}-{digits[7:9]}-{digits[9:11]}"
    return (raw or "").strip()


def _lead_card_items(lead_data: dict[str, Any]) -> list[tuple[str, str]]:
    """Строки карточки: имя, дата, форма, страница, ответ, город, телефон."""
    note = _parse_site_note(lead_data.get("last_note"))
    avito = _is_avito(lead_data)
    items: list[tuple[str, str]] = [
        ("Имя", _lead_name(lead_data, note, avito)),
        ("Дата", format_dt_iso(lead_data.get("created_at"), "Europe/Moscow")),
    ]
    # Слово владельца 01.12: строка «Источник» из тела убрана — форма сайта
    # подписывается в шапке карточки (как «Лид с Авито»).
    for label, field in (("Страница", "page"), ("Ответить", "reply"), ("Город", "city")):
        value = note.get(field)
        if value:
            items.append((label, value))
    phone = _fmt_phone(note.get("phone") or lead_data.get("phone"))
    if phone:
        items.append(("Телефон", phone))
    price = lead_data.get("price")
    estimate_sum = lead_data.get("estimate_sum")
    # Слово владельца 01.12: сумма — только из расчёта (калькулятор / расчёт Анны);
    # у лидов с форм обратной связи суммы нет. Приоритет: расчёт из «Истории чатов»,
    # затем amo-цена сделки (синхронизируется из расчёта, №417).
    budget = estimate_sum if estimate_sum else price
    if budget:
        items.append(("Бюджет", f"{int(budget):,} ₽".replace(",", " ")))
    estimate_data = str(lead_data.get("estimate_data") or "").strip()
    if estimate_data:
        items.append(("Расчёт", estimate_data))
    return items


def _lead_card_title(lead_data: dict[str, Any]) -> str:
    if _is_avito(lead_data):
        return "Лид с Авито"
    note = _parse_site_note(lead_data.get("last_note"))
    form = FORM_LABELS.get(note.get("lead_source") or "", "Финальный шаг")
    return f"Лид с Сайта — {form}"


def _lead_card_text(
    lead_data: dict[str, Any],
    *,
    emoji: str = "⚠️",
    title: str | None = None,
    claimer_name: str | None = None,
) -> str:
    """Карточка лида в эталонном дизайне (assets/card_etalon.png).

    Шапка — только emoji + название; тело — <pre> с выровненными по правому
    краю значениями; footer — «В работе: <сотрудник>», если заявка взята
    (07.12, слово владельца), иначе «не взят» строкой под линией ━.
    """
    items = _lead_card_items(lead_data)
    longest = max(3 + len(label) + len(value) for label, value in items)
    if claimer_name:
        footer = ("В работе", claimer_name)
    else:
        footer = ("Не взят", f"> {ESCALATION_MINUTES} минут")
    width = max(32, min(52, longest + 2))
    return format_card_section(
        emoji=emoji,
        title=title or _lead_card_title(lead_data),
        items=items,
        footer=footer,
        width=width,
    )


def _lead_card_kb(lead_id: int) -> Any:
    b = InlineKeyboardBuilder()
    b.button(
        text="📞 Позвонить",
        callback_data=LeadCardCb(lead_id=lead_id, action="call").pack(),
    )
    b.button(
        text="📊 Лид на расчет",
        callback_data=LeadCardCb(lead_id=lead_id, action="calc").pack(),
    )
    b.adjust(2)
    return b.as_markup()


def _call_kb(lead_id: int) -> Any:
    b = InlineKeyboardBuilder()
    b.button(
        text="📱 Телефон",
        callback_data=LeadCardCb(lead_id=lead_id, action="chan", target="phone").pack(),
    )
    b.button(
        text="Telegram",
        callback_data=LeadCardCb(lead_id=lead_id, action="chan", target="tg").pack(),
    )
    b.button(
        text="WhatsApp",
        callback_data=LeadCardCb(lead_id=lead_id, action="chan", target="wa").pack(),
    )
    b.button(
        text="MAX",
        callback_data=LeadCardCb(lead_id=lead_id, action="chan", target="max").pack(),
    )
    b.button(
        text="← Назад",
        callback_data=LeadCardCb(lead_id=lead_id, action="card").pack(),
    )
    b.adjust(2, 2, 1)
    return b.as_markup()


def _calc_kb(lead_id: int) -> Any:
    b = InlineKeyboardBuilder()
    for target, label in (
        ("gd", "ГД"),
        ("rp", "РП"),
        ("kv", "Менеджер КВ"),
        ("kia", "Менеджер КИА"),
    ):
        b.button(
            text=label,
            callback_data=LeadCardCb(lead_id=lead_id, action="assign", target=target).pack(),
        )
    b.button(
        text="← Назад",
        callback_data=LeadCardCb(lead_id=lead_id, action="card").pack(),
    )
    b.adjust(2, 2, 1)
    return b.as_markup()


def _call_only_kb(lead_id: int) -> Any:
    b = InlineKeyboardBuilder()
    b.button(
        text="📞 Позвонить",
        callback_data=LeadCardCb(lead_id=lead_id, action="call").pack(),
    )
    b.adjust(1)
    return b.as_markup()


def _redistribute_kb(lead_id: int) -> Any:
    """Карточка распределённой заявки: перераспределить другому сотруднику."""
    b = InlineKeyboardBuilder()
    b.button(
        text="🔄 Перераспределить",
        callback_data=LeadCardCb(lead_id=lead_id, action="redist").pack(),
    )
    b.adjust(1)
    return b.as_markup()


def _assignee_kb(lead_id: int) -> Any:
    """Карточка сотрудника, которому отдали заявку: Взять или Отказ."""
    b = InlineKeyboardBuilder()
    b.button(
        text="✅ Взять",
        callback_data=LeadCardCb(lead_id=lead_id, action="accept").pack(),
    )
    b.button(
        text="❌ Отказ",
        callback_data=LeadCardCb(lead_id=lead_id, action="reject").pack(),
    )
    b.adjust(2)
    return b.as_markup()


def _lead_card_state_kb(lead_row: dict[str, Any]) -> Any:
    """Клавиатура по состоянию заявки: свободная — позвонить/расчёт,
    распределённая — только «Перераспределить» (без возврата старых кнопок)."""
    lead_id = int(lead_row["id"])
    if lead_row.get("claimed_by"):
        return _redistribute_kb(lead_id)
    return _lead_card_kb(lead_id)


SOURCE_OPTIONS = {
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


# --- Лист «История чатов» таблицы Анны (слово владельца 01.12) ---
# Достоверный источник канала (Авито/Сайт), суммы и данных расчёта для карточки
# лида. Ключи строки: amo-сделка (колонка R) и avito_item_id из «Итога беседы» (J).
HISTORY_SYNC_INTERVAL = 600  # лист обновляется кроном Анны каждые 10 минут
_HISTORY_SUM_RE = re.compile(r"ориентировочная сумма:\s*([\d\s\u00a0]+?)\s*₽")
_HISTORY_AVITO_ITEM_RE = re.compile(r"avito_item_id:\s*(\d+)")


@dataclass
class _HistoryEntry:
    channel: str
    estimate_sum: float | None
    estimate_data: str


class _HistoryIndex:
    """Кэш листа «История чатов»: ключи → данные строки."""

    def __init__(self) -> None:
        self.by_amo_id: dict[str, _HistoryEntry] = {}
        self.by_avito_item: dict[str, _HistoryEntry] = {}
        self.fetched_at = 0.0


_history_index: _HistoryIndex | None = None


def _parse_history_sum(summary: str) -> float | None:
    match = _HISTORY_SUM_RE.search(summary or "")
    if not match:
        return None
    digits = re.sub(r"[^\d]", "", match.group(1))
    return float(digits) if digits else None


# Разметка листа «История чатов» (слово владельца 01.12, разнос по столбцам):
# Q «Система», R «amo сделка», дальше блоки «Перегородка N — размеры/дверей/
# доп. секций/повороты» и опции «Стекло/Тонировка/Этаж/Лифт/RAL».
_HISTORY_BASE_HEADERS = {
    "Система": "system",
    "amo сделка": "amo",
    "Стекло": "стекло",
    "Тонировка": "тонировка",
    "Этаж": "этаж",
    "Лифт": "лифт",
    "RAL": "RAL",
}
_HISTORY_PARTITION_RE = re.compile(r"Перегородка (\d+) — (.+)")


def _history_estimate_data(header: list[str], row: list[str]) -> str:
    """Собрать «Расчёт» карточки из отдельных столбцов листа (запрет одной ячейки)."""
    system_idx = amo_idx = None
    option_cols: list[tuple[str, int]] = []
    partition_cols: dict[int, dict[str, int]] = {}
    for index, cell in enumerate(header):
        text = str(cell or "").strip()
        if not text:
            continue
        mapped = _HISTORY_BASE_HEADERS.get(text)
        if mapped == "system":
            system_idx = index
        elif mapped == "amo":
            amo_idx = index
        elif mapped:
            option_cols.append((mapped, index))
        else:
            match = _HISTORY_PARTITION_RE.match(text)
            if match:
                partition_cols.setdefault(int(match.group(1)), {})[match.group(2)] = index
    if system_idx is None:
        system_idx = 16
    if amo_idx is None:
        amo_idx = 17

    def _cell(index: int) -> str:
        return str(row[index]).strip() if index < len(row) else ""

    parts: list[str] = []
    system = _cell(system_idx)
    if system:
        parts.append(f"система: {system}")
    for number in sorted(partition_cols):
        columns = partition_cols[number]
        sizes = _cell(columns.get("размеры", -1))
        doors = _cell(columns.get("дверей", -1))
        extra = _cell(columns.get("доп. секций", -1))
        turns = _cell(columns.get("повороты", -1))
        if not any((sizes, doors, extra, turns)):
            continue
        piece = f"перегородка {number}: {sizes or '?'}"
        if doors:
            piece += f", дверей {doors}"
        if extra:
            piece += f", доп. секций {extra}"
        if turns:
            piece += f", повороты: {turns}"
        parts.append(piece)
    for label, index in option_cols:
        value = _cell(index)
        if value:
            parts.append(f"{label}: {value}")
    return "; ".join(parts)


def _build_history_index(rows: list[list[str]]) -> _HistoryIndex:
    idx = _HistoryIndex()
    header = [str(c or "") for c in (rows[0] if rows else [])]
    amo_idx = None
    for index, cell in enumerate(header):
        if cell.strip() == "amo сделка":
            amo_idx = index
            break
    if amo_idx is None:
        amo_idx = 17
    for row in rows[1:]:  # строка 1 — шапка
        if len(row) < 10:
            continue
        summary = str(row[9] or "")
        entry = _HistoryEntry(
            channel=str(row[5] or "").strip(),
            estimate_sum=_parse_history_sum(summary),
            estimate_data=_history_estimate_data(header, row),
        )
        amo_id = str(row[amo_idx] or "").strip() if len(row) > amo_idx else ""
        if amo_id:
            idx.by_amo_id[amo_id] = entry
        match = _HISTORY_AVITO_ITEM_RE.search(summary)
        if match:
            idx.by_avito_item.setdefault(match.group(1), entry)
    idx.fetched_at = time.monotonic()
    return idx


async def _refresh_history_index() -> _HistoryIndex | None:
    """Перечитать лист «История чатов» (кэш 10 мин). Ошибки не роняют бота."""
    global _history_index
    if _history_index and time.monotonic() - _history_index.fetched_at < HISTORY_SYNC_INTERVAL:
        return _history_index
    cfg = load_config()
    if not cfg.history_spreadsheet_id:
        return _history_index

    def _read() -> list[list[str]] | None:
        import gspread

        if cfg.google_sa_file:
            gc = gspread.service_account(filename=cfg.google_sa_file)
        elif cfg.google_sa_json:
            from google.oauth2.service_account import Credentials

            from ..integrations.sheets import encode_sa_json

            info = encode_sa_json(cfg.google_sa_json)
            creds = Credentials.from_service_account_info(
                info, scopes=["https://www.googleapis.com/auth/spreadsheets"]
            )
            gc = gspread.authorize(creds)
        else:
            return None
        ws = gc.open_by_key(cfg.history_spreadsheet_id).worksheet(cfg.history_worksheet_title)
        return ws.get_values("A1:BZ400")

    try:
        rows = await asyncio.to_thread(_read)
    except Exception:
        log.exception("Failed to read history sheet «История чатов»")
        return _history_index
    if rows is None:
        return _history_index
    _history_index = _build_history_index(rows)
    log.info(
        "History sheet index refreshed: by_amo_id=%s by_avito_item=%s",
        len(_history_index.by_amo_id), len(_history_index.by_avito_item),
    )
    return _history_index


def _match_history_entry(
    idx: _HistoryIndex | None,
    lead_row: dict[str, Any],
) -> _HistoryEntry | None:
    if not idx:
        return None
    amo_id = str(lead_row.get("amo_lead_id") or "")
    entry = idx.by_amo_id.get(amo_id)
    if entry:
        return entry
    item_id = str(lead_row.get("avito_item_id") or "").strip()
    return idx.by_avito_item.get(item_id) if item_id else None


async def _sync_lead_history(db: Database, notifier: Notifier) -> None:
    """Сверка лидов с «Историей чатов»: сумма/данные расчёта → карточка.

    Слово владельца 01.12: сумма — только из расчёта (калькулятор или расчёт
    Анны в Авито-чате); приходит позже создания сделки, поэтому карточка
    перерендеривается, когда данные появляются в листе.
    """
    idx = await _refresh_history_index()
    if not idx:
        return
    for lead_row in await db.list_recent_published_leads(days=10):
        entry = _match_history_entry(idx, lead_row)
        if entry is None:
            continue
        amo_id = int(lead_row["amo_lead_id"])
        if await db.update_lead_estimate(amo_id, entry.estimate_sum, entry.estimate_data or None):
            fresh = await db.get_lead_by_amo_id(amo_id)
            if fresh:
                await _update_published_card(db, notifier, fresh)


async def _drop_avito_stub_cards(
    db: Database,
    notifier: Notifier,
    avito_lead_row: dict[str, Any],
) -> None:
    """Слово владельца 01.12: одна карточка на Авито-заявку.

    Когда опубликован настоящий Авито-лид, уже отправленные карточки
    сделок-болванок («Сделка #N» из параллельного чата amo.ext) удаляются
    из рабочего чата, болванки помечаются слитыми.
    """
    if not notifier.workchat_events_enabled or not notifier.work_chat_id:
        return
    near = await db.list_leads_created_near(str(avito_lead_row.get("created_at")), minutes=15)
    for row in near:
        if row.get("amo_lead_id") == avito_lead_row.get("amo_lead_id"):
            continue
        if not _is_avito_stub(row) or row.get("avito_stub_merged"):
            continue
        msg_id = row.get("workchat_message_id")
        if msg_id:
            try:
                await notifier.bot.delete_message(
                    chat_id=int(notifier.work_chat_id),
                    message_id=int(msg_id),
                )
                log.info(
                    "Deleted Avito stub card amo=%s (msg=%s) merged into amo=%s",
                    row.get("amo_lead_id"), msg_id, avito_lead_row.get("amo_lead_id"),
                )
            except Exception:
                log.exception(
                    "Failed to delete Avito stub card amo=%s", row.get("amo_lead_id"),
                )
        await db.mark_lead_stub_merged(int(row["amo_lead_id"]))


async def _publish_lead(
    db: Database,
    notifier: Notifier,
    lead_row: dict[str, Any],
) -> None:
    """Send lead card with the two action buttons to the work chat."""
    if not notifier.workchat_events_enabled:
        return
    if lead_row.get("deleted_at"):
        return

    # Слово владельца 01.12: объединение в одну карточку — карточка
    # сделки-болванки («Сделка #N» рядом с настоящим Авито-лидом) не публикуется.
    if _is_avito_stub(lead_row):
        near = await db.list_leads_created_near(str(lead_row.get("created_at")), minutes=15)
        if _has_real_avito_sibling(near, lead_row.get("amo_lead_id")):
            await db.mark_lead_stub_merged(int(lead_row["amo_lead_id"]))
            log.info(
                "Skipped Avito stub card amo=%s — merged with real Avito lead",
                lead_row.get("amo_lead_id"),
            )
            return

    # История чатов (01.12): канал/сумма/данные расчёта — сразу, если строка
    # листа уже есть (тёплый кэш); иначе карточка догонит через _sync_lead_history.
    idx = await _refresh_history_index()
    entry = _match_history_entry(idx, lead_row)
    if entry is not None and await db.update_lead_estimate(
        int(lead_row["amo_lead_id"]), entry.estimate_sum, entry.estimate_data or None,
    ):
        fresh = await db.get_lead_by_amo_id(int(lead_row["amo_lead_id"]))
        if fresh:
            lead_row = fresh

    # Слово владельца 01.12: шапка карточки несёт источник — «Лид с Авито» /
    # «Лид с Сайта — форма» (без перекрытия «Новый лид»).
    text = _lead_card_text(
        lead_row, emoji="🔔", claimer_name=await _claimer_label(db, lead_row),
    )
    kb = _lead_card_state_kb(lead_row)

    if not notifier.work_chat_id:
        log.warning("Cannot publish lead %s: no work_chat_id", lead_row["id"])
        return

    try:
        msg = await notifier.bot.send_message(
            chat_id=int(notifier.work_chat_id),
            text=text,
            reply_markup=kb,
            disable_web_page_preview=True,
        )
        await db.set_lead_workchat_msg(int(lead_row["id"]), msg.message_id)
        log.info("Published lead %s (amo=%s) to work chat, msg_id=%s",
                 lead_row["id"], lead_row["amo_lead_id"], msg.message_id)
        # Одна карточка на Авито-заявку: болванки, опубликованные раньше,
        # убираем из чата.
        if str(lead_row.get("avito_item_id") or "").strip():
            await _drop_avito_stub_cards(db, notifier, lead_row)
    except Exception:
        log.exception("Failed to publish lead %s to work chat", lead_row["id"])


async def _update_published_card(
    db: Database,
    notifier: Notifier,
    lead_row: dict[str, Any],
) -> None:
    """Re-render and edit the already-published work-chat lead card.

    Слово владельца 01.12: карточка должна обновляться, когда приходит заметка
    и расчёт — заметка с полями (Имя/Телефон/Страница) и цена сделки приходят
    позже создания сделки, карточка перерендеривается на месте.
    """
    if not notifier.workchat_events_enabled or not notifier.work_chat_id:
        return
    if lead_row.get("deleted_at"):
        return
    msg_id = lead_row.get("workchat_message_id")
    if not msg_id:
        return
    try:
        await notifier.bot.edit_message_text(
            chat_id=int(notifier.work_chat_id),
            message_id=int(msg_id),
            text=_lead_card_text(
                lead_row, emoji="🔔", claimer_name=await _claimer_label(db, lead_row),
            ),
            reply_markup=_lead_card_state_kb(lead_row),
            disable_web_page_preview=True,
        )
        log.info("Updated published lead card %s (amo=%s)",
                 lead_row["id"], lead_row.get("amo_lead_id"))
    except Exception as e:
        if "not modified" in str(e).lower():
            log.debug("Lead card %s unchanged, skip edit", lead_row["id"])
            return
        log.exception("Failed to update published lead card %s", lead_row["id"])


async def _escalate_lead(
    db: Database,
    notifier: Notifier,
    lead_row: dict[str, Any],
) -> None:
    """Notify RP and GD about an unclaimed lead after 15 minutes.

    Обоим уходит одна и та же карточка с двумя кнопками: «Позвонить» и
    «Лид на расчет» (взять себе или передать менеджеру).
    """
    if lead_row.get("deleted_at"):
        return
    card = _lead_card_text(lead_row)
    kb = _lead_card_state_kb(lead_row)

    for role in (Role.RP, Role.GD):
        for u in await db.find_users_by_role(role, limit=10):
            await notifier.safe_send(u.telegram_id, card, reply_markup=kb)

    await db.set_lead_escalated(int(lead_row["id"]))
    log.info("Escalated unclaimed lead %s (amo=%s)", lead_row["id"], lead_row["amo_lead_id"])


async def _claimer_label(db: Database, lead_row: dict[str, Any]) -> str | None:
    """Имя взявшего заявку для карточки (07.12: в карточке видно, кто взял)."""
    claimed_by = lead_row.get("claimed_by")
    if not claimed_by:
        return None
    try:
        u = await db.get_user_optional(int(claimed_by))
    except (TypeError, ValueError):
        return None
    if not u:
        return None
    name = u.full_name or (f"@{u.username}" if u.username else str(claimed_by))
    # 07.12, слово владельца: в карточке только имя — Павел / Сергей / Кирилл
    # (без фамилии и приписки «Инфоперегородки»).
    first = name.split()[0] if name.split() else name
    return first if 2 <= len(first) <= 14 else name


async def _notify_roles_lead(
    db: Database,
    notifier: Notifier,
    lead_row: dict[str, Any],
) -> None:
    """07.12, слово владельца: карточка лида приходит РП и ГД СРАЗУ при
    заявке; вторая-напоминание — через 15 минут, если лид не взят."""
    try:
        fresh = await db.get_lead(int(lead_row["id"]))
        if fresh:
            lead_row = fresh
    except (KeyError, TypeError, ValueError):
        pass
    if (
        lead_row.get("deleted_at")
        or lead_row.get("claimed_by")
        or lead_row.get("roles_notified")
    ):
        return
    card = _lead_card_text(
        lead_row, emoji="🔔", claimer_name=await _claimer_label(db, lead_row),
    )
    kb = _lead_card_state_kb(lead_row)
    for role in (Role.RP, Role.GD):
        for u in await db.find_users_by_role(role, limit=10):
            await notifier.safe_send(u.telegram_id, card, reply_markup=kb)
    await db.mark_lead_roles_notified(int(lead_row["id"]))
    log.info("Lead %s (amo=%s): card sent to RP/GD immediately",
             lead_row["id"], lead_row.get("amo_lead_id"))


async def _sync_claim_from_responsible(
    db: Database,
    lead_row: dict[str, Any],
    prev_resp: int | None,
) -> bool:
    """07.12, слово владельца: смена ответственного в amoCRM = заявка взята
    сотрудником. Бот отмечает заявку взятой — статистика «взято/не взято» и
    напоминание 15 минут показывают верную информацию. Работает ТОЛЬКО при
    смене (у новых заявок ответственный стоит по умолчанию — это не взятие)."""
    try:
        if lead_row.get("deleted_at"):
            return False
        new_resp = lead_row.get("responsible_user_id")
        if not new_resp or prev_resp is None or int(prev_resp) == int(new_resp):
            return False
        if lead_row.get("claimed_by"):
            return False
        mapping = await db.get_setting("amo_resp_to_tg")
        if not mapping:
            return False
        import json as _json
        try:
            m = _json.loads(mapping)
        except (TypeError, ValueError):
            return False
        tg_id = m.get(str(int(new_resp)))
        if not tg_id:
            return False
        ok = await db.claim_lead(int(lead_row["id"]), int(tg_id))
        if ok:
            log.info("Lead %s (amo=%s): claimed via amo responsible %s -> tg %s",
                     lead_row["id"], lead_row.get("amo_lead_id"), new_resp, tg_id)
        return bool(ok)
    except Exception:
        log.exception("Failed to sync claim from amo responsible")
        return False


async def _extract_contact_info(
    amocrm: AmoCRMService,
    lead: dict[str, Any],
) -> tuple[str | None, str | None]:
    """Fetch phone and contact name from amoCRM lead's embedded contacts."""
    contacts = lead.get("_embedded", {}).get("contacts") or []
    if not contacts:
        return None, None
    # prefer main contact
    contact_entry = next((c for c in contacts if c.get("is_main")), contacts[0])
    contact_id = contact_entry.get("id")
    if not contact_id:
        return None, None
    try:
        contact = await amocrm.get_contact(int(contact_id))
        phone = AmoCRMService.extract_phone(contact)
        name = AmoCRMService.extract_contact_name(contact)
        return phone, name
    except Exception:
        log.exception("Failed to fetch contact %s", contact_id)
        return None, None


def _extract_tags(lead: dict[str, Any]) -> str | None:
    """Extract tags from lead as JSON array of names."""
    tags = lead.get("_embedded", {}).get("tags") or []
    if not tags:
        return None
    names = [t.get("name") for t in tags if t.get("name")]
    return json.dumps(names, ensure_ascii=False) if names else None


AMOCRM_SOURCE_FIELD_ID = 1063391  # custom field "Источник"
AMOCRM_AVITO_URL_FIELD_ID = 837671  # custom field "URL объявления" (Авито)


def _extract_avito_item_id(lead: dict[str, Any]) -> str | None:
    """ID объявления Авито из amo-поля «URL объявления» (01.12).

    Пример: https://avito.ru/.../peregorodki_dlya_ofisa_ot_proizvoditelya_2837190768
    → «2837190768». Совпадает с avito_item_id в «Итоге беседы» листа
    «История чатов» — надёжный ключ Авито-лид ↔ строка листа.
    """
    for cf in lead.get("custom_fields_values") or []:
        if cf.get("field_id") != AMOCRM_AVITO_URL_FIELD_ID:
            continue
        for value in cf.get("values") or []:
            url = str(value.get("value") or "")
            match = re.search(r"avito\.ru/.*_(\d+)", url)
            if match:
                return match.group(1)
    return None


def _extract_source(lead: dict[str, Any]) -> str | None:
    """Extract source (Источник) from amoCRM custom field."""
    for cf in lead.get("custom_fields_values") or []:
        if cf.get("field_id") == AMOCRM_SOURCE_FIELD_ID:
            values = cf.get("values") or []
            if values:
                return str(values[0].get("value", ""))
    return None


async def _refresh_lead_note(
    db: Database,
    amocrm: AmoCRMService,
    amo_id: int,
    responsible_user_id: int | None,
) -> bool:
    """Fetch the responsible manager's latest amoCRM note and store it in DB.

    Returns True if the stored note changed (caller may mark the sheet dirty).
    Note enrichment must never break lead sync, so amoCRM errors are swallowed.
    """
    try:
        notes = await amocrm.get_lead_notes(amo_id)
    except Exception:
        log.exception("Failed to fetch notes for lead amo_id=%s", amo_id)
        return False
    text = AmoCRMService.extract_last_note(notes, responsible_user_id)
    if not text:
        return False
    existing = await db.get_lead_by_amo_id(amo_id)
    if existing and (existing.get("last_note") or "") == text:
        return False
    await db.update_lead_note(amo_id, text)
    return True


async def _poll_new_leads(
    db: Database,
    amocrm: AmoCRMService,
    notifier: Notifier,
    last_ts: int,
) -> int:
    """Fetch new leads from amoCRM created after last_ts (unix timestamp).
    Returns the new high-watermark timestamp.
    """
    new_ts = last_ts
    try:
        leads = await amocrm.list_leads(
            limit=50,
            filter_={"created_at": {"from": last_ts}},
            order={"created_at": "asc"},
            with_=["contacts"],
        )
    except Exception:
        log.exception("Failed to poll amoCRM leads")
        return new_ts

    for lead in leads:
        amo_id = int(lead["id"])
        created_at = int(lead.get("created_at", 0))
        if created_at > new_ts:
            new_ts = created_at

        # filter: skip excluded statuses
        status_id = lead.get("status_id")
        if status_id and int(status_id) in EXCLUDED_STATUS_IDS:
            continue

        # skip if already known
        if await db.lead_exists(amo_id):
            continue

        # extract contact info (phone, name) from amoCRM
        phone, contact_name = await _extract_contact_info(amocrm, lead)

        # extract tags and source
        tags_json = _extract_tags(lead)
        source = _extract_source(lead)
        avito_item_id = _extract_avito_item_id(lead)

        # store in DB
        lead_row = await db.create_lead(
            amo_lead_id=amo_id,
            name=lead.get("name"),
            price=lead.get("price"),
            pipeline_id=lead.get("pipeline_id"),
            status_id=status_id,
            responsible_user_id=lead.get("responsible_user_id"),
            phone=phone,
            contact_name=contact_name,
            tags_json=tags_json,
            source=source,
            avito_item_id=avito_item_id,
        )

        # Sheet «Leads» dirty → throttle loop pushes to Google in ≤60s.
        await db.mark_sheet_dirty("leads", True)

        # enrich with the responsible manager's latest amoCRM note (Sheet «Примечание»)
        await _refresh_lead_note(db, amocrm, amo_id, lead.get("responsible_user_id"))

        # publish to work chat only for Неразобранное / лиды от робота
        if status_id and int(status_id) in NOTIFY_STATUS_IDS:
            await _publish_lead(db, notifier, lead_row)
            # 07.12: карточка РП/ГД сразу + напоминание через 15 минут.
            await _notify_roles_lead(db, notifier, lead_row)

        # rate-limit: avoid hitting amoCRM API limits
        await asyncio.sleep(0.25)

    return new_ts


async def _check_escalations(db: Database, notifier: Notifier) -> None:
    """Check for unclaimed leads older than ESCALATION_MINUTES and escalate.

    Only escalates leads with status_id in NOTIFY_STATUS_IDS.
    """
    cutoff = utcnow() - timedelta(minutes=ESCALATION_MINUTES)
    cutoff_iso = to_iso(cutoff)
    leads = await db.list_unescalated_leads(cutoff_iso, status_ids=NOTIFY_STATUS_IDS)
    for lead_row in leads:
        # Болванки Авито-дублей не эскалируются — карточка одна, по настоящему лиду.
        if _is_avito_stub(lead_row) and not lead_row.get("avito_stub_merged"):
            near = await db.list_leads_created_near(str(lead_row.get("created_at")), minutes=15)
            if _has_real_avito_sibling(near, lead_row.get("amo_lead_id")):
                await db.mark_lead_stub_merged(int(lead_row["amo_lead_id"]))
                continue
        await _escalate_lead(db, notifier, lead_row)


async def _republish_missing_cards(
    db: Database,
    notifier: Notifier,
) -> None:
    """Самовосстановление публикации (07.12, слово владельца): если первая
    отправка карточки (вебхук) сорвалась — досылаем карточку не позже такта
    poller'а. К моменту досылки телефон контакта уже в базе — карточка полная."""
    since = to_iso(utcnow() - timedelta(hours=24))
    try:
        rows = await db.list_unpublished_leads(since, NOTIFY_STATUS_IDS)
    except Exception:
        log.exception("Failed to list unpublished leads")
        return
    for lead_row in rows:
        await _publish_lead(db, notifier, lead_row)


async def _sync_lead_statuses(
    db: Database,
    amocrm: AmoCRMService,
    notifier: Notifier,
    last_status_sync_ts: int,
) -> int:
    """Fetch leads updated since last_status_sync_ts, update status_id in DB.

    Returns the new watermark timestamp.
    """
    new_ts = last_status_sync_ts
    page = 1

    while True:
        try:
            leads = await amocrm.list_leads(
                page=page,
                limit=50,
                filter_={"updated_at": {"from": last_status_sync_ts}},
                order={"updated_at": "asc"},
            )
        except Exception:
            log.exception("Failed to fetch leads for status sync (page %d)", page)
            break

        if not leads:
            break

        for lead in leads:
            amo_id = int(lead["id"])
            updated_at = int(lead.get("updated_at", 0))
            if updated_at > new_ts:
                new_ts = updated_at

            remote_status = lead.get("status_id")
            if remote_status is None:
                continue

            local_lead = await db.get_lead_by_amo_id(amo_id)
            if local_lead is None:
                continue
            if local_lead.get("deleted_at"):
                continue
            prev_resp = local_lead.get("responsible_user_id")

            # Update status if changed
            local_status = local_lead.get("status_id")
            changed = False
            if local_status != remote_status:
                if not (local_status and int(local_status) in TERMINAL_STATUS_IDS):
                    await db.update_lead_status(amo_id, int(remote_status))
                    changed = True
                    log.info("Lead %s status updated: %s -> %s", amo_id, local_status, remote_status)

            # Update source if changed
            remote_source = _extract_source(lead)
            local_source = local_lead.get("source")
            if remote_source and remote_source != local_source:
                await db.update_lead_source(amo_id, remote_source)
                changed = True
                log.info("Lead %s source updated: %s -> %s", amo_id, local_source, remote_source)

            # Update price if changed (расчёт Анны Викторовны попадает в карточку,
            # когда amo-цена сделки обновляется — слово владельца 01.12)
            remote_price = lead.get("price")
            if remote_price is not None and remote_price != local_lead.get("price"):
                await db.update_lead_price(amo_id, remote_price)
                changed = True
                log.info("Lead %s price updated: %s -> %s", amo_id, local_lead.get("price"), remote_price)

            # Refresh responsible manager's note for sheet-visible leads. A note
            # add bumps the lead's updated_at, so it surfaces in this updated_at
            # window — this is the path that keeps «Примечание» fresh post-creation.
            eff_status = remote_status if remote_status is not None else local_status
            if eff_status is None or int(eff_status) not in EXCLUDED_STATUS_IDS:
                resp_id = lead.get("responsible_user_id") or local_lead.get("responsible_user_id")
                if await _refresh_lead_note(db, amocrm, amo_id, resp_id):
                    changed = True
                await asyncio.sleep(0.2)

            # 07.12: смена ответственного в amoCRM = заявка взята сотрудником.
            if remote_status is not None and int(remote_status) not in TERMINAL_STATUS_IDS:
                fresh_row = await db.get_lead_by_amo_id(amo_id)
                if fresh_row:
                    if await _sync_claim_from_responsible(db, fresh_row, prev_resp):
                        changed = True

            if changed:
                await db.mark_sheet_dirty("leads", True)
                # Перерендер опубликованной карточки: заметка/статус/источник/цена
                # приходят позже публикации — карточка обновляется на месте.
                fresh = await db.get_lead_by_amo_id(amo_id)
                if fresh:
                    await _update_published_card(db, notifier, fresh)

        if len(leads) < 50:
            break
        page += 1
        await asyncio.sleep(0.5)

    return new_ts


async def lead_poller_loop(
    db: Database,
    amocrm: AmoCRMService,
    notifier: Notifier,
    interval_seconds: int = 300,
) -> None:
    """Background loop: polls amoCRM for new leads and handles escalations.

    Since 2026-05-25 this is a *fallback* for the webhook-driven path
    (handlers/amocrm_leads_webhook.py). Default cadence relaxed 30s → 300s.
    Escalation check still runs each tick and is unaffected by webhook latency.

    Runs every `interval_seconds` seconds.
    Status sync runs every STATUS_SYNC_INTERVAL seconds (~30 min).
    """
    log.info("Lead poller started (interval=%ss, escalation=%smin, status_sync=%ss)",
             interval_seconds, ESCALATION_MINUTES, STATUS_SYNC_INTERVAL)

    # Initialize watermark: start from ~1 hour ago to avoid missing recent leads
    last_ts = int(time.time()) - 3600

    # Try to restore watermark from DB
    saved = await db.get_setting("lead_poller_last_ts")
    if saved:
        try:
            last_ts = int(saved)
        except ValueError:
            pass

    # Initialize status sync watermark
    last_status_ts = int(time.time()) - STATUS_SYNC_INTERVAL
    saved_status = await db.get_setting("lead_status_sync_last_ts")
    if saved_status:
        try:
            last_status_ts = int(saved_status)
        except ValueError:
            pass

    last_status_check = 0.0  # monotonic time of last status sync

    while True:
        try:
            new_ts = await _poll_new_leads(db, amocrm, notifier, last_ts)
            if new_ts > last_ts:
                last_ts = new_ts
                await db.set_setting("lead_poller_last_ts", str(last_ts))

            # 07.12: досылка карточек, чья первая отправка сорвалась (до эскалаций).
            await _republish_missing_cards(db, notifier)

            await _check_escalations(db, notifier)

            # --- История чатов (10-мин кэш): сумма/данные расчёта → карточка ---
            await _sync_lead_history(db, notifier)

            # --- Sync lead statuses every STATUS_SYNC_INTERVAL ---
            now_mono = time.monotonic()
            if now_mono - last_status_check >= STATUS_SYNC_INTERVAL:
                new_status_ts = await _sync_lead_statuses(db, amocrm, notifier, last_status_ts)
                if new_status_ts > last_status_ts:
                    last_status_ts = new_status_ts
                    await db.set_setting("lead_status_sync_last_ts", str(last_status_ts))
                last_status_check = now_mono
                log.info("Lead status sync complete, watermark=%s", last_status_ts)

        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("Lead poller iteration error")

        await asyncio.sleep(interval_seconds)
