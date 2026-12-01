"""Карточка лида из «Истории чатов» (owner 01.12, вечер):

- Авито-лид без source/тегов распознаётся по ID объявления (amo «URL объявления»)
  и больше не помечается «Лид с Сайта»;
- сумма и данные расчёта берутся из листа «История чатов» (ключи: amo-сделка R,
  avito_item_id в «Итоге беседы» J); у лидов с форм без расчёта суммы нет;
- листовая сумма/данные сохраняются в БД (update_lead_estimate) и показываются
  в карточке.
"""

import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.db import Database
from app.services.lead_poller import (
    _build_history_index,
    _extract_avito_item_id,
    _is_avito,
    _lead_card_text,
    _lead_card_title,
    _match_history_entry,
    _parse_history_sum,
)


def test_extract_avito_item_id_from_listing_url() -> None:
    lead = {
        "custom_fields_values": [
            {
                "field_id": 837671,
                "values": [{"value": "https://avito.ru/moskva/remont_i_stroitelstvo/peregorodki_dlya_ofisa_ot_proizvoditelya_2837190768"}],
            },
        ],
    }
    assert _extract_avito_item_id(lead) == "2837190768"


def test_extract_avito_item_id_none_for_site_lead() -> None:
    assert _extract_avito_item_id({"custom_fields_values": []}) is None
    assert _extract_avito_item_id({}) is None


def test_is_avito_by_item_id_without_source_or_tags() -> None:
    """Сделка Авито от бота Анны: source/теги пустые — но есть ID объявления."""
    lead_data = {"source": None, "tags_json": None, "avito_item_id": "2837190768"}
    assert _is_avito(lead_data) is True
    assert _lead_card_title(lead_data) == "Лид с Авито"


def test_is_avito_still_false_for_site_lead() -> None:
    lead_data = {"source": None, "tags_json": None, "avito_item_id": None}
    assert _is_avito(lead_data) is False
    # Слово владельца 01.12: форма сайта подписывается в шапке, строки «Источник» в теле нет.
    assert _lead_card_title(lead_data) == "Лид с Сайта — Финальный шаг"
    lead_calc = {"source": None, "tags_json": None, "avito_item_id": None,
                 "last_note": "Новая заявка с сайта\nUTM: lead_source=calculator"}
    assert _lead_card_title(lead_calc) == "Лид с Сайта — Калькулятор"


def test_parse_history_sum() -> None:
    summary = (
        "AI-бот: первичная квалификация; Канал: site; Предварительный расчёт перегородки:; "
        "статус: ready; ориентировочная сумма: 238 000 ₽"
    )
    assert _parse_history_sum(summary) == 238000.0
    assert _parse_history_sum("Канал: site") is None
    assert _parse_history_sum("") is None


def _history_rows() -> list[list[str]]:
    # Разметка 01.12 (разнос по столбцам): Q Система, R amo сделка,
    # дальше блок «Перегородка 1 — размеры/дверей/доп. секций/повороты»
    # и опции Стекло/Тонировка/Этаж/Лифт/RAL.
    return [
        ["№", "Дата", "Время", "Абонент", "Телефон", "Канал", "Сообщений клиента",
         "Сообщений бота", "Последнее сообщение", "Итог беседы", "КП отправлено, шт",
         "КП скачано, шт", "Сообщения Анны", "Сообщения посетителя", "ID беседы",
         "Ошибки", "Система", "amo сделка",
         "Перегородка 1 — размеры", "Перегородка 1 — дверей", "Перегородка 1 — доп. секций",
         "Перегородка 1 — повороты",
         "Стекло", "Тонировка", "Этаж", "Лифт", "RAL"],
        ["312", "01.12.2026", "17:45", "Федор", "", "Авито", "1", "1", "01.12.2026 17:45",
         "AI-бот: первичная квалификация; Канал: avito; Собранные поля: avito_item_id: 2837190768; avito_client_seed_sent: True",
         "0", "0", "Добрый день…", "[Системное сообщение]", "8085cb93", "Ошибки нет",
         "", "", "", "", "", "", "", "", "", "", ""],
        ["311", "01.12.2026", "11:35", "", "", "Сайт", "3", "6", "01.12.2026 11:37",
         "AI-бот: первичная квалификация; Канал: site; ориентировочная сумма: 238 000 ₽; ID расчёта: 3013ec28",
         "3", "1", "Добрый утро…", "Здравствуйте", "497fa30d", "Ошибок нет",
         "каркасная", "26243293", "9000×2600 мм", "1", "0", "нет",
         "5мм", "Плёнка (Полосы)", "3", "нет", "9006"],
    ]


def test_build_history_index_matches_amo_and_avito_keys() -> None:
    idx = _build_history_index(_history_rows())
    # сайт: ключ — amo-сделка (R)
    entry = idx.by_amo_id.get("26243293")
    assert entry is not None
    assert entry.channel == "Сайт"
    assert entry.estimate_sum == 238000.0
    assert "система: каркасная" in entry.estimate_data
    assert "перегородка 1: 9000×2600 мм, дверей 1, доп. секций 0, повороты: нет" in entry.estimate_data
    assert "стекло: 5мм" in entry.estimate_data
    assert "тонировка: Плёнка (Полосы)" in entry.estimate_data
    assert "этаж: 3" in entry.estimate_data
    assert "RAL: 9006" in entry.estimate_data
    # авито: ключ — avito_item_id из «Итога беседы» (J)
    entry = idx.by_avito_item.get("2837190768")
    assert entry is not None
    assert entry.channel == "Авито"
    assert entry.estimate_sum is None  # расчёта ещё нет — суммы нет
    assert entry.estimate_data == ""


def test_match_history_entry_for_both_leads() -> None:
    idx = _build_history_index(_history_rows())
    avito_lead = {"amo_lead_id": 26248125, "avito_item_id": "2837190768"}
    assert _match_history_entry(idx, avito_lead).channel == "Авито"
    site_lead = {"amo_lead_id": 26243293, "avito_item_id": None}
    assert _match_history_entry(idx, site_lead).channel == "Сайт"
    unknown = {"amo_lead_id": 999, "avito_item_id": None}
    assert _match_history_entry(idx, unknown) is None
    assert _match_history_entry(None, avito_lead) is None


def test_card_shows_estimate_sum_and_data_no_sum_for_plain_form() -> None:
    """Слово владельца: сумма — только из расчёта; формы без расчёта — без суммы."""
    with_calc = {
        "name": "Сделка #1", "contact_name": "Клиент", "source": "Сайт",
        "price": 0, "estimate_sum": 238000.0,
        "estimate_data": "система: каркасная; перегородка 1: 9000×2600 мм, дверей 1",
        "created_at": "2026-12-01T08:35:00+00:00",
    }
    text = _lead_card_text(with_calc)
    assert "238 000 ₽" in text, text
    assert "Расчёт" in text and "каркасная" in text, text

    plain_form = {
        "name": "Сайт: Сергей м: перегородки", "contact_name": "Сергей м",
        "source": "Сайт", "tags_json": '["Сайт"]', "price": 0,
        "estimate_sum": None, "estimate_data": None,
        "created_at": "2026-12-01T09:35:00+00:00",
        "last_note": "Имя: Сергей м\nТелефон: +7 926 662-51-06\nlead_source=exit_intent",
    }
    text = _lead_card_text(plain_form)
    assert "Бюджет" not in text, text
    assert "Расчёт" not in text, text


async def _mk_db(tmp_path) -> Database:
    db = Database(str(tmp_path / "bot.sqlite3"))
    await db.connect()
    await db.init_schema()
    return db


def test_update_lead_estimate_persists_and_rendates(tmp_path) -> None:
    async def scenario() -> None:
        db = await _mk_db(tmp_path)
        row = await db.create_lead(
            amo_lead_id=26248125, name="Перегородки для офиса от производителя",
            price=0, pipeline_id=1, status_id=58140186, responsible_user_id=0,
            contact_name="Федор", avito_item_id="2837190768",
        )
        assert _lead_card_title(row) == "Лид с Авито"
        assert "Бюджет" not in _lead_card_text(row)

        # расчёт Анны дошёл до листа → сумма и данные в БД → карточка показывает
        changed = await db.update_lead_estimate(26248125, 238000.0, "система: каркасная")
        assert changed is True
        changed_again = await db.update_lead_estimate(26248125, 238000.0, "система: каркасная")
        assert changed_again is False

        fresh = await db.get_lead_by_amo_id(26248125)
        text = _lead_card_text(fresh)
        assert "Лид с Авито" in text, text
        assert "238 000 ₽" in text, text
        assert "каркасная" in text, text
        await db.close()

    asyncio.run(scenario())


def test_list_recent_published_leads(tmp_path) -> None:
    async def scenario() -> None:
        db = await _mk_db(tmp_path)
        published = await db.create_lead(
            amo_lead_id=1, name="a", price=0, pipeline_id=1,
            status_id=58140186, responsible_user_id=0,
        )
        await db.create_lead(
            amo_lead_id=2, name="b", price=0, pipeline_id=1,
            status_id=58140186, responsible_user_id=0,
        )
        await db.set_lead_workchat_msg(int(published["id"]), 777)
        rows = await db.list_recent_published_leads(days=10)
        assert [int(r["amo_lead_id"]) for r in rows] == [1]
        await db.close()

    asyncio.run(scenario())


def test_is_avito_stub() -> None:
    from app.services.lead_poller import _is_avito_stub
    stub = {"name": "Сделка #26248127", "contact_name": "Клиент",
            "avito_item_id": None, "source": None, "tags_json": None, "last_note": None}
    assert _is_avito_stub(stub) is True
    real = {"name": "Перегородки для офиса от производителя", "contact_name": "Федор",
            "avito_item_id": "2837190768", "source": None, "tags_json": None, "last_note": None}
    assert _is_avito_stub(real) is False
    site_seed = {"name": "Сделка #26243293", "contact_name": "Клиент",
                 "avito_item_id": None, "source": None, "tags_json": None,
                 "last_note": "Имя: Сергей\nlead_source=calculator"}
    assert _is_avito_stub(site_seed) is False


class _FakeBot:
    def __init__(self) -> None:
        self.sent: list[str] = []
        self.deleted: list[int] = []

    async def send_message(self, chat_id, text, reply_markup=None, disable_web_page_preview=None):
        from types import SimpleNamespace
        self.sent.append(text)
        return SimpleNamespace(message_id=555 + len(self.sent))

    async def delete_message(self, chat_id, message_id):
        self.deleted.append(int(message_id))


def _fake_notifier() -> "SimpleNamespace":
    import os
    from types import SimpleNamespace
    os.environ.setdefault("BOT_TOKEN", "123:TEST")
    return SimpleNamespace(workchat_events_enabled=True, work_chat_id=100, bot=_FakeBot())


async def _set_created_at(db, amo_id: int, iso: str) -> None:
    await db.conn.execute(
        "UPDATE leads SET created_at = ? WHERE amo_lead_id = ?", (iso, amo_id),
    )
    await db.conn.commit()


def test_avito_stub_card_merged_into_real_lead_card(tmp_path) -> None:
    """Одна карточка на Авито-заявку: болванка «Сделка #N» сливается с настоящим лидом.

    Порядок «болванка опубликована раньше настоящего» — карточка болванки
    удаляется из чата, болванка помечается слитой.
    """
    from app.services.lead_poller import _publish_lead

    async def scenario() -> None:
        db = await _mk_db(tmp_path)
        notifier = _fake_notifier()
        stub = await db.create_lead(
            amo_lead_id=26248127, name="Сделка #26248127", price=0,
            pipeline_id=6906910, status_id=58140186, responsible_user_id=0,
            contact_name="Клиент",
        )
        await _set_created_at(db, 26248127, "2026-12-01T14:45:14+00:00")

        # болванка приходит первой — настоящего лида ещё нет, карточка уходит
        stub_fresh = await db.get_lead_by_amo_id(26248127)
        await _publish_lead(db, notifier, stub_fresh)
        assert len(notifier.bot.sent) == 1
        stub_row = await db.get_lead_by_amo_id(26248127)
        assert stub_row["workchat_message_id"] is not None

        real = await db.create_lead(
            amo_lead_id=26248125, name="Перегородки для офиса от производителя",
            price=0, pipeline_id=6906910, status_id=58140186,
            responsible_user_id=0, contact_name="Федор", avito_item_id="2837190768",
        )
        await _set_created_at(db, 26248125, "2026-12-01T14:45:12+00:00")

        # настоящий лид публикуется → карточка болванки удаляется, остаётся одна
        real_fresh = await db.get_lead_by_amo_id(26248125)
        await _publish_lead(db, notifier, real_fresh)
        assert len(notifier.bot.sent) == 2
        assert "Лид с Авито" in notifier.bot.sent[1]
        assert notifier.bot.deleted == [int(stub_row["workchat_message_id"])]
        merged = await db.get_lead_by_amo_id(26248127)
        assert merged["avito_stub_merged"] == 1
        assert merged["workchat_message_id"] is None
        await db.close()

    asyncio.run(scenario())


def test_avito_stub_card_skipped_when_real_lead_known(tmp_path) -> None:
    """Порядок «настоящий лид уже в базе» — карточка болванки не публикуется вовсе."""
    from app.services.lead_poller import _publish_lead

    async def scenario() -> None:
        db = await _mk_db(tmp_path)
        notifier = _fake_notifier()
        real = await db.create_lead(
            amo_lead_id=26248125, name="Перегородки для офиса от производителя",
            price=0, pipeline_id=6906910, status_id=58140186,
            responsible_user_id=0, contact_name="Федор", avito_item_id="2837190768",
        )
        await _set_created_at(db, 26248125, "2026-12-01T14:45:12+00:00")
        await _publish_lead(db, notifier, real)

        stub = await db.create_lead(
            amo_lead_id=26248127, name="Сделка #26248127", price=0,
            pipeline_id=6906910, status_id=58140186, responsible_user_id=0,
            contact_name="Клиент",
        )
        await _set_created_at(db, 26248127, "2026-12-01T14:45:14+00:00")
        stub_fresh = await db.get_lead_by_amo_id(26248127)
        await _publish_lead(db, notifier, stub_fresh)

        assert len(notifier.bot.sent) == 1  # только настоящий лид
        merged = await db.get_lead_by_amo_id(26248127)
        assert merged["avito_stub_merged"] == 1
        assert merged["workchat_message_id"] is None
        await db.close()

    asyncio.run(scenario())
