"""№417 (owner 01.12): карточка лида обновляется, когда приходит заметка и
расчёт — _update_published_card перерендеривает опубликованное сообщение;
Бюджет показывается и для лидов сайта (расчёт Анны Викторовны), не только Авито."""

import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.db import Database
from app.services.lead_poller import (
    _lead_card_text,
    _parse_site_note,
    _update_published_card,
)


class _FakeBot:
    def __init__(self) -> None:
        self.edits: list[dict] = []

    async def edit_message_text(self, **kwargs) -> None:
        self.edits.append(kwargs)


class _FakeNotifier:
    def __init__(self, bot: _FakeBot) -> None:
        self.bot = bot
        self.work_chat_id = 100
        self.workchat_events_enabled = True


async def _mk_db(tmp_path) -> Database:
    db = Database(str(tmp_path / "bot.sqlite3"))
    await db.connect()
    await db.init_schema()
    return db


def test_site_lead_budget_in_card() -> None:
    """Бюджет в карточке для лида сайта, когда цена сделки появилась (расчёт)."""

    async def scenario() -> None:
        lead = {
            "name": "Сделка #1",
            "contact_name": "Клиент",
            "source": "Сайт",
            "tags_json": None,
            "price": 238000,
            "created_at": "2026-12-01T08:35:00+00:00",
            "last_note": "Имя: Сергей\nТелефон: +7 999 123-45-67\nСтраница: /contacts\nlead_source=calculator",
        }
        text = _lead_card_text(lead)
        assert "238 000 ₽" in text, text
        assert "Сергей" in text, text
        assert "/contacts" in text, text
        assert "Калькулятор" in text, text

    asyncio.run(scenario())


def test_update_published_card_edits_message(tmp_path) -> None:
    """Заметка пришла после публикации → опубликованная карточка перерендерена
    (edit_message_text с прежней клавиатурой и новым текстом)."""

    async def scenario() -> None:
        db = await _mk_db(tmp_path)
        row = await db.create_lead(
            amo_lead_id=1, name="Сделка #1", price=0, pipeline_id=1,
            status_id=62065726, responsible_user_id=0, source="Сайт",
        )
        # карточка не опубликована — править нечего
        bot = _FakeBot()
        notifier = _FakeNotifier(bot)
        await _update_published_card(db, notifier, row)
        assert bot.edits == []

        # публикация + заметка с полями пришла позже
        await db.set_lead_workchat_msg(int(row["id"]), 555)
        await db.update_lead_note(1, "Имя: Сергей\nТелефон: +7 999 123-45-67\nСтраница: /statsionarnye-peregorodki")
        fresh = await db.get_lead_by_amo_id(1)
        await _update_published_card(db, notifier, fresh)
        assert len(bot.edits) == 1, bot.edits
        edit = bot.edits[0]
        assert edit["chat_id"] == 100
        assert edit["message_id"] == 555
        assert "Сергей" in edit["text"], edit["text"]
        assert "/statsionarnye-peregorodki" in edit["text"], edit["text"]
        assert edit["reply_markup"] is not None
        await db.close()

    asyncio.run(scenario())


def test_sync_price_updates_card_data(tmp_path) -> None:
    """Расчёт: amo-цена обновилась → БД цена обновилась → карточка показывает сумму."""

    async def scenario() -> None:
        db = await _mk_db(tmp_path)
        row = await db.create_lead(
            amo_lead_id=2, name="Сделка #2", price=0, pipeline_id=1,
            status_id=62065726, responsible_user_id=0, source="Сайт",
        )
        assert "0 ₽" not in _lead_card_text(row)
        await db.update_lead_price(2, 238000)
        fresh = await db.get_lead_by_amo_id(2)
        assert "238 000 ₽" in _lead_card_text(fresh)
        await db.close()

    asyncio.run(scenario())
