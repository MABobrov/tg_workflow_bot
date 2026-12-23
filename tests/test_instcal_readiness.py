"""№347: детектор готовности металл/стекло — карточка Игорю «Материалы готовы».

Сценарии (слово владельца 30.11): проверка при синхронизации (авто 9:00 +
ручная кнопка любой роли); появление/изменение дат → карточка с «Отложить»
и «Внести дату монтажа»; дедуп — раз в сутки, пока дни монтажа не внесены;
дни внесены → не дёргаем; даты сняты → сброс состояния.

Слово владельца 08.12.2026: после выбора дней монтажа карточка помечается
«✅ Выполнено» и теряет кнопки. Для этого бот запоминает, где лежит карточка
(«chat_id:message_id»), а подтверждение календаря её закрывает.
"""

from __future__ import annotations

from datetime import date, timedelta
from types import SimpleNamespace

import pytest

from app.handlers.installer_new import _close_readiness_cards
from app.services.instcal_readiness import check_instcal_readiness


class FakeBot:
    """Дублёр бота: на отправку отдаёт message_id, как настоящий Telegram."""

    def __init__(self, sent):
        self.sent = sent
        self._next_id = 100

    async def send_message(self, chat_id, text, reply_markup=None, disable_web_page_preview=True):
        self.sent.append((chat_id, text))
        self._next_id += 1
        return SimpleNamespace(message_id=self._next_id)


class FakeNotifier:
    def __init__(self):
        self.sent: list[tuple[int, str]] = []
        self.bot = FakeBot(self.sent)


class FakeFailBot(FakeBot):
    """Дублёр бота, у которого Telegram недоступен."""

    async def send_message(self, chat_id, text, reply_markup=None, disable_web_page_preview=True):
        raise RuntimeError("Host unreachable")


class FakeFailNotifier(FakeNotifier):
    def __init__(self):
        self.sent: list[tuple[int, str]] = []
        self.bot = FakeFailBot(self.sent)


class FakeDB:
    def __init__(self, invoices, users, montazh_days=None):
        self.invoices = invoices
        self.users = users
        self.montazh_days = montazh_days or {}
        self.readiness_states: dict[int, tuple[str, str, str]] = {}
        self.readiness_cards: dict[int, list[str]] = {}

    async def list_invoices(self, limit=50, **kwargs):
        return self.invoices

    async def list_users(self, limit=1000):
        return self.users

    async def get_montazh_days(self, invoice_id):
        return self.montazh_days.get(invoice_id, [])

    async def set_readiness_state(self, invoice_id, metal, glass, notified_day):
        self.readiness_states[invoice_id] = (metal, glass, notified_day)

    async def add_readiness_card_msg(self, invoice_id, ref):
        self.readiness_cards.setdefault(invoice_id, []).append(ref)


class FakeSheets:
    def __init__(self, dates_by_num):
        self.dates_by_num = dates_by_num

    async def read_op_material_dates(self, num):
        return self.dates_by_num.get(num, ("", ""))


def _hub(dates_by_num):
    return SimpleNamespace(sheets=FakeSheets(dates_by_num))


def _inv(**over):
    base = {
        "id": 77,
        "invoice_number": "26923-1КВ",
        "address": "Москва, ул. Долгорудная",
        "montazh_stage": "in_work",
        "parent_invoice_id": None,
        "readiness_metal": "",
        "readiness_glass": "",
        "readiness_notified_day": "",
        "readiness_card_msg": "1072734744:99",
    }
    base.update(over)
    return base


def _igor():
    return [SimpleNamespace(telegram_id=1072734744, role="installer", is_active=1)]


@pytest.mark.asyncio
async def test_new_metal_date_sends_card():
    db = FakeDB([_inv()], _igor())
    notifier = FakeNotifier()
    hub = _hub({"26923-1КВ": ("2026-12-05", "")})
    await check_instcal_readiness(db, notifier, hub)
    assert len(notifier.sent) == 1
    uid, text = notifier.sent[0]
    assert uid == 1072734744
    assert "26923-1КВ" in text
    assert "05.12.2026" in text
    assert db.readiness_states[77][0] == "2026-12-05"


@pytest.mark.asyncio
async def test_card_message_id_saved_for_closing():
    """Карточку надо будет пометить выполненной — значит, помним, где она лежит."""
    db = FakeDB([_inv()], _igor())
    notifier = FakeNotifier()
    hub = _hub({"26923-1КВ": ("2026-12-05", "")})
    await check_instcal_readiness(db, notifier, hub)
    assert db.readiness_cards[77] == ["1072734744:101"]


@pytest.mark.asyncio
async def test_failed_send_does_not_mark_notified_today():
    """Недоставленная карточка не должна считаться отправленной сегодня."""
    db = FakeDB([_inv()], _igor())
    notifier = FakeFailNotifier()
    hub = _hub({"26923-1КВ": ("2026-12-05", "")})
    sent = await check_instcal_readiness(db, notifier, hub)
    assert sent == []
    assert db.readiness_states[77] == ("2026-12-05", "", "")
    assert db.readiness_cards == {}

    ok = FakeNotifier()
    sent = await check_instcal_readiness(db, ok, hub)
    assert sent == ["26923-1КВ"]
    assert db.readiness_states[77][2] == date.today().isoformat()


@pytest.mark.asyncio
async def test_dedup_same_day_no_resend():
    today = date.today().isoformat()
    db = FakeDB(
        [_inv(readiness_metal="2026-12-05", readiness_notified_day=today)],
        _igor(),
    )
    notifier = FakeNotifier()
    hub = _hub({"26923-1КВ": ("2026-12-05", "")})
    await check_instcal_readiness(db, notifier, hub)
    assert notifier.sent == []


@pytest.mark.asyncio
async def test_undelivered_marked_today_is_retried():
    """След старого сбоя: день помечен, id карточки пуст → повторяем, не ждём завтра."""
    today = date.today().isoformat()
    db = FakeDB(
        [_inv(readiness_metal="2026-12-04", readiness_notified_day=today, readiness_card_msg="")],
        _igor(),
    )
    notifier = FakeNotifier()
    hub = _hub({"26923-1КВ": ("2026-12-04", "")})
    sent = await check_instcal_readiness(db, notifier, hub)
    assert sent == ["26923-1КВ"]
    assert len(notifier.sent) == 1


@pytest.mark.asyncio
async def test_resend_next_day_until_days_set():
    yesterday = (date.today() - timedelta(days=1)).isoformat()
    db = FakeDB(
        [_inv(readiness_metal="2026-12-05", readiness_notified_day=yesterday)],
        _igor(),
    )
    notifier = FakeNotifier()
    hub = _hub({"26923-1КВ": ("2026-12-05", "")})
    await check_instcal_readiness(db, notifier, hub)
    assert len(notifier.sent) == 1  # напоминание «назавтра»


@pytest.mark.asyncio
async def test_no_send_when_montazh_days_set():
    db = FakeDB(
        [_inv(readiness_metal="2026-12-05")],
        _igor(),
        montazh_days={77: ["2026-12-10"]},
    )
    notifier = FakeNotifier()
    hub = _hub({"26923-1КВ": ("2026-12-05", "")})
    await check_instcal_readiness(db, notifier, hub)
    assert notifier.sent == []


@pytest.mark.asyncio
async def test_changed_date_sends_again():
    today = date.today().isoformat()
    db = FakeDB(
        [_inv(readiness_metal="2026-12-05", readiness_notified_day=today)],
        _igor(),
    )
    notifier = FakeNotifier()
    hub = _hub({"26923-1КВ": ("2026-12-07", "")})
    await check_instcal_readiness(db, notifier, hub)
    assert len(notifier.sent) == 1
    assert db.readiness_states[77][0] == "2026-12-07"


@pytest.mark.asyncio
async def test_dates_removed_resets_state():
    db = FakeDB(
        [_inv(readiness_metal="2026-12-05", readiness_notified_day="2026-11-29")],
        _igor(),
    )
    notifier = FakeNotifier()
    hub = _hub({"26923-1КВ": ("", "")})
    await check_instcal_readiness(db, notifier, hub)
    assert notifier.sent == []
    assert db.readiness_states[77] == ("", "", "")


@pytest.mark.asyncio
async def test_force_sends_same_day_again():
    """Слово владельца 08.12.2026: свежие карточки можно отправить принудительно."""
    today = date.today().isoformat()
    db = FakeDB(
        [_inv(readiness_metal="2026-12-05", readiness_notified_day=today)],
        _igor(),
    )
    notifier = FakeNotifier()
    hub = _hub({"26923-1КВ": ("2026-12-05", "")})
    sent = await check_instcal_readiness(db, notifier, hub, force=True)
    assert len(notifier.sent) == 1
    assert sent == ["26923-1КВ"]
    # новая карточка тоже запоминается — её закроет подтверждение дней
    assert db.readiness_cards[77] == ["1072734744:101"]


@pytest.mark.asyncio
async def test_force_still_skips_when_days_set():
    """Даже принудительно не дёргаем счёт, где дни монтажа уже выбраны."""
    today = date.today().isoformat()
    db = FakeDB(
        [_inv(readiness_metal="2026-12-05", readiness_notified_day=today)],
        _igor(),
        montazh_days={77: ["2026-12-10"]},
    )
    notifier = FakeNotifier()
    hub = _hub({"26923-1КВ": ("2026-12-05", "")})
    sent = await check_instcal_readiness(db, notifier, hub, force=True)
    assert notifier.sent == []
    assert sent == []


@pytest.mark.asyncio
async def test_no_force_returns_empty_when_deduped():
    today = date.today().isoformat()
    db = FakeDB(
        [_inv(readiness_metal="2026-12-05", readiness_notified_day=today)],
        _igor(),
    )
    notifier = FakeNotifier()
    hub = _hub({"26923-1КВ": ("2026-12-05", "")})
    sent = await check_instcal_readiness(db, notifier, hub)
    assert sent == []


class FakeEditBot:
    """Дублёр бота для правки сообщений: пишет, что именно исправлено."""

    def __init__(self, fail=False):
        self.edited: list[tuple[int, int, str]] = []
        self.fail = fail

    async def edit_message_text(self, chat_id, message_id, text):
        if self.fail:
            raise RuntimeError("message is not modified")
        self.edited.append((chat_id, message_id, text))


class FakeCloseDB:
    def __init__(self, refs):
        self.refs = dict(refs)
        self.cleared: list[int] = []

    async def get_readiness_card_msgs(self, invoice_id):
        return list(self.refs.get(invoice_id, []))

    async def clear_readiness_card_msgs(self, invoice_id):
        self.cleared.append(invoice_id)
        self.refs[invoice_id] = []


def _objs():
    return [{"id": 77, "invoice_number": "26923-1КВ", "address": "Москва, ул. Долгорудная"}]


@pytest.mark.asyncio
async def test_confirm_marks_card_done_and_drops_buttons():
    db = FakeCloseDB({77: ["1072734744:555"]})
    bot = FakeEditBot()
    notifier = SimpleNamespace(bot=bot)
    await _close_readiness_cards(db, notifier, _objs(), {"2026-12-11": [77]})
    assert len(bot.edited) == 1
    chat_id, msg_id, text = bot.edited[0]
    assert (chat_id, msg_id) == (1072734744, 555)
    assert "Выполнено" in text
    assert "11.12.2026" in text
    assert "26923-1КВ" in text
    assert db.cleared == [77]


@pytest.mark.asyncio
async def test_confirm_closes_every_card_of_invoice():
    """Промежуточные карточки (в т.ч. «Отложено») тоже закрываются."""
    db = FakeCloseDB({77: ["1072734744:555", "1072734744:600"]})
    bot = FakeEditBot()
    await _close_readiness_cards(db, SimpleNamespace(bot=bot), _objs(), {"2026-12-11": [77]})
    assert [m for _, m, _ in bot.edited] == [555, 600]
    assert db.cleared == [77]


@pytest.mark.asyncio
async def test_confirm_survives_broken_card():
    """Сбой пометки не отменяет уже записанные дни и не роняет подтверждение."""
    db = FakeCloseDB({77: ["1072734744:555"]})
    await _close_readiness_cards(
        db, SimpleNamespace(bot=FakeEditBot(fail=True)), _objs(), {"2026-12-11": [77]},
    )
    assert db.cleared == [77]
