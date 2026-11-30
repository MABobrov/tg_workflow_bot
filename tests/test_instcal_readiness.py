"""№347: детектор готовности металл/стекло — карточка Игорю «Материалы готовы».

Сценарии (слово владельца 30.11): проверка при синхронизации (авто 9:00 +
ручная кнопка любой роли); появление/изменение дат → карточка с «Отложить»
и «Внести дату монтажа»; дедуп — раз в сутки, пока дни монтажа не внесены;
дни внесены → не дёргаем; даты сняты → сброс состояния.
"""

from __future__ import annotations

from datetime import date, timedelta
from types import SimpleNamespace

import pytest

from app.services.instcal_readiness import check_instcal_readiness


class FakeDB:
    def __init__(self, invoices, users, montazh_days=None):
        self.invoices = invoices
        self.users = users
        self.montazh_days = montazh_days or {}
        self.readiness_states: dict[int, tuple[str, str, str]] = {}

    async def list_invoices(self, limit=50, **kwargs):
        return self.invoices

    async def list_users(self, limit=1000):
        return self.users

    async def get_montazh_days(self, invoice_id):
        return self.montazh_days.get(invoice_id, [])

    async def set_readiness_state(self, invoice_id, metal, glass, notified_day):
        self.readiness_states[invoice_id] = (metal, glass, notified_day)


class FakeNotifier:
    def __init__(self):
        self.sent: list[tuple[int, str]] = []

    async def safe_send(self, uid, text, reply_markup=None):
        self.sent.append((uid, text))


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
    assert "2026-12-05" in text
    assert db.readiness_states[77][0] == "2026-12-05"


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
