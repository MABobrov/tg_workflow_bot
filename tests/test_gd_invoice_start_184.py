"""№184 (owner 04.12.2026): «Счёт в работу» для роли ГД.

ГД со своего экрана «📊 Счета в работе ГД» нажимает отдельную кнопку
«💼 Счёт в работу», выбирает счёт (только «ждёт оплаты» / кредитный, только
со создателем) и проходит визард менеджера InvoiceStartSG. Для него финальная
кнопка — «✅ Подтвердить оплату»; после подтверждения счёт → IN_PROGRESS,
строка уходит в лист, менеджер и РП получают карточку.
"""

from __future__ import annotations

import asyncio
from types import SimpleNamespace

from app.db import Database
from app.enums import InvoiceStatus, Role, TaskStatus, TaskType
from app.handlers import gd as gd_handlers
from app.handlers import manager_new as mgr
from app.states import InvoiceStartSG


class _FakeNotifier:
    def __init__(self) -> None:
        self.sent: list[tuple[int, str]] = []
        self.keyboards: list[tuple[int, object]] = []

    async def safe_send(self, chat_id, text, reply_markup=None):  # noqa: ANN001
        self.sent.append((int(chat_id), str(text)))
        self.keyboards.append((int(chat_id), reply_markup))
        return True


def _callback_datas(markup) -> list[str]:  # noqa: ANN001
    if markup is None:
        return []
    rows = getattr(markup, "inline_keyboard", None) or []
    return [btn.callback_data or "" for row in rows for btn in row]


class _FakeIntegrations:
    def __init__(self) -> None:
        self.status_synced: list[tuple[str, str]] = []
        self.rows_synced: list[int] = []
        self.tasks_synced: list[int] = []

    async def sync_invoice_status(self, invoice_number, status):  # noqa: ANN001
        self.status_synced.append((str(invoice_number), str(status)))

    async def sync_invoice_row(self, invoice_id):  # noqa: ANN001
        self.rows_synced.append(int(invoice_id))

    async def sync_task(self, task, project_code=""):  # noqa: ANN001
        self.tasks_synced.append(int(task["id"]))


class _FakeMessage:
    def __init__(self, chat_id: int = 1) -> None:
        self.chat = SimpleNamespace(id=chat_id, type="private")
        self.answers: list[tuple[str, object]] = []

    async def answer(self, text, reply_markup=None):  # noqa: ANN001
        self.answers.append((str(text), reply_markup))
        return self

    async def edit_reply_markup(self, reply_markup=None):  # noqa: ANN001
        return None

    @property
    def last_text(self) -> str:
        return self.answers[-1][0]


class _FakeCb:
    def __init__(self, data: str, uid: int, message: _FakeMessage | None = None) -> None:
        self.data = data
        self.from_user = SimpleNamespace(id=uid)
        self.message = message or _FakeMessage()
        self.answers: list[str | None] = []

    async def answer(self, text=None, show_alert=False):  # noqa: ANN001
        self.answers.append(text)


class _FakeState:
    def __init__(self, data: dict | None = None) -> None:
        self.data = dict(data or {})
        self.current = None

    async def get_data(self) -> dict:
        return dict(self.data)

    async def update_data(self, **kwargs) -> None:  # noqa: ANN003
        self.data.update(kwargs)

    async def set_state(self, state) -> None:  # noqa: ANN001
        self.current = state

    async def clear(self) -> None:
        self.data.clear()
        self.current = None


def _config() -> SimpleNamespace:
    return SimpleNamespace(
        admin_ids=set(),
        timezone="Europe/Moscow",
        get_role_id=lambda role: None,
        get_role_username=lambda role: None,
    )


async def _mk_db(tmp_path) -> Database:
    db = Database(str(tmp_path / "bot.sqlite3"))
    await db.connect()
    await db.init_schema()
    await db.upsert_user(1, "gd_user", "ГД Тест")
    await db.set_user_role(1, Role.GD)
    await db.upsert_user(2, "rp_user", "РП Тест")
    await db.set_user_role(2, Role.RP)
    await db.upsert_user(3, "mgr_user", "Менеджер Тест")
    await db.set_user_role(3, Role.MANAGER_KV)
    await db.set_setting("default_gd_id", "1")
    await db.set_setting("default_rp_id", "2")
    return db


async def _mk_invoice(db: Database, status: str, *, created_by: int | None = 3) -> int:
    inv_id = await db.create_invoice(
        invoice_number="041226-1",
        project_id=None,
        created_by=created_by or 0,
        creator_role="manager_kv",
        object_address="г. Москва, ул. Тестовая, 1",
        amount=300000.0,
        client_name="ООО Тест",
    )
    await db.update_invoice_status(inv_id, status)
    return inv_id


def _wizard_state(inv: dict) -> dict:
    return {
        "invoice_id": inv["id"],
        "invoice_number": inv["invoice_number"],
        "invoice_data": dict(inv),
        "gd_initiated": True,
        "client_source": "own",
        "receipt_date": "2026-12-04",
        "first_payment_amount": 150000.0,
        "deadline_days": 30,
        "deadline_end_date": "2027-01-03",
        "estimated_glass": 100000.0,
        "estimated_profile": 0,
        "estimated_installation": 40000.0,
        "estimated_loaders": 10000.0,
        "estimated_logistics": 5000.0,
        "attachments": [],
    }


def test_eligible_statuses() -> None:
    assert gd_handlers._gd_invstart_eligible({"status": "pending"})
    assert gd_handlers._gd_invstart_eligible({"status": "credit"})
    assert not gd_handlers._gd_invstart_eligible({"status": "in_progress"})
    assert not gd_handlers._gd_invstart_eligible({"status": "ended"})


def test_pick_sets_gd_flag_and_wizard_state(tmp_path) -> None:
    """ГД выбрал счёт «ждёт оплаты» → визард менеджера, но с флагом ГД."""

    async def scenario():
        db = await _mk_db(tmp_path)
        try:
            inv_id = await _mk_invoice(db, InvoiceStatus.PENDING_PAYMENT)
            cb = _FakeCb(f"gd_invstart:pick:{inv_id}", 1)
            state = _FakeState()
            await gd_handlers.gd_invstart_pick(cb, state, db)
            return state, cb
        finally:
            await db.close()

    state, cb = asyncio.run(scenario())
    assert state.data["gd_initiated"] is True
    assert int(state.data["invoice_id"]) > 0
    assert state.current == InvoiceStartSG.client_source
    assert "Источник клиента" in cb.message.last_text


def test_pick_refuses_in_progress(tmp_path) -> None:
    async def scenario():
        db = await _mk_db(tmp_path)
        try:
            inv_id = await _mk_invoice(db, InvoiceStatus.IN_PROGRESS)
            cb = _FakeCb(f"gd_invstart:pick:{inv_id}", 1)
            state = _FakeState()
            await gd_handlers.gd_invstart_pick(cb, state, db)
            return state, cb
        finally:
            await db.close()

    state, cb = asyncio.run(scenario())
    assert state.current is None
    assert "нельзя" in cb.message.last_text.lower() or "в работу запускаются" in cb.message.last_text


def test_pick_refuses_invoice_without_creator(tmp_path) -> None:
    async def scenario():
        db = await _mk_db(tmp_path)
        try:
            inv_id = await _mk_invoice(db, InvoiceStatus.PENDING_PAYMENT, created_by=None)
            cb = _FakeCb(f"gd_invstart:pick:{inv_id}", 1)
            state = _FakeState()
            await gd_handlers.gd_invstart_pick(cb, state, db)
            return state, cb
        finally:
            await db.close()

    state, cb = asyncio.run(scenario())
    assert state.current is None
    assert "нет создателя" in cb.message.last_text


def test_send_from_gd_sets_task_and_waits_confirm(tmp_path, monkeypatch) -> None:
    """Финальная кнопка ГД = карточка ему же + задача, счёт пока не «в работе»."""

    async def scenario():
        db = await _mk_db(tmp_path)

        async def _noop(*args, **kwargs):  # noqa: ANN001
            return None

        monkeypatch.setattr(mgr, "refresh_recipient_keyboard", _noop)
        try:
            inv_id = await _mk_invoice(db, InvoiceStatus.PENDING_PAYMENT)
            inv = await db.get_invoice(inv_id)
            notifier = _FakeNotifier()
            cb = _FakeCb("inv_start:send", 1)
            state = _FakeState(_wizard_state(inv))
            await mgr.invoice_start_send(
                cb, state, db, _config(), notifier, _FakeIntegrations(),
            )
            fresh = await db.get_invoice(inv_id)
            tasks = await db.search_tasks_by_payload(
                field="invoice_id", value=str(inv_id),
                type_filter=[TaskType.GD_TASK], limit=20,
            )
            return inv_id, fresh, tasks, notifier, state, cb
        finally:
            await db.close()

    inv_id, fresh, tasks, notifier, state, cb = asyncio.run(scenario())

    assert str(fresh["status"]) == InvoiceStatus.PENDING_PAYMENT
    assert float(fresh["estimated_glass"]) == 100000.0
    assert fresh["client_source"] == "own"
    assert len(tasks) == 1
    assert tasks[0]["status"] == TaskStatus.OPEN
    assert "manager_invoice_start" in (tasks[0].get("payload_json") or "")
    gd_texts = [t for chat_id, t in notifier.sent if chat_id == 1]
    rp_texts = [t for chat_id, t in notifier.sent if chat_id == 2]
    gd_callbacks = [d for chat_id, m in notifier.keyboards if chat_id == 1 for d in _callback_datas(m)]
    assert gd_texts and "Счёт в работу" in gd_texts[0]
    assert f"invstart_confirm:{inv_id}" in gd_callbacks
    assert rp_texts and "ждёт подтверждения ГД" in rp_texts[0]
    assert state.current is None
    assert "Подтвердить оплату" in cb.message.last_text


def test_gd_confirm_completes_invoice(tmp_path, monkeypatch) -> None:
    """После нажатия «Подтвердить оплату» счёт в работе, задача закрыта, менеджер уведомлён."""

    async def scenario():
        db = await _mk_db(tmp_path)

        async def _noop(*args, **kwargs):  # noqa: ANN001
            return None

        monkeypatch.setattr(mgr, "refresh_recipient_keyboard", _noop)
        try:
            inv_id = await _mk_invoice(db, InvoiceStatus.PENDING_PAYMENT)
            inv = await db.get_invoice(inv_id)
            notifier = _FakeNotifier()
            integrations = _FakeIntegrations()
            await mgr.invoice_start_send(
                _FakeCb("inv_start:send", 1), _FakeState(_wizard_state(inv)),
                db, _config(), notifier, integrations,
            )
            notifier.sent.clear()

            await mgr.invoice_start_confirm(
                _FakeCb(f"invstart_confirm:{inv_id}", 1), db, _config(), notifier, integrations,
            )
            fresh = await db.get_invoice(inv_id)
            tasks = await db.search_tasks_by_payload(
                field="invoice_id", value=str(inv_id),
                type_filter=[TaskType.GD_TASK], limit=20,
            )
            return fresh, tasks, notifier, integrations
        finally:
            await db.close()

    fresh, tasks, notifier, integrations = asyncio.run(scenario())

    assert str(fresh["status"]) == InvoiceStatus.IN_PROGRESS
    assert tasks and tasks[0]["status"] == TaskStatus.DONE
    assert ("041226-1", InvoiceStatus.IN_PROGRESS) in integrations.status_synced
    assert notifier.sent, "менеджер и РП должны получить карточку"
    assert any(chat_id == 3 for chat_id, _ in notifier.sent)
    assert any(chat_id == 2 for chat_id, _ in notifier.sent)
