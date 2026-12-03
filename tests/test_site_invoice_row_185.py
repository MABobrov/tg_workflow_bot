from __future__ import annotations

import asyncio
from types import SimpleNamespace

from app.db import Database
from app.enums import InvoiceStatus, Role, TaskStatus, TaskType
from app.services import sheet_commands


class _FakeNotifier:
    def __init__(self) -> None:
        self.sent: list[tuple[int, str]] = []

    async def safe_send(self, chat_id, text, reply_markup=None):  # noqa: ANN001
        self.sent.append((int(chat_id), str(text)))
        return True


def _config() -> SimpleNamespace:
    return SimpleNamespace(
        admin_ids=set(),
        timezone="Europe/Moscow",
        get_role_id=lambda role: None,
        get_role_username=lambda role: None,
    )


def _row(**overrides) -> dict:
    row = {
        "invoice_number": "SITE-185",
        "traffic_source": "Сайт",
        "client_name": "ООО Тест",
        "object_address": "г. Москва, ул. Тестовая, 1",
        "amount": 100000.0,
        "client_source": "own",
    }
    row.update(overrides)
    return row


def test_site_row_gets_pending_payment_status(tmp_path) -> None:
    """Строка из кабинета сайта ждёт подтверждения ГД, а не «в работе»."""

    async def scenario() -> str:
        db = Database(str(tmp_path / "bot.sqlite3"))
        await db.connect()
        try:
            await db.init_schema()
            inv_id = await db.import_invoice_from_sheet(_row())
            inv = await db.get_invoice(inv_id)
            return str(inv["status"])
        finally:
            await db.close()

    assert asyncio.run(scenario()) == InvoiceStatus.PENDING_PAYMENT


def test_non_site_row_keeps_old_status(tmp_path) -> None:
    """Строки из других источников сохраняют прежнее поведение."""

    async def scenario() -> str:
        db = Database(str(tmp_path / "bot.sqlite3"))
        await db.connect()
        try:
            await db.init_schema()
            inv_id = await db.import_invoice_from_sheet(_row(traffic_source="Др."))
            inv = await db.get_invoice(inv_id)
            return str(inv["status"])
        finally:
            await db.close()

    assert asyncio.run(scenario()) == InvoiceStatus.IN_PROGRESS


def test_credit_site_row_stays_credit(tmp_path) -> None:
    async def scenario() -> str:
        db = Database(str(tmp_path / "bot.sqlite3"))
        await db.connect()
        try:
            await db.init_schema()
            inv_id = await db.import_invoice_from_sheet(_row(is_credit=1))
            inv = await db.get_invoice(inv_id)
            return str(inv["status"])
        finally:
            await db.close()

    assert asyncio.run(scenario()) == InvoiceStatus.CREDIT


def test_existing_invoice_status_not_rolled_back(tmp_path) -> None:
    """Повторный импорт не откатывает счёт из «в работе» назад в ожидание."""

    async def scenario() -> str:
        db = Database(str(tmp_path / "bot.sqlite3"))
        await db.connect()
        try:
            await db.init_schema()
            inv_id = await db.import_invoice_from_sheet(_row())
            await db.update_invoice_status(inv_id, InvoiceStatus.IN_PROGRESS)
            await db.import_invoice_from_sheet(_row())
            inv = await db.get_invoice(inv_id)
            return str(inv["status"])
        finally:
            await db.close()

    assert asyncio.run(scenario()) == InvoiceStatus.IN_PROGRESS


def test_site_row_creates_gd_task_once(tmp_path, monkeypatch) -> None:
    """Строка сайта даёт ГД задачу «Счёт в работу» и повторно её не плодит."""

    async def scenario():
        db = Database(str(tmp_path / "bot.sqlite3"))
        await db.connect()

        async def _noop(*args, **kwargs):  # noqa: ANN001
            return None

        monkeypatch.setattr(sheet_commands, "refresh_recipient_keyboard", _noop)
        try:
            await db.init_schema()
            await db.upsert_user(1, "gd_user", "GD User")
            await db.set_user_role(1, Role.GD)
            await db.upsert_user(2, "rp_user", "RP User")
            await db.set_user_role(2, Role.RP)
            await db.set_setting("default_gd_id", "1")
            await db.set_setting("default_rp_id", "2")

            notifier = _FakeNotifier()
            config = _config()
            inv_id = await db.import_invoice_from_sheet(_row())

            await sheet_commands._site_row_notify_gd(
                row_data=_row(),
                invoice_id=inv_id,
                is_new=True,
                db=db,
                integrations=object(),
                notifier=notifier,
                config=config,
            )
            first_sends = len(notifier.sent)

            await sheet_commands._site_row_notify_gd(
                row_data=_row(),
                invoice_id=inv_id,
                is_new=True,
                db=db,
                integrations=object(),
                notifier=notifier,
                config=config,
            )
            second_sends = len(notifier.sent)

            tasks = await db.search_tasks_by_payload(
                field="invoice_id",
                value=str(inv_id),
                type_filter=[TaskType.GD_TASK],
                limit=20,
            )
            open_tasks = [
                t for t in tasks
                if t.get("status") in {TaskStatus.OPEN, TaskStatus.IN_PROGRESS}
            ]
            gd_texts = [text for chat_id, text in notifier.sent if chat_id == 1]
            return inv_id, first_sends, second_sends, open_tasks, gd_texts
        finally:
            await db.close()

    inv_id, first_sends, second_sends, open_tasks, gd_texts = asyncio.run(scenario())

    assert first_sends == 2  # ГД + РП
    assert second_sends == 2  # второй задачи и второго письма нет
    assert len(open_tasks) == 1
    assert "Счёт в работу" in gd_texts[0]
    assert "Сайт (кабинет сотрудника)" in gd_texts[0]


def test_import_row_with_autoclose_notifies_gd(tmp_path, monkeypatch) -> None:
    """Импорт строки (ночной путь) сам поднимает задачу ГД."""

    async def scenario():
        db = Database(str(tmp_path / "bot.sqlite3"))
        await db.connect()

        async def _noop(*args, **kwargs):  # noqa: ANN001
            return None

        monkeypatch.setattr(sheet_commands, "refresh_recipient_keyboard", _noop)
        try:
            await db.init_schema()
            await db.upsert_user(1, "gd_user", "GD User")
            await db.set_user_role(1, Role.GD)
            await db.upsert_user(2, "rp_user", "RP User")
            await db.set_user_role(2, Role.RP)
            await db.set_setting("default_gd_id", "1")
            await db.set_setting("default_rp_id", "2")

            notifier = _FakeNotifier()
            result = await sheet_commands.import_op_row_with_autoclose(
                _row(),
                db=db,
                integrations=object(),
                notifier=notifier,
                config=_config(),
            )
            tasks = await db.search_tasks_by_payload(
                field="invoice_id",
                value=str(result["invoice_id"]),
                type_filter=[TaskType.GD_TASK],
                limit=20,
            )
            return result, tasks
        finally:
            await db.close()

    result, tasks = asyncio.run(scenario())

    assert result["imported"] is True
    assert len(tasks) == 1
