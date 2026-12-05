from __future__ import annotations

import asyncio
from datetime import datetime
from types import SimpleNamespace

from aiogram.exceptions import TelegramBadRequest

from app.db import Database
from app.enums import InvoiceStatus, Role
from app.handlers.tasks import _safe_edit_task_markup
from app.handlers.common import _can_delete_task_entries, _menu_context
from app.integrations.sheets import GoogleSheetsService, SheetsConfig
from app.keyboards import main_menu
from app.services.daily_sync import _MSK, _send_deadline_notifications
from app.services.menu_context import build_main_menu_for_user


class _FakeCell:
    def __init__(self, row: int) -> None:
        self.row = row


class _FakeWorksheet:
    def __init__(self, row: int = 2, first_col_values: list[str] | None = None) -> None:
        self.row = row
        self.batch_data: list[dict[str, object]] = []
        self.update_calls: list[tuple[list[list[object]], str]] = []
        self.col_values_calls = 0
        self.first_col_values = first_col_values or []

    def find(self, value: str, in_column: int | None = None) -> _FakeCell:
        return _FakeCell(self.row)

    def update(
        self,
        values: list[list[object]],
        range_name: str,
        value_input_option: str | None = None,
    ) -> None:
        self.update_calls.append((values, range_name))

    def col_values(self, col: int) -> list[str]:
        self.col_values_calls += 1
        return list(self.first_col_values)

    def batch_update(
        self,
        batch_data: list[dict[str, object]],
        value_input_option: str | None = None,
    ) -> None:
        self.batch_data = batch_data


def _sheets_service() -> GoogleSheetsService:
    return GoogleSheetsService(
        SheetsConfig(
            enabled=True,
            spreadsheet_id="test-sheet",
            projects_tab="Projects",
            tasks_tab="Tasks",
        )
    )


def _expand_row_batch_updates(batch_data: list[dict[str, object]]) -> dict[str, object]:
    cells: dict[str, object] = {}
    for item in batch_data:
        range_name = str(item["range"])
        values = item["values"][0]
        start, _, end = range_name.partition(":")
        if not end:
            cells[start] = values[0]
            continue

        start_col = "".join(ch for ch in start if ch.isalpha())
        end_col = "".join(ch for ch in end if ch.isalpha())
        row_num = "".join(ch for ch in start if ch.isdigit())

        def col_to_idx(col: str) -> int:
            idx = 0
            for ch in col:
                idx = idx * 26 + (ord(ch) - 64)
            return idx - 1

        for offset, value in enumerate(values):
            col_idx = col_to_idx(start_col) + offset
            if col_idx > col_to_idx(end_col):
                break
            cells[f"{GoogleSheetsService._col_letter(col_idx)}{row_num}"] = value
    return cells


def test_parse_op_row_from_webhook_keeps_blank_cells_for_authoritative_sync() -> None:
    service = _sheets_service()

    parsed = service.parse_op_row_from_webhook(["", "", "", "", "A-100"])

    assert parsed is not None
    assert parsed["invoice_number"] == "A-100"
    # Пустая ячейка НЕ кладёт ключ (фикс 27.07: пустое не стирает значения в БД)
    assert parsed.get("client_name") is None
    assert parsed.get("receipt_date") is None
    assert parsed.get("amount") is None
    assert parsed.get("outstanding_debt") is None


def test_upsert_invoice_sync_writes_sheet_dates_and_clears_empty_cells(monkeypatch) -> None:
    service = _sheets_service()
    fake_ws = _FakeWorksheet(row=2, first_col_values=["№", "A-100"])
    monkeypatch.setattr(service, "_get_or_create_ws", lambda title, header: fake_ws)

    service.upsert_invoice_sync(
        {
            "id": 12,
            "invoice_number": "A-100",
            "client_name": None,
            "receipt_date": "2026-03-05",
            "actual_completion_date": "2026-03-10",
            "first_payment_amount": None,
            "created_at": "2026-03-01T10:00:00+00:00",
            "updated_at": "2026-03-02T10:00:00+00:00",
        }
    )

    updates = _expand_row_batch_updates(fake_ws.batch_data)
    assert updates["E2"] == ""
    assert updates["K2"] == "=DATE(2026;3;5)"
    assert updates["N2"] == "=DATE(2026;3;10)"
    assert updates["P2"] == ""


def test_read_op_sheet_sync_silently_skips_missing_source_sheet(caplog) -> None:
    service = _sheets_service()

    with caplog.at_level("WARNING"):
        result = service.read_op_sheet_sync()

    assert result == []
    assert not caplog.records


def test_upsert_tasks_bulk_reuses_cached_first_column(monkeypatch) -> None:
    service = _sheets_service()
    fake_ws = _FakeWorksheet(first_col_values=["ID задачи"])
    monkeypatch.setattr(service, "_get_or_create_ws", lambda title, header: fake_ws)

    first_batch = [
        (
            {
                "id": 1,
                "type": "issue",
                "status": "open",
                "created_at": "2026-03-01T10:00:00+00:00",
                "updated_at": "2026-03-01T10:00:00+00:00",
            },
            "",
        ),
        (
            {
                "id": 2,
                "type": "issue",
                "status": "open",
                "created_at": "2026-03-01T10:00:00+00:00",
                "updated_at": "2026-03-01T10:00:00+00:00",
            },
            "",
        ),
    ]
    second_batch = [
        (
            {
                "id": 1,
                "type": "issue",
                "status": "done",
                "created_at": "2026-03-01T10:00:00+00:00",
                "updated_at": "2026-03-02T10:00:00+00:00",
            },
            "",
        )
    ]

    assert service.upsert_tasks_bulk_sync(first_batch) == 2
    assert service.upsert_tasks_bulk_sync(second_batch) == 1
    assert fake_ws.col_values_calls == 1
    assert len(fake_ws.batch_data) == 1


def test_menu_context_includes_gd_supplier_payment_badge(tmp_path) -> None:
    async def scenario() -> None:
        db = Database(str(tmp_path / "bot.sqlite3"))
        await db.connect()
        try:
            await db.init_schema()
            await db.upsert_user(1, "gd_user", "GD User")
            await db.set_user_role(1, Role.GD)

            invoice_id = await db.create_invoice(
                invoice_number="GD-1",
                project_id=None,
                created_by=1,
                creator_role=Role.GD,
            )
            await db.set_invoice_zp_status(invoice_id, "requested")

            ctx = await _menu_context(db, 1, Role.GD)
        finally:
            await db.close()

        assert ctx["gd_supplier_pay_unread"] == 1

    asyncio.run(scenario())


def test_menu_context_includes_gd_supplier_payment_badge_for_td(tmp_path) -> None:
    async def scenario() -> None:
        db = Database(str(tmp_path / "bot.sqlite3"))
        await db.connect()
        try:
            await db.init_schema()
            await db.upsert_user(1, "td_user", "TD User")
            await db.set_user_role(1, Role.TD)

            invoice_id = await db.create_invoice(
                invoice_number="TD-1",
                project_id=None,
                created_by=1,
                creator_role=Role.TD,
            )
            await db.set_invoice_zp_status(invoice_id, "requested")

            ctx = await _menu_context(db, 1, Role.TD)
        finally:
            await db.close()

        assert ctx["gd_supplier_pay_unread"] == 1

    asyncio.run(scenario())


def test_build_main_menu_for_user_uses_shared_badge_context(tmp_path) -> None:
    async def scenario() -> None:
        db = Database(str(tmp_path / "bot.sqlite3"))
        await db.connect()
        try:
            await db.init_schema()
            await db.upsert_user(1, "gd_user", "GD User")
            await db.set_user_role(1, Role.GD)

            invoice_id = await db.create_invoice(
                invoice_number="GD-2",
                project_id=None,
                created_by=1,
                creator_role=Role.GD,
            )
            await db.set_invoice_zp_status(invoice_id, "requested")

            keyboard = await build_main_menu_for_user(
                db,
                SimpleNamespace(admin_ids=set()),
                1,
                Role.GD,
            )
        finally:
            await db.close()

        labels = [button.text for row in keyboard.keyboard for button in row]
        assert "💸 Оплата поставщику 🔴1" in labels

    asyncio.run(scenario())


def test_can_delete_task_entries_allows_gd_td_and_rp() -> None:
    assert _can_delete_task_entries(Role.GD) is True
    assert _can_delete_task_entries(Role.TD) is True
    assert _can_delete_task_entries(Role.RP) is True
    assert _can_delete_task_entries(Role.MANAGER) is False


def _menu_labels(role: str) -> list[str]:
    keyboard = main_menu(role)
    return [button.text for row in keyboard.keyboard for button in row]


def test_main_menu_role_matrix_has_only_role_specific_buttons() -> None:
    expected = {
        Role.GD: [
            "📥 Входящие для ГД", "Счета на Оплату", "📊 Сводка дня", "💸 Оплата поставщику",
            "Чат с РП", "Бухгалтерия", "Монтажная гр.", "Отд.Продаж",
            "🔍 Поиск счёта", "Замеры", "📊 Счета в работе ГД", "❌ Отмена", "📂 Ещё",
        ],
        # ТД — своя раскладка (revert 7f7f4f6, owner 16.11: раскладку не менять)
        Role.TD: [
            "📥 Входящие для ГД", "Счета на Оплату", "🏁 Счёт END", "💸 Оплата поставщику",
            "Чат с РП", "Бухгалтерия", "Монтажная гр.", "Отд.Продаж",
            "📊 Счета в работе ГД", "Замеры", "Синхронизация данных", "🔍 Поиск счёта",
            "❌ Отмена", "📂 Ещё",
        ],
        Role.MANAGER: [
            "Задачи / Лид в проект", "Проверить КП / Счет", "Счет в Работу", "Счет End",
            "Замеры", "Бухгалтерия (Док./ЭДО)", "Монтажная группа", "Чат с РП",
            "Мои Счета", "Еще", "⏰ Напомнить", "Синхронизация данных", "Отмена",
        ],
        Role.MANAGER_KV: [
            "Задачи / Лид в проект", "Проверить КП / Счет", "Счет в Работу", "Счет End",
            "Замеры", "Бухгалтерия (Док./ЭДО)", "Монтажная группа", "Чат с РП",
            "Мои Счета", "Еще", "⏰ Напомнить", "Синхронизация данных", "Отмена",
        ],
        Role.MANAGER_KIA: [
            "Задачи / Лид в проект", "Проверить КП / Счет", "Счет в Работу", "Счет End",
            "Замеры", "Бухгалтерия (Док./ЭДО)", "Монтажная группа", "Чат с РП",
            "Мои Счета", "Еще", "⏰ Напомнить", "Синхронизация данных", "Отмена",
        ],
        Role.MANAGER_NPN: [
            "📋 РП", "✅ Менеджер НПН", "Задачи / Лид в проект", "Проверить КП / Счет",
            "Счет в Работу", "Счет End", "Замеры", "Бухгалтерия (Док./ЭДО)",
            "Монтажная группа", "Чат с РП", "Мои Счета", "Еще",
            "⏰ Напомнить", "Синхронизация данных", "Отмена",
        ],
        Role.RP: [
            "✅ РП", "👤 Менеджер НПН", "📥 Входящие для РП", "Проверка КП / Выставление Счета",
            "Чат с ГД", "Счета в Работе", "Счета на оплату", "Менеджер 1 (КВ)",
            "Менеджер 2 (КИА)", "Бухгалтерия (УПД)", "Монтажники", "Счет закрыт",
            "Лид на расчет", "📞 Связь с ГД", "📂 Еще", "⏰ Напомнить", "❌ Отмена",
        ],
        Role.ACCOUNTING: [
            "📥 Входящие задачи", "📊 Счета в работе", "🔍 Поиск счёта", "🏁 Закрытые Счета",
            "🔄 Синхронизация данных", "🚨 Срочно ГД", "📋 Все задачи", "❌ Отмена", "📚 Справка",
        ],
        Role.INSTALLER: [
            "📥 Входящие задачи", "🔨 В Работу", "📦 Заказ материалов", "📦 Заказ доп.материалов",
            "🏁 Монтаж завершён", "📐 Размеры ОК", "📌 Мои объекты", "🗓 Мой календарь",
            "📝 Отчёт за день", "💰 Запрос ЗП", "📞 Связь с ГД", "🔄 Синхронизация данных",
            "📋 Все задачи", "❌ Отмена", "📚 Справка",
        ],
        Role.ZAMERY: [
            "📋 Заявка на замер", "📋 Мои замеры", "📅 График замеров", "💰 Оплата замеров",
            "🚨 Срочно ГД", "🔄 Синхронизация данных", "📋 Все задачи", "📚 Справка",
            "⬅️ Назад в главное меню",
        ],
        Role.DRIVER: [
            "📥 Входящие задачи", "✅ Доставка выполнена", "📂 Ещё действия",
            "📚 Справка", "🔄 Обновить меню", "❌ Отмена",
        ],
        Role.LOADER: [
            "📥 Входящие задачи", "📂 Ещё действия", "📚 Справка", "🔄 Обновить меню", "❌ Отмена",
        ],
        Role.TINTER: [
            "📥 Входящие задачи", "✅ Тонировка выполнена", "📂 Ещё действия",
            "📚 Справка", "🔄 Обновить меню", "❌ Отмена",
        ],
    }

    for role, labels in expected.items():
        assert _menu_labels(role) == labels


class _FakeTaskMessage:
    def __init__(self, exc: Exception | None = None) -> None:
        self.exc = exc
        self.calls: list[object | None] = []

    async def edit_reply_markup(self, reply_markup: object | None = None) -> None:
        self.calls.append(reply_markup)
        if self.exc:
            raise self.exc


class _FakeNotifier:
    def __init__(self, results: dict[int, bool] | None = None) -> None:
        self.results = results or {}
        self.calls: list[tuple[int, str]] = []

    async def safe_send(
        self,
        chat_id: int,
        text: str,
        reply_markup: object | None = None,
    ) -> bool:
        self.calls.append((chat_id, text))
        return self.results.get(chat_id, True)


def test_safe_edit_task_markup_clears_inline_keyboard() -> None:
    async def scenario() -> None:
        message = _FakeTaskMessage()

        await _safe_edit_task_markup(message, reply_markup=None)

        assert message.calls == [None]

    asyncio.run(scenario())


def test_send_deadline_notifications_counts_only_successful_sends(tmp_path) -> None:
    async def scenario() -> None:
        db = Database(str(tmp_path / "bot.sqlite3"))
        await db.connect()
        try:
            await db.init_schema()
            today = datetime.now(_MSK).date()
            invoice_id = await db.create_invoice(
                invoice_number="DL-TODAY",
                project_id=None,
                created_by=1,
                creator_role=Role.MANAGER_KV,
            )
            await db.update_invoice(
                invoice_id,
                status=InvoiceStatus.IN_PROGRESS,
                deadline_end_date=today.isoformat(),
                object_address="Москва",
            )

            # ГД (admin_ids) дедлайн-пуши не получает — у него sync-карточка;
            # менеджер (created_by=1) — единственный получатель
            notifier = _FakeNotifier({1: True})
            sent = await _send_deadline_notifications(
                db,
                notifier,
                SimpleNamespace(admin_ids={99}),
            )
        finally:
            await db.close()

        assert sent == 1
        assert sorted(chat_id for chat_id, _text in notifier.calls) == [1]

    asyncio.run(scenario())


def test_safe_edit_task_markup_ignores_expected_bad_request() -> None:
    async def scenario() -> None:
        message = _FakeTaskMessage(
            TelegramBadRequest(method="editMessageReplyMarkup", message="message is not modified")
        )

        await _safe_edit_task_markup(message, reply_markup=None)

        assert message.calls == [None]

    asyncio.run(scenario())


def test_upsert_invoice_from_op_uses_common_sheet_import_logic(tmp_path) -> None:
    async def scenario() -> None:
        db = Database(str(tmp_path / "bot.sqlite3"))
        await db.connect()
        try:
            await db.init_schema()

            invoice_id, is_new = await db.upsert_invoice_from_op(
                {
                    "invoice_number": "КВ-99",
                    "actual_completion_date": "2026-03-05",
                    "outstanding_debt": 0.0,
                }
            )
            first = await db.get_invoice(invoice_id)

            updated_id, updated_is_new = await db.upsert_invoice_from_op(
                {
                    "invoice_number": "КВ-99",
                    "actual_completion_date": "2026-03-05",
                    "outstanding_debt": 150.0,
                }
            )
            second = await db.get_invoice(invoice_id)
        finally:
            await db.close()

        assert is_new is True
        assert updated_is_new is False
        assert updated_id == invoice_id
        assert first is not None
        assert second is not None
        assert first["creator_role"] == Role.MANAGER_KV
        # «Счёт End»/«Оплачен» по импорту ОП автоматически НЕ ставятся (half-state
        # фикс): фактическая дата/долг не меняют статус, его ставит менеджер явно
        assert first["status"] == InvoiceStatus.IN_PROGRESS
        assert second["status"] == InvoiceStatus.IN_PROGRESS

    asyncio.run(scenario())


def test_assign_invoices_by_marker_updates_creator_role(tmp_path) -> None:
    async def scenario() -> None:
        db = Database(str(tmp_path / "bot.sqlite3"))
        await db.connect()
        try:
            await db.init_schema()
            invoice_id = await db.create_invoice(
                invoice_number="КИА-42",
                project_id=None,
                created_by=10,
                creator_role=Role.MANAGER_NPN,
            )

            updated = await db.assign_invoices_by_marker({"КИА": 777})
            invoice = await db.get_invoice(invoice_id)
        finally:
            await db.close()

        assert updated == 1
        assert invoice is not None
        assert invoice["created_by"] == 777
        assert invoice["creator_role"] == Role.MANAGER_KIA

    asyncio.run(scenario())
