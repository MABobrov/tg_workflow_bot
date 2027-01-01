# Лист «экспортОРГ объекты» (owner 20.11): бот выгружает из БД данные
# материнских счетов для Орг.Объектов — металл/стекло (суммы + даты оплат),
# заказы, монтаж, грузчики/логистика. Дочерние счета (РП/поставщики)
# не выгружаются.
from __future__ import annotations

import asyncio
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.db import Database
from app.integrations.sheets import INVOICES_HEADER, GoogleSheetsService, SheetsConfig
from app.services.sheets_sync import _export_org_objects, refresh_org_export

MGR_TG_ID = 700_333


class _StubSheets:
    def __init__(self) -> None:
        self.rows: list[list[Any]] = []

    async def upsert_org_export(self, rows: list[list[Any]]) -> int:
        self.rows = rows
        return len(rows)


async def _mk_db(tmp_path) -> Database:
    db = Database(str(tmp_path / "bot.sqlite3"))
    await db.connect()
    await db.init_schema()
    await db.upsert_user(MGR_TG_ID, "mgr_npn", "Менеджер НПН")
    await db.set_user_role(MGR_TG_ID, "manager_npn")
    return db


def test_org_export_metal_glass_rows(tmp_path) -> None:
    """Материнский счёт с металл- и стеклоплатежами → одна строка с суммами
    и датами оплат; дочерние счета в выгрузку не попадают."""
    async def scenario() -> None:
        db = await _mk_db(tmp_path)
        try:
            inv_id = await db.create_invoice(
                invoice_number="27020-1НПН",
                project_id=None,
                created_by=MGR_TG_ID,
                creator_role="manager_npn",
                amount=300_000.0,
                object_address="Москва, Ленина 1",
            )
            await db.update_invoice(
                inv_id,
                client_name="ООО Ромашка",
                receipt_date="2026-11-10",
                estimated_loaders=5_000.0,
                estimated_logistics=7_000.0,
                metal_order_status="ordered",
                glass_order_status="blank_sent",
                montazh_assigned_at="2026-11-15T10:00:00",
            )
            child_id = await db.create_invoice(
                invoice_number="РП-1",
                project_id=None,
                created_by=MGR_TG_ID,
                creator_role="manager_npn",
                amount=50_000.0,
            )
            await db.update_invoice(child_id, parent_invoice_id=inv_id)

            await db.create_supplier_payment(
                parent_invoice_id=inv_id, amount=80_000.0,
                material_type="metal", supplier="Завод",
                created_by=MGR_TG_ID, payment_date="12.11.2026",
            )
            await db.create_supplier_payment(
                parent_invoice_id=inv_id, amount=40_000.0,
                material_type="profile",
                created_by=MGR_TG_ID, payment_date=None,  # fallback на created_at
            )
            await db.create_supplier_payment(
                parent_invoice_id=inv_id, amount=120_000.0,
                material_type="glass", supplier="Стекло",
                created_by=MGR_TG_ID, payment_date="14.11.2026",
            )

            parent = await db.get_invoice(inv_id)
            sheets = _StubSheets()
            count = await _export_org_objects(db, sheets, [(parent, "@mgr", None)])
            assert count == 1, count
            assert len(sheets.rows) == 1, sheets.rows
            row = sheets.rows[0]
            # A №счёта, B контрагент, C адрес, D дата, E сумма
            assert row[0] == "27020-1НПН", row
            assert row[1] == "ООО Ромашка", row
            assert row[2] == "Москва, Ленина 1", row
            assert row[3] == "2026-11-10", row
            assert abs(row[4] - 300_000.0) < 0.01, row
            # H металл = 80 000 + 40 000; I дата первой оплаты с payment_date
            assert abs(row[7] - 120_000.0) < 0.01, row
            assert row[8] == "2026-11-12", row
            # L стекло = 120 000; M дата
            assert abs(row[11] - 120_000.0) < 0.01, row
            assert row[12] == "2026-11-14", row
            # J/N статусы заказов, P монтаж назначен
            assert row[9] == "ordered", row
            assert row[13] == "blank_sent", row
            assert row[15] == "2026-11-15", row
            # K «Готовность металл» (owner 23.11): оплата 2026-11-12 (чт)
            # + 4 рабочих дня (пт 13, пн 16, вт 17, ср 18) = 2026-11-18;
            # O «Готовность стекло» — бот считает как K (owner 01.12, ea8132d):
            # оплата 2026-11-14 (сб) + 4 раб. дня (пн 16, вт 17, ср 18, чт 19)
            assert row[10] == "2026-11-18", row
            assert row[14] == "2026-11-19", row
        finally:
            await db.close()
    asyncio.run(scenario())


def test_org_export_skips_children_and_empty_dates(tmp_path) -> None:
    """Счёт без платежей → суммы/даты пустые (не 0-даты); дочерний счёт
    отфильтровывается ещё до выгрузки."""
    async def scenario() -> None:
        db = await _mk_db(tmp_path)
        try:
            inv_id = await db.create_invoice(
                invoice_number="27021-1НПН",
                project_id=None,
                created_by=MGR_TG_ID,
                creator_role="manager_npn",
                amount=100_000.0,
            )
            parent = await db.get_invoice(inv_id)
            child_id = await db.create_invoice(
                invoice_number="РП-2", project_id=None,
                created_by=MGR_TG_ID, creator_role="manager_npn", amount=1.0,
            )
            await db.update_invoice(child_id, parent_invoice_id=inv_id)
            child = await db.get_invoice(child_id)
            sheets = _StubSheets()
            count = await _export_org_objects(db, sheets, [(parent, "", None), (child, "", None)])
            assert count == 1, count
            row = sheets.rows[0]
            assert row[7] == "" and row[8] == "", row      # металл пусто
            assert row[11] == "" and row[12] == "", row    # стекло пусто
            assert row[15] == "", row                      # монтаж не назначен
        finally:
            await db.close()
    asyncio.run(scenario())


INST_TG_ID = 1072734744


class _CountingStubSheets(_StubSheets):
    def __init__(self) -> None:
        super().__init__()
        self.calls = 0

    async def upsert_org_export(self, rows: list[list[Any]]) -> int:
        self.calls += 1
        return await super().upsert_org_export(rows)


def test_refresh_org_export_puts_montazh_days(tmp_path) -> None:
    """Слово владельца 08.12.2026: немедленное обновление выгрузки после выбора
    дней — дни монтажа и монтажник попадают в строку счёта без полного синка."""
    async def scenario() -> None:
        db = await _mk_db(tmp_path)
        try:
            await db.upsert_user(INST_TG_ID, "Bykanov", "Игорь Быканов")
            await db.set_user_role(INST_TG_ID, "installer")
            inv_id = await db.create_invoice(
                invoice_number="26923-1КВ",
                project_id=None,
                created_by=MGR_TG_ID,
                creator_role="manager_npn",
                amount=999_000.0,
                object_address="Москва, 1-я Тверская-Ямская 2",
            )
            await db.update_invoice(inv_id, assigned_to=INST_TG_ID)
            await db.set_montazh_days(inv_id, ["2026-12-11"])

            sheets = _CountingStubSheets()
            count = await refresh_org_export(db, sheets)
            assert count == 1, count
            row = sheets.rows[0]
            assert row[0] == "26923-1КВ", row
            assert row[16] == "@Bykanov", row       # Q монтажник
            assert row[25] == "11.12.2026", row     # Z дни монтажа
        finally:
            await db.close()
    asyncio.run(scenario())


def test_refresh_org_export_never_wipes_sheet_on_empty_db(tmp_path) -> None:
    """Пустая база не должна стирать лист: перезапись пустым списком — это чистка."""
    async def scenario() -> None:
        db = await _mk_db(tmp_path)
        try:
            sheets = _CountingStubSheets()
            count = await refresh_org_export(db, sheets)
            assert count == 0, count
            assert sheets.calls == 0, sheets.calls
        finally:
            await db.close()
    asyncio.run(scenario())


def test_invoices_eu_ex_and_op_bridge_columns() -> None:
    """Слово владельца 01.01.2027: расчётные данные ЛК пишутся в Invoices EU–EX,
    «Импорт ОП» читает их из CH–CK (формула-мост по номеру счёта)."""
    header = INVOICES_HEADER
    assert len(header) == 155, len(header)
    assert header[150] == "Серия профиля"
    assert header[151] == "Цвет профиля"
    assert header[152] == "Тип стекла"
    assert header[153] == "Площадь м²"
    assert header[154] == "Тип перегородки"

    svc = GoogleSheetsService(
        SheetsConfig(
            enabled=False,
            spreadsheet_id="test-sheet",
            projects_tab="Projects",
            tasks_tab="Tasks",
        )
    )
    cells = svc._invoice_cells(
        {
            "invoice_number": "261231-1САБ",
            "profile_series": "OFFICE Standart",
            "profile_color": "RAL 9006",
            "glass_type": "5мм Сырое",
            "area_m2": 12.5,
            "partition_type": "Каркасная",
        },
        "САБ", None, row=2, is_new=True,
    )
    assert cells[150] == "OFFICE Standart", cells[150]
    assert cells[151] == "RAL 9006", cells[151]
    assert cells[152] == "5мм Сырое", cells[152]
    assert cells[153] == 12.5, cells[153]
    assert cells[154] == "Каркасная", cells[154]

    letters = GoogleSheetsService.op_column_letters()
    assert letters["profile_series"] == "CH", letters["profile_series"]
    assert letters["profile_color"] == "CI", letters["profile_color"]
    assert letters["glass_type"] == "CJ", letters["glass_type"]
    assert letters["area_m2"] == "CK", letters["area_m2"]
    assert letters["partition_type"] == "CL", letters["partition_type"]

    row = [""] * 90
    row[4] = "261231-1САБ"
    row[85] = "OFFICE Standart"
    row[86] = "RAL 9006"
    row[87] = "5мм Сырое"
    row[88] = "12.5"
    row[89] = "Каркасная"
    parsed = svc._parse_op_row(row)
    assert parsed is not None
    assert parsed["profile_series"] == "OFFICE Standart", parsed
    assert parsed["profile_color"] == "RAL 9006", parsed
    assert parsed["glass_type"] == "5мм Сырое", parsed
    assert abs(float(parsed["area_m2"]) - 12.5) < 0.01, parsed
    assert parsed["partition_type"] == "Каркасная", parsed
