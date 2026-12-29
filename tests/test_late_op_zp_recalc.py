# Повторный перерасчёт ЗП РП и менеджера по факту после поздних данных ОП
# (owner 29.12.2026): если счёт уже закрыт, а ОП/ручная правка меняет
# факт-поля (материалы, монтаж, налоги, логистика и т.п.), rp_zp_fact и
# mgr_zp_fact должны пересчитаться, а не остаться от даты закрытия.
from __future__ import annotations

import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.db import Database

RP_TG_ID = 700_111
MGR_TG_ID = 700_222


async def _mk_db(tmp_path) -> Database:
    db = Database(str(tmp_path / "bot.sqlite3"))
    await db.connect()
    await db.init_schema()
    await db.upsert_user(RP_TG_ID, "rp_pavel", "Павел РП")
    await db.set_user_role(RP_TG_ID, "rp")
    await db.upsert_user(MGR_TG_ID, "mgr_npn", "Менеджер НПН")
    await db.set_user_role(MGR_TG_ID, "manager_npn")
    return db


async def _mk_invoice(
    db: Database,
    *,
    number: str = "29001-1НПН",
    is_credit: bool = False,
) -> int:
    inv_id = await db.create_invoice(
        invoice_number=number,
        project_id=None,
        created_by=MGR_TG_ID,
        creator_role="manager_npn",
        amount=100_000.0,
    )
    await db.update_invoice(
        inv_id,
        manager_zp_blank=10_000.0,
        amount=100_000.0,
        materials_fact_op=20_000.0,
        montazh_fact_op=0.0,
        loaders_fact_op=0.0,
        logistics_fact_op=0.0,
        nds_amount=0.0,
        taxes_fact_op=0.0,
        agent_payout_op=0.0,
        is_credit=int(is_credit),
        receipt_date="2026-10-01",
    )
    return inv_id


async def _recalc_count(db: Database, action: str, inv_id: int) -> int:
    cur = await db.conn.execute(
        "SELECT COUNT(*) FROM audit_log WHERE action = ? AND entity_id = ?",
        (action, str(inv_id)),
    )
    return int((await cur.fetchone())[0])


def test_import_late_op_recalcs_closed_invoice(tmp_path) -> None:
    """Поздний импорт ОП у закрытого счёта пересчитывает обе ЗП по факту."""
    async def scenario() -> None:
        db = await _mk_db(tmp_path)
        try:
            inv_id = await _mk_invoice(db)
            await db.update_invoice_status(inv_id, "ended")
            inv = await db.get_invoice(inv_id)
            assert inv is not None
            # факт-прибыль 80 000 → РП 8 000, менеджер (80 000−8 000)×50% = 36 000.
            assert abs(float(inv["rp_zp_fact"]) - 8_000.0) < 0.01
            assert abs(float(inv["mgr_zp_fact"]) - 36_000.0) < 0.01

            await db.import_invoice_from_sheet({
                "invoice_number": "29001-1НПН",
                "montazh_fact_op": 30_000.0,
            })
            inv = await db.get_invoice(inv_id)
            assert inv is not None
            assert float(inv["montazh_fact_op"]) == 30_000.0
            # факт-прибыль 50 000 → РП 5 000, менеджер (50 000−5 000)×50% = 22 500.
            assert abs(float(inv["rp_zp_fact"]) - 5_000.0) < 0.01
            assert abs(float(inv["mgr_zp_fact"]) - 22_500.0) < 0.01
            assert await _recalc_count(db, "rp_zp_fact_recalc", inv_id) == 2
            assert await _recalc_count(db, "manager_zp_fact_recalc", inv_id) == 2
        finally:
            await db.close()

    asyncio.run(scenario())


def test_update_invoice_late_fact_recalcs_closed_invoice(tmp_path) -> None:
    """Ручная правка факт-поля через update_invoice у закрытого счёта
    пересчитывает ЗП; не-факт-поле перерасчёт не запускает."""
    async def scenario() -> None:
        db = await _mk_db(tmp_path)
        try:
            inv_id = await _mk_invoice(db)
            await db.update_invoice_status(inv_id, "ended")

            await db.update_invoice(inv_id, taxes_fact_op=10_000.0)
            inv = await db.get_invoice(inv_id)
            assert inv is not None
            # факт-прибыль 70 000 → РП 7 000, менеджер (70 000−7 000)×50% = 31 500.
            assert abs(float(inv["rp_zp_fact"]) - 7_000.0) < 0.01
            assert abs(float(inv["mgr_zp_fact"]) - 31_500.0) < 0.01
            assert await _recalc_count(db, "rp_zp_fact_recalc", inv_id) == 2

            # Не факт-поле (бланк ЗП) → повторного аудита перерасчёта нет.
            await db.update_invoice(inv_id, manager_zp_blank=5_000.0)
            assert await _recalc_count(db, "rp_zp_fact_recalc", inv_id) == 2
            assert await _recalc_count(db, "manager_zp_fact_recalc", inv_id) == 2
        finally:
            await db.close()

    asyncio.run(scenario())


def test_late_fact_does_not_recalc_open_invoice(tmp_path) -> None:
    """Пока счёт не закрыт, поздние факт-данные ЗП по факту не считают."""
    async def scenario() -> None:
        db = await _mk_db(tmp_path)
        try:
            inv_id = await _mk_invoice(db)
            await db.update_invoice(inv_id, materials_fact_op=30_000.0)
            await db.import_invoice_from_sheet({
                "invoice_number": "29001-1НПН",
                "montazh_fact_op": 5_000.0,
            })
            inv = await db.get_invoice(inv_id)
            assert inv is not None
            assert inv["rp_zp_fact"] is None
            assert inv["mgr_zp_fact"] is None
            assert await _recalc_count(db, "rp_zp_fact_recalc", inv_id) == 0
        finally:
            await db.close()

    asyncio.run(scenario())


def test_late_fact_recalcs_credit_invoice_end(tmp_path) -> None:
    """Кредитный счёт, закрытый по invoice_end без status='ended', тоже
    пересчитывается при поздних факт-данных."""
    async def scenario() -> None:
        db = await _mk_db(tmp_path)
        try:
            inv_id = await _mk_invoice(db, number="29002-1НПН", is_credit=True)
            await db.update_invoice(inv_id, montazh_stage="invoice_end")
            await db.recalc_rp_zp_on_end(inv_id)
            await db.recalc_manager_zp_on_end(inv_id)
            initial = await db.get_invoice(inv_id)
            assert initial is not None
            assert abs(float(initial["rp_zp_fact"]) - 8_000.0) < 0.01

            await db.update_invoice(inv_id, logistics_fact_op=20_000.0)
            inv = await db.get_invoice(inv_id)
            assert inv is not None
            # факт-прибыль 60 000 → РП 6 000, менеджер (60 000−6 000)×50% = 27 000.
            assert abs(float(inv["rp_zp_fact"]) - 6_000.0) < 0.01
            assert abs(float(inv["mgr_zp_fact"]) - 27_000.0) < 0.01
        finally:
            await db.close()

    asyncio.run(scenario())


def test_sheet_batch_fact_edit_recalcs_once(tmp_path) -> None:
    """Пакетная правка листа (сумма + материалы + монтаж одним событием)
    применяется одним UPDATE и пересчитывает ЗП один раз по итогу."""
    async def scenario() -> None:
        from app.services.sheet_commands import _handle_field_change

        class _Notifier:
            async def safe_send(self, *args, **kwargs):
                return None

        db = await _mk_db(tmp_path)
        try:
            inv_id = await _mk_invoice(db)
            await db.update_invoice_status(inv_id, "ended")
            res = await _handle_field_change(
                {
                    "source": "op",
                    "changed_fields": {
                        "amount": 110_000.0,
                        "materials_fact_op": 35_000.0,
                        "montazh_fact_op": 15_000.0,
                    },
                },
                "29001-1НПН", db, None, _Notifier(),
            )
            assert res["status"] == "ok"
            assert "materials_fact_op_updated" in res["actions"]
            assert "montazh_fact_op_updated" in res["actions"]
            inv = await db.get_invoice(inv_id)
            assert inv is not None
            # факт-прибыль 110 000 − 35 000 − 15 000 = 60 000
            # → РП 6 000, менеджер (60 000−6 000)×50% = 27 000.
            assert abs(float(inv["rp_zp_fact"]) - 6_000.0) < 0.01
            assert abs(float(inv["mgr_zp_fact"]) - 27_000.0) < 0.01
            # один перерасчёт на пакет, а не на каждое поле.
            assert await _recalc_count(db, "rp_zp_fact_recalc", inv_id) == 2
            assert await _recalc_count(db, "manager_zp_fact_recalc", inv_id) == 2
        finally:
            await db.close()

    asyncio.run(scenario())


def test_import_not_broken_by_recalc_failure(tmp_path) -> None:
    """Сбой перерасчёта не роняет импорт поздних данных ОП."""
    async def scenario() -> None:
        db = await _mk_db(tmp_path)
        try:
            inv_id = await _mk_invoice(db)
            await db.update_invoice_status(inv_id, "ended")

            async def boom(*args, **kwargs):
                raise RuntimeError("boom")

            db.recalc_rp_zp_on_end = boom
            db.recalc_manager_zp_on_end = boom
            await db.import_invoice_from_sheet({
                "invoice_number": "29001-1НПН",
                "montazh_fact_op": 15_000.0,
            })
            inv = await db.get_invoice(inv_id)
            assert inv is not None
            assert float(inv["montazh_fact_op"]) == 15_000.0
            # старые значения не пересчитаны, но импорт прошёл.
            assert abs(float(inv["rp_zp_fact"]) - 8_000.0) < 0.01
        finally:
            await db.close()

    asyncio.run(scenario())
