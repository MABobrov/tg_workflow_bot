"""№412 (owner 01.12): «Счёт ОК» уходит из графика монтажей
(_instcal_active_objects фильтрует invoice_ok/invoice_end) + флоу ручных
работ в БД (set/get/replace/remove) и дней монтажа."""

import asyncio
import sys
from datetime import date, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.db import Database
from app.handlers.installer_new import _instcal_active_objects

MGR_TG_ID = 700_333


async def _mk_db(tmp_path) -> Database:
    db = Database(str(tmp_path / "bot.sqlite3"))
    await db.connect()
    await db.init_schema()
    await db.upsert_user(MGR_TG_ID, "mgr_npn", "Менеджер НПН")
    await db.set_user_role(MGR_TG_ID, "manager_npn")
    return db


async def _mk_invoice(db: Database, number: str, stage: str) -> int:
    inv_id = await db.create_invoice(
        invoice_number=number,
        project_id=None,
        created_by=MGR_TG_ID,
        creator_role="manager_npn",
        amount=100_000.0,
    )
    await db.update_invoice(inv_id, montazh_stage=stage)
    return inv_id


def test_invoice_ok_leaves_schedule(tmp_path) -> None:
    """invoice_ok/invoice_end не попадают в график; in_work/razmery_ok — попадают."""

    async def scenario() -> None:
        db = await _mk_db(tmp_path)
        await _mk_invoice(db, "261201-1НПН", "in_work")
        await _mk_invoice(db, "261201-2НПН", "razmery_ok")
        await _mk_invoice(db, "261130-9НПН", "invoice_ok")
        await _mk_invoice(db, "261129-8НПН", "invoice_end")
        objs = await _instcal_active_objects(db)
        stages = sorted(o.get("montazh_stage") for o in objs)
        assert stages == ["in_work", "razmery_ok"], stages
        await db.close()

    asyncio.run(scenario())


def test_manual_works_flow(tmp_path) -> None:
    """set → get (комментарий + вложения) → replace → remove."""

    async def scenario() -> None:
        db = await _mk_db(tmp_path)
        day = (date.today() + timedelta(days=2)).isoformat()
        assert await db.get_manual_work(day) is None
        await db.set_manual_work(
            day, "непредвиденные работы",
            [{"file_id": "FA1", "kind": "photo"}], MGR_TG_ID, "installer",
        )
        w = await db.get_manual_work(day)
        assert w is not None
        assert w["comment"] == "непредвиденные работы"
        assert w["attachments"] == [{"file_id": "FA1", "kind": "photo"}]
        assert w["created_by"] == MGR_TG_ID
        assert w["created_by_role"] == "installer"
        # replace: прежняя запись замещается (UNIQUE по дате)
        await db.set_manual_work(day, "заменённый комментарий", [], 2, "gd")
        w2 = await db.get_manual_work(day)
        assert w2["comment"] == "заменённый комментарий"
        assert w2["attachments"] == []
        assert w2["created_by"] == 2
        rows = await db.list_manual_works(day, day)
        assert len(rows) == 1
        assert await db.remove_manual_work(day) is True
        assert await db.get_manual_work(day) is None
        assert await db.remove_manual_work(day) is False
        await db.close()

    asyncio.run(scenario())


def test_montazh_days_roundtrip(tmp_path) -> None:
    """set_montazh_days/get_montazh_days — основа day_map экрана."""

    async def scenario() -> None:
        db = await _mk_db(tmp_path)
        inv_id = await _mk_invoice(db, "261201-3НПН", "in_work")
        days = [(date.today() + timedelta(days=k)).isoformat() for k in (3, 4)]
        await db.set_montazh_days(inv_id, days)
        assert await db.get_montazh_days(inv_id) == days
        await db.set_montazh_days(inv_id, [])
        assert await db.get_montazh_days(inv_id) == []
        await db.close()

    asyncio.run(scenario())
