from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.db import Database
from app.enums import Role, TaskStatus, TaskType
from app.handlers.tasks import _release_lead_after_reject
from app.keyboards import RP_BTN_INBOX_RP, main_menu
from app.utils import to_iso, utcnow

USERS = (1, 111, 222, 333, 500)


async def _seed_users(db: Database) -> None:
    for telegram_id in USERS:
        await db.upsert_user(telegram_id, None, f"Тест {telegram_id}")
    await db.conn.execute(
        "UPDATE users SET role = 'rp' WHERE telegram_id IN (%s)"
        % ",".join(str(x) for x in USERS)
    )
    await db.conn.commit()


def test_release_lead_clears_claim(tmp_path) -> None:
    async def scenario() -> None:
        db = Database(str(tmp_path / "bot.sqlite3"))
        await db.connect()
        try:
            await db.init_schema()
            await _seed_users(db)
            now = to_iso(utcnow())
            await db.conn.execute(
                "INSERT INTO leads (amo_lead_id, name, claimed_by, claimed_at, created_at, updated_at) "
                "VALUES (900001, 'Тестовая', 111, ?, ?, ?)",
                (now, now, now),
            )
            await db.conn.commit()
            lead_id = (await (await db.conn.execute(
                "SELECT id FROM leads WHERE amo_lead_id = 900001")).fetchone())[0]

            await db.release_lead(lead_id)

            row = await (await db.conn.execute(
                "SELECT claimed_by, claimed_at FROM leads WHERE id = ?", (lead_id,))).fetchone()
        finally:
            await db.close()

        assert row["claimed_by"] is None
        assert row["claimed_at"] is None

    asyncio.run(scenario())


def test_reject_releases_lead_only_for_current_holder(tmp_path) -> None:
    async def scenario() -> None:
        db = Database(str(tmp_path / "bot.sqlite3"))
        await db.connect()
        try:
            await db.init_schema()
            await _seed_users(db)
            now = to_iso(utcnow())
            await db.conn.execute(
                "INSERT INTO leads (amo_lead_id, name, claimed_by, claimed_at, created_at, updated_at) "
                "VALUES (900002, 'Своя', 222, ?, ?, ?)",
                (now, now, now),
            )
            await db.conn.commit()
            lead_id = (await (await db.conn.execute(
                "SELECT id FROM leads WHERE amo_lead_id = 900002")).fetchone())[0]

            # Задачу отклонил другой сотрудник — заявка остаётся за держателем.
            await _release_lead_after_reject(db, {
                "type": TaskType.LEAD_TO_PROJECT,
                "assigned_to": 333,
                "payload_json": json.dumps({"lead_row_id": lead_id}),
            })
            holder = (await (await db.conn.execute(
                "SELECT claimed_by FROM leads WHERE id = ?", (lead_id,))).fetchone())[0]
            assert holder == 222

            # Задачу отклонил сам держатель — заявка освобождается.
            await _release_lead_after_reject(db, {
                "type": TaskType.LEAD_TO_PROJECT,
                "assigned_to": 222,
                "payload_json": json.dumps({"lead_row_id": lead_id}),
            })
            holder = (await (await db.conn.execute(
                "SELECT claimed_by FROM leads WHERE id = ?", (lead_id,))).fetchone())[0]
            assert holder is None
        finally:
            await db.close()

    asyncio.run(scenario())


def test_rp_inbox_counts_lead_and_skips_own_and_own_buttons(tmp_path) -> None:
    async def scenario() -> None:
        db = Database(str(tmp_path / "bot.sqlite3"))
        await db.connect()
        try:
            await db.init_schema()
            await _seed_users(db)
            payload = {"name": "Клиент", "description": "Лид"}
            await db.create_task(
                project_id=None, type_=TaskType.LEAD_TO_PROJECT, status=TaskStatus.OPEN,
                created_by=1, assigned_to=500, due_at_iso=None, payload=payload,
            )
            await db.create_task(
                project_id=None, type_=TaskType.CHECK_KP, status=TaskStatus.OPEN,
                created_by=1, assigned_to=500, due_at_iso=None, payload={},
            )
            await db.create_task(
                project_id=None, type_=TaskType.GD_TASK, status=TaskStatus.OPEN,
                created_by=500, assigned_to=500, due_at_iso=None, payload={},
            )
            count = await db.count_rp_inbox_tasks(500)
        finally:
            await db.close()

        assert count == 1

    asyncio.run(scenario())


def test_rp_main_menu_has_inbox_button_and_badge() -> None:
    plain = main_menu(Role.RP)
    texts = [b.text for row in plain.keyboard for b in row]
    assert RP_BTN_INBOX_RP in texts

    badged = main_menu(Role.RP, rp_inbox_unread=3)
    texts = [b.text for row in badged.keyboard for b in row]
    assert f"{RP_BTN_INBOX_RP} 🔴3" in texts
