# -*- coding: utf-8 -*-
"""Backfill legacy invoices that are already in work but have installer_ok=0.

Old acceptance paths moved montazh_stage to in_work/invoice_ok without setting
installer_ok. The flag is used by RP/GD cards and closing checks, so active
invoices with an assigned installer should not stay split between stage and flag.

Запуск в контейнере бота:
  docker exec -w /app tg_workflow_bot-workflow-bot-1 python scripts/backfill_installer_ok.py
  docker exec -w /app tg_workflow_bot-workflow-bot-1 python scripts/backfill_installer_ok.py --apply
"""
from __future__ import annotations

import asyncio
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.config import load_config
from app.db import Database

_ACTIVE_STAGES = ("in_work", "razmery_ok", "invoice_ok", "invoice_end")


async def main() -> None:
    apply = "--apply" in sys.argv
    db = Database(load_config().db_path)
    await db.connect()
    await db.conn.execute("PRAGMA busy_timeout=15000")
    try:
        marks = ",".join("?" for _ in _ACTIVE_STAGES)
        cur = await db.conn.execute(
            f"""SELECT id, invoice_number, montazh_stage, assigned_to,
                       installer_ok_by, installer_ok_at, montazh_in_work_at,
                       montazh_invoice_ok_at, updated_at
                FROM invoices
                WHERE COALESCE(status, '') NOT IN ('ended', 'rejected')
                  AND parent_invoice_id IS NULL
                  AND montazh_stage IN ({marks})
                  AND COALESCE(installer_ok, 0) = 0
                  AND assigned_to IS NOT NULL
                ORDER BY id""",
            _ACTIVE_STAGES,
        )
        rows = [dict(r) for r in await cur.fetchall()]
        if not rows:
            print("Кандидатов нет.")
            return
        for r in rows:
            print(
                f"#{r['id']} {r['invoice_number']} stage={r['montazh_stage']} "
                f"assigned_to={r['assigned_to']} installer_ok_by={r['installer_ok_by']} "
                f"installer_ok_at={r['installer_ok_at']}"
            )
        if not apply:
            print(f"Dry-run: кандидатов {len(rows)}. Для записи добавьте --apply.")
            return

        now = datetime.now(timezone.utc).isoformat()
        for r in rows:
            inv_id = int(r["id"])
            await db.conn.execute(
                """UPDATE invoices SET
                       installer_ok = 1,
                       installer_ok_by = COALESCE(installer_ok_by, assigned_to),
                       installer_ok_at = COALESCE(
                           installer_ok_at, montazh_in_work_at, montazh_invoice_ok_at,
                           updated_at, ?
                       ),
                       updated_at = ?
                   WHERE id = ? AND COALESCE(installer_ok, 0) = 0""",
                (now, now, inv_id),
            )
            await db.conn.commit()
            await db.audit(
                actor_id=None,
                action="installer_ok_backfill",
                entity="invoice",
                entity_id=str(inv_id),
                payload={
                    "before": {"installer_ok": 0, "stage": r["montazh_stage"]},
                    "installer_ok_by": r["installer_ok_by"] or r["assigned_to"],
                    "reason": "legacy stage already in work; restore installer_ok",
                },
            )
        print(f"Обновлено счетов: {len(rows)}")
    finally:
        await db.close()


if __name__ == "__main__":
    asyncio.run(main())
