# -*- coding: utf-8 -*-
"""Секция «Лиды» ГД-карточки: строка «САБ» — лиды, взятые САБ за месяц (owner 02.01.2027)."""
import asyncio
from datetime import datetime, timezone

from app.db import Database
from app.utils import format_leads_section


def test_leads_section_renders_sab_line_only_when_passed():
    gd_txt = format_leads_section(
        emoji="⏰", title="Лиды", today=5, month=20,
        mgr_rows=[("КВ", "12")], src_rows=[],
        sab_month=18,
    )
    lines = gd_txt.split("\n")
    sab = [ln for ln in lines if ln.strip().startswith("САБ")]
    assert len(sab) == 1, lines
    assert sab[0].startswith("   САБ"), repr(sab[0])
    assert sab[0].endswith("18"), repr(sab[0])
    i = lines.index(sab[0])
    assert lines[i - 1].strip().startswith("За месяц")
    assert "◎ САБ" not in gd_txt

    rp_txt = format_leads_section(
        emoji="⏰", title="Лиды", today=5, month=20,
        mgr_rows=[("КВ", "12")], src_rows=[],
    )
    assert "САБ" not in rp_txt


def test_lead_stats_v2_counts_claimed_by_sab(tmp_path):
    async def scenario():
        db = Database(str(tmp_path / "bot.sqlite3"))
        await db.connect()
        try:
            await db.init_schema()
            now = datetime.now(timezone.utc).isoformat()
            for uid in (555, 777):
                await db.conn.execute(
                    "INSERT INTO users (telegram_id, full_name, role, is_active,"
                    " created_at, updated_at) VALUES (?, ?, ?, 1, ?, ?)",
                    (uid, f"Тест {uid}", "manager_kv", now, now),
                )
            for i, cid in enumerate((555, 555, 777), start=1):
                await db.conn.execute(
                    "INSERT INTO leads (amo_lead_id, name, responsible_user_id, claimed_by,"
                    " claimed_at, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (9000 + i, f"Лид {i}", 9720106, cid, now, now, now),
                )
            await db.conn.commit()
            stats = await db.get_lead_stats_v2(claimed_by_id=555)
            assert stats["sab_claimed"]["today"] == 2
            assert stats["sab_claimed"]["month"] == 2
            assert stats["sab_claimed"]["total"] == 2
            no_sab = await db.get_lead_stats_v2()
            assert no_sab["sab_claimed"]["total"] == 0
        finally:
            await db.close()

    asyncio.run(scenario())
