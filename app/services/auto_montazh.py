from __future__ import annotations

import asyncio
import logging
from typing import Any

from .montazh_assign import assign_invoice_to_installer

log = logging.getLogger(__name__)

# Слово владельца 31.12.2026: Игорю назначение на все объекты ставить автоматически,
# а не только после того как РП отправит вручную («Монтажная гр. → ➕ Счёт в монтаж»).
# Метод выбирает счета, которые РП отправил бы руками: статус in_progress/paid/credit,
# не дочерний, монтаж ещё не назначен (montazh_stage NULL/none).
_SELECT_SQL = (
    "SELECT id FROM invoices WHERE "
    "(montazh_stage IS NULL OR montazh_stage = 'none') "
    "AND status IN ('in_progress','paid','credit') "
    "AND parent_invoice_id IS NULL "
    "AND COALESCE(edo_task_id, 0) <> 2 "
    "ORDER BY id ASC LIMIT ?"
)


async def auto_assign_pending_montazh_once(
    db: Any,
    bot: Any,
    integrations: Any = None,
    limit: int = 20,
) -> list[int]:
    """Назначить штатного монтажника (Игоря) на все ожидающие счета.

    Возвращает id счетов, по которым назначение прошло в этом проходе.
    """
    cur = await db.conn.execute(_SELECT_SQL, (limit,))
    rows = await cur.fetchall()
    if not rows:
        return []

    installers = await db.find_users_by_role("installer")
    if not installers:
        log.warning("auto_montazh: нет активных монтажников — автоназначение пропущено")
        return []

    done: list[int] = []
    for row in rows:
        invoice_id = int(row["id"])
        ok, message = await assign_invoice_to_installer(db, bot, invoice_id, [], integrations)
        if ok:
            done.append(invoice_id)
            log.info("auto_montazh: счёт %s назначен монтажнику (авто)", invoice_id)
        else:
            log.info("auto_montazh: счёт %s не назначен: %s", invoice_id, message)
    return done


async def auto_montazh_loop(
    db: Any,
    bot: Any,
    integrations: Any = None,
    interval_seconds: int = 30,
) -> None:
    """Фон: раз в interval_seconds проверяет очередь «Счёт в монтаж» и назначает Игоря."""
    while True:
        try:
            await auto_assign_pending_montazh_once(db, bot, integrations)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("auto_montazh_loop: ошибка прохода")
        await asyncio.sleep(interval_seconds)
