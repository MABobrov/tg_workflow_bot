# -*- coding: utf-8 -*-
"""Отправить Игорю карточки «Материалы готовы» сейчас, не дожидаясь 09:00.

Зачем: карточки, ушедшие до правки «✅ Выполнено» (08.12.2026), не закрываются
подтверждением дней — у них не сохранён id сообщения. Свежая карточка id имеет,
поэтому после выбора дней сама пометится выполненной и потеряет кнопки.

Режим force обходит только суточный дедуп: счета, где дни монтажа уже выбраны,
не дёргаются (задача по ним закрыта), а счета без дат материалов в мосте
«экспортОРГ объекты» карточку не получают — сообщать нечего.

Запуск в контейнере бота:
  docker exec -w /app tg_workflow_bot-workflow-bot-1 python scripts/send_readiness_cards.py
  docker exec -w /app tg_workflow_bot-workflow-bot-1 python scripts/send_readiness_cards.py --no-force
      (--no-force не обходит суточный дедуп: шлёт только по изменившимся датам)
"""
from __future__ import annotations

import asyncio
import logging
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from aiogram import Bot
from aiogram.client.default import DefaultBotProperties
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.enums import ParseMode

from app.config import load_config
from app.db import Database
from app.integrations.sheets import GoogleSheetsService, SheetsConfig
from app.middlewares.quiet_hours import QuietHoursMiddleware
from app.services.instcal_readiness import check_instcal_readiness
from app.services.integration_hub import IntegrationHub
from app.services.notifier import Notifier


async def main() -> None:
    logging.basicConfig(level=logging.INFO)
    cfg = load_config()

    db = Database(cfg.db_path)
    await db.connect()
    # Бот держит ту же базу: в момент его перезапуска/синхронизации запись
    # состояния карточки может наткнуться на блокировку. Ждём, а не падаем.
    await db.conn.execute("PRAGMA busy_timeout=15000")

    sheets = GoogleSheetsService(
        SheetsConfig(
            enabled=True,
            spreadsheet_id=cfg.gsheet_spreadsheet_id,
            projects_tab=cfg.gsheet_projects_tab,
            tasks_tab=cfg.gsheet_tasks_tab,
            invoices_tab=cfg.gsheet_invoices_tab,
            timezone_name=cfg.timezone,
            service_account_json=cfg.google_sa_json,
            service_account_file=cfg.google_sa_file,
            source_spreadsheet_id=cfg.gsheet_sales_spreadsheet_id,
            source_sheet_name=cfg.gsheet_sales_tab,
        )
    )

    # Как в main.py: бот ходит в Telegram через прокси, тихие часы — на сессии.
    proxy_url = os.environ.get("TG_PROXY_URL", "socks5://172.19.0.1:40001")
    session = AiohttpSession(proxy=proxy_url) if proxy_url else None
    bot = Bot(
        token=cfg.bot_token,
        default=DefaultBotProperties(parse_mode=ParseMode.HTML),
        session=session,
    )
    bot.session.middleware(QuietHoursMiddleware())

    notifier = Notifier(bot)
    hub = IntegrationHub(db, sheets=sheets)
    try:
        sent = await check_instcal_readiness(
            db, notifier, hub, force="--no-force" not in sys.argv,
        )
        print("Отправлены карточки по счетам: %s" % (", ".join(sent) if sent else "(нет)"))
    finally:
        await bot.session.close()
        await db.close()


if __name__ == "__main__":
    asyncio.run(main())
