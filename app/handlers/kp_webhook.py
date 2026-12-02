"""Событие «КП отправлено посетителю» от бота Анны Викторовны (слово владельца 02.12).

Третья воронка в рабочий чат: карточки лидов приходят из amoCRM (Авито, сайт),
а отправка КП рождается в боте Анны — он зовёт этот приёмник сразу после
доставки КП посетителю по любому каналу (Авито, сайт, Telegram, MAX, VK, amoCRM).

Авторизация: общий секрет в заголовке X-Webhook-Secret (KP_WEBHOOK_SECRET).
Вызов внутренний, с того же сервера (бот Анны → 172.17.0.1:9443).
Ошибки не роняют вызывающего: всегда отвечаем 200, кроме явного отказа доступа.
"""
from __future__ import annotations

import logging
import secrets
from typing import Any

from aiohttp import web

from ..services.notifier import Notifier
from ..utils import format_card_section

log = logging.getLogger(__name__)

KP_TITLE = "Отправлено КП"
KP_EMOJI = "📄"


def _fmt_price(value: Any) -> str | None:
    try:
        number = float(str(value).replace(" ", "").replace("\u00a0", ""))
    except (TypeError, ValueError):
        return None
    if number <= 0:
        return None
    return f"{int(number):,} ₽".replace(",", " ")


def kp_card_text(payload: dict[str, Any]) -> str:
    """Эталонная карточка: шапка + <pre> с выровненными строками."""
    items: list[tuple[str, str]] = []
    name = str(payload.get("client_name") or "").strip()
    items.append(("Имя", name or "—"))
    price = _fmt_price(payload.get("price"))
    if price:
        items.append(("Сумма", price))
    kp_number = str(payload.get("kp_number") or "").strip()
    if kp_number:
        items.append(("КП", kp_number))
    channel = str(payload.get("channel") or "").strip()
    if channel:
        items.append(("Канал", channel))
    amo_id = str(payload.get("amo_lead_id") or "").strip()
    if amo_id:
        items.append(("Сделка", amo_id))
    longest = max(3 + len(label) + len(value) for label, value in items)
    width = max(32, min(52, longest + 2))
    return format_card_section(
        emoji=KP_EMOJI,
        title=KP_TITLE,
        items=items,
        width=width,
    )


async def handle_kp_webhook(
    request: web.Request,
    *,
    secret: str,
    notifier: Notifier,
) -> web.Response:
    supplied = request.headers.get("X-Webhook-Secret", "")
    if not secret or not secrets.compare_digest(supplied, secret):
        log.warning("KP webhook: forbidden request from %s", request.remote)
        return web.json_response({"status": "forbidden"}, status=403)

    try:
        payload = await request.json()
    except Exception:
        return web.json_response({"status": "ignored", "reason": "bad json"})
    if not isinstance(payload, dict):
        return web.json_response({"status": "ignored", "reason": "payload must be object"})
    if not str(payload.get("amo_lead_id") or "").strip() and not str(
        payload.get("client_name") or ""
    ).strip():
        return web.json_response({"status": "ignored", "reason": "no lead identity"})

    text = kp_card_text(payload)
    try:
        await notifier.notify_workchat(text)
    except Exception:
        log.exception("KP webhook: failed to publish card")
        return web.json_response({"status": "error"}, status=500)
    log.info(
        "KP webhook: card published amo=%s event=%s",
        payload.get("amo_lead_id") or "—",
        payload.get("event_id") or "—",
    )
    return web.json_response({"status": "ok"})
