"""amoCRM Chat API webhook endpoint.

Wired into the existing aiohttp server in main.py at POST /webhooks/amocrm/chat.

Responsibilities:
  - HMAC-SHA1 signature verification (X-Signature header)
  - Parse + normalize incoming events into AmoChatEvent
  - Dispatch new_message events to VirtualManager (fire-and-forget)
  - Always return 200 to prevent amoCRM retries on transient errors
"""
from __future__ import annotations

import asyncio
import json
import logging
import re
from typing import Any
from urllib.parse import parse_qs

from aiohttp import web

from ..integrations.amocrm import AmoCRMService
from ..services.virtual_manager import AmoChatEvent, VirtualManager

log = logging.getLogger(__name__)


def _extract_text(payload_msg: dict[str, Any]) -> str:
    """amoCRM Chat message can be of several types; we handle text only for now."""
    if not isinstance(payload_msg, dict):
        return ""
    msg_type = (payload_msg.get("type") or "").lower()
    if msg_type in {"", "text"}:
        return (payload_msg.get("text") or "").strip()
    return ""


def _detect_sender_type(sender: dict[str, Any]) -> str:
    """Best-effort classification: 'client' / 'manager' / 'bot' / unknown.

    amoCRM webhooks carry hints we can use — tune as the real shape becomes clearer.
    """
    if not isinstance(sender, dict):
        return ""
    explicit = (sender.get("type") or sender.get("role") or "").lower()
    if explicit in {"client", "user", "lead"}:
        return "client"
    if explicit in {"manager", "operator", "agent", "user_manager"}:
        return "manager"
    if explicit in {"bot", "system"}:
        return "bot"
    if "client_id" in sender:
        return "client"
    return ""


def _parse_event(payload: dict[str, Any]) -> AmoChatEvent | None:
    event_type = (payload.get("event_type") or payload.get("type") or "").lower()
    inner = payload.get("payload") or payload
    if not isinstance(inner, dict):
        return None

    chat_id = (
        inner.get("conversation_id")
        or inner.get("chat_id")
        or inner.get("conversation_ref_id")
        or ""
    )
    if not chat_id:
        return None

    sender = inner.get("sender") or inner.get("author") or {}
    sender_type = _detect_sender_type(sender if isinstance(sender, dict) else {})

    msg = inner.get("message") or {}
    text = _extract_text(msg if isinstance(msg, dict) else {})

    source = inner.get("source") or {}
    source_external_id = None
    if isinstance(source, dict):
        source_external_id = (
            source.get("external_id")
            or source.get("name")
            or source.get("type")
        )

    amo_lead_id_raw = (
        inner.get("lead_id")
        or (inner.get("conversation_meta") or {}).get("lead_id")
        if isinstance(inner.get("conversation_meta"), dict)
        else inner.get("lead_id")
    )
    try:
        amo_lead_id = int(amo_lead_id_raw) if amo_lead_id_raw else None
    except (TypeError, ValueError):
        amo_lead_id = None

    return AmoChatEvent(
        event_type=event_type or "new_message",
        chat_id=str(chat_id),
        conversation_ref_id=inner.get("conversation_ref_id"),
        msg_id=inner.get("msgid") or inner.get("id"),
        sender_type=sender_type,
        sender_name=(sender.get("name") if isinstance(sender, dict) else None),
        text=text,
        source_external_id=str(source_external_id) if source_external_id else None,
        amo_lead_id=amo_lead_id,
        raw=payload,
    )


def _bracket_dict(flat: dict[str, str]) -> dict[str, Any]:
    """Плоские ключи вида message[add][0][author][user_id] → вложенный словарь."""
    root: dict[str, Any] = {}
    for key, value in flat.items():
        parts = re.findall(r"[^\[\]]+", key)
        if not parts:
            continue
        node = root
        for part in parts[:-1]:
            child = node.get(part)
            if not isinstance(child, dict):
                child = {}
                node[part] = child
            node = child
        node[parts[-1]] = value
    return root


def _form_to_payload(text: str) -> dict[str, Any] | None:
    """Вебхук amoCRM «подписка на события» присылает форму, а не JSON.

    Приводим событие к тому же виду, что и JSON-вебхук:
    {"event_type": ..., "payload": {...}}.
    """
    flat = {k: v[0] for k, v in parse_qs(text, keep_blank_values=True).items()}
    if not flat:
        return None
    tree = _bracket_dict(flat)
    for name, event_type in (
        ("outgoing_message", "add_outgoing_message"),
        ("message", "add_message"),
    ):
        block = tree.get(name)
        if not isinstance(block, dict):
            continue
        added = block.get("add")
        if not isinstance(added, dict):
            continue
        item = next((v for v in added.values() if isinstance(v, dict)), None)
        if not item:
            continue
        author = item.get("author") if isinstance(item.get("author"), dict) else {}
        return {
            "event_type": event_type,
            "payload": {
                "lead_id": item.get("entity_id") or item.get("element_id"),
                "entity_type": item.get("entity_type") or "",
                "chat_id": item.get("chat_id") or "",
                "message_id": item.get("id") or "",
                "message_type": item.get("message_type") or "",
                "text": item.get("text") or "",
                "origin": item.get("origin") or "",
                # user_id — сотрудник amoCRM (по нему ищем телеграм в amo_resp_to_tg),
                # id у входящих — внешний идентификатор клиента.
                "author": {
                    "id": author.get("user_id") or author.get("id") or "",
                    "type": author.get("type") or "",
                    "name": author.get("name") or "",
                },
            },
        }
    return None


def _parse_webhook_body(body_bytes: bytes) -> dict[str, Any] | None:
    """JSON (Chat API) или форма (подписка на события) → единый вид события."""
    text = body_bytes.decode("utf-8", "replace").strip()
    if not text:
        return None
    if text[0] in "{[":
        try:
            parsed = json.loads(text)
        except json.JSONDecodeError:
            parsed = None
        if isinstance(parsed, dict):
            return parsed
        if isinstance(parsed, list):
            return next((v for v in parsed if isinstance(v, dict)), None)
        return None
    if "=" in text:
        return _form_to_payload(text)
    return None


async def handle_amocrm_pipeline_message_webhook(
    request: web.Request,
    *,
    db,
    bg_tasks: set[asyncio.Task],
) -> web.Response:
    """07.12, слово владельца: сообщения чатов amoCRM (Авито и др.) — только
    для авто-закрепления заявки за ответившим сотрудником.

    Отдельный приёмник (auth — секретный адрес, как у вебхука лидов; nginx
    переписывает /webhooks/amocrm/messages/<token> сюда). Виртуальный менеджер
    сюда НЕ подключён — Анна не отвечает в чаты Авито.
    """
    body_bytes = await request.read()
    payload = _parse_webhook_body(body_bytes)
    if payload is None:
        # 200, а не 400: на 400 amoCRM повторяет событие и забивает бота повторами.
        log.warning("amoCRM pipeline messages webhook: unparseable body (len=%d, ct=%r) — ignored",
                    len(body_bytes), request.headers.get("Content-Type", ""))
        return web.json_response({"status": "ignored", "reason": "unparseable"})

    if _is_outgoing(payload):
        log.info("amoCRM pipeline messages webhook: outgoing lead=%s author=%s (len=%d)",
                 _find_first(payload, "lead_id"), (_find_first(payload, "author") or {}).get("id"),
                 len(body_bytes))
    else:
        log.debug("amoCRM pipeline messages webhook: incoming lead=%s — skip",
                  _find_first(payload, "lead_id"))

    async def _process() -> None:
        try:
            await _pipeline_auto_claim(db, payload)
        except Exception:
            log.exception("amoCRM pipeline auto-claim crashed")

    task = asyncio.create_task(_process(), name="amocrm_pipeline_msg_process")
    bg_tasks.add(task)
    task.add_done_callback(bg_tasks.discard)
    return web.json_response({"status": "accepted"})


def _find_first(node: Any, key: str) -> Any:
    """Рекурсивный поиск первого значения ключа в вложенных dict/list."""
    if isinstance(node, dict):
        if key in node and node[key] not in (None, ""):
            return node[key]
        for v in node.values():
            found = _find_first(v, key)
            if found is not None:
                return found
    elif isinstance(node, list):
        for v in node:
            found = _find_first(v, key)
            if found is not None:
                return found
    return None


def _is_outgoing(payload: dict[str, Any]) -> bool:
    """Исходящее сообщение = ответ сотрудника. amoCRM помечает его отдельным
    событием add_outgoing_message и/или типом сообщения outgoing; у входящих
    автор — внешний клиент (uuid), поэтому «есть id автора» признаком не является.
    """
    event_type = str(payload.get("event_type") or payload.get("type") or "").lower()
    inner = payload.get("payload")
    inner = inner if isinstance(inner, dict) else payload
    msg_type = str(inner.get("type") or inner.get("direction") or "").lower()
    if "outgoing" in event_type or msg_type == "outgoing":
        return True
    if msg_type == "incoming" or event_type == "add_message":
        return False
    author = inner.get("author") or inner.get("sender") or {}
    if isinstance(author, dict):
        kind = str(author.get("type") or author.get("role") or "").lower()
        if kind in {"user", "manager", "employee", "internal"}:
            return True
    return False


async def _pipeline_auto_claim(db, payload: dict[str, Any]) -> None:
    """Ответ сотрудника посетителю → заявка закрепляется за сотрудником."""
    from ..services.lead_poller import _sync_claim_from_responsible

    if not _is_outgoing(payload):
        return
    amo_lead_id_raw = _find_first(payload, "lead_id") or _find_first(payload, "entity_id")
    try:
        amo_lead_id = int(amo_lead_id_raw) if amo_lead_id_raw else None
    except (TypeError, ValueError):
        amo_lead_id = None
    if not amo_lead_id:
        log.info("amoCRM pipeline auto-claim: outgoing message without lead_id — skip")
        return
    lead_row = await db.get_lead_by_amo_id(amo_lead_id)
    if not lead_row:
        log.info("amoCRM pipeline auto-claim: lead amo=%s unknown — skip", amo_lead_id)
        return
    if lead_row.get("claimed_by"):
        return
    author = _find_first(payload, "author") or _find_first(payload, "sender") or {}
    author_id = author.get("id") if isinstance(author, dict) else None
    try:
        author_id = int(author_id)
    except (TypeError, ValueError):
        # у входящих сообщений author.id — внешний uuid клиента, не сотрудник amoCRM
        log.info("amoCRM pipeline auto-claim: author %r is not an amo user — skip (amo=%s)",
                 author_id, amo_lead_id)
        return
    mapping_raw = await db.get_setting("amo_resp_to_tg")
    if not mapping_raw or not author_id:
        log.info("amoCRM pipeline auto-claim: no author id or mapping — skip (amo=%s)", amo_lead_id)
        return
    import json as _json
    try:
        mapping = _json.loads(mapping_raw)
    except (TypeError, ValueError):
        return
    tg_id = mapping.get(str(author_id))
    if not tg_id:
        log.info("amoCRM pipeline auto-claim: author %s not in mapping — skip", author_id)
        return
    ok = await db.claim_lead(int(lead_row["id"]), int(tg_id))
    if ok:
        log.info("Lead %s (amo=%s): claimed by replying employee (amo user %s -> tg %s)",
                 lead_row["id"], amo_lead_id, author_id, tg_id)


async def handle_amocrm_chat_webhook(
    request: web.Request,
    *,
    vm: VirtualManager,
    channel_secret: str,
    bg_tasks: set[asyncio.Task],
) -> web.Response:
    body_bytes = await request.read()
    signature = request.headers.get("X-Signature", "")
    if not AmoCRMService.verify_chat_signature(channel_secret, body_bytes, signature):
        log.warning("amoCRM webhook: invalid signature (len=%d, sig=%r...)",
                    len(body_bytes), signature[:16])
        return web.Response(status=403, text="Invalid signature")

    try:
        payload = json.loads(body_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        log.warning("amoCRM webhook: bad JSON body (len=%d)", len(body_bytes))
        return web.Response(status=400, text="Bad JSON")

    if not isinstance(payload, dict):
        return web.Response(status=400, text="Payload must be a JSON object")

    event = _parse_event(payload)
    if not event:
        log.info("amoCRM webhook: unparseable / unsupported payload, ignoring")
        return web.json_response({"status": "ignored"})

    if not event.text:
        # No textual content — could be typing / delivered / image-only / etc.
        log.debug("amoCRM webhook: no text in event %s, ignoring", event.event_type)
        return web.json_response({"status": "ignored"})

    # Fire-and-forget — keep webhook latency low so amoCRM doesn't retry.
    async def _process() -> None:
        try:
            await vm.handle_incoming_message(event)
        except Exception:
            log.exception("VM handler crashed")

    task = asyncio.create_task(_process(), name="vm_webhook_process")
    bg_tasks.add(task)
    task.add_done_callback(bg_tasks.discard)

    return web.json_response({"status": "accepted"})
