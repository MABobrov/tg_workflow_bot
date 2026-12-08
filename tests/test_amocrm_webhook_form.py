# -*- coding: utf-8 -*-
"""Разбор тела вебхука amoCRM: подписка на события присылает форму, Chat API — JSON.

Живой образец тела снят с боевого трафика 08.12.2026 (событие Авито-чата).
"""
import json

from app.handlers.amocrm_webhook import _is_outgoing, _parse_webhook_body

OUTGOING_FORM = (
    "account%5Bsubdomain%5D=infoperegorodki&account%5Bid%5D=31117666"
    "&outgoing_message%5Badd%5D%5B0%5D%5Bid%5D=8d101303-bd24-48e2-a78d-e048a1e9b5c9"
    "&outgoing_message%5Badd%5D%5B0%5D%5Bchat_id%5D=91bcc9ea-2994-4e2c-8284-fc0985d88c4c"
    "&outgoing_message%5Badd%5D%5B0%5D%5Btext%5D=%D0%92%D1%80%D0%BE%D0%B4%D0%B5+%D0%B1%D1%8B"
    "&outgoing_message%5Badd%5D%5B0%5D%5Bcreated_at%5D=1796721586"
    "&outgoing_message%5Badd%5D%5B0%5D%5Bmessage_type%5D=text"
    "&outgoing_message%5Badd%5D%5B0%5D%5Bentity_type%5D=lead"
    "&outgoing_message%5Badd%5D%5B0%5D%5Belement_id%5D=26281521"
    "&outgoing_message%5Badd%5D%5B0%5D%5Bentity_id%5D=26281521"
    "&outgoing_message%5Badd%5D%5B0%5D%5Btype%5D=outgoing"
    "&outgoing_message%5Badd%5D%5B0%5D%5Bauthor%5D%5Bid%5D=2b974b9c-d14a-47ff-b8a0-a630a91ea323"
    "&outgoing_message%5Badd%5D%5B0%5D%5Bauthor%5D%5Buser_id%5D=9720106"
    "&outgoing_message%5Badd%5D%5B0%5D%5Bauthor%5D%5Btype%5D=internal"
    "&outgoing_message%5Badd%5D%5B0%5D%5Borigin%5D=avito"
)

INCOMING_FORM = (
    "account%5Bsubdomain%5D=infoperegorodki"
    "&message%5Badd%5D%5B0%5D%5Bid%5D=dc47cf51-8567-4e93-882d-3a1642f965bc"
    "&message%5Badd%5D%5B0%5D%5Bchat_id%5D=91bcc9ea-2994-4e2c-8284-fc0985d88c4c"
    "&message%5Badd%5D%5B0%5D%5Btext%5D=%D0%AD%D1%82%D0%BE+%D0%B2%D1%82%D0%BE%D1%80%D0%B0%D1%8F"
    "&message%5Badd%5D%5B0%5D%5Bentity_type%5D=lead"
    "&message%5Badd%5D%5B0%5D%5Bentity_id%5D=26281521"
    "&message%5Badd%5D%5B0%5D%5Btype%5D=incoming"
    "&message%5Badd%5D%5B0%5D%5Bauthor%5D%5Bid%5D=7a57f121-fd52-4982-8f84-a99e98392a28"
    "&message%5Badd%5D%5B0%5D%5Bauthor%5D%5Btype%5D=external"
    "&message%5Badd%5D%5B0%5D%5Borigin%5D=avito"
)


def test_outgoing_form_is_parsed():
    payload = _parse_webhook_body(OUTGOING_FORM.encode())
    assert payload is not None
    assert payload["event_type"] == "add_outgoing_message"
    inner = payload["payload"]
    assert inner["lead_id"] == "26281521"
    assert inner["author"]["id"] == "9720106"  # user_id сотрудника, а не uuid чата
    assert inner["author"]["type"] == "internal"
    assert inner["origin"] == "avito"
    assert _is_outgoing(payload) is True


def test_incoming_form_is_not_outgoing():
    payload = _parse_webhook_body(INCOMING_FORM.encode())
    assert payload is not None
    assert payload["event_type"] == "add_message"
    assert payload["payload"]["lead_id"] == "26281521"
    assert payload["payload"]["text"] == "Это вторая"
    assert _is_outgoing(payload) is False


def test_json_chat_api_still_works():
    body = json.dumps({"event_type": "new_message", "payload": {"chat_id": "c1", "lead_id": 777}})
    payload = _parse_webhook_body(body.encode())
    assert payload == {"event_type": "new_message", "payload": {"chat_id": "c1", "lead_id": 777}}


def test_garbage_returns_none():
    assert _parse_webhook_body(b"") is None
    assert _parse_webhook_body(b"not json and not form") is None
    assert _parse_webhook_body(b"{}") == {}


class _FakeDb:
    """Подставная база: заявка не закреплена, сотрудник 9720106 = tg 1795684120."""

    def __init__(self):
        self.claimed = []

    async def get_lead_by_amo_id(self, amo_id):
        return {"id": 2057, "amo_lead_id": amo_id, "claimed_by": None}

    async def get_setting(self, key):
        return json.dumps({"9720106": 1795684120}) if key == "amo_resp_to_tg" else None

    async def claim_lead(self, lead_id, tg_id):
        self.claimed.append((lead_id, tg_id))
        return True


def test_outgoing_message_claims_lead():
    import asyncio

    from app.handlers.amocrm_webhook import _pipeline_auto_claim

    payload = _parse_webhook_body(OUTGOING_FORM.encode())
    db = _FakeDb()
    asyncio.run(_pipeline_auto_claim(db, payload))
    assert db.claimed == [(2057, 1795684120)]


def test_incoming_message_does_not_claim():
    import asyncio

    from app.handlers.amocrm_webhook import _pipeline_auto_claim

    payload = _parse_webhook_body(INCOMING_FORM.encode())
    db = _FakeDb()
    asyncio.run(_pipeline_auto_claim(db, payload))
    assert db.claimed == []
