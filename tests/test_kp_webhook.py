"""Карточка «Отправлено КП» из бота Анны Викторовны (слово владельца 02.12)."""

import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.handlers.kp_webhook import handle_kp_webhook, kp_card_text


class _FakeRequest:
    def __init__(self, payload, headers=None):
        self._payload = payload
        self.headers = headers or {}
        self.remote = "172.17.0.1"

    async def json(self):
        return self._payload


class _FakeNotifier:
    def __init__(self):
        self.sent: list[str] = []

    async def notify_workchat(self, text: str) -> None:
        self.sent.append(text)


def test_card_has_all_lines() -> None:
    text = kp_card_text(
        {
            "client_name": "Ирина Валерьевна",
            "price": 253000,
            "kp_number": "261202-7КС",
            "channel": "Авито",
            "amo_lead_id": 26162829,
        }
    )
    assert text.startswith("<b>📄  Отправлено КП</b>")
    assert "Имя" in text and "Ирина Валерьевна" in text
    assert "Сумма" in text and "253 000 ₽" in text
    assert "КП" in text and "261202-7КС" in text
    assert "Канал" in text and "Авито" in text
    assert "Сделка" in text and "26162829" in text


def test_card_without_price_and_number() -> None:
    text = kp_card_text({"client_name": "Иван"})
    assert "Иван" in text
    assert "Сумма" not in text
    assert "261202" not in text


def test_handler_rejects_wrong_secret() -> None:
    notifier = _FakeNotifier()
    response = asyncio.run(
        handle_kp_webhook(
            _FakeRequest({"client_name": "Иван"}, {"X-Webhook-Secret": "bad"}),
            secret="good",
            notifier=notifier,
        )
    )
    assert response.status == 403
    assert notifier.sent == []


def test_handler_publishes_card() -> None:
    notifier = _FakeNotifier()
    response = asyncio.run(
        handle_kp_webhook(
            _FakeRequest(
                {"client_name": "Иван", "amo_lead_id": 1, "price": "100 000"},
                {"X-Webhook-Secret": "good"},
            ),
            secret="good",
            notifier=notifier,
        )
    )
    assert response.status == 200
    assert len(notifier.sent) == 1
    assert "Отправлено КП" in notifier.sent[0]
