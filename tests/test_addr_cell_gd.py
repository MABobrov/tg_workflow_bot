from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from app.handlers.gd import _build_gd_invoices_view
from app.rp_start_card import _addr_cell


def _pre_lines(text: str) -> list[str]:
    body = text.split("<pre>", 1)[1].split("</pre>", 1)[0]
    return body.splitlines()


def test_addr_cell_keeps_full_street_for_gd_width():
    assert _addr_cell("г. Москва, Огородный проезд 16/1 к3", 28) == "Огородный проезд"
    assert _addr_cell("г. Москва, Краснопресненская наб., 12, п.6", 28) == "Краснопресненская"
    assert _addr_cell("г. Москва, 1я Тверская‐ Ямская д.2 стр. 1", 28) == "1я Тверская‐ Ямская"
    assert _addr_cell("г. Москва, 3-ий проезд Перово поля 8с10", 28) == "3-ий проезд Перово поля"


def test_card_addr_moscow_with_dot_keeps_street():
    """«Москва. Ленинский пр-т…» (счёт 261224-2САБ): точка — разделитель города."""
    from app.utils import card_addr

    assert card_addr("Москва. Ленинский пр-т,38А/1.корп.В") == "Ленинский пр-т"
    assert card_addr("г. Москва, Огородный проезд 16/1 к3") == "Огородный проезд"
    assert card_addr("Москва, Поселок Газопровод, 101к10") == "Поселок Газопровод"
    assert card_addr("г. Подольск ул. Поливановская 9к1") == "Подольск"


def test_addr_cell_ellipsis_on_word_boundary():
    assert _addr_cell("г. Москва, Огородный проезд 16/1", 12) == "Огородный…"
    clipped = _addr_cell("г. Москва, Оченьдлинноеназваниеулицы 5", 14)
    assert clipped.endswith("…") and len(clipped) <= 14
    assert _addr_cell("г. Подольск ул. Поливановская 9к1", 5) == "Подо…"


class _FakeDB:
    def __init__(self, addr: str):
        self.addr = addr

    async def list_tasks_for_user(self, **kwargs):
        return [{
            "id": 1,
            "created_by": 2,
            "creator_role": "rp",
            "payload_json": json.dumps({
                "invoice_number": "КВ 11",
                "amount": 1000,
                "material_type": "металл",
                "invoice_id": 5,
            }, ensure_ascii=False),
        }]

    async def get_invoice(self, invoice_id):
        return {"object_address": self.addr}

    async def get_user_optional(self, uid):
        return SimpleNamespace(full_name="Иван Петров")


@pytest.mark.asyncio
async def test_gd_invoice_card_shows_full_street_within_width():
    msgs = await _build_gd_invoices_view(_FakeDB("г. Москва, Огородный проезд 16/1 к3"), 1795684120)
    section = msgs[1][0]
    assert "Огородный проезд" in section
    assert "Огородный прое\n" not in section
    assert max(len(line) for line in _pre_lines(section)) <= 31


@pytest.mark.asyncio
async def test_gd_invoice_card_clips_long_street_by_word():
    msgs = await _build_gd_invoices_view(
        _FakeDB("г. Москва, Очень длинное название улицы которое не влезает 5"), 1795684120,
    )
    section = msgs[1][0]
    assert "Очень длинное название…" in section
    assert max(len(line) for line in _pre_lines(section)) <= 31
