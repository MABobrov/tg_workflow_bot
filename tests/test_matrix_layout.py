# -*- coding: utf-8 -*-
"""«Этапы работы»: адрес слева, значки справа; правило адреса (owner 02.01.2027)."""
from app.rp_start_card import _addr_cell, _data_rows, vw


def _inv(addr):
    return {
        "id": 1, "object_address": addr, "assigned_to": 0, "edo_task_id": None,
        "zp_installer_status": "", "cost_metal": 0, "cost_glass": 0,
        "cost_loaders": 0, "cost_logistics": 0, "cost_extra_mat": 0,
        "cost_extra_svc": 0,
    }


def test_addr_cell_moscow_without_g_prefix_gives_street():
    assert _addr_cell("Москва. Ленинский пр-т,38А/1.корп.В", 8) == "Ленинск…"
    assert _addr_cell("Москва, Краснопресненская наб. 12", 8) == "Красноп…"
    assert _addr_cell("Москва, Поселок Газопровод, 101к10", 8) == "Поселок…"
    assert _addr_cell("г. Химки, Новокуркинское ш., 1 ТЦ Парус", 8) == "Химки"


def test_matrix_row_address_left_icons_right_edge_32():
    line = _data_rows([_inv("Москва, Краснопресненская наб. 12")], {}, set(), 1, 8, "⬛")[0]
    assert line.startswith("Красноп… ")
    assert vw(line) == 32
    head = " " * 9 + " ".join(["🔩", "🔷", "💪", "🚚", "🧱", "🧾", "👷", "💰"])
    assert vw(head) == 32


def test_matrix_separator_half_line_before_credit_group(monkeypatch):
    import asyncio
    import app.rp_start_card as rsc

    bn = _inv("Москва, Краснопресненская наб. 12")
    bn.update(id=1, status="in_progress")
    kr = _inv("г. Химки, Новокуркинское ш., 1")
    kr.update(id=2, status="credit")

    async def fake_load(db):
        return [kr, bn], {}, set()

    monkeypatch.setattr(rsc, "_load", fake_load)
    txt = asyncio.run(rsc._matrix(object(), show_legend=False))
    lines = txt.splitlines()
    # одна черта — до половины строки, перед «◎ Кред.» (owner 02.01.2027); перед «Итого» черты нет
    sep_line = "━" * (32 // 2)
    assert lines[lines.index("◎ Кред.") - 1] == sep_line
    assert [x for x in lines if "━" in x] == [sep_line]
    i_it = [i for i, x in enumerate(lines) if x.startswith("Итого: 2")][0]
    assert lines[i_it - 1].startswith("Химки")


def test_matrix_no_credit_no_separator_before_absent_group(monkeypatch):
    import asyncio
    import app.rp_start_card as rsc

    bn = _inv("Москва, Краснопресненская наб. 12")
    bn.update(id=1, status="in_progress")

    async def fake_load(db):
        return [bn], {}, set()

    monkeypatch.setattr(rsc, "_load", fake_load)
    txt = asyncio.run(rsc._matrix(object(), show_legend=False))
    lines = txt.splitlines()
    assert "◎ Кред." not in lines
    assert not any("━" in x for x in lines)


def test_matrix_gd_width_43_icons_at_right_edge(monkeypatch):
    import asyncio
    import app.rp_start_card as rsc

    bn = _inv("Москва, Краснопресненская наб. 12")
    bn.update(id=1, status="in_progress")
    kr = _inv("г. Химки, Новокуркинское ш., 1")
    kr.update(id=2, status="credit")

    async def fake_load(db):
        return [kr, bn], {}, set()

    monkeypatch.setattr(rsc, "_load", fake_load)
    txt = asyncio.run(rsc._matrix(object(), show_legend=False, empty="⬛", width=43))
    lines = txt.splitlines()
    head = lines[1].replace("<pre>", "")
    assert head.startswith(" " * 20 + "🔩")
    assert vw(head) == 43
    row_bn = [x for x in lines if x.startswith("Красноп…")][0]
    row_kr = [x for x in lines if x.startswith("Химки")][0]
    assert vw(row_bn) == 43 and row_bn.startswith("Красноп… ")
    assert vw(row_kr) == 43 and row_kr.startswith("Химки    ")
    assert lines[lines.index("◎ Кред.") - 1] == "━" * (43 // 2)
