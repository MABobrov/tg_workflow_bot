# -*- coding: utf-8 -*-
"""Секция «Счета в работе» ГД-карточки: строки, подписи, ширины (owner 02.01.2027)."""
from app.utils import _format_gd_inwork_section


def _plain(txt: str) -> str:
    for tag in ("<b>", "</b>", "<pre>", "</pre>"):
        txt = txt.replace(tag, "")
    return txt


def _render(**kw) -> str:
    base = dict(
        inv_pay=0, paid_today_inv=0, in_progress=0, inv_year=0,
        credit_count=0, credit_year=0, acc_tasks=0, acc_msgs=0, unread_msgs=0,
    )
    base.update(kw)
    return _format_gd_inwork_section(**base)


def test_inwork_section_rows_and_labels():
    plain = _plain(_render(
        inv_pay=3, paid_today_inv=2, in_progress=5, inv_year=40,
        credit_count=4, credit_year=7, acc_tasks=1, acc_msgs=2, unread_msgs=6,
    ))
    assert "Оплата поставщику" not in plain
    assert "Итого" not in plain
    lines = [ln for ln in plain.split("\n") if ln.strip()]
    assert lines[0] == "📋  Счета в работе"
    pay = next(ln for ln in lines if "Счета на оплату" in ln)
    assert pay.split("·")[0].strip().endswith("3")
    assert "2 опл." in pay
    acc = next(ln for ln in lines if "Бухгалтерия" in ln)
    assert acc.split("·")[0].strip().endswith("1")
    assert "2 сообщ." in acc
    assert any("В работе" in ln and "40 /год" in ln for ln in lines)
    assert any("Кредит" in ln and "7 /год" in ln for ln in lines)
    assert lines[-1].strip().startswith("Входящие сообщения")
    assert lines[-1].strip().endswith("6")
    assert "━" in plain


def test_inwork_section_zero_counts_and_widths():
    lines = _plain(_render()).split("\n")
    pay = next(ln for ln in lines if "Счета на оплату" in ln)
    acc = next(ln for ln in lines if "Бухгалтерия" in ln)
    assert "0 опл." in pay
    assert "0 сообщ." in acc
    assert len(pay) <= 33, len(pay)
    assert len(acc) <= 35, len(acc)
