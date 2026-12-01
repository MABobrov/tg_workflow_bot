"""№329/№412 (owner 01.12): «🗓 Мой календарь» — обычный календарь на кнопках:
шапка дней недели, окно 3 полные недели с понедельника, в кнопке число месяца,
№ объекта и материал (🔩 металл / 🔷 стекло), метка работ ❌; цвета — как
зелёная подсветка органайзера (монтаж — зелёный, работы — красный, привоз — синий).
Готовность = оплата + 4 раб. дня."""

from datetime import date, timedelta

from app.handlers.installer_new import (
    _INSTCAL_DAYS,
    _instcal_add_workdays,
    _instcal_day_label,
    _instcal_days,
    _instcal_kb,
    _instcal_obj_icons,
    _instcal_parse_date,
    _instcal_ready_sets,
    _instcal_screen,
    _instcal_short_address,
)


def test_days_window_three_weeks_from_monday():
    days = _instcal_days()
    today = date.today()
    monday = today - timedelta(days=today.weekday())
    assert _INSTCAL_DAYS == 21
    assert len(days) == 21
    assert days[0] == monday
    assert days[0].weekday() == 0
    assert days[-1] == monday + timedelta(days=20)


def test_add_workdays():
    # Пт 27.11.2026 + 4 раб. дня → Чт 03.12 (сб/вс пропускаются)
    assert _instcal_add_workdays(date(2026, 11, 27), 4) == date(2026, 12, 3)
    # Пн + 4 раб. дня → Пт той же недели
    assert _instcal_add_workdays(date(2026, 11, 30), 4) == date(2026, 12, 4)


def test_parse_date_formats():
    assert _instcal_parse_date("2026-12-01") == date(2026, 12, 1)
    assert _instcal_parse_date("01.12.2026") == date(2026, 12, 1)
    assert _instcal_parse_date("") is None
    assert _instcal_parse_date("мусор") is None


def test_ready_sets():
    objs = [
        # оплата металл пн 30.11 → готовность пт 04.12
        {"readiness_metal": "2026-11-30", "readiness_glass": ""},
        # оплата стекло пт 27.11 → готовность чт 03.12
        {"readiness_metal": "", "readiness_glass": "27.11.2026"},
        {"readiness_metal": "мусор", "readiness_glass": ""},
    ]
    metal, glass = _instcal_ready_sets(objs)
    assert metal == {"2026-12-04"}
    assert glass == {"2026-12-03"}


def test_day_label_number_object_material():
    iso = "2026-12-04"
    # обычный день — ни значка, ни цвета
    assert _instcal_day_label(iso, {}, {}, set(), set(), set()) == ("", None)
    # привоз металла — 🔩 и синий
    assert _instcal_day_label(iso, {}, {}, {iso}, set(), set()) == ("🔩", "primary")
    # привоз стекла — 🔷 и синий
    assert _instcal_day_label(iso, {}, {}, set(), {iso}, set()) == ("🔷", "primary")
    # день монтажа объекта №2 — «№2» и зелёный
    assert _instcal_day_label(iso, {iso: [7]}, {"7": "2"}, set(), set(), set()) == ("№2", "success")
    # число + объект + материал: монтаж объекта №1 в день привоза металла
    assert _instcal_day_label(iso, {iso: [7]}, {"7": "1"}, {iso}, set(), set()) == ("№1 🔩", "success")
    # ручные работы — ❌ и красный
    assert _instcal_day_label(iso, {}, {}, set(), set(), {iso}) == ("❌", "danger")


def test_short_address_moscow_street_and_city():
    # Москва → улица (как формула листа «Органайзер Игорь»)
    assert _instcal_short_address("г. Москва, ул. Тест, 1") == "ул. Тест, 1"
    # не Москва → город
    assert _instcal_short_address("г. Химки, Новокуркинское ш., 1") == "Химки"
    # деревня/посёлок — по правилу листа берётся «д. …»
    assert _instcal_short_address("Московская обл., д. Захарово, ул. Заречная") == "Захарово"
    assert _instcal_short_address("") == "—"


def test_obj_icons_by_invoice_sum():
    assert _instcal_obj_icons({"cost_metal": 260481.9, "cost_glass": 0}) == "🔩"
    assert _instcal_obj_icons({"cost_metal": 0, "cost_glass": 58065.15}) == "🔷"
    assert _instcal_obj_icons({"cost_metal": 100, "cost_glass": 50}) == "🔩🔷"
    assert _instcal_obj_icons({"cost_metal": 0, "cost_glass": 0}) == ""


def test_screen_objects_addresses_no_counts():
    today = date.today()
    iso_montazh = (today + timedelta(days=3)).isoformat()
    screen = _instcal_screen(
        objs=[{"id": 7, "invoice_number": "261027-1НПН",
               "object_address": "г. Москва, ул. Тест, 1",
               "cost_metal": 100, "cost_glass": 50,
               "readiness_metal": "", "readiness_glass": ""}],
        day_map={iso_montazh: [7]},
        nums={"7": "1"},
        metal={(today + timedelta(days=1)).isoformat()},
        glass=set(),
        works={(today + timedelta(days=2)).isoformat(): {"comment": "x", "attachments": []}},
    )
    assert screen.startswith("<b>🗓  Мой календарь · ")
    assert "1. ул. Тест, 1 🔩🔷" in screen
    assert "<i>🔩 металл · 🔷 стекло</i>" in screen
    assert "Сохранить" in screen
    # строки перечисления и ✅/❌ из подсказки убраны (owner 02.12)
    assert "🔩 1 ·" not in screen
    assert "№1 — объект" not in screen
    assert "✅" not in screen
    assert "❌" not in screen
    # сетки в тексте больше нет — она на кнопках
    assert "<pre>" not in screen


def test_kb_week_header_and_day_buttons():
    today = date.today()
    iso_works = (today + timedelta(days=1)).isoformat()
    iso_metal = (today + timedelta(days=2)).isoformat()
    iso_montazh = (today + timedelta(days=3)).isoformat()
    b = _instcal_kb(
        objs=[{"id": 7, "invoice_number": "261027-1НПН", "address": "",
               "readiness_metal": "", "readiness_glass": ""}],
        day_map={iso_montazh: [7]},
        nums={"7": "1"},
        pick=None,
        works={iso_works: {"comment": "x", "attachments": []}},
        metal={iso_metal},
        glass=set(),
    )
    rows = b.as_markup().inline_keyboard
    assert [btn.text for btn in rows[0]] == ["Пн", "Вт", "Ср", "Чт", "Пт", "Сб", "Вс"]
    day_rows = rows[1:4]
    assert len(day_rows) == 3
    assert all(len(row) == 7 for row in day_rows)
    styles = {btn.text: btn.style for row in day_rows for btn in row}
    assert styles[f"{(today + timedelta(days=1)).day:02d} ❌"] == "danger"
    assert styles[f"{(today + timedelta(days=2)).day:02d} 🔩"] == "primary"
    assert styles[f"{(today + timedelta(days=3)).day:02d} №1"] == "success"
    # прошедшие дни не гаснут — ни одной клетки-заглушки (owner 02.12)
    assert all(btn.text != "·" for row in day_rows for btn in row)
    # ряд работ появляется только при pick
    assert not any("Работы" in btn.text for row in rows for btn in row)


def test_kb_past_days_keep_delivery_marks():
    days = _instcal_days()
    first_iso = days[0].isoformat()
    b = _instcal_kb(
        objs=[{"id": 7, "invoice_number": "261027-1НПН", "address": "",
               "readiness_metal": "", "readiness_glass": ""}],
        day_map={},
        nums={"7": "1"},
        pick=None,
        works={},
        metal={first_iso},
        glass=set(),
    )
    cells = [btn for row in b.as_markup().inline_keyboard[1:] for btn in row]
    assert all(btn.text != "·" for btn in cells)
    first = next(
        btn for btn in cells if btn.text.endswith(f"{days[0].day:02d} 🔩"))
    assert first.style == "primary"
