"""№329 (owner 01.12): экран «🗓 Мой календарь» — только календарь эталонного
вида (карточки объектов над сеткой убраны), окно 15 дней вперёд, клетки:
🔩 металл · 🔷 стекло · ✅ монтаж · число; готовность = оплата + 4 раб. дня."""

from datetime import date, timedelta

from app.handlers.installer_new import (
    _INSTCAL_DAYS,
    _instcal_add_workdays,
    _instcal_cell,
    _instcal_days,
    _instcal_parse_date,
    _instcal_ready_sets,
    _instcal_screen,
)


def test_days_window_15():
    days = _instcal_days()
    today = date.today()
    assert len(days) == _INSTCAL_DAYS == 15
    assert days[0] == today
    assert days[-1] == today + timedelta(days=14)
    assert all(d.isoformat() != "" for d in days)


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


def test_cell_priority_and_blank():
    today = date.today()
    iso = today.isoformat()
    day_map = {iso: [7]}
    metal = {iso}
    glass = {iso}
    works = {iso}
    # ✅ монтаж > ❌ работы > 🔩 металл > 🔷 стекло > число; вне окна — ·
    assert _instcal_cell(today, True, day_map, metal, glass, works) == "✅"
    assert _instcal_cell(today, True, {}, metal, glass, works) == "❌"
    assert _instcal_cell(today, True, {}, metal, glass, {}) == "🔩"
    assert _instcal_cell(today, True, {}, {}, glass, {}) == "🔷"
    assert _instcal_cell(today, True, {}, {}, {}, {}) == f"{today.day:>2}"
    assert _instcal_cell(today, False, day_map, metal, glass, works) == "·"


def test_screen_objects_list_and_works_mark():
    today = date.today()
    iso_montazh = (today + timedelta(days=3)).isoformat()
    iso_works = (today + timedelta(days=2)).isoformat()
    metal = {(today + timedelta(days=1)).isoformat()}
    glass = set()
    screen = _instcal_screen(
        objs=[{"id": 7, "invoice_number": "261027-1НПН", "address": "ул. Тест",
               "readiness_metal": "", "readiness_glass": ""}],
        day_map={iso_montazh: [7]},
        nums={"7": "1"},
        metal=metal,
        glass=glass,
        works={iso_works: {"comment": "непредвиденные", "attachments": []}},
    )
    assert screen.startswith("<b>🗓  Мой календарь · ")
    assert "Пн Вт Ср Чт Пт Сб Вс" in screen
    assert "✅" in screen and "🔩" in screen and "❌" in screen
    assert "━" * 14 in screen
    assert "<i>🔩 металл · 🔷 стекло · ❌ работы · ✅ монтаж</i>" in screen
    # шпаргалка для всех ролей на первом этапе (owner 01.12)
    assert "Шпаргалка: тапни день" in screen
    # список объектов над сеткой возвращён (owner 01.12: «как было ранее»)
    assert "<b>Объекты:</b>" in screen
    assert "1. 261027-1НПН" in screen
    # сетка в <pre>
    assert "<pre>" in screen and "</pre>" in screen


def test_kb_buttons_first_variant_design():
    """Кнопки дат — первый вариант (owner 01.12): «пт 04» (день недели + число)
    с метками ✅/❌/📍."""
    from app.handlers.installer_new import _instcal_kb
    today = date.today()
    iso_works = (today + timedelta(days=1)).isoformat()
    b = _instcal_kb(
        objs=[{"id": 7, "invoice_number": "261027-1НПН", "address": "",
               "readiness_metal": "", "readiness_glass": ""}],
        day_map={},
        nums={"7": "1"},
        pick=None,
        works={iso_works: {"comment": "x", "attachments": []}},
    )
    texts = [
        btn.text for row in b.as_markup().inline_keyboard for btn in row
    ]
    day_buttons = [t for t in texts if t and t[-2:].isdigit()]
    assert day_buttons, texts
    for t in day_buttons:
        # день недели + число (первый вариант «пт 04»)
        assert t[-5:-3] in ("пн", "вт", "ср", "чт", "пт", "сб", "вс"), t
    wd = ("пн", "вт", "ср", "чт", "пт", "сб", "вс")[(today + timedelta(days=1)).weekday()]
    assert f"❌{wd} {today.day + 1:02d}" in texts
    # ряд работ появляется только при pick
    assert not any("Работы" in t for t in texts)
