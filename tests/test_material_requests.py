# Слово владельца 31.12.2026: автозаявки на материалы «Металл» и «Стекло»
# (создаются после «✅ Подтвердить оплату» ГД), карточка Игорю «🏗 Новый объект»
# с кнопкой «Взять в работу», новые столбцы выгрузки «экспортОРГ объекты» AC–AH.
from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace
from typing import Any

from app.db import Database
from app.enums import Role, TaskStatus, TaskType
from app.integrations.sheets import GoogleSheetsService
from app.keyboards import task_actions_kb
from app.services import material_requests as mr
from app.services.material_requests import (
    close_material_requests_for_payment,
    create_material_requests,
)
from app.services.new_object import notify_new_object
from app.services.sheets_sync import _export_org_objects

GD_ID = 1001
RP_ID = 1002
INST_ID = 1003
MGR_ID = 1004


class _FakeBot:
    def __init__(self, sent: list[tuple[int, str, Any]]) -> None:
        self.sent = sent

    async def send_message(self, chat_id, text, reply_markup=None):  # noqa: ANN001
        self.sent.append((int(chat_id), str(text), reply_markup))
        return SimpleNamespace(message_id=1)


class _FakeNotifier:
    def __init__(self) -> None:
        self.sent: list[tuple[int, str, Any]] = []
        self.bot = _FakeBot(self.sent)

    async def safe_send(self, chat_id, text, reply_markup=None):  # noqa: ANN001
        self.sent.append((int(chat_id), str(text), reply_markup))
        return True


class _StubSheets:
    def __init__(self) -> None:
        self.rows: list[list[Any]] = []

    async def upsert_org_export(self, rows: list[list[Any]]) -> int:
        self.rows = rows
        return len(rows)


def _config() -> SimpleNamespace:
    return SimpleNamespace(
        admin_ids=set(),
        timezone="Europe/Moscow",
        get_role_id=lambda role: None,
        get_role_username=lambda role: None,
    )


def _callbacks(markup: Any) -> list[str]:
    if markup is None:
        return []
    rows = getattr(markup, "inline_keyboard", None) or []
    return [btn.callback_data or "" for row in rows for btn in row]


def _texts(markup: Any) -> list[str]:
    if markup is None:
        return []
    rows = getattr(markup, "inline_keyboard", None) or []
    return [btn.text for row in rows for btn in row]


async def _mk_db(tmp_path) -> Database:
    db = Database(str(tmp_path / "bot.sqlite3"))
    await db.connect()
    await db.init_schema()
    await db.upsert_user(GD_ID, "gd_user", "ГД Тест")
    await db.set_user_role(GD_ID, Role.GD)
    await db.upsert_user(RP_ID, "rp_user", "РП Тест")
    await db.set_user_role(RP_ID, Role.RP)
    await db.upsert_user(INST_ID, "Bykanov", "Игорь Быканов")
    await db.set_user_role(INST_ID, Role.INSTALLER)
    await db.upsert_user(MGR_ID, "mgr_user", "Менеджер Тест")
    await db.set_user_role(MGR_ID, Role.MANAGER_KV)
    await db.set_setting("default_gd_id", str(GD_ID))
    await db.set_setting("default_rp_id", str(RP_ID))
    return db


async def _mk_invoice(db: Database, number: str = "311226-1КВ") -> int:
    inv_id = await db.create_invoice(
        invoice_number=number,
        project_id=None,
        created_by=MGR_ID,
        creator_role="manager_kv",
        amount=300_000.0,
        object_address="Москва, ул. Тестовая, 1",
    )
    await db.update_invoice(
        inv_id,
        client_name="ООО Тест",
        deadline_days=30,
        deadline_end_date="2027-01-30",
        profile_series="ПВХ 70",
        profile_color="белый",
        glass_type="Триплекс 8",
        area_m2=12.5,
        partition_type="Каркасная",
    )
    return inv_id


def _noop_refresh(monkeypatch) -> None:
    async def _noop(*args, **kwargs):  # noqa: ANN001
        return None

    monkeypatch.setattr(mr, "refresh_recipient_keyboard", _noop)


def test_material_requests_created_for_metal_and_glass(tmp_path, monkeypatch) -> None:
    """Свежий счёт → две заявки: РП карточки с «📎 Счёт ГД», ГД задачи-заявки."""
    _noop_refresh(monkeypatch)

    async def scenario():
        db = await _mk_db(tmp_path)
        try:
            inv_id = await _mk_invoice(db)
            inv = await db.get_invoice(inv_id)
            notifier = _FakeNotifier()
            created = await create_material_requests(
                db, _config(), notifier, inv, actor_id=GD_ID,
            )
            tasks = await db.search_tasks_by_payload(
                field="invoice_id", value=str(inv_id),
                type_filter=[TaskType.INVOICE_PAYMENT], limit=20,
            )
            return inv_id, created, tasks, notifier
        finally:
            await db.close()

    inv_id, created, tasks, notifier = asyncio.run(scenario())
    assert sorted(created) == ["glass", "metal"]
    assert len(tasks) == 2, tasks
    by_mat: dict[str, dict] = {}
    for t in tasks:
        p = json.loads(t["payload_json"])
        by_mat[p["material_type"]] = p
        assert p["source"] == "material_request"
        assert int(p["parent_invoice_id"]) == int(p["invoice_id"]) == inv_id
        assert "amount" not in p, "у заявки нет суммы — оплачивать нечего"
        assert t["status"] == TaskStatus.OPEN
        assert int(t["assigned_to"]) == GD_ID
    assert set(by_mat) == {"metal", "glass"}

    rp_msgs = [(txt, kb) for cid, txt, kb in notifier.sent if cid == RP_ID]
    gd_msgs = [(txt, kb) for cid, txt, kb in notifier.sent if cid == GD_ID]
    assert len(rp_msgs) == 2, notifier.sent
    assert len(gd_msgs) == 2, notifier.sent
    assert all("Заявка на материалы" in txt for txt, _ in rp_msgs + gd_msgs)

    rp_cbs = sorted(
        cb for _, kb in rp_msgs for cb in _callbacks(kb)
        if cb.startswith("rp_work:send_inv_gd_mat:")
    )
    assert rp_cbs == sorted([
        f"rp_work:send_inv_gd_mat:{inv_id}:metal",
        f"rp_work:send_inv_gd_mat:{inv_id}:glass",
    ]), rp_cbs
    # ГД: в карточке заявки нет кнопок оплаты — только «🚫 Снять заявку».
    for _, kb in gd_msgs:
        texts = _texts(kb)
        assert texts == ["🚫 Снять заявку"], texts
        assert all(cb.endswith(":cancel") for cb in _callbacks(kb))


def test_material_requests_dedup_by_payment_and_open_invoice(tmp_path, monkeypatch) -> None:
    """Металл уже оплачен (profile) → заявки «Металл» нет; по стеклу уже ждёт
    настоящий счёт ГД → заявки «Стекло» тоже нет."""
    _noop_refresh(monkeypatch)

    async def scenario():
        db = await _mk_db(tmp_path)
        try:
            inv_id = await _mk_invoice(db)
            await db.create_supplier_payment(
                parent_invoice_id=inv_id, amount=50_000.0,
                material_type="profile", created_by=GD_ID,
            )
            await db.create_task(
                project_id=None, type_=TaskType.INVOICE_PAYMENT,
                status=TaskStatus.OPEN, created_by=RP_ID, assigned_to=GD_ID,
                due_at_iso=None,
                payload={
                    "invoice_id": inv_id, "parent_invoice_id": inv_id,
                    "invoice_number": "311226-1КВ", "amount": 70_000.0,
                    "material_type": "glass", "sender_id": RP_ID,
                },
            )
            inv = await db.get_invoice(inv_id)
            notifier = _FakeNotifier()
            created = await create_material_requests(
                db, _config(), notifier, inv, actor_id=GD_ID,
            )
            return created, notifier
        finally:
            await db.close()

    created, notifier = asyncio.run(scenario())
    assert created == [], created
    assert notifier.sent == [], notifier.sent


def test_material_request_kb_has_no_pay_buttons() -> None:
    task = {
        "id": 55,
        "type": TaskType.INVOICE_PAYMENT,
        "status": TaskStatus.OPEN,
        "accepted_at": None,
        "payload_json": json.dumps({
            "invoice_id": 1, "parent_invoice_id": 1,
            "material_type": "metal", "source": "material_request",
        }),
    }
    kb = task_actions_kb(task)
    assert _texts(kb) == ["🚫 Снять заявку"], _texts(kb)
    assert _callbacks(kb) == ["task:55:cancel"], _callbacks(kb)


def test_new_object_card_goes_to_installer(tmp_path) -> None:
    """Карточка «🏗 Новый объект» с кнопкой instwork:take:<id>, отметка в БД."""
    async def scenario():
        db = await _mk_db(tmp_path)
        try:
            inv_id = await _mk_invoice(db)
            inv = await db.get_invoice(inv_id)
            notifier = _FakeNotifier()
            sent = await notify_new_object(db, notifier, inv)
            fresh = await db.get_invoice(inv_id)
            return inv_id, sent, notifier, fresh
        finally:
            await db.close()

    inv_id, sent, notifier, fresh = asyncio.run(scenario())
    assert sent == [INST_ID]
    inst_msgs = [(txt, kb) for cid, txt, kb in notifier.sent if cid == INST_ID]
    assert len(inst_msgs) == 1
    text, kb = inst_msgs[0]
    assert "Новый объект" in text
    assert "311226-1КВ" in text
    mgr_line = next(ln for ln in text.splitlines() if "Менеджер:" in ln).replace("</pre>", "")
    assert mgr_line.strip() == "Менеджер: Менеджер Тест", mgr_line
    assert "…" not in mgr_line, mgr_line
    assert _callbacks(kb) == [f"instwork:take:{inv_id}"]
    assert "Взять в работу" in _texts(kb)[0]
    assert fresh.get("new_object_notified_at"), fresh


def test_new_object_card_sab_manager_label() -> None:
    """САБ-счёт (создатель ГД): «Менеджер: САБ»; КВ-счёт — имя менеджера."""
    from app.services.new_object import new_object_card_text

    text = new_object_card_text(
        {"id": 95, "invoice_number": "261224-2САБ",
         "object_address": "Москва. Ленинский пр-т,38А/1.корп.В",
         "client_name": "Элеонора", "amount": 553000.0, "creator_role": "gd"},
        "ИнфоПерегородки (@Crimskiy)",
    )
    assert "Менеджер: САБ" in text
    assert "ИнфоПерегородки" not in text
    assert "Адрес: Ленинский пр-т" in text

    kv = new_object_card_text(
        {"id": 93, "invoice_number": "261130-1КВ",
         "object_address": "Москва, Поселок Газопровод, 101к10",
         "client_name": "ООО Тест", "amount": 135000.0, "creator_role": "manager_kv"},
        "Кирилл (@vinogradovvKK)",
    )
    assert "Менеджер: Кирилл" in kv
    assert "САБ" not in kv


def test_close_material_requests_for_payment_group(tmp_path, monkeypatch) -> None:
    """Ручная оплата «profile» закрывает заявку «metal», «glass» остаётся."""
    _noop_refresh(monkeypatch)

    async def scenario():
        db = await _mk_db(tmp_path)
        try:
            inv_id = await _mk_invoice(db)
            inv = await db.get_invoice(inv_id)
            await create_material_requests(
                db, _config(), _FakeNotifier(), inv, actor_id=GD_ID,
            )
            closed = await close_material_requests_for_payment(
                db, inv_id, "profile", actor_id=GD_ID, replaced_by_task_id=777,
            )
            tasks = await db.search_tasks_by_payload(
                field="invoice_id", value=str(inv_id),
                type_filter=[TaskType.INVOICE_PAYMENT], limit=20,
            )
            return closed, tasks
        finally:
            await db.close()

    closed, tasks = asyncio.run(scenario())
    assert len(closed) == 1, closed
    by_mat = {json.loads(t["payload_json"])["material_type"]: t for t in tasks}
    metal = by_mat["metal"]
    glass = by_mat["glass"]
    assert metal["status"] == TaskStatus.REJECTED
    assert int(metal["id"]) in closed
    mp = json.loads(metal["payload_json"])
    assert mp["closed_reason"] == "supplier_payment_recorded"
    assert mp["replaced_by_task_id"] == 777
    assert glass["status"] == TaskStatus.OPEN


def test_org_export_new_columns_deadlines_profile_glass_area(tmp_path) -> None:
    """AC–AH выгрузки: сроки, дата оконч. сроков, профиль, стекло, площадь."""
    header = GoogleSheetsService.ORG_EXPORT_HEADER
    assert len(header) == 35, len(header)
    assert header[28] == "Сроки (дн)"
    assert header[29] == "Дата оконч. сроков"
    assert header[30] == "Серия профиля"
    assert header[31] == "Цвет профиля"
    assert header[32] == "Тип стекла"
    assert header[33] == "Площадь м²"
    assert header[34] == "Тип перегородки"

    async def scenario():
        db = await _mk_db(tmp_path)
        try:
            inv_id = await _mk_invoice(db)
            parent = await db.get_invoice(inv_id)
            sheets = _StubSheets()
            count = await _export_org_objects(db, sheets, [(parent, "@mgr", None)])
            return count, sheets
        finally:
            await db.close()

    count, sheets = asyncio.run(scenario())
    assert count == 1
    row = sheets.rows[0]
    assert len(row) == 35, len(row)
    assert row[28] == 30, row
    assert row[29] == "2027-01-30", row
    assert row[30] == "ПВХ 70", row
    assert row[31] == "белый", row
    assert row[32] == "Триплекс 8", row
    assert abs(float(row[33]) - 12.5) < 0.01, row
    assert row[34] == "Каркасная", row
