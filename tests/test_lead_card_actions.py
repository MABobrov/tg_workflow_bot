"""Карточка лида Семёна: звонок по tel:, список сотрудников + удаление,
«Взять/Отказ», карточка после распределения с «Перераспределить», без дублей."""
from __future__ import annotations

import asyncio
import sys
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.callbacks import LeadCardCb
from app.db import Database
from app.enums import TaskStatus, TaskType
from app.handlers.leads import (
    lead_card_accept,
    lead_card_assign,
    lead_card_channel,
    lead_card_delete,
    lead_card_menu,
    lead_card_reject,
)
from app.services.lead_poller import (
    _lead_card_state_kb,
    _notify_roles_lead,
    _update_published_card,
)


class _FakeMessage:
    def __init__(self, chat_id: int = 999, message_id: int = 10) -> None:
        self.chat = SimpleNamespace(id=chat_id, type="private")
        self.message_id = message_id
        self.reply_markups: list[object] = []
        self.texts: list[tuple[str, object]] = []
        self.deleted = False

    async def edit_reply_markup(self, reply_markup=None):  # noqa: ANN001
        self.reply_markups.append(reply_markup)

    async def edit_text(self, text, reply_markup=None, **kwargs):  # noqa: ANN001, ANN003
        self.texts.append((str(text), reply_markup))

    async def delete(self) -> None:
        self.deleted = True


class _FakeBot:
    def __init__(self) -> None:
        self.sent: list[dict] = []
        self.edits: list[dict] = []
        self.deleted: list[tuple[int, int]] = []

    async def send_message(self, **kwargs):  # noqa: ANN003
        self.sent.append(kwargs)
        return SimpleNamespace(message_id=700 + len(self.sent))

    async def edit_message_text(self, **kwargs):  # noqa: ANN003
        self.edits.append(kwargs)

    async def delete_message(self, chat_id, message_id):  # noqa: ANN001
        self.deleted.append((int(chat_id), int(message_id)))


class _FakeNotifier:
    def __init__(self) -> None:
        self.bot = _FakeBot()
        self.work_chat_id = 100
        self.workchat_events_enabled = True
        self.sent: list[tuple[int, str, object]] = []

    async def safe_send(self, chat_id, text, reply_markup=None, **kwargs):  # noqa: ANN001, ANN003
        self.sent.append((int(chat_id), str(text), reply_markup))
        return True


class _FakeCb:
    def __init__(self, uid: int, message: _FakeMessage | None = None, username: str = "u") -> None:
        self.from_user = SimpleNamespace(id=uid, username=username)
        self.message = message
        self.answers: list[tuple[object, bool]] = []

    async def answer(self, text=None, show_alert=False):  # noqa: ANN001
        self.answers.append((text, show_alert))


class _FakeIntegrations:
    amocrm = None

    def __init__(self) -> None:
        self.synced: list[dict] = []

    async def sync_task(self, task, project_code=""):  # noqa: ANN001
        self.synced.append(task)


def _callbacks(markup) -> list[str]:  # noqa: ANN001
    rows = getattr(markup, "inline_keyboard", None) or []
    return [btn.callback_data or "" for row in rows for btn in row]


def _actions(markup) -> list[tuple[str, str]]:  # noqa: ANN001
    out: list[tuple[str, str]] = []
    for raw in _callbacks(markup):
        try:
            data = LeadCardCb.unpack(raw)
        except Exception:
            continue
        out.append((data.action, data.target))
    return out


async def _mk_db(tmp_path) -> Database:  # noqa: ANN001
    db = Database(str(tmp_path / "bot.sqlite3"))
    await db.connect()
    await db.init_schema()
    return db


async def _seed_users(db: Database, specs: list[tuple[int, str, str, str]]) -> None:
    for uid, username, full_name, role in specs:
        await db.upsert_user(uid, username, full_name)
        await db.conn.execute(
            "UPDATE users SET role = ?, is_active = 1 WHERE telegram_id = ?",
            (role, uid),
        )
    await db.conn.commit()


def _config() -> SimpleNamespace:
    return SimpleNamespace(admin_ids=set())


def test_phone_channel_sends_tel_link(tmp_path) -> None:
    """«Позвонить» → «Телефон» даёт кликабельную ссылку tel:, а не только контакт."""
    async def scenario() -> None:
        db = await _mk_db(tmp_path)
        await _seed_users(db, [(1, "gd", "ГД", "gd")])
        lead = await db.create_lead(
            amo_lead_id=501, name="Сделка #501", price=0, pipeline_id=1,
            status_id=58140186, responsible_user_id=0,
            phone="+79991234567",
        )
        await db.update_lead_note(
            501,
            "Имя: Сергей\nТелефон: +7 999 123-45-67\nСтраница: /contacts",
        )
        notifier = _FakeNotifier()
        cb = _FakeCb(1)
        await lead_card_channel(
            cb,
            LeadCardCb(lead_id=int(lead["id"]), action="chan", target="phone"),
            db=db, config=_config(), notifier=notifier,
        )
        assert notifier.sent, "сообщение со ссылкой на звонок не отправлено"
        sent_chat, sent_text, _ = notifier.sent[-1]
        assert sent_chat == 1
        assert 'href="tel:+79991234567"' in sent_text, sent_text
        assert "Позвонить" in sent_text
        await db.close()

    asyncio.run(scenario())


def test_calc_menu_lists_employees_and_delete(tmp_path) -> None:
    """«Лид на расчет» показывает список сотрудников и кнопку «Удалить»."""
    async def scenario() -> None:
        db = await _mk_db(tmp_path)
        await _seed_users(db, [
            (1, "gd", "ГД", "gd"),
            (2, "rp", "РП", "rp"),
            (3, "mgr", "Менеджер", "manager_kv"),
        ])
        lead = await db.create_lead(
            amo_lead_id=502, name="Сделка #502", price=0, pipeline_id=1,
            status_id=58140186, responsible_user_id=0,
        )
        msg = _FakeMessage()
        cb = _FakeCb(1, msg)
        await lead_card_menu(
            cb,
            LeadCardCb(lead_id=int(lead["id"]), action="calc"),
            db=db, config=_config(),
        )
        assert msg.reply_markups
        callbacks = _actions(msg.reply_markups[-1])
        assert ("assign", "3") in callbacks, callbacks
        assert ("delete", "") in callbacks, callbacks
        assert ("card", "") in callbacks, callbacks
        await db.close()

    asyncio.run(scenario())


def test_assign_sends_decision_card_and_distribute_notice(tmp_path) -> None:
    """Выбранному сотруднику — карточка «Взять/Отказ»; РП/ГД — «Распределена» + «Перераспределить»."""
    async def scenario() -> None:
        db = await _mk_db(tmp_path)
        await _seed_users(db, [
            (1, "rp", "Павел РП", "rp"),
            (2, "gd", "Сергей ГД", "gd"),
            (3, "mgr", "Кирилл Менеджер", "manager_kv"),
        ])
        lead = await db.create_lead(
            amo_lead_id=503, name="Сделка #503", price=0, pipeline_id=1,
            status_id=58140186, responsible_user_id=0,
        )
        await db.update_lead_note(503, "Имя: Клиент\nТелефон: +7 999 111-22-33")
        await db.set_lead_workchat_msg(int(lead["id"]), 555)
        notifier = _FakeNotifier()
        integrations = _FakeIntegrations()
        msg = _FakeMessage()
        cb = _FakeCb(1, msg, username="rp")
        await lead_card_assign(
            cb,
            LeadCardCb(lead_id=int(lead["id"]), action="assign", target="3"),
            db=db, config=_config(), notifier=notifier, integrations=integrations,
        )

        # Сотруднику 3 — карточка с «Взять» и «Отказ».
        to_assignee = [x for x in notifier.sent if x[0] == 3]
        assert to_assignee, notifier.sent
        decision_msgs = [
            x for x in to_assignee
            if any(a == "accept" for a, _ in _actions(x[2]))
        ]
        assert decision_msgs, notifier.sent
        decision_actions = _actions(decision_msgs[-1][2])
        assert ("accept", "") in decision_actions, decision_actions
        assert ("reject", "") in decision_actions, decision_actions

        # ГД 2 — вторая карточка «кому распределена» + «Перераспределить».
        to_gd = [x for x in notifier.sent if x[0] == 2]
        assert to_gd, notifier.sent
        assert "Распределена" in to_gd[-1][1]
        assert ("redist", "") in _actions(to_gd[-1][2])

        # Карточка, по которой нажали, стала «Распределена» + «Перераспределить».
        assert msg.texts
        assert "Распределена" in msg.texts[-1][0]
        distributed_actions = _actions(msg.texts[-1][1])
        assert ("redist", "") in distributed_actions
        assert not any(a in ("call", "calc") for a, _ in distributed_actions)

        # Карточка в рабочем чате тоже обновлена.
        assert notifier.bot.edits
        assert ("redist", "") in _actions(notifier.bot.edits[-1]["reply_markup"])

        row = await db.get_lead(int(lead["id"]))
        assert row["claimed_by"] == 3
        tasks = await db.list_tasks_for_user(3, limit=10)
        assert any(t["type"] == TaskType.ASSIGN_LEAD and t["assigned_to"] == 3 for t in tasks)
        await db.close()

    asyncio.run(scenario())


def test_accept_and_reject_employee_actions(tmp_path) -> None:
    """«Взять» закрывает выбор; «Отказ» освобождает заявку и уведомляет РП/ГД."""
    async def scenario() -> None:
        db = await _mk_db(tmp_path)
        await _seed_users(db, [
            (1, "rp", "Павел РП", "rp"),
            (2, "gd", "Сергей ГД", "gd"),
            (3, "mgr", "Кирилл Менеджер", "manager_kv"),
        ])
        lead = await db.create_lead(
            amo_lead_id=504, name="Сделка #504", price=0, pipeline_id=1,
            status_id=58140186, responsible_user_id=0,
        )
        lead_id = int(lead["id"])
        await db.assign_lead(lead_id, 3)
        task = await db.create_task(
            project_id=None, type_=TaskType.ASSIGN_LEAD, status=TaskStatus.OPEN,
            created_by=1, assigned_to=3, due_at_iso=None,
            payload={"lead_row_id": lead_id},
        )

        # «Взять»
        msg_take = _FakeMessage()
        cb_take = _FakeCb(3, msg_take)
        await lead_card_accept(
            cb_take, LeadCardCb(lead_id=lead_id, action="accept"), db=db, notifier=_FakeNotifier(),
        )
        assert msg_take.texts and "В работе" in msg_take.texts[-1][0]
        row = await db.get_lead(lead_id)
        assert row["claimed_by"] == 3

        # «Отказ»
        notifier = _FakeNotifier()
        msg_reject = _FakeMessage()
        cb_reject = _FakeCb(3, msg_reject)
        await lead_card_reject(
            cb_reject, LeadCardCb(lead_id=lead_id, action="reject"), db=db, notifier=notifier,
        )
        row = await db.get_lead(lead_id)
        assert row["claimed_by"] is None
        fresh_task = await db.get_task(int(task["id"]))
        assert fresh_task["status"] == TaskStatus.REJECTED
        assert msg_reject.texts and "Отказ" in msg_reject.texts[-1][0]
        notices = [x for x in notifier.sent if x[0] in (1, 2)]
        assert notices, notifier.sent
        assert any("отказался" in x[1] for x in notices)
        assert any(("redist", "") in _actions(x[2]) for x in notices)
        await db.close()

    asyncio.run(scenario())


def test_delete_lead_removes_card_and_marks_deleted(tmp_path) -> None:
    async def scenario() -> None:
        db = await _mk_db(tmp_path)
        await _seed_users(db, [(1, "gd", "ГД", "gd")])
        lead = await db.create_lead(
            amo_lead_id=505, name="Сделка #505", price=0, pipeline_id=1,
            status_id=58140186, responsible_user_id=0,
        )
        lead_id = int(lead["id"])
        await db.set_lead_workchat_msg(lead_id, 777)
        notifier = _FakeNotifier()
        msg = _FakeMessage()
        cb = _FakeCb(1, msg)
        await lead_card_delete(
            cb, LeadCardCb(lead_id=lead_id, action="delete"),
            db=db, config=_config(), notifier=notifier,
        )
        row = await db.get_lead(lead_id)
        assert row["deleted_at"]
        assert (100, 777) in notifier.bot.deleted
        assert msg.deleted
        await db.close()

    asyncio.run(scenario())


def test_roles_notify_is_idempotent_and_claimed_card_is_redistribute(tmp_path) -> None:
    """Повторная карточка РП/ГД не дублируется; распределённая — только «Перераспределить»."""
    async def scenario() -> None:
        db = await _mk_db(tmp_path)
        await _seed_users(db, [
            (1, "rp", "Павел РП", "rp"),
            (2, "gd", "Сергей ГД", "gd"),
        ])
        lead = await db.create_lead(
            amo_lead_id=506, name="Сделка #506", price=0, pipeline_id=1,
            status_id=58140186, responsible_user_id=0,
        )
        lead_id = int(lead["id"])
        notifier = _FakeNotifier()
        await _notify_roles_lead(db, notifier, lead)
        assert len(notifier.sent) == 2
        await _notify_roles_lead(db, notifier, lead)
        assert len(notifier.sent) == 2, "карточка РП/ГД отправлена повторно (дубль)"

        fresh = await db.get_lead(lead_id)
        assert fresh["roles_notified"] == 1
        kb = _lead_card_state_kb(fresh)
        cbs = _actions(kb)
        assert any(a == "call" for a, _ in cbs) and any(a == "calc" for a, _ in cbs)

        await db.assign_lead(lead_id, 1)
        fresh = await db.get_lead(lead_id)
        kb = _lead_card_state_kb(fresh)
        cbs = _actions(kb)
        assert any(a == "redist" for a, _ in cbs)
        assert not any(a in ("call", "calc") for a, _ in cbs)

        # Перерендер рабочей карточки после распределения не возвращает старые кнопки.
        await db.set_lead_workchat_msg(lead_id, 888)
        fresh = await db.get_lead(lead_id)
        await _update_published_card(db, notifier, fresh)
        assert notifier.bot.edits
        edit_cbs = _actions(notifier.bot.edits[-1]["reply_markup"])
        assert any(a == "redist" for a, _ in edit_cbs)
        assert not any(a in ("call", "calc") for a, _ in edit_cbs)

        # После распределения первичная рассылка РП/ГД не шлётся.
        before = len(notifier.sent)
        await _notify_roles_lead(db, notifier, fresh)
        assert len(notifier.sent) == before
        await db.close()

    asyncio.run(scenario())
