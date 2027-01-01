from __future__ import annotations

from app.db import Database
from app.enums import Role


def test_latin_invoice_suffix_is_cyrillic_role(tmp_path) -> None:
    """Латинские двойники в аббревиатуре номера (SAB, KV, KIA, NPN) дают ту же роль, что кириллица."""
    db = Database(str(tmp_path / "bot.sqlite3"))

    assert db._infer_invoice_creator_role("261222-1SAB") == Role.GD
    assert db._infer_invoice_creator_role("261222-1SAB-1") == Role.GD
    assert db._infer_invoice_creator_role("261229-1KV") == Role.MANAGER_KV
    assert db._infer_invoice_creator_role("261218-1KIA") == Role.MANAGER_KIA
    assert db._infer_invoice_creator_role("261218-1NPN") == Role.MANAGER_NPN
    assert db._infer_invoice_creator_role("261222-1САБ") == Role.GD
    assert db._infer_invoice_creator_role("261222-99") == Role.MANAGER_NPN
