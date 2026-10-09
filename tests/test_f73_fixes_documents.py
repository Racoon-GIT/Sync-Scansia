"""List 2's documents, constants and productSet input (docs/f7.3-fixes-live-check.md §2, §3, §5):
each test-only document pinned byte for byte, the old activation body pinned against the 619e6ae
module itself, Magazzino beside Promo, the polling and cap constants the table states."""
from __future__ import annotations

import json
import re
import subprocess
import sys
import types
from pathlib import Path

import pytest

from backend.shopify import ops
from f73_live import contract, documents
from f73_live.documents import BY_NAME, DOCUMENTS

ROOT = Path(__file__).resolve().parents[1]
SPEC = ROOT / "docs" / "f7.3-fixes-live-check.md"
P = contract.PROMO
M = contract.MAGAZZINO


def _git_show(rev: str, path: str) -> str:
    try:
        out = subprocess.run(["git", "-C", str(ROOT), "show", f"{rev}:{path}"], capture_output=True, text=True,
                             timeout=30)
    except (OSError, subprocess.SubprocessError):
        pytest.skip("git is not available")
    if out.returncode != 0:
        pytest.skip(f"{rev} is not in this clone")
    return out.stdout


def _spec_documents() -> dict:
    """The two documents of list 2 §2's graphql fence: name (from its ``# T.<name> — …`` comment) → the
    line below the comment."""
    block = re.search(r"```graphql\n(.*?)```", SPEC.read_text(encoding="utf-8"), re.S)
    assert block is not None, "list 2 §2 has no graphql fence"
    lines = block.group(1).splitlines()
    return {m.group(1): lines[i + 1] for i, line in enumerate(lines) if (m := re.match(r"# (T\.\w+) ", line))}


def _old_ops():
    """``backend/shopify/ops.py`` at 619e6ae, executed as a module of its own (the fix branch's ops.py
    no longer has the old activation) — registered in sys.modules while it runs: a dataclass looks
    its module up there."""
    name = "f73_ops_619e6ae"
    module = types.ModuleType(name)
    sys.modules[name] = module
    try:
        exec(compile(_git_show("619e6ae", "backend/shopify/ops.py"), f"{name}.py", "exec"), module.__dict__)
    finally:
        sys.modules.pop(name, None)
    return module


# -- the documents ----------------------------------------------------------------------------------

def test_job_and_media_status_are_the_lists_text_byte_for_byte():
    spec = _spec_documents()
    assert set(spec) == {"T.job", "T.mediaStatus"}
    assert documents.JOB == spec["T.job"] == "query($id: ID!) { job(id: $id) { id done } }"
    assert documents.MEDIA_STATUS == spec["T.mediaStatus"]
    assert BY_NAME["T.job"].text is documents.JOB and BY_NAME["T.mediaStatus"].text is documents.MEDIA_STATUS


def test_the_old_activation_is_619e6ae_s_constant_byte_for_byte():
    rev, path, name = documents.ACTIVATE_OLD_SOURCE
    m = re.search(rf'^{name} = """(.*?)"""', _git_show(rev, path), re.S | re.M)
    assert m is not None
    assert documents.ACTIVATE_OLD == m.group(1)
    assert BY_NAME["T.activateOld"].text is documents.ACTIVATE_OLD and rev == "619e6ae"


def test_the_old_activation_is_the_619e6ae_module_s_value_and_its_body_is_that_modules_body():
    old = _old_ops()
    assert documents.ACTIVATE_OLD == old._INVENTORY_ACTIVATE
    for item, loc, key in (("gid://shopify/InventoryItem/1", P, "key-K8"), ("gid://shopify/InventoryItem/22", M, "k")):
        body = documents.activate_old_request(item, loc, key)
        assert body == old.activate_request(item, loc, key)                 # byte for byte
        assert json.loads(body)["variables"] == {"inventoryItemId": item, "locationId": loc, "available": 0,
                                                  "onHand": 0, "idempotencyKey": key}
        assert list(json.loads(body)["variables"]) == ["inventoryItemId", "locationId", "available", "onHand",
                                                        "idempotencyKey"]


def test_the_old_activation_is_not_the_fix_branch_s_and_never_the_same_text_as_d10():
    assert documents.ACTIVATE_OLD != ops._INVENTORY_ACTIVATE
    assert "$onHand" in documents.ACTIVATE_OLD and "$onHand" not in ops._INVENTORY_ACTIVATE
    assert BY_NAME["D10"].text is ops._INVENTORY_ACTIVATE                    # D10 stays the imported one
    assert json.loads(ops.activate_request("i", P, "k"))["variables"] == {
        "inventoryItemId": "i", "locationId": P, "available": 0, "idempotencyKey": "k"}      # `available` only


def test_the_three_documents_are_what_the_list_says_they_are():
    for name, (op, roots) in {"T.job": ("query", ("job",)), "T.mediaStatus": ("query", ("product",)),
                              "T.activateOld": ("mutation", ("inventoryActivate",))}.items():
        doc = BY_NAME[name]
        assert (doc.op, doc.roots, doc.source) == (op, roots, "f73_live.documents"), name
        assert DOCUMENTS[doc.text] is doc


# -- the constants ----------------------------------------------------------------------------------

def test_magazzino_is_the_orchestrators_read_and_never_promo():
    assert contract.MAGAZZINO == "gid://shopify/Location/8251572336" and contract.MAGAZZINO_NAME == "Magazzino"
    assert contract.MAGAZZINO != contract.PROMO and contract.PROMO_NAME == "Promo"


def test_the_polls_and_the_caps_are_the_lists():
    assert (contract.MEDIA_POLL_S, contract.MEDIA_POLL_FOR_S, contract.MEDIA_TRIES) == (5, 60, 12)   # R 1-12
    assert (contract.JOB_POLL_S, contract.JOB_POLL_FOR_S, contract.JOB_TRIES) == (3, 120, 40)        # R 1-40
    assert (contract.FIXES_MAX_RUN_CALLS, contract.FIXES_MAX_RUN_MUTATIONS, contract.FIXES_MAX_RUN_POSTS) == (
        130, 20, 190)
    assert contract.OUTLET_D6_READS == 3                                                          # S0.4: R 1-3
    assert (contract.MAX_CLEANUP_CALLS, contract.MAX_CLEANUP_MUTATIONS, contract.MAX_CLEANUP_POSTS) == (80, 20, 120)
    assert contract.RUN_DEADLINE_S == 15 * 60 and contract.SEARCH_POLL_S == 5 and contract.SEARCH_TRIES == 6


def test_the_keys_are_k1_to_k9_plus_kb_and_kc_and_ka_is_k9():
    assert contract.FIXES_KEY_NAMES == tuple(f"K{i}" for i in range(1, 10)) + ("KB", "KC")
    assert contract.FIXES_KEY_ALIASES == {"KA": "K9"} and "KA" not in contract.FIXES_KEY_NAMES
    assert contract.KEY_NAMES == ("K1", "K2", "K2.2", "K2.3", "K3", "K4", "K5", "K6", "K7", "K8", "K9")  # list 1's


# -- the productSet input ----------------------------------------------------------------------------

URLS = ["https://cdn.shopify.com/s/files/1/0001/a.jpg", "https://cdn.shopify.com/s/files/1/0001/b.jpg"]


def test_list_2_s_input_is_list_1_s_but_for_the_location_and_the_files():
    m = contract.Marker("202610091200")
    one, two = contract.product_set_input(m), contract.product_set_input_fixes(m, URLS)
    assert {k: v for k, v in two.items() if k not in ("variants", "files")} == {
        k: v for k, v in one.items() if k != "variants"}
    assert [v["sku"] for v in two["variants"]] == ["ZZF73LT202610091200"] * 2
    for a, b in zip(one["variants"], two["variants"]):
        assert {k: v for k, v in b.items() if k != "inventoryQuantities"} == {
            k: v for k, v in a.items() if k != "inventoryQuantities"}
        assert b["inventoryQuantities"] == [{"locationId": M, "name": "available", "quantity": 0}]
    assert two["files"] == [{"originalSource": u, "contentType": "IMAGE", "alt": ""} for u in URLS]
    assert P not in json.dumps(two) and two["status"] == "DRAFT" and "id" not in two     # no id: a create


def test_list_1_s_input_is_unchanged_by_list_2_s_builder():
    m = contract.Marker("202610091200")
    inp = contract.product_set_input(m)
    assert "files" not in inp and all(v["inventoryQuantities"] == [{"locationId": P, "name": "available", "quantity": 0}]
                                      for v in inp["variants"])
    assert list(inp) == ["title", "handle", "status", "vendor", "productType", "tags", "productOptions", "variants"]
