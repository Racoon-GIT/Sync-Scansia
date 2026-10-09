"""f73_live's documents, pins and fixed values (brief item 1: F7's documents
imported, never copied; the test-only ones defined once; the type read off the
text; the @fdfaf2f control read pinned byte for byte)."""
from __future__ import annotations

import hashlib
import re
import subprocess
from pathlib import Path

import pytest

from backend.services import ledger, resolvers
from backend.shopify import ops
from backend.shopify.transport import is_mutation
from f73_live import contract, documents
from f73_live.documents import BY_NAME, DOCUMENTS, operation
from f73_live.guard import _has_key

ROOT = Path(__file__).resolve().parents[1]

F7_SOURCES = {
    "D1": ops._PRODUCT_DUPLICATE, "D2": ops._GET_PRODUCT_VARIANTS, "D3": ops._PRODUCT_VARIANTS_BULK_UPDATE,
    "D4": ops._GET_PRODUCT_METAFIELDS, "D6": ops._GET_PRODUCT_MEDIA, "D8": ops._GET_LOCATIONS,
    "D9": ops._INVENTORY_ADJUST, "D10": ops._INVENTORY_ACTIVATE, "D11": ops._INVENTORY_DEACTIVATE,
    "D12": ops._READ_LEVEL, "D13": ops._READ_VARIANT_INVENTORY, "D14": ops._PRODUCT_DELETE,
    "D15": ops._GET_PUBLICATIONS, "D16": ops._PRODUCT_PUBLISH, "D17": ops._PRODUCT_UPDATE_STATUS,
    "D18": ops._ENUMERATE_COLLECTION_PRODUCTS, "D19": ops._GET_PRODUCT_CORE, "D20": resolvers._CANDIDATE_QUERY,
}
EXPECTED = {
    "D1": ("mutation", ("productDuplicate",)), "D2": ("query", ("node",)),
    "D3": ("mutation", ("productVariantsBulkUpdate",)), "D4": ("query", ("node",)), "D6": ("query", ("product",)),
    "D8": ("query", ("locations",)), "D9": ("mutation", ("inventoryAdjustQuantities",)),
    "D10": ("mutation", ("inventoryActivate",)), "D11": ("mutation", ("inventoryDeactivate",)),
    "D12": ("query", ("inventoryItem",)), "D13": ("query", ("node",)), "D14": ("mutation", ("productDelete",)),
    "D15": ("query", ("publications",)), "D16": ("mutation", ("publishablePublish",)),
    "D17": ("mutation", ("productUpdate",)), "D18": ("query", ("collection",)), "D19": ("query", ("product",)),
    "D20": ("query", ("products",)),
    "T.productSet": ("mutation", ("productSet",)), "T.publication": ("query", ("product",)),
    "T.unpublish": ("mutation", ("publishableUnpublish",)), "T.levelNoInactive": ("query", ("inventoryItem",)),
    "T.variantsBySku": ("query", ("productVariants",)), "T.productsByTitle": ("query", ("products",)),
    "T.markerRead": ("query", ("product",)), "T.ordersBySku": ("query", ("orders",)),
    # list 2's test-only documents (docs/f7.3-fixes-live-check.md §2; pinned in test_f73_fixes_documents.py)
    "T.job": ("query", ("job",)), "T.mediaStatus": ("query", ("product",)),
    "T.activateOld": ("mutation", ("inventoryActivate",)),
}


def test_f7_documents_are_the_modules_objects_never_copies():
    for name, text in F7_SOURCES.items():
        assert BY_NAME[name].text is text, name


def test_the_registry_is_the_list_and_nothing_else():
    assert set(BY_NAME) == set(EXPECTED)
    assert ops._METAFIELDS_SET not in DOCUMENTS and ops._SET_PRODUCT_MEDIA not in DOCUMENTS  # D5, D7: never sent
    for name, (op, roots) in EXPECTED.items():
        assert (BY_NAME[name].op, BY_NAME[name].roots) == (op, roots), name


def test_every_test_only_document_is_defined_once_in_the_runner():
    source = (ROOT / "f73_live" / "documents.py").read_text(encoding="utf-8")
    for name, doc in BY_NAME.items():
        if name.startswith("T."):
            assert doc.source == "f73_live.documents"
            assert source.count(doc.text) == 1, name
    package = "".join(p.read_text(encoding="utf-8") for p in (ROOT / "f73_live").glob("*.py") if p.name != "documents.py")
    assert not re.search(r'"""\s*(query|mutation)\b', package), "a document defined outside documents.py"


def test_every_allowed_mutation_takes_the_never_blind_path():
    for doc in DOCUMENTS.values():
        assert is_mutation(doc.text) == (doc.op == "mutation"), doc.name


def test_the_type_is_read_off_the_text_where_is_mutation_is_fooled():
    hidden = "# a comment\n" + ops._PRODUCT_DELETE
    assert is_mutation(hidden) is False                     # the transport would route it to _query
    assert operation(hidden) == ("mutation", ("productDelete",))
    assert operation("{ shop { name } }") == ("query", ("shop",))
    assert operation('query { a: product(id: "x") { id } b: orders(first: 1) { nodes { id } } }') == (
        "query", ("product", "orders"))
    for bad in ("fragment F on Product { id }", "query { a } query { b }", "mutation { ...F }", ""):
        with pytest.raises(ValueError):
            operation(bad)


def _git_show(rev: str, path: str) -> str:
    try:
        out = subprocess.run(["git", "-C", str(ROOT), "show", f"{rev}:{path}"], capture_output=True, text=True,
                             timeout=30)
    except (OSError, subprocess.SubprocessError):
        pytest.skip("git is not available")
    if out.returncode != 0:
        pytest.skip(f"{rev} is not in this clone")
    return out.stdout


def test_the_control_read_is_fdfaf2f_s_constant_byte_for_byte():
    rev, path, name = documents.LEVEL_WITHOUT_INACTIVE_SOURCE
    m = re.search(rf'^{name} = """(.*?)"""', _git_show(rev, path), re.S | re.M)
    assert m is not None
    assert documents.LEVEL_WITHOUT_INACTIVE == m.group(1)


def test_the_code_pins_are_the_fix_branch_s_files():
    """Re-pinned from 619e6ae to the fix branch (bbc1cfb): the files in this tree, and the
    blobs of the fix branch's own commit, both hash to the pins."""
    assert contract.CODE_PINS_REV == "bbc1cfb"
    for rel, pin in contract.CODE_PINS.items():
        assert hashlib.sha256((ROOT / rel).read_bytes()).hexdigest() == pin, rel
    for rel, pin in contract.CODE_PINS.items():
        assert hashlib.sha256(_git_show(contract.CODE_PINS_REV, rel).encode("utf-8")).hexdigest() == pin, rel


def test_only_ops_py_moved_between_619e6ae_and_the_fix_branch():
    """The re-pin's scope, measured: ops.py changed (the activation body, D1's includeImages),
    the other three pinned files are the same bytes at both revisions."""
    moved = [rel for rel in contract.CODE_PINS
             if _git_show("619e6ae", rel) != _git_show(contract.CODE_PINS_REV, rel)]
    assert moved == ["backend/shopify/ops.py"]


def test_fixed_values_agree_with_the_code():
    assert contract.CONCURRENT_RESEND_S == ledger.CONCURRENT_BACKOFF_S[0]
    assert contract.OUTLET == ops.OUTLET_COLLECTION_GID == resolvers.OUTLET_COLLECTION_GID
    assert contract.GRAPHQL_URL == "https://racoon-lab.myshopify.com/admin/api/2026-10/graphql.json"
    assert len(set(contract.KEY_NAMES)) == len(contract.KEY_NAMES) == 11


def test_the_test_product_input_is_list_3_s():
    m = contract.Marker("202610091200")
    inp = contract.product_set_input(m)
    assert (inp["title"], inp["handle"], inp["vendor"], inp["productType"], inp["status"]) == (
        "ZZ-F73-LIVETEST 202610091200 (test tecnico, non vendibile)", "zz-f73-livetest-202610091200",
        "ZZ-F73-TEST", "ZZ-F73-TEST", "DRAFT")
    assert m.dup_title == "ZZ-F73-LIVETEST 202610091200 DUP (test tecnico, non vendibile)"
    assert [v["sku"] for v in inp["variants"]] == ["ZZF73LT202610091200"] * 2
    assert all(v["inventoryQuantities"] == [{"locationId": contract.PROMO, "name": "available", "quantity": 0}]
               for v in inp["variants"])
    assert all("compareAtPrice" not in v and v["price"] == "30.00" and v["inventoryPolicy"] == "DENY"
               for v in inp["variants"])
    assert not _has_key(inp, "id")


def test_the_marker_title_check_takes_this_run_id_only():
    m = contract.Marker("202610091200")
    assert m.title_matches(m.title) and m.title_matches(m.dup_title) and m.title_matches(m.prefix)
    for other in ("ZZ-F73-LIVETEST 2026100912001 x", "ZZ-F73-LIVETEST 202610091201 x", "zz-f73-livetest 202610091200",
                  "Scarpa ZZ-F73-LIVETEST 202610091200", None):
        assert not m.title_matches(other), other
