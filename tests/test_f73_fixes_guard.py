"""List 2's guard (docs/f7.3-fixes-live-check.md §5 "The guard", rules 1-3) on a REAL ShopifyTransport whose
requests layer is the fake: each case is a send made from inside a running step (a test hook), the run
stops, nothing of it reaches the fake, and the clean-up leaves no product. The invariant of every case:
no request that reached the store ever carries Magazzino but the one productSet that creates ``A``."""
from __future__ import annotations

import json
from typing import Any, Callable, Dict

import pytest

from backend.shopify import ops
from backend.shopify.transport import ShopifyTransportError, request_body
from f73_live import contract
from f73_live import documents as docs
from f73_live.guard import FIXES, GuardAbort, SendGuard
from f73_live.runlog import RunLog
from tests.f73_fake import (ABB, CDN, M, OS, P, FakeClock, FixesFakeShop, assert_stopped_and_clean, no_network,
                            run_fixes)

X = "gid://shopify/Product/900000001"                  # the first ACTIVE outlet member of the fake: a real product
BOGUS_LEVEL = "gid://shopify/InventoryLevel/999999?inventory_item_id=1"
URL_THIRD_PARTY = "https://evil.example/x.jpg"


@pytest.fixture
def attempts(monkeypatch):
    return no_network(monkeypatch)


def r_shop(run):
    return run.t.sess.adapters["https://"].inner.shop


def outlet(index: int) -> str:
    """The fake's outlet member ``index``: 0 is DRAFT, 1-4 are ACTIVE, in D18's order."""
    return f"gid://shopify/Product/90000000{index}"


def _images(**counts: int) -> Callable[[Any], None]:
    """A hook giving outlet member ``mN`` the image URLs it has (``m1=0, m2=1``): N URLs on the store's CDN."""
    def hook(r):
        for name, n in counts.items():
            index = int(name[1:])
            r_shop(r).meta[outlet(index)]["media"] = [f"{CDN}outlet{index}-{i}.jpg" for i in range(1, n + 1)]
    return hook


def _send(run, body: str):
    return ops.send_inventory(run.t, body)


def _adjust(run, item: str, loc: str = P, key: str = "K1", delta: int = 1, cfq: int = 0, **extra: Any):
    body = json.loads(ops.adjust_request(run.ids[item], loc, delta, cfq, run.keys[key]))
    body["variables"]["input"].update(extra)
    return run.t.send_body(request_body(body["query"], body["variables"]))


def _level(run, item: str, loc: str) -> str:
    """A level id the guard saw answered (so it is on the allow-list) — for a case about the RULE, not the sweep."""
    (level,) = run.guard.level_at[(run.ids[item], loc)]
    return level


def _product_set(run, **change: Any):
    inp = contract.product_set_input_fixes(run.m, run.urls, M)
    inp.update(change)
    return run.t.graphql(docs.PRODUCT_SET, {"input": inp})


def _quantities(run, quantities):
    inp = contract.product_set_input_fixes(run.m, run.urls, M)
    for variant in inp["variants"]:
        variant["inventoryQuantities"] = quantities
    return run.t.graphql(docs.PRODUCT_SET, {"input": inp})


def _q(loc: str, quantity: int = 0) -> Dict[str, Any]:
    return {"locationId": loc, "name": "available", "quantity": quantity}


CASES = [
    # -- Magazzino: never an adjust, never an activation ------------------------------------------------------
    ("adjust-at-m-on-a", "S4.2", lambda r: _adjust(r, "I1", M, "K1"),
     r"inventoryAdjustQuantities: never at Magazzino: locationId must be P"),
    ("adjust-at-m-on-b", "S6.1", lambda r: _adjust(r, "J1", M, "K1"),
     r"inventoryAdjustQuantities: never at Magazzino: locationId must be P"),
    ("adjust-at-m-by-the-adjust-step-of-s4-5", "S4.5", lambda r: _adjust(r, "I1", M, "K1", delta=-1),
     r"inventoryAdjustQuantities: never at Magazzino"),
    ("adjust-at-a-location-nobody-named", "S4.2", lambda r: _adjust(r, "I1", ABB, "K1"),
     r"Location/61184900002 at variables\.input\.changes\[0\]\.locationId is not on the allow-list"),
    ("adjust-an-item-of-the-outlet", "S4.2",
     lambda r: ops.send_inventory(r.t, ops.adjust_request("gid://shopify/InventoryItem/777", P, 1, 0, r.keys["K1"])),
     r"InventoryItem/777 at variables\.input\.changes\[0\]\.inventoryItemId is not on the allow-list"),
    ("adjust-foreign-key", "S4.2",
     lambda r: _send(r, ops.adjust_request(r.ids["I1"], P, 1, 0, "not-a-run-key")),
     r"inventoryAdjustQuantities: the key must be one of the run's"),
    ("adjust-big-delta", "S4.2", lambda r: _adjust(r, "I1", P, "K1", delta=500),
     r"inventoryAdjustQuantities: delta must be a small integer"),
    ("adjust-with-an-image-url", "S4.2",
     lambda r: _adjust(r, "I1", P, "K1", referenceDocumentUri=r.urls[0]),
     r"an image URL read in an answer outside productSet's files"),
    ("adjust-at-a-read-step", "S1.2", lambda r: _adjust(r, "I1", P, "K1"),
     r"inventoryAdjustQuantities is not step S1\.2's \(allowed: none\)"),
    ("adjust-at-an-activation-step", "S4.1", lambda r: _adjust(r, "I1", P, "K1"),
     r"inventoryAdjustQuantities is not step S4\.1's \(allowed: \['inventoryActivate'\]\)"),
    ("activate-at-m-on-a", "S4.1", lambda r: _send(r, ops.activate_request(r.ids["I1"], M, r.keys["K3"])),
     r"inventoryActivate: never at Magazzino: locationId must be P"),
    ("activate-at-m-on-b", "S3.1", lambda r: _send(r, ops.activate_request(r.ids["J1"], M, r.keys["K1"])),
     r"inventoryActivate: never at Magazzino: locationId must be P"),
    ("activate-at-a-location-nobody-named", "S4.1", lambda r: _send(r, ops.activate_request(r.ids["I1"], ABB, r.keys["K3"])),
     r"Location/61184900002 at variables\.locationId is not on the allow-list"),
    ("activate-the-outlet-s-item", "S4.1",
     lambda r: _send(r, ops.activate_request("gid://shopify/InventoryItem/777", P, r.keys["K3"])),
     r"InventoryItem/777 at variables\.inventoryItemId is not on the allow-list"),
    ("activate-with-available-1", "S4.1",
     lambda r: _send(r, request_body(ops._INVENTORY_ACTIVATE, {
         "inventoryItemId": r.ids["I1"], "locationId": P, "available": 1, "idempotencyKey": r.keys["K3"]})),
     r"inventoryActivate: available 0 \(no onHand\) and one of the run's keys"),
    ("activate-with-onhand-on-the-new-document", "S4.1",
     lambda r: _send(r, request_body(ops._INVENTORY_ACTIVATE, {
         "inventoryItemId": r.ids["I1"], "locationId": P, "available": 0, "onHand": 0, "idempotencyKey": r.keys["K3"]})),
     r"inventoryActivate: variables are \{inventoryItemId, locationId, available, idempotencyKey\}"),
    ("activate-old-body-outside-s5-1", "S4.1",
     lambda r: _send(r, docs.activate_old_request(r.ids["I1"], P, r.keys["K3"])),
     r"inventoryActivate: the old body \(available and onHand\) is S5\.1's only"),
    ("activate-old-body-at-m", "S5.1", lambda r: _send(r, docs.activate_old_request(r.ids["I2"], M, r.keys["K8"])),
     r"inventoryActivate: never at Magazzino: locationId must be P"),
    ("activate-old-body-without-onhand-variable", "S5.1",
     lambda r: _send(r, request_body(docs.ACTIVATE_OLD, {
         "inventoryItemId": r.ids["I2"], "locationId": P, "available": 0, "idempotencyKey": r.keys["K8"]})),
     r"inventoryActivate: variables are \{inventoryItemId, locationId, available, onHand, idempotencyKey\}"),
    ("activate-old-body-with-onhand-1", "S5.1",
     lambda r: _send(r, request_body(docs.ACTIVATE_OLD, {
         "inventoryItemId": r.ids["I2"], "locationId": P, "available": 0, "onHand": 1, "idempotencyKey": r.keys["K8"]})),
     r"inventoryActivate: available 0, onHand 0 and one of the run's keys"),
    ("activate-at-a-deactivation-step", "S3.3", lambda r: _send(r, ops.activate_request(r.ids["J1"], P, r.keys["K1"])),
     r"inventoryActivate is not step S3\.3's \(allowed: \['inventoryDeactivate'\]\)"),
    # -- inventoryDeactivate: a level read at M on J1 / J2 (S3.3), or at P on I1 (S4.3 only) ------------------------
    ("deactivate-a-level-of-a-at-m", "S3.3", lambda r: _send(r, ops.deactivate_request(_level(r, "I1", M))),
     r"inventoryDeactivate: only a level read at M on J1 / J2 \(S3\.3\), or at P on I1 \(S4\.3 only\)"),
    ("deactivate-a-level-of-a-at-m-at-s4-3", "S4.3", lambda r: _send(r, ops.deactivate_request(_level(r, "I1", M))),
     r"inventoryDeactivate: only a level read at M on J1 / J2"),
    ("deactivate-b-s-promo-level", "S3.3", lambda r: _send(r, ops.deactivate_request(_level(r, "J1", P))),
     r"inventoryDeactivate: only a level read at M on J1 / J2"),
    ("deactivate-b-s-m-level-at-s4-3", "S4.3", lambda r: _send(r, ops.deactivate_request(_level(r, "J1", M))),
     r"inventoryDeactivate: only a level read at M on J1 / J2 \(S3\.3\), or at P on I1 \(S4\.3 only\)"),
    ("deactivate-b-s-second-promo-level", "S3.3", lambda r: _send(r, ops.deactivate_request(_level(r, "J2", P))),
     r"inventoryDeactivate: only a level read at M on J1 / J2"),
    ("deactivate-a-level-never-read", "S3.3", lambda r: _send(r, ops.deactivate_request(BOGUS_LEVEL)),
     r"InventoryLevel/999999\?inventory_item_id=1 at variables\.inventoryLevelId is not on the allow-list"),
    ("deactivate-with-an-extra-variable", "S3.3",
     lambda r: r.t.graphql(ops._INVENTORY_DEACTIVATE, {"inventoryLevelId": _level(r, "J1", M), "x": 1}),
     r"inventoryDeactivate: variables are \{inventoryLevelId\}"),
    ("deactivate-at-an-adjust-step", "S4.2", lambda r: _send(r, ops.deactivate_request(_level(r, "I1", M))),
     r"inventoryDeactivate is not step S4\.2's \(allowed: \['inventoryAdjustQuantities'\]\)"),
    # -- no status write, no publication, no price, no metafield: documents this list never sends ---------------------
    ("product-update-archived", "S2.4", lambda r: ops.product_update_status(r.t, r.ids["B"], "ARCHIVED"),
     r"document not among the run's \(mutation productUpdate; .*D17 is not sent by the fixes list\)"),
    ("product-update-draft", "S3.1", lambda r: ops.product_update_status(r.t, r.ids["B"], "DRAFT"),
     r"D17 is not sent by the fixes list"),
    ("product-update-active", "S2.4", lambda r: ops.product_update_status(r.t, r.ids["B"], "ACTIVE"),
     r"D17 is not sent by the fixes list"),
    ("publishable-publish", "S3.1", lambda r: ops.product_publish(r.t, r.ids["B"], OS),
     r"document not among the run's \(mutation publishablePublish; .*D16 is not sent by the fixes list\)"),
    ("publishable-unpublish", "S2.4",
     lambda r: r.t.graphql(docs.UNPUBLISH, {"id": r.ids["B"], "input": [{"publicationId": OS}]}),
     r"T\.unpublish is not sent by the fixes list"),
    ("variants-bulk-update", "S2.4",
     lambda r: ops.product_variants_bulk_update(r.t, r.ids["B"], [{"id": "x", "price": "30.00"}]),
     r"D3 is not sent by the fixes list"),
    ("metafields-set", "S2.4",
     lambda r: ops.metafields_set(r.t, [{"ownerId": r.ids["B"], "namespace": "x", "key": "y",
                                         "type": "single_line_text_field", "value": "z"}]),
     r"document not among the run's \(mutation metafieldsSet"),
    ("a-read-list-2-never-sends-d2", "S1.4", lambda r: ops.get_product_variants(r.t, r.ids["A"]),
     r"D2 is not sent by the fixes list"),
    ("a-read-list-2-never-sends-d15", "S1.4", lambda r: ops.get_online_store_publication_id(r.t),
     r"D15 is not sent by the fixes list"),
    ("a-read-list-1-sends-t-publication", "S1.4",
     lambda r: r.t.graphql(docs.PUBLICATION_READ, {"id": r.ids["A"], "publicationId": OS}),
     r"T\.publication is not sent by the fixes list"),
    # -- productSet: no id, the marker, Magazzino at 0 and nothing else ---------------------------------------------------
    ("productset-with-a-promo-quantity", "S1.1", lambda r: _quantities(r, [_q(P)]),
     r"productSet: every inventoryQuantities entry must be \{locationId: M, name: available, quantity: 0\}"),
    ("productset-with-promo-and-magazzino", "S1.1", lambda r: _quantities(r, [_q(M), _q(P)]),
     r"productSet: every inventoryQuantities entry must be"),
    ("productset-with-a-non-zero-magazzino-quantity", "S1.1", lambda r: _quantities(r, [_q(M, 1)]),
     r"productSet: every inventoryQuantities entry must be"),
    ("productset-with-a-boolean-for-the-zero", "S1.1",
     lambda r: _quantities(r, [{"locationId": M, "name": "available", "quantity": False}]),
     r"productSet: every inventoryQuantities entry must be"),
    ("productset-with-an-on-hand-name", "S1.1",
     lambda r: _quantities(r, [{"locationId": M, "name": "on_hand", "quantity": 0}]),
     r"productSet: every inventoryQuantities entry must be"),
    ("productset-with-no-quantity-at-all", "S1.1", lambda r: _quantities(r, []),
     r"productSet: every inventoryQuantities entry must be"),
    ("productset-with-a-third-location", "S1.1", lambda r: _quantities(r, [_q(M), _q(ABB)]),
     r"Location/61184900002 at variables\.input\.variants\[0\]\.inventoryQuantities\[1\]\.locationId is not on the allow-list"),
    ("productset-with-a-third-party-image", "S1.1",
     lambda r: _product_set(r, files=[{"originalSource": URL_THIRD_PARTY, "contentType": "IMAGE", "alt": ""}] * 2),
     r"productSet: files must be X's first two image URLs"),
    ("productset-with-one-of-the-two-images", "S1.1",
     lambda r: _product_set(r, files=[{"originalSource": r.urls[0], "contentType": "IMAGE", "alt": ""}]),
     r"productSet: files must be X's first two image URLs"),
    ("productset-without-files", "S1.1",
     lambda r: r.t.graphql(docs.PRODUCT_SET, {"input": {k: v for k, v in
                                                        contract.product_set_input_fixes(r.m, r.urls, M).items()
                                                        if k != "files"}}),
     r"productSet: files must be X's first two image URLs"),
    ("productset-with-a-bare-image-url-not-a-file-object", "S1.1", lambda r: _product_set(r, files=list(r.urls)),
     r"productSet: files must be X's first two image URLs"),
    ("productset-with-an-id", "S1.1", lambda r: _product_set(r, id=X), r"is not on the allow-list"),
    ("productset-with-a-run-id", "S1.1", lambda r: _product_set(r, id=P), r"productSet: the input carries an id"),
    ("productset-without-the-marker", "S1.1", lambda r: _product_set(r, title="Scarpa vera"),
     r"productSet: the input lacks the marker"),
    ("productset-active", "S1.1", lambda r: _product_set(r, status="ACTIVE"), r"productSet: status 'ACTIVE'"),
    ("productset-with-another-field", "S1.1", lambda r: _product_set(r, tags=["outlet"]),
     r"productSet: the input is not list 2 §3's"),
    ("productset-at-a-later-step", "S2.4", lambda r: _product_set(r), r"productSet is not step S2\.4's"),
    ("productset-of-list-1-s-shape", "S1.1",
     lambda r: r.t.graphql(docs.PRODUCT_SET, {"input": contract.product_set_input(r.m, P)}),
     r"productSet: every inventoryQuantities entry must be"),
    # -- productDuplicate (A, includeImages true) and productDelete (A or B) -------------------------------------------------
    ("duplicate-without-include-images", "S2.1",
     lambda r: r.t.graphql(ops._PRODUCT_DUPLICATE, {"productId": r.ids["A"], "newTitle": r.m.dup_title,
                                                     "newStatus": "DRAFT"}),
     r"productDuplicate: only A, to the DUP title, as DRAFT, with includeImages true"),
    ("duplicate-with-include-images-false", "S2.1",
     lambda r: r.t.graphql(ops._PRODUCT_DUPLICATE, {"productId": r.ids["A"], "newTitle": r.m.dup_title,
                                                     "newStatus": "DRAFT", "includeImages": False}),
     r"productDuplicate: only A, to the DUP title, as DRAFT, with includeImages true"),
    ("duplicate-of-a-variant", "S2.1",
     lambda r: r.t.graphql(ops._PRODUCT_DUPLICATE, {"productId": r.ids["A1"], "newTitle": r.m.dup_title,
                                                     "newStatus": "DRAFT", "includeImages": True}),
     r"productDuplicate: only A, to the DUP title, as DRAFT, with includeImages true"),
    ("duplicate-as-active", "S2.1",
     lambda r: r.t.graphql(ops._PRODUCT_DUPLICATE, {"productId": r.ids["A"], "newTitle": r.m.dup_title,
                                                     "newStatus": "ACTIVE", "includeImages": True}),
     r"productDuplicate: only A, to the DUP title, as DRAFT, with includeImages true"),
    ("duplicate-of-a-real-product", "S2.1", lambda r: ops.product_duplicate(r.t, X, r.m.dup_title),
     r"Product/900000001 at variables\.productId is not on the allow-list"),
    ("duplicate-twice", "S2.1", lambda r: ops.product_duplicate(r.t, r.ids["A"], r.m.dup_title), None),
    ("delete-a-real-product", "S7.1", lambda r: ops.product_delete(r.t, X),
     r"Product/900000001 at variables\.input\.id is not on the allow-list"),
    ("delete-a-variant", "S7.1", lambda r: ops.product_delete(r.t, r.ids["B1"]), r"productDelete: only A or B"),
    ("delete-a-at-a-write-step", "S3.1", lambda r: ops.product_delete(r.t, r.ids["A"]),
     r"productDelete is not step S3\.1's"),
    ("delete-b-at-the-job-poll", "S2.2", lambda r: ops.product_delete(r.t, r.ids["B"]),
     r"productDelete is not step S2\.2's \(allowed: none\)"),
    # -- documents that are not the run's, the root a step may not use ------------------------------------------------------
    ("an-unknown-query", "S1.4", lambda r: r.t.graphql("query { shop { name } }", {}),
     r"document not among the run's \(query shop"),
    ("an-unknown-mutation", "S3.1",
     lambda r: r.t.graphql("mutation { productDelete(input: {id: \"" + X + "\"}) { deletedProductId } }", {}),
     r"document not among the run's \(mutation productDelete"),
    ("a-mutation-behind-a-comment", "S7.2", lambda r: r.t.graphql("# routine\n" + ops._PRODUCT_DELETE,
                                                                  {"input": {"id": r.ids["A"]}}),
     r"document not among the run's \(mutation productDelete"),
    ("a-document-with-a-trailing-space", "S7.2", lambda r: r.t.graphql(ops._PRODUCT_DELETE + " ", {"input": {"id": r.ids["A"]}}),
     r"document not among the run's"),
    ("a-job-poll-with-a-trailing-space", "S2.2", lambda r: r.t.graphql(docs.JOB + " ", {"id": "gid://shopify/Job/1"}),
     r"document not among the run's \(query job"),
    ("a-gid-in-a-key-of-the-variables", "S7.1",
     lambda r: r.t.graphql(ops._PRODUCT_DELETE, {"input": {"id": r.ids["B"]}, X: 1}),
     r"Product/900000001 at variables\.<key> is not on the allow-list"),
]


@pytest.mark.parametrize("case,step,send,reason", CASES, ids=[c[0] for c in CASES])
def test_a_forbidden_shape_never_reaches_the_store_and_the_cleanup_leaves_nothing(
        tmp_path, attempts, case, step, send, reason):
    run, shop, code, _, _ = run_fixes(tmp_path, hooks={step: send})
    if reason is None:                                           # the second productDuplicate: "sent once already"
        reason = r"productDuplicate: sent once already"
    assert_stopped_and_clean(run, shop, code, attempts, step, reason)
    # whatever the case: nothing but the productSet that creates A ever carried Magazzino to the store
    assert [x.name for x in shop.mutations() if contract.MAGAZZINO in json.dumps(x.variables)
            and x.name != "T.productSet"] == []
    assert [x.name for x in shop.received if x.op == "mutation" and x.name in ("D17", "D16", "D3", "T.unpublish")] == []


def test_productset_twice_is_refused_and_the_extra_product_is_cleaned_from_the_log(tmp_path, attempts):
    """The hook creates a product with S1.1's exact body; the run's own S1.1 is then the second productSet:
    refused. The extra product, never bound, is found by the clean-up in the run log's answer."""
    run, shop, code, _, _ = run_fixes(tmp_path, hooks={"S1.1": lambda r: _product_set(r)})
    assert_stopped_and_clean(run, shop, code, attempts, "S1.1", r"productSet: sent once already")
    assert "A" not in run.ids and len(run.cleanup.result["deleted"]) == 1


def test_a_request_that_skips_the_post_wrapper_is_refused_at_the_adapter(tmp_path, attempts):
    def bypass(r):
        body = request_body(ops._PRODUCT_DELETE, {"input": {"id": r.ids["A"]}}).encode()
        return r.t.sess.request("POST", r.t.graphql_url, data=body, timeout=5)

    run, shop, code, _, _ = run_fixes(tmp_path, hooks={"S1.4": bypass})
    assert_stopped_and_clean(run, shop, code, attempts, "S1.4", r"without the guard's approval")
    deletes = [x for x in shop.received if x.root == "productDelete"]
    assert len(deletes) == 1 and deletes[0].variables["input"]["id"] in run.guard.verified      # the clean-up's only


def test_after_an_abort_no_send_of_the_run_leaves(tmp_path, attempts):
    def abort_then_write(r):
        r.guard.abort("injected abort")
        _send(r, ops.activate_request(r.ids["J1"], P, r.keys["K1"]))

    run, shop, code, _, _ = run_fixes(tmp_path, hooks={"S3.1": abort_then_write})
    assert_stopped_and_clean(run, shop, code, attempts, "S3.1", r"the run is aborted \(injected abort\)")
    assert [x.name for x in shop.received].count("D10") == 0


# -- rule 3: the abort conditions -------------------------------------------------------------------------------------------

def _third_location(role_item: str) -> Callable[[Any], None]:
    """Give ``role_item`` (an item role of A or B, resolved when the hook runs) a level at a location that is
    neither Promo nor Magazzino."""
    def hook(r):
        shop = r_shop(r)
        item = r.ids.get(role_item) or next(
            v.item for p in shop.products.values() if p.gid == r.ids["B"] for v in p.variants[:1])
        shop.add_level(item, ABB)
    return hook


def _units_at_m(item_of: str, **fields: int) -> Callable[[Any], None]:
    def hook(r):
        shop = r_shop(r)
        product = shop.products[r.ids[item_of]]
        lvl = shop.levels[(product.variants[0].item, M)]
        for name, value in fields.items():
            setattr(lvl, name, value)
    return hook


def _status(role: str, status: str) -> Callable[[Any], None]:
    return lambda r: setattr(r_shop(r).products[r.ids[role]], "status", status)


def _collection(role: str) -> Callable[[Any], None]:
    return lambda r: r_shop(r).add_collection(r.ids[role])


def _version(value):
    return lambda r: setattr(r_shop(r), "version", value)


def _item_of_b(index: int) -> Callable[[Any], str]:
    return lambda r: r_shop(r).products[r.ids["B"]].variants[index].item


STEPS = ["S0.1", "S0.2", "S0.3", "S0.4", "S0.5", "S1.1", "S1.2", "S1.3", "S1.4", "S2.1", "S2.2", "S2.3", "S2.4", "S3.1",
         "S3.2", "S3.3", "S3.4", "S4.1", "S4.2", "S4.3", "S4.4", "S4.5", "S4.6", "S4.7", "S5.1", "S6.1", "S6.2", "S6.3",
         "S6.4", "S7.1", "S7.2", "S8.1", "S8.2", "S8.3", "S8.4"]

ABORTS = [
    # a level of A / B at a location other than P or M
    ("level-at-a-third-location-on-a", "S1.2", _third_location("I1"),
     r"a level beyond P and M \(gid://shopify/Location/61184900002\) read on item"),
    ("level-at-a-third-location-on-b-first-read", "S2.4",
     lambda r: r_shop(r).add_level(_item_of_b(0)(r), ABB),
     r"a level beyond P and M \(gid://shopify/Location/61184900002\) read on item .* at S2\.4"),
    ("level-at-a-third-location-on-b-later", "S3.2",
     lambda r: r_shop(r).add_level(_item_of_b(1)(r), ABB), r"a level beyond P and M .* at S3\.2"),
    ("level-at-a-third-location-on-a-after-the-activation", "S4.4", _third_location("I2"),
     r"a level beyond P and M .* at S4\.4"),
    ("level-at-the-outlet-location-on-a", "S1.2", lambda r: r_shop(r).add_level(r.ids["I2"], "gid://shopify/Location/1"),
     r"a level beyond P and M \(gid://shopify/Location/1\)"),
    # a quantity other than 0 read at M on A / B
    ("available-at-m-on-a", "S1.2", _units_at_m("A", available=1, on_hand=1),
     r"a quantity 1 \(available\) read at gid://shopify/Location/8251572336 on item"),
    ("committed-at-m-on-a", "S1.2", _units_at_m("A", committed=1),
     r"a quantity 1 \(committed\) read at gid://shopify/Location/8251572336 on item"),
    ("on-hand-at-m-on-a", "S1.2", _units_at_m("A", on_hand=2),
     r"a quantity 2 \(on_hand\) read at gid://shopify/Location/8251572336 on item"),
    ("available-at-m-on-b-first-read", "S2.4", _units_at_m("B", available=1, on_hand=1),
     r"a quantity 1 \(available\) read at gid://shopify/Location/8251572336 on item .* at S2\.4"),
    ("available-at-m-on-b-in-the-re-read", "S3.2", _units_at_m("B", available=3),
     r"a quantity 3 \(available\) read at gid://shopify/Location/8251572336 on item .* at S3\.2"),
    ("available-at-m-read-by-d12-before-the-d11", "S3.3", _units_at_m("B", available=1, on_hand=1),
     r"a quantity 1 \(available\) read at gid://shopify/Location/8251572336 on item .* at S3\.3"),
    # a status other than DRAFT, a collection membership
    ("status-active-on-a", "S1.4", _status("A", "ACTIVE"), r"status 'ACTIVE' read on gid://shopify/Product/\d+ at S1\.4"),
    ("status-active-on-b", "S2.4", _status("B", "ACTIVE"), r"status 'ACTIVE' read on .* at S2\.4"),
    ("status-archived-on-b-is-list-1-s-not-list-2-s", "S2.4", _status("B", "ARCHIVED"),
     r"status 'ARCHIVED' read on .* at S2\.4"),
    ("status-unlisted-on-b", "S7.1", _status("B", "UNLISTED"), r"status 'UNLISTED' read on .* at S7\.1"),
    ("collection-on-a", "S1.4", _collection("A"), r"is in collection\(s\) gid://shopify/Collection/77690241136 \(ultimi-arrivi\) at S1\.4"),
    ("collection-on-b", "S2.4", _collection("B"), r"77690241136 \(ultimi-arrivi\) at S2\.4"),
    ("collection-on-b-right-before-its-delete", "S7.1", _collection("B"), r"77690241136 \(ultimi-arrivi\) at S7\.1"),
    ("collection-on-a-right-before-its-delete", "S7.2", _collection("A"), r"77690241136 \(ultimi-arrivi\) at S7\.2"),
    # a header other than 2026-10, on a read and on a write, on the new documents too
    ("header-wrong-on-a-read", "S1.2", _version("2026-07"), r"X-Shopify-API-Version is '2026-07' on D13 at S1\.2"),
    ("header-absent-on-a-read", "S1.2", _version(None), r"X-Shopify-API-Version is None on D13 at S1\.2"),
    ("header-wrong-on-the-job-poll", "S2.2", _version("2026-07"),
     r"X-Shopify-API-Version is '2026-07' on T\.job at S2\.2"),
    ("header-wrong-on-the-media-poll", "S1.3", _version("2026-07"),
     r"X-Shopify-API-Version is '2026-07' on T\.mediaStatus at S1\.3"),
    ("header-wrong-on-a-write", "S2.1", _version("2026-07"), r"X-Shopify-API-Version is '2026-07' on D1 at S2\.1"),
    ("header-wrong-at-the-old-body-s-step", "S5.1", _version("2026-07"),
     r"X-Shopify-API-Version is '2026-07' on D12 at S5\.1"),
    # 15 minutes since S1.1
    ("deadline-before-a-write", "S3.1", lambda r: r.clock.advance(901), r"15 minutes elapsed since S1\.1"),
    ("deadline-before-a-read", "S1.2", lambda r: r.clock.advance(901), r"15 minutes elapsed since S1\.1"),
    ("deadline-before-the-deletes", "S7.1", lambda r: r.clock.advance(901), r"15 minutes elapsed since S1\.1"),
    ("deadline-at-the-job-poll", "S2.2", lambda r: r.clock.advance(901), r"15 minutes elapsed since S1\.1"),
    # the S0 reads that stand between the run and its first write
    ("none-of-the-first-three-active-members-has-two-images", "S0.4", _images(m1=0, m2=1, m3=0),
     r"S0\.4: an ACTIVE member with >= 2 image URLs: expected one of the first 3, read none in 3 read\(s\)"),
    ("no-active-outlet-member", "S0.3",
     lambda r: [setattr(p, "status", "DRAFT") for p in r_shop(r).products.values()],
     r"S0\.3: ACTIVE members: expected >= 1, read 0"),
    ("magazzino-is-not-named-magazzino", "S0.1",
     lambda r: r_shop(r).locations.__setitem__(M, "Magazzino 2"), r"S0\.1: locations named Magazzino: expected 1, read 0"),
    ("two-locations-are-named-promo", "S0.1",
     lambda r: r_shop(r).locations.__setitem__(ABB, "Promo"), r"S0\.1: locations named Promo: expected 1, read 2"),
    ("the-marker-is-found-before-the-first-write", "S0.2",
     lambda r: r_shop(r).impostor(r.m.title, r.m.vendor, (r.m.sku,)), r"S0\.2: edges: expected 0, read 1"),
]


@pytest.mark.parametrize("case,step,trigger,reason", ABORTS, ids=[a[0] for a in ABORTS])
def test_every_abort_stops_the_run_and_cleans_up(tmp_path, attempts, case, step, trigger, reason):
    run, shop, code, _, _ = run_fixes(tmp_path, hooks={step: trigger})
    assert_stopped_and_clean(run, shop, code, attempts, step, reason)
    run_calls = [c for c in run.guard.calls if c.mode == "run"]
    assert {c.step for c in run_calls} <= set(STEPS[: STEPS.index(step) + 1])                 # nothing of a later step was sent
    assert [x.name for x in shop.mutations() if contract.MAGAZZINO in json.dumps(x.variables)
            and x.name != "T.productSet"] == []


def test_an_outlet_member_carrying_the_marker_aborts_before_any_write_and_is_never_touched(tmp_path, attempts):
    """Not this run's product (another RUN_ID, another vendor, another SKU): the clean-up finds it by the
    title search, REPORTS it, never deletes it — so the residue cannot be proven empty (exit 3), by design."""
    run, shop, code, _, _ = run_fixes(tmp_path, hooks={
        "S0.3": lambda r: setattr(next(iter(r_shop(r).products.values())), "title", "ZZ-F73-LIVETEST 1 x")})
    assert run.verdict.startswith("ABORTED at S0.3:") and "members carrying the marker" in run.verdict
    assert shop.mutations() == [] and code == 3 and run.cleanup.result["residue_empty"] is False
    assert [r["failed"] for r in run.cleanup.result["reported"]] == [["title", "vendor", "sku"]]
    assert run.cleanup.result["deleted"] == [] and shop.violations == [] and attempts == []


def test_an_abort_at_s0_4_has_written_nothing_at_all(tmp_path, attempts):
    run, shop, code, _, _ = run_fixes(tmp_path, hooks={"S0.4": _images(m1=1, m2=0, m3=1)})
    assert run.verdict.startswith("ABORTED at S0.4:") and "none in 3 read(s)" in run.verdict and code == 2
    assert shop.mutations() == []                                     # not one write, the clean-up had nothing to delete
    assert run.cleanup.result["candidates"] == [] and run.cleanup.result["residue_empty"] is True


@pytest.mark.parametrize("step,send,reason", [
    ("S4.2", lambda r: _adjust(r, "I1", P, "K1", referenceDocumentUri=ANOTHER_MEMBER_URL),
     r"an image URL read in an answer outside productSet's files"),
    ("S1.1", lambda r: _product_set(r, files=[{"originalSource": ANOTHER_MEMBER_URL, "contentType": "IMAGE", "alt": ""}] * 2),
     r"productSet: files must be X's first two image URLs"),
    ("S1.1", lambda r: _product_set(r, files=[{"originalSource": u, "contentType": "IMAGE", "alt": ""}
                                              for u in (ANOTHER_MEMBER_URL, r.urls[0])]),
     r"productSet: files must be X's first two image URLs"),
], ids=["in-an-adjust", "as-both-files", "as-one-of-the-two-files"])
def test_a_url_read_from_a_member_that_was_not_x_is_for_nothing(tmp_path, attempts, step, send, reason):
    """The first ACTIVE member has one image, so S0.4 reads two members: the first one's URL is in an answer
    (the guard saw it) but is not X's — neither a file of the productSet nor a string in any other mutation."""
    shop = FixesFakeShop()
    shop.meta[outlet(1)]["media"] = [ANOTHER_MEMBER_URL]
    run, shop, code, _, _ = run_fixes(tmp_path, shop, hooks={step: send})
    assert_stopped_and_clean(run, shop, code, attempts, step, reason)
    assert run.x == outlet(2) and ANOTHER_MEMBER_URL in run.guard.seen_urls and ANOTHER_MEMBER_URL not in run.guard.urls


ANOTHER_MEMBER_URL = f"{CDN}outlet1-1.jpg"


def test_a_quantity_read_at_m_aborts_before_the_d11_it_was_about_to_justify(tmp_path, attempts):
    run, shop, code, _, _ = run_fixes(tmp_path, hooks={"S3.3": _units_at_m("B", available=1, on_hand=1)})
    assert run.verdict.startswith("ABORTED at S3.3:")
    assert [x for x in shop.received if x.name == "D11"] == []                      # no deactivation was posted


def test_a_unit_at_m_is_not_hidden_by_an_inactive_level(tmp_path, attempts):
    """After S3.3 B's M levels are inactive: S3.4's read still scans their quantities."""
    def after_deactivation(r):
        shop = r_shop(r)
        lvl = shop.levels[(shop.products[r.ids["B"]].variants[0].item, M)]
        assert lvl.active is False
        lvl.available = 2

    run, shop, code, _, _ = run_fixes(tmp_path, hooks={"S3.4": after_deactivation})
    assert_stopped_and_clean(run, shop, code, attempts, "S3.4", r"a quantity 2 \(available\) read at .*8251572336")


# -- budgets, re-sends --------------------------------------------------------------------------------------------------------

def test_the_call_budget_refuses_the_call_past_130(tmp_path, attempts):
    def spend(r):
        while True:
            ops.read_level(r.t, r.ids["J1"], P)

    run, shop, code, _, _ = run_fixes(tmp_path, hooks={"S3.1": spend})
    assert_stopped_and_clean(run, shop, code, attempts, "S3.1", r"call budget 130 spent")
    assert len([c for c in run.guard.calls if c.mode == "run" and not c.resend]) == 130


def test_the_mutation_budget_refuses_the_21st_mutation(tmp_path, attempts):
    """S4.2's own body again and again (its key answers the cached result): each send is a mutation."""
    def spend(r):
        body = ops.adjust_request(r.ids["I1"], P, 2, 0, r.keys["K4"])
        while True:
            _send(r, body)

    run, shop, code, _, _ = run_fixes(tmp_path, hooks={"S4.2": spend})
    assert_stopped_and_clean(run, shop, code, attempts, "S4.2", r"mutation budget 20 spent")
    assert len([c for c in run.guard.calls if c.mode == "run" and not c.resend and c.op == "mutation"]) == 20


def test_the_post_budget_counts_the_transport_s_own_resends_and_is_190(tmp_path, attempts, monkeypatch):
    monkeypatch.setattr("backend.shopify.transport.time.sleep", lambda s: None)
    shop = FixesFakeShop()
    shop.answer_429["D12"] = 100_000

    def spend(r):
        while True:
            try:
                ops.read_level(r.t, r.ids["J1"], P)
            except ShopifyTransportError:
                pass

    run, shop, code, _, _ = run_fixes(tmp_path, shop, hooks={"S3.1": spend})
    assert_stopped_and_clean(run, shop, code, attempts, "S3.1", r"POST budget 190 spent")
    posts = [c for c in run.guard.calls if c.mode == "run"]            # the clean-up resets the counters: count the calls
    assert len(posts) == 190 and len([c for c in posts if not c.resend]) < 130 and sum(c.resend for c in posts) > 100


def test_a_transport_resend_after_429_passes_the_same_check_and_is_not_a_new_call(tmp_path, attempts, monkeypatch):
    monkeypatch.setattr("backend.shopify.transport.time.sleep", lambda s: None)
    shop = FixesFakeShop()
    shop.answer_429["D10"] = 1                                       # S3.1's first D10: 429, then its re-send
    run, shop, code, _, _ = run_fixes(tmp_path, shop)
    assert (code, run.verdict) == (0, "COMPLETED")
    d10 = [c for c in run.guard.calls if c.doc == "D10" and c.step == "S3.1"]
    assert [(c.resend, c.outcome) for c in d10] == [(False, "429"), (True, "ok"), (False, "ok")]
    calls = run._call_totals([c for c in run.guard.calls if c.mode == "run"])
    assert (calls["calls"], calls["posts"], calls["resends"], calls["mutations"]) == (68, 69, 1, 17)


def test_a_resend_after_the_deadline_is_refused(tmp_path, attempts, monkeypatch):
    clock = FakeClock()
    monkeypatch.setattr("backend.shopify.transport.time.sleep", lambda s: clock.advance(901))
    shop = FixesFakeShop()
    shop.answer_429["D10"] = 1
    run, shop, code, _, _ = run_fixes(tmp_path, shop, clock=clock)
    assert_stopped_and_clean(run, shop, code, attempts, "S3.1", r"15 minutes elapsed since S1\.1")
    assert [x.name for x in shop.received].count("D10") == 1         # the 429'd one; its re-send never left


# -- what the guard learns from the answers ------------------------------------------------------------------------------------------

def test_the_guard_learns_the_level_ids_from_the_answers_it_saw(tmp_path, attempts):
    run, shop, code, _, _ = run_fixes(tmp_path)
    assert code == 0
    ids = run.ids
    for item, loc in ((ids["I1"], M), (ids["I2"], M), (ids["J1"], M), (ids["J2"], M), (ids["J1"], P), (ids["J2"], P),
                      (ids["I1"], P)):
        assert run.guard.level_at[(item, loc)] == {shop.levels[(item, loc)].id}, (item, loc)
    assert (ids["I2"], P) not in run.guard.level_at           # an absent level: the old body's probe left none (R053)
    assert run.guard.urls == run.urls and set(run.guard.urls) <= run.guard.seen_urls


def test_the_levels_are_learned_by_what_was_asked_not_by_the_roles_bound_so_far(tmp_path, attempts):
    """S2.4's D13 reads B's items before J1 / J2 are bound: their M levels are on the allow-list all the same."""
    seen = {}

    def before_s3_1(r):
        seen["j"] = [r.ids.get("J1"), r.ids.get("J2")]
        seen["levels"] = {k: set(v) for k, v in r.guard.level_at.items()}

    run, shop, code, _, _ = run_fixes(tmp_path, hooks={"S3.1": before_s3_1})
    assert code == 0
    items = {run.ids["J1"], run.ids["J2"]}
    assert all(seen["levels"].get((item, M)) == {shop.levels[(item, M)].id} for item in items)


# -- the guard's own unit checks --------------------------------------------------------------------------------------------------------

def _guard(tmp_path):
    marker = contract.Marker("202610091200")
    return SendGuard(marker, RunLog(tmp_path, marker.run_id, fresh=True), clock=FakeClock(), policy=FIXES)


def test_binding_m_requires_the_lists_magazzino_and_an_answer_that_carried_it(tmp_path):
    g = _guard(tmp_path)
    g.seen.update({M, P})
    with pytest.raises(GuardAbort, match=r"bind M: gid://shopify/Location/61184966721 is not the list's Magazzino"):
        g.bind("M", P)
    g2 = _guard(tmp_path / "second")
    with pytest.raises(GuardAbort, match="was read in no answer"):
        g2.bind("M", M)
    g3 = _guard(tmp_path / "third")
    g3.seen.add(M)
    assert g3.bind("M", M) == M and g3.ids["M"] == M and M in g3.allow_list


def test_binding_urls_requires_https_urls_read_in_an_answer(tmp_path):
    g = _guard(tmp_path)
    g.seen_urls.add("https://cdn.shopify.com/s/files/a.jpg")
    with pytest.raises(GuardAbort, match="was read in no answer"):
        g.bind_urls(["https://cdn.shopify.com/s/files/b.jpg"])
    g = _guard(tmp_path / "two")
    g.seen_urls.add("http://cdn.shopify.com/s/files/a.jpg")
    with pytest.raises(GuardAbort, match="not an https URL"):
        g.bind_urls(["http://cdn.shopify.com/s/files/a.jpg"])
    g = _guard(tmp_path / "three")
    g.seen_urls.add("https://cdn.shopify.com/s/files/a.jpg")
    g.bind_urls(["https://cdn.shopify.com/s/files/a.jpg"])
    assert g.urls == ["https://cdn.shopify.com/s/files/a.jpg"]


def test_the_cleanup_keeps_list_1_s_budget_under_list_2_s_policy(tmp_path):
    g = _guard(tmp_path)
    assert (g.max_calls, g.max_mutations, g.max_posts) == (130, 20, 190)
    g.enter_cleanup(RunLog(tmp_path, "202610091200", fresh=False))
    assert (g.mode, g.max_calls, g.max_mutations, g.max_posts) == ("cleanup", 80, 20, 120)


def test_a_level_id_nobody_read_is_not_on_the_allow_list(tmp_path):
    g = _guard(tmp_path)
    g.level_at[("gid://shopify/InventoryItem/1", M)] = {"gid://shopify/InventoryLevel/5"}
    assert "gid://shopify/InventoryLevel/5" in g.allow_list and BOGUS_LEVEL not in g.allow_list
    assert "OS" not in FIXES.allow_roles and "L1" not in FIXES.allow_roles and "M" in FIXES.allow_roles
