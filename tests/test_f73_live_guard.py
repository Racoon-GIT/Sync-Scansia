"""The send guard refuses every forbidden shape before a byte leaves (brief item 1,
offline proof (a)-(c)), on a REAL ShopifyTransport whose requests layer is the
fake: each case is a send made from inside a running step (a test hook), the run
aborts, nothing of it reaches the fake, and the clean-up leaves no product."""
from __future__ import annotations

import json

import pytest

from backend.shopify import ops
from backend.shopify.transport import request_body
from f73_live import contract
from f73_live import documents as docs
from f73_live.runner import Run
from tests.f73_fake import (MAG, NOW, OS, P, SHOP_CHANNEL, TOKEN, FakeClock, LiveFakeShop,
                            assert_stopped_and_clean, fake_keys, make_factory, no_network, run_fake)

REAL = "gid://shopify/Product/900000001"  # an outlet member of the fake store: a real product id


@pytest.fixture
def attempts(monkeypatch):
    return no_network(monkeypatch)


def _adjust(run, item, loc=P, key="K1", **extra):
    body = json.loads(ops.adjust_request(run.ids[item], loc, 1, 0, run.keys[key]))
    body["variables"]["input"].update(extra)
    return run.t.send_body(request_body(body["query"], body["variables"]))


def _two_changes(run):
    v = {"input": {"name": "available", "reason": "correction", "changes": [
        {"inventoryItemId": run.ids["I1"], "locationId": P, "delta": 1, "changeFromQuantity": 0},
        {"inventoryItemId": run.ids["I1"], "locationId": MAG, "delta": 1, "changeFromQuantity": 0}]},
        "idempotencyKey": run.keys["K1"]}
    return run.t.graphql(ops._INVENTORY_ADJUST, v)


def _product_set(run, **change):
    inp = contract.product_set_input(run.m)
    inp.update(change)
    return run.t.graphql(docs.PRODUCT_SET, {"input": inp})


def _product_set_nested_location(run):
    inp = contract.product_set_input(run.m)
    inp["variants"][1]["inventoryQuantities"][0]["locationId"] = MAG
    return run.t.graphql(docs.PRODUCT_SET, {"input": inp})


CASES = [
    # (a) an id not on the allow-list, wherever it sits in `variables`
    ("a-real-product-update", "S2.8",
     lambda r: r.t.graphql(ops._PRODUCT_UPDATE_STATUS, {"product": {"id": REAL, "status": "ARCHIVED"}}),
     r"Product/900000001 at variables\.product\.id is not on the allow-list"),
    ("a-real-product-delete", "S2.13", lambda r: ops.product_delete(r.t, REAL),
     r"Product/900000001 at variables\.input\.id is not on the allow-list"),
    ("a-real-product-case", "S2.13", lambda r: ops.product_delete(r.t, REAL.upper()),
     r"GID://SHOPIFY/PRODUCT/900000001 at variables\.input\.id is not on the allow-list"),
    ("a-location-not-promo", "S3.1", lambda r: _adjust(r, "I1", MAG),
     r"Location/61184900001 at variables\.input\.changes\[0\]\.locationId is not on the allow-list"),
    ("a-nested-in-a-list", "S3.1", _two_changes,
     r"Location/61184900001 at variables\.input\.changes\[1\]\.locationId is not on the allow-list"),
    ("a-nested-in-an-object", "S1.1", _product_set_nested_location,
     r"Location/61184900001 at variables\.input\.variants\[1\]\.inventoryQuantities\[0\]\.locationId"),
    ("a-inside-a-string", "S3.1",
     lambda r: _adjust(r, "I1", referenceDocumentUri=f"logistics://x?ref={REAL}"),
     r"Product/900000001 at variables\.input\.referenceDocumentUri is not on the allow-list"),
    ("a-in-a-key", "S2.13",
     lambda r: r.t.graphql(ops._PRODUCT_DELETE, {"input": {"id": r.ids["B"]}, REAL: 1}),
     r"Product/900000001 at variables\.<key> is not on the allow-list"),
    # (b) a document text that is not one of the run's
    ("b-gid-literal-mutation", "S2.13",
     lambda r: r.t.graphql(f'mutation {{ productDelete(input: {{id: "{REAL}"}}) {{ deletedProductId }} }}', {}),
     r"document not among the run's \(mutation productDelete"),
    ("b-gid-literal-query", "S1.3",
     lambda r: r.t.graphql(f'query {{ product(id: "{REAL}") {{ id title }} }}', {}),
     r"document not among the run's \(query product"),
    ("b-mutation-behind-a-comment", "S3.14",
     lambda r: r.t.graphql("# routine\n" + ops._PRODUCT_DELETE, {"input": {"id": r.ids["A"]}}),
     r"document not among the run's \(mutation productDelete"),
    ("b-leading-whitespace", "S3.14",
     lambda r: r.t.graphql("   " + ops._PRODUCT_DELETE, {"input": {"id": r.ids["A"]}}),
     r"document not among the run's \(mutation productDelete"),
    ("b-trailing-space", "S2.13",
     lambda r: r.t.graphql(ops._PRODUCT_DELETE + " ", {"input": {"id": r.ids["B"]}}),
     r"document not among the run's"),
    ("b-d7-productset-with-id", "S1.1",
     lambda r: ops.set_product_media(r.t, REAL, ["https://cdn.example/x.jpg"]),
     r"document not among the run's \(mutation productSet"),
    ("b-d5-metafields", "S2.4",
     lambda r: ops.metafields_set(r.t, [{"ownerId": r.ids["B"], "namespace": "x", "key": "y",
                                         "type": "single_line_text_field", "value": "z"}]),
     r"document not among the run's \(mutation metafieldsSet"),
    # (c) a root field that is not the step's, or a target the root may not touch
    ("c-productset-with-id", "S1.1", lambda r: _product_set(r, id=OS), r"productSet: the input carries an id"),
    ("c-productset-with-real-id", "S1.1", lambda r: _product_set(r, id=REAL), r"is not on the allow-list"),
    ("c-productset-no-marker", "S1.1", lambda r: _product_set(r, title="Scarpa vera"),
     r"productSet: the input lacks the marker"),
    ("c-productset-sku", "S1.1",
     lambda r: _product_set(r, variants=[{**v, "sku": "REAL1"} for v in contract.product_set_input(r.m)["variants"]]),
     r"productSet: a variant without the marker SKU"),
    ("c-productset-active", "S1.1", lambda r: _product_set(r, status="ACTIVE"), r"productSet: status 'ACTIVE'"),
    ("c-productset-other-field", "S1.1", lambda r: _product_set(r, tags=["outlet"]),
     r"productSet: the input is not list §3's"),
    ("c-duplicate-real", "S2.1", lambda r: ops.product_duplicate(r.t, REAL, r.m.dup_title),
     r"is not on the allow-list"),
    ("c-duplicate-not-a", "S2.1",
     lambda r: r.t.graphql(ops._PRODUCT_DUPLICATE, {"productId": r.ids["A1"], "newTitle": r.m.dup_title,
                                                     "newStatus": "DRAFT"}),
     r"productDuplicate: only A, to the DUP title, as DRAFT"),
    ("c-duplicate-active", "S2.1",
     lambda r: r.t.graphql(ops._PRODUCT_DUPLICATE, {"productId": r.ids["A"], "newTitle": r.m.dup_title,
                                                     "newStatus": "ACTIVE"}),
     r"productDuplicate: only A, to the DUP title, as DRAFT"),
    # re-pinned to the fix branch: D1 carries includeImages true; the 619e6ae shapes are refused
    ("c-duplicate-without-include-images", "S2.1",
     lambda r: r.t.graphql(ops._PRODUCT_DUPLICATE, {"productId": r.ids["A"], "newTitle": r.m.dup_title,
                                                     "newStatus": "DRAFT"}),
     r"productDuplicate: only A, to the DUP title, as DRAFT, with includeImages true"),
    ("c-duplicate-include-images-1-is-not-true", "S2.1",
     lambda r: r.t.graphql(ops._PRODUCT_DUPLICATE, {"productId": r.ids["A"], "newTitle": r.m.dup_title,
                                                     "newStatus": "DRAFT", "includeImages": 1}),
     r"productDuplicate: only A, to the DUP title, as DRAFT, with includeImages true"),
    ("c-update-on-a", "S2.8", lambda r: ops.product_update_status(r.t, r.ids["A"], "ARCHIVED"),
     r"productUpdate: only \{id: B, status\}"),
    ("c-update-active", "S2.8", lambda r: ops.product_update_status(r.t, r.ids["B"], "ACTIVE"),
     r"productUpdate: status 'ACTIVE'"),
    ("c-bulk-on-a", "S2.4",
     lambda r: ops.product_variants_bulk_update(r.t, r.ids["A"], [{"id": r.ids["A1"], "price": "30.00"}]),
     r"productVariantsBulkUpdate: only on B"),
    ("c-bulk-quantities", "S2.4",
     lambda r: ops.product_variants_bulk_update(r.t, r.ids["B"], [{"id": r.ids["B1"], "inventoryQuantities": []}]),
     r"productVariantsBulkUpdate: fields \['inventoryQuantities'\]"),
    ("c-bulk-price", "S2.4",
     lambda r: ops.product_variants_bulk_update(r.t, r.ids["B"], [{"id": r.ids["B1"], "price": "3.00"}]),
     r"productVariantsBulkUpdate: price must be 30\.00"),
    ("c-publish-on-a", "S2.10", lambda r: ops.product_publish(r.t, r.ids["A"], OS),
     r"publishablePublish: only on B"),
    ("c-publish-other-channel", "S2.10", lambda r: ops.product_publish(r.t, r.ids["B"], SHOP_CHANNEL),
     r"Publication/24094048001 at variables\.publicationId is not on the allow-list"),
    ("c-publish-p-as-channel", "S2.10", lambda r: ops.product_publish(r.t, r.ids["B"], P),
     r"publishablePublish: only to the Online Store publication OS"),
    ("c-unpublish-a", "S2.11", lambda r: r.t.graphql(docs.UNPUBLISH, {"id": r.ids["A"], "input": [{"publicationId": OS}]}),
     r"publishableUnpublish: only B from OS"),
    ("c-delete-not-a-or-b", "S2.13", lambda r: ops.product_delete(r.t, r.ids["B1"]), r"productDelete: only A or B"),
    ("c-adjust-location-not-p", "S3.1", lambda r: _adjust(r, "I1", OS), r"inventoryAdjustQuantities: locationId must be P"),
    ("c-adjust-item-of-b", "S3.1", lambda r: _adjust(r, "J1"), r"inventoryAdjustQuantities: the item must be I1 or I2"),
    ("c-adjust-foreign-key", "S3.1",
     lambda r: ops.send_inventory(r.t, ops.adjust_request(r.ids["I1"], P, 1, 0, "not-a-run-key")),
     r"inventoryAdjustQuantities: the key must be one of the run's"),
    ("c-adjust-big-delta", "S3.1",
     lambda r: ops.send_inventory(r.t, ops.adjust_request(r.ids["I1"], P, 500, 0, r.keys["K1"])),
     r"inventoryAdjustQuantities: delta must be a small integer"),
    ("c-activate-location-not-p", "S3.6",
     lambda r: ops.send_inventory(r.t, ops.activate_request(r.ids["I1"], OS, r.keys["K4"])),
     r"inventoryActivate: locationId must be P"),
    ("c-activate-item-of-b", "S3.6",
     lambda r: ops.send_inventory(r.t, ops.activate_request(r.ids["J2"], P, r.keys["K4"])),
     r"inventoryActivate: the item must be I1 or I2"),
    ("c-activate-with-onhand-the-619e6ae-shape", "S3.6",
     lambda r: ops.send_inventory(r.t, request_body(ops._INVENTORY_ACTIVATE, {
         "inventoryItemId": r.ids["I1"], "locationId": P, "available": 0, "onHand": 0,
         "idempotencyKey": r.keys["K4"]})),
     r"inventoryActivate: variables are \{inventoryItemId, locationId, available, idempotencyKey\}"),
    ("c-deactivate-i1-level", "S3.8", lambda r: ops.send_inventory(r.t, ops.deactivate_request(r.ids["L1"])),
     r"inventoryDeactivate: only I2's Promo level"),
    ("c-root-not-the-step-s", "S2.4", lambda r: ops.product_delete(r.t, r.ids["B"]),
     r"productDelete is not step S2\.4's"),
    ("c-write-at-a-read-step", "S1.3",
     lambda r: ops.send_inventory(r.t, ops.adjust_request(r.ids["I1"], P, 1, 0, r.keys["K1"])),
     r"inventoryAdjustQuantities is not step S1\.3's \(allowed: none\)"),
]


@pytest.mark.parametrize("case,step,send,reason", CASES, ids=[c[0] for c in CASES])
def test_a_forbidden_shape_never_reaches_the_store(tmp_path, attempts, case, step, send, reason):
    run, shop, code, _, _ = run_fake(tmp_path, hooks={step: send})
    assert_stopped_and_clean(run, shop, code, attempts, step, reason)


def test_productset_twice_is_refused_and_the_extra_product_is_cleaned_from_the_log(tmp_path, attempts):
    """The hook creates a product with S1.1's exact body; the run's own S1.1 is then
    the second productSet: refused. The extra product, never bound, is found by the
    clean-up in the run log's answer and deleted after the marker check."""
    run, shop, code, _, _ = run_fake(tmp_path, hooks={"S1.1": lambda r: _product_set(r)})
    assert_stopped_and_clean(run, shop, code, attempts, "S1.1", r"productSet: sent once already")
    assert "A" not in run.ids and len(run.cleanup.result["deleted"]) == 1


def test_productduplicate_twice_is_refused(tmp_path, attempts):
    run, shop, code, _, _ = run_fake(tmp_path, hooks={"S2.1": lambda r: ops.product_duplicate(r.t, r.ids["A"], r.m.dup_title)})
    assert_stopped_and_clean(run, shop, code, attempts, "S2.1", r"productDuplicate: sent once already")
    assert len(run.cleanup.result["deleted"]) == 2  # A and the hook's duplicate


def test_a_request_that_skips_the_post_wrapper_is_refused_at_the_adapter(tmp_path, attempts):
    def bypass(r):
        body = request_body(ops._PRODUCT_DELETE, {"input": {"id": r.ids["A"]}}).encode()
        return r.t.sess.request("POST", r.t.graphql_url, data=body, timeout=5)

    run, shop, code, _, _ = run_fake(tmp_path, hooks={"S1.3": bypass})
    assert_stopped_and_clean(run, shop, code, attempts, "S1.3", r"without the guard's approval")
    deletes = [x for x in shop.received if x.root == "productDelete"]
    assert len(deletes) == 1 and deletes[0].variables["input"]["id"] in run.guard.verified  # the clean-up's only


def test_t3d_second_session_alone_carrying_a_forbidden_shape_sends_neither(tmp_path, attempts):
    """The orchestrator's precision 1: both T3d sessions sit behind the same guard."""

    class SecondSideForbidden(Run):
        def _pair(self, bodies, transports):
            bad = ops.adjust_request(self.ids["I1"], MAG, 1, 0, self.keys["K2"])
            return super()._pair((bodies[0], bad), transports)

    shop = LiveFakeShop()
    keys = fake_keys()
    run = SecondSideForbidden(token=TOKEN, log_root=tmp_path, transport_factory=make_factory(shop), clock=FakeClock(),
                              sleep=lambda s: None, now_utc=lambda: NOW, new_key=lambda n: keys[n], out=lambda s: None)
    code = run.execute()
    assert_stopped_and_clean(run, shop, code, attempts, "S3.4", r"Location/61184900001 .* is not on the allow-list")
    assert [x for x in shop.received if x.name == "D9" and x.variables["idempotencyKey"] == "key-K2"] == []
    assert [x.name for x in shop.received if x.tag == 2] == ["D12"]   # the second session: its before-read only


def test_a_transport_resend_after_429_passes_the_same_check_and_is_not_a_new_call(tmp_path, attempts, monkeypatch):
    monkeypatch.setattr("backend.shopify.transport.time.sleep", lambda s: None)
    shop = LiveFakeShop()
    shop.answer_429["D3"] = 1
    run, shop, code, _, _ = run_fake(tmp_path, shop)
    assert code == 0 and run.verdict == "COMPLETED"
    d3 = [c for c in run.guard.calls if c.doc == "D3"]
    assert [(c.step, c.resend, c.outcome) for c in d3] == [("S2.4", False, "429"), ("S2.4", True, "ok"),
                                                           ("S2.6", False, "ok")]
    totals = run._call_totals([c for c in run.guard.calls if c.mode == "run"])
    assert (totals["calls"], totals["posts"], totals["resends"]) == (77, 78, 1)


def test_a_resend_after_the_deadline_is_refused(tmp_path, attempts, monkeypatch):
    clock = FakeClock()
    monkeypatch.setattr("backend.shopify.transport.time.sleep", lambda s: clock.advance(901))
    shop = LiveFakeShop()
    shop.answer_429["D3"] = 1
    run, shop, code, _, _ = run_fake(tmp_path, shop, clock=clock)
    assert_stopped_and_clean(run, shop, code, attempts, "S2.4", r"15 minutes elapsed since S1\.1")
    assert [x.name for x in shop.received].count("D3") == 1  # the 429'd one; its re-send never left


def test_the_budget_refuses_the_call_past_99(tmp_path, attempts):
    def spend(r):
        while True:
            ops.read_level(r.t, r.ids["I1"], P)

    run, shop, code, _, _ = run_fake(tmp_path, hooks={"S3.1": spend})
    assert_stopped_and_clean(run, shop, code, attempts, "S3.1", r"call budget 99 spent")
    assert len([c for c in run.guard.calls if c.mode == "run" and not c.resend]) == 99


def test_after_an_abort_no_send_of_the_run_leaves(tmp_path, attempts):
    """The guard's own state, not the runner's unwinding: a send attempted after an
    abort was recorded (and its GuardAbort not yet raised) is refused."""
    def abort_then_write(r):
        r.guard.abort("injected abort")
        ops.product_variants_bulk_update(r.t, r.ids["B"], [{"id": r.ids["B1"], "price": "30.00"}])

    run, shop, code, _, _ = run_fake(tmp_path, hooks={"S2.4": abort_then_write})
    assert_stopped_and_clean(run, shop, code, attempts, "S2.4", r"the run is aborted \(injected abort\)")
    assert "D3" not in [x.name for x in shop.received]


def test_the_barrier_holds_the_first_post_until_the_second_is_approved(tmp_path, attempts):
    """T3d: neither POST of the pair leaves before both were approved."""
    import threading
    import time as _time

    from backend.config import ShopifyConfig
    from f73_live.guard import SendGuard
    from f73_live.runlog import RunLog

    shop = LiveFakeShop()
    factory = make_factory(shop)
    marker = contract.Marker("202610091200")
    guard = SendGuard(marker, RunLog(tmp_path, marker.run_id, fresh=True))
    config = ShopifyConfig(store=contract.STORE, token=TOKEN, api_version=contract.API_VERSION,
                           promo_location_id=contract.PROMO)
    t1, t2 = guard.wrap(factory(config)), guard.wrap(factory(config))
    guard.arm_barrier(2)
    first = threading.Thread(target=ops.get_locations, args=(t1,))
    first.start()
    _time.sleep(0.3)
    assert shop.received == [] and first.is_alive()                     # approved, held at the barrier
    second = threading.Thread(target=ops.get_locations, args=(t2,))
    second.start()
    first.join(5)
    second.join(5)
    assert sorted(x.tag for x in shop.received) == [1, 2]


def test_a_deliberate_resend_after_the_transport_gave_up_is_a_new_call(tmp_path, attempts, monkeypatch):
    """T3e's first send throttled until the transport gives up (5 x 429): its second,
    deliberate send of the same body is a new call, not the transport's re-send."""
    monkeypatch.setattr("backend.shopify.transport.time.sleep", lambda s: None)
    run, shop, code, _, _ = run_fake(tmp_path, hooks={"S3.5": lambda r: r_shop(r).answer_429.update({"D9": 5})})
    d9 = [c for c in run.guard.calls if c.step == "S3.5" and c.doc == "D9"]
    assert [(c.resend, c.outcome) for c in d9] == [(False, "429"), (True, "429"), (True, "429"), (True, "429"),
                                                   (True, "429"), (False, "ok")]
    assert code == 0


def r_shop(run):
    return run.t.sess.adapters["https://"].inner.shop
