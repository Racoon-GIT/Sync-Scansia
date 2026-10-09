"""The offline store of list 2 (``tests.f73_fake.FixesFakeShop``) says what it claims: Magazzino beside
Promo, the store's two refusals of run 202610091404 in its own words (R061, R053), and one switch per
answer the list leaves open. Driven through a real ShopifyTransport (the FakeAdapter at the requests layer),
no guard: this is the fake's own contract, which the run and guard suites rely on."""
from __future__ import annotations

import json
from typing import Any, Dict, List, Tuple

import pytest

from backend.config import ShopifyConfig
from backend.shopify import ops
from backend.shopify.transport import ShopifyTransport
from f73_live import contract
from f73_live import documents as docs
from tests.f73_fake import ABB, CDN, M, P, RUN_ID, TOKEN, FixesFakeShop, make_factory, no_network

URLS = [f"{CDN}a.jpg", f"{CDN}b.jpg"]
CONFIG = ShopifyConfig(store=contract.STORE, token=TOKEN, api_version=contract.API_VERSION, promo_location_id=P)


@pytest.fixture(autouse=True)
def _offline(monkeypatch):
    return no_network(monkeypatch)


def transport(shop: FixesFakeShop) -> ShopifyTransport:
    return make_factory(shop)(CONFIG)


def create_a(t: ShopifyTransport) -> Dict[str, Any]:
    marker = contract.Marker(RUN_ID)
    data = t.graphql(docs.PRODUCT_SET, {"input": contract.product_set_input_fixes(marker, URLS, M)})
    return data["productSet"]["product"]


def item_of(product: Dict[str, Any], i: int = 0) -> str:
    return product["variants"]["nodes"][i]["inventoryItem"]["id"]


def level(shop: FixesFakeShop, item: str, loc: str):
    return shop.levels[(item, loc)]


# -- the world ----------------------------------------------------------------------------------------------

def test_the_locations_are_promo_and_the_real_magazzino_and_a_third_one():
    shop = FixesFakeShop()
    nodes = ops.get_locations(transport(shop))
    assert {n["name"]: n["id"] for n in nodes} == {"Promo": P, "Magazzino": contract.MAGAZZINO, "Abbigliamento": ABB}
    assert contract.MAGAZZINO == M and all(n["isActive"] for n in nodes)


def test_a_productset_at_magazzino_creates_levels_at_m_at_zero_and_none_at_promo():
    shop = FixesFakeShop()
    t = transport(shop)
    product = create_a(t)
    for i in (0, 1):
        item = item_of(product, i)
        assert (level(shop, item, M).active, level(shop, item, M).available, level(shop, item, M).on_hand) == (True, 0, 0)
        assert (item, P) not in shop.levels
    inv = ops.read_variant_inventory(t, product["id"])
    assert [[x["location_id"] for x in v["levels"]] for v in inv] == [[M], [M]]


def test_the_outlet_has_one_draft_and_four_active_members_with_two_images_each_on_the_stores_cdn():
    shop = FixesFakeShop()
    t = transport(shop)
    members = ops.enumerate_outlet_products(t)
    assert [m["status"] for m in members] == ["DRAFT", "ACTIVE", "ACTIVE", "ACTIVE", "ACTIVE"]      # D18's order
    for member in members:
        urls = ops.get_product_media(t, member["id"])
        assert len(urls) == 2 and all(u.startswith("https://cdn.shopify.com/") for u in urls)
    assert len({u for m in members for u in ops.get_product_media(t, m["id"])}) == 10                # all distinct


# -- the store's two refusals, in its own words -------------------------------------------------------------------

def test_the_last_active_level_of_an_item_is_refused_with_the_stores_message_and_no_code():
    shop = FixesFakeShop()
    t = transport(shop)
    item = item_of(create_a(t))
    answer = ops.send_inventory(t, ops.deactivate_request(level(shop, item, M).id))
    assert answer.ok is False and answer.codes == ()
    assert [dict(e) for e in answer.errors] == [{"field": None, "message": (
        "The variant couldn't be unstocked from Magazzino because variants need to be stocked at a minimum of 1 "
        "location.")}]
    assert level(shop, item, M).active is True and shop.refused[-1][0] == "deactivate"


def test_with_promo_active_the_magazzino_level_deactivates_and_a_promo_level_alone_is_refused_by_name():
    shop = FixesFakeShop()
    t = transport(shop)
    item = item_of(create_a(t))
    assert ops.send_inventory(t, ops.activate_request(item, P, "k1")).ok
    assert ops.send_inventory(t, ops.deactivate_request(level(shop, item, M).id)).ok
    assert level(shop, item, M).active is False
    last = ops.send_inventory(t, ops.deactivate_request(level(shop, item, P).id))
    assert last.ok is False and "unstocked from Promo because variants need to be stocked at a minimum of 1 location" in \
        last.errors[0]["message"]


def test_available_and_onhand_together_are_refused_one_user_error_per_field_and_no_level():
    shop = FixesFakeShop()
    t = transport(shop)
    item = item_of(create_a(t))
    answer = ops.send_inventory(t, docs.activate_old_request(item, P, "k8"))
    message = ("The variant couldn't be stocked at Promo because not allowed to set available and on_hand "
               "quantities at the same time.")
    assert answer.ok is False and answer.level is None and answer.codes == ()
    assert [(e["field"], e["message"]) for e in answer.errors] == [(["available"], message), (["onHand"], message)]
    assert (item, P) not in shop.levels and shop.refused[-1][0] == "activate"


def test_available_alone_is_accepted_and_creates_an_active_level_at_zero():
    shop = FixesFakeShop()
    t = transport(shop)
    item = item_of(create_a(t))
    answer = ops.send_inventory(t, ops.activate_request(item, P, "k1"))
    lvl = level(shop, item, P)
    assert answer.ok and answer.level == {"id": lvl.id, "isActive": True}
    assert (lvl.active, lvl.available, lvl.committed, lvl.on_hand) == (True, 0, 0, 0)


# -- the answers of D9 ---------------------------------------------------------------------------------------------------

def test_d9_answers_quantity_after_change_null_as_the_store_does_and_still_applies_the_change():
    """Run 202610091404, R059: the store answers ``quantityAfterChange`` null — so a runner that wants the level
    must read it. The change is applied all the same."""
    shop = FixesFakeShop()
    t = transport(shop)
    item = item_of(create_a(t))
    assert ops.send_inventory(t, ops.activate_request(item, P, "k1")).ok
    answer = ops.send_inventory(t, ops.adjust_request(item, P, 3, 0, "k2"))
    assert answer.ok and [c["quantityAfterChange"] for c in answer.changes] == [None]
    assert [(c["name"], c["delta"], c["location"]["id"], c["item"]["id"]) for c in answer.changes] == [
        ("available", 3, P, item)]
    assert level(shop, item, P).available == 3
    again = ops.send_inventory(t, ops.adjust_request(item, P, 3, 0, "k2"))                           # the cached result: null too
    assert again.ok and [c["quantityAfterChange"] for c in again.changes] == [None] and level(shop, item, P).available == 3


def test_the_switch_gives_the_old_non_null_echo_back():
    shop = FixesFakeShop()
    shop.after_change_null = False
    t = transport(shop)
    item = item_of(create_a(t))
    assert ops.send_inventory(t, ops.activate_request(item, P, "k1")).ok
    answer = ops.send_inventory(t, ops.adjust_request(item, P, 3, 0, "k2"))
    assert [c["quantityAfterChange"] for c in answer.changes] == [3]


def test_an_ignored_adjust_answers_ok_and_applies_nothing():
    shop = FixesFakeShop()
    shop.adjust_ignored.add("k-ignored")
    t = transport(shop)
    item = item_of(create_a(t))
    assert ops.send_inventory(t, ops.activate_request(item, P, "k1")).ok
    answer = ops.send_inventory(t, ops.adjust_request(item, P, 3, 0, "k-ignored"))
    assert answer.ok and level(shop, item, P).available == 0 and level(shop, item, P).on_hand == 0
    assert ops.send_inventory(t, ops.adjust_request(item, P, 3, 0, "k-applied")).ok and level(shop, item, P).available == 3


# -- the switches ------------------------------------------------------------------------------------------------------

def stocked_inactive(shop: FixesFakeShop, t: ShopifyTransport, units: int = 2) -> Tuple[str, str]:
    """An item active at P holding ``units`` and at M, with its P level then deactivated; (item, P level id)."""
    item = item_of(create_a(t))
    assert ops.send_inventory(t, ops.activate_request(item, P, "k-act")).ok
    if units:
        assert ops.send_inventory(t, ops.adjust_request(item, P, units, 0, "k-add")).ok
    lid = level(shop, item, P).id
    assert ops.send_inventory(t, ops.deactivate_request(lid)).ok
    return item, lid


@pytest.mark.parametrize("clears,units_after", [(False, 2), (True, 0)])
def test_a_deactivation_keeps_the_units_or_clears_them(clears, units_after):
    shop = FixesFakeShop()
    shop.deactivate_clears_units = clears
    item, _ = stocked_inactive(shop, transport(shop))
    lvl = level(shop, item, P)
    assert (lvl.active, lvl.available, lvl.on_hand) == (False, units_after, units_after)


@pytest.mark.parametrize("keeps,units_after", [(False, 0), (True, 2)])
def test_an_activation_drops_the_units_of_an_inactive_level_or_keeps_them(keeps, units_after):
    shop = FixesFakeShop()
    shop.activation_keeps_units = keeps
    t = transport(shop)
    item, _ = stocked_inactive(shop, t)
    assert ops.send_inventory(t, ops.activate_request(item, P, "k-again")).ok
    lvl = level(shop, item, P)
    assert (lvl.active, lvl.available) == (True, units_after)


@pytest.mark.parametrize("refused", [False, True])
def test_a_write_to_an_inactive_level_is_accepted_or_refused(refused):
    shop = FixesFakeShop()
    shop.inactive_write_refused = refused
    t = transport(shop)
    item, _ = stocked_inactive(shop, t)
    answer = ops.send_inventory(t, ops.adjust_request(item, P, 1, 2, "k-t1"))
    assert answer.ok is (not refused)
    assert level(shop, item, P).available == (2 if refused else 3) and level(shop, item, P).active is False


def test_a_write_to_an_absent_level_is_refused_not_an_assertion_in_the_fake():
    shop = FixesFakeShop()
    t = transport(shop)
    item = item_of(create_a(t))
    answer = ops.send_inventory(t, ops.adjust_request(item, P, 1, 0, "k-absent"))
    assert answer.ok is False and (item, P) not in shop.levels


@pytest.mark.parametrize("policy,ok,codes,level_after", [
    (None, True, (), 0),                                              # the cached result, nothing applied
    ("resend_stale", False, ("CHANGE_FROM_QUANTITY_STALE",), 0),
    ("resend_error", False, ("IDEMPOTENCY_KEY_PARAMETER_MISMATCH",), 0),
    ("resend_applied", True, (), 1),                                  # the key is not honoured: +1 again
])
def test_a_resent_key_answers_the_cached_result_stale_an_error_or_applies_again(policy, ok, codes, level_after):
    shop = FixesFakeShop()
    if policy:
        shop.key_policy["k-ka"] = policy
    t = transport(shop)
    item = item_of(create_a(t))
    assert ops.send_inventory(t, ops.activate_request(item, P, "k-act")).ok
    body = ops.adjust_request(item, P, 1, 0, "k-ka")
    assert ops.send_inventory(t, body).ok and level(shop, item, P).available == 1       # KA: +1
    assert ops.send_inventory(t, ops.adjust_request(item, P, -1, 1, "k-kb")).ok          # KB: -1, back to 0
    again = ops.send_inventory(t, body)                                                   # KA's stored body, byte for byte
    assert (again.ok, again.codes) == (ok, codes) and level(shop, item, P).available == level_after


def test_a_duplicate_of_an_activation_with_the_same_key_and_body_is_the_cached_result():
    shop = FixesFakeShop()
    t = transport(shop)
    item = item_of(create_a(t))
    body = ops.activate_request(item, P, "k-same")
    assert ops.send_inventory(t, body).ok and ops.send_inventory(t, body).ok
    assert len([x for x in shop.received if x.name == "D10"]) == 2 and level(shop, item, P).available == 0


def test_the_old_body_is_accepted_on_an_absent_level_only_when_the_switch_says_so():
    shop = FixesFakeShop()
    shop.old_body_ok_on_absent = True
    t = transport(shop)
    item = item_of(create_a(t))
    answer = ops.send_inventory(t, docs.activate_old_request(item, P, "k8"))
    assert answer.ok and level(shop, item, P).active is True
    again = ops.send_inventory(t, docs.activate_old_request(item, P, "k8b"))              # on an active level: R053 again
    assert again.ok is False and "available and on_hand quantities at the same time" in again.errors[0]["message"]


# -- media and the image job (C1) ---------------------------------------------------------------------------------------------

def media(t: ShopifyTransport, product: str) -> List[Tuple[str, str]]:
    nodes = t.graphql(docs.MEDIA_STATUS, {"id": product})["product"]["media"]["nodes"]
    return [(n["mediaContentType"], n["status"]) for n in nodes]


def test_a_productset_with_files_leaves_the_media_processing_for_n_polls_then_ready():
    shop = FixesFakeShop()
    shop.media_processing_polls = 2
    t = transport(shop)
    product = create_a(t)
    assert [media(t, product["id"]) for _ in range(4)] == [[("IMAGE", "PROCESSING")] * 2] * 2 + [[("IMAGE", "READY")] * 2] * 2
    assert ops.get_product_media(t, product["id"]) == URLS


def test_a_duplicate_with_include_images_answers_an_unfinished_job_and_the_copy_lands_when_it_is_done():
    shop = FixesFakeShop()
    shop.job_done_after_polls = 2
    t = transport(shop)
    a = create_a(t)
    dup = ops.product_duplicate(t, a["id"], contract.Marker(RUN_ID).dup_title)
    assert dup.image_job_id and dup.image_job_done is False
    assert ops.get_product_media(t, dup.product_gid) == []                                  # nothing yet
    polls = [t.graphql(docs.JOB, {"id": dup.image_job_id})["job"] for _ in range(4)]
    assert [j["done"] for j in polls] == [False, False, True, True] and polls[0]["id"] == dup.image_job_id
    assert ops.get_product_media(t, dup.product_gid) == URLS                                # copied: A's own images
    assert media(t, dup.product_gid) == [("IMAGE", "READY")] * 2


def test_a_duplicate_without_include_images_has_no_job_and_no_images():
    shop = FixesFakeShop()
    t = transport(shop)
    a = create_a(t)
    data = t.graphql(ops._PRODUCT_DUPLICATE, {"productId": a["id"], "newTitle": "x", "newStatus": "DRAFT",
                                               "includeImages": False})
    dup = data["productDuplicate"]
    assert dup["imageJob"] is None and ops.get_product_media(t, dup["newProduct"]["id"]) == []


def test_the_duplicate_inherits_a_levels_at_m_active_at_zero_and_none_at_promo():
    shop = FixesFakeShop()
    t = transport(shop)
    a = create_a(t)
    dup = ops.product_duplicate(t, a["id"], contract.Marker(RUN_ID).dup_title)
    inv = ops.read_variant_inventory(t, dup.product_gid)
    assert [[(x["location_id"], x["is_active"], x["available"]) for x in v["levels"]] for v in inv] == [
        [(M, True, 0)], [(M, True, 0)]]


def test_a_job_that_never_finishes_never_copies():
    shop = FixesFakeShop()
    shop.job_never_done = True
    t = transport(shop)
    a = create_a(t)
    dup = ops.product_duplicate(t, a["id"], contract.Marker(RUN_ID).dup_title)
    assert [t.graphql(docs.JOB, {"id": dup.image_job_id})["job"]["done"] for _ in range(60)] == [False] * 60
    assert ops.get_product_media(t, dup.product_gid) == []


def test_an_unknown_job_reads_null():
    assert transport(FixesFakeShop()).graphql(docs.JOB, {"id": "gid://shopify/Job/0"}) == {"job": None}


def test_the_requests_the_fake_received_are_the_run_s_documents_only():
    shop = FixesFakeShop()
    t = transport(shop)
    create_a(t)
    assert [x.name for x in shop.received] == ["T.productSet"] and shop.violations == []
    assert json.loads(shop.received[0].body)["variables"]["input"]["files"][0]["originalSource"] == URLS[0]
