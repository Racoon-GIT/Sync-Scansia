"""PUB-NS (2026-11-28): a SKU whose every size the target product lacks is HELD in the publish plan.

Production 2026-11-28: CMPS-K-SWA size 44 (source sizes 35.5-42⅔) was listed as a creation, took a slot of the
create/revive cap and the apply wrote nothing (``NOTHING_TO_ADD``). The plan now says ``size_missing``,
not publishable, the sizes still visible (plan ``docs/f7-mysql-adapter-plan.md`` §3.4: held, nothing written, listed).
"""
from __future__ import annotations

import pytest

from backend.api.publish import publish_plan_hash, serialize_plan
from backend.services import outlet_service

from tests.test_outlet_service import World, _source

REASON = "size_missing"


def _target(w: World, branch: str):
    """The product the pair's size (44) is missing on: the source (CREATE) or the outlet (ACTIVE / DRAFT)."""
    if branch == "CREATE":
        return _source(w, sizes=("42", "43"))
    return w.shop.product("Nike Air - Outlet", status=branch, sizes=("42", "43"), promo={"42": 0, "43": 0})


@pytest.mark.parametrize("branch", ["CREATE", "ACTIVE", "DRAFT"])
def test_a_sku_whose_every_size_is_missing_is_held_with_its_sizes_visible(branch):
    w = World()
    events = w.returned(size="44")
    _target(w, branch)
    plan = w.preview()
    (act,) = plan.actions
    assert act.publishable is False and act.reason == REASON and act.branch == branch
    assert act.unmatched_sizes == ("44",)                                   # the person still sees «44»
    assert [(t.size, t.matched, t.delta) for t in act.size_targets] == [("44", False, 1)]
    assert act.price_ok is True and act.price == "50.00"
    rep = w.apply(plan)
    (o,) = rep.outcomes
    assert o.status == "SKIPPED" and o.warnings[0] == REASON and o.stamped_event_ids == ()
    assert w.mutated() == [] and w.rows() == [] and w.unstamped() == events   # nothing written, nothing stamped


@pytest.mark.parametrize("branch", ["CREATE", "ACTIVE", "DRAFT"])
def test_one_matched_size_keeps_the_sku_publishable_and_the_missing_one_listed(branch):
    w = World()
    (e42,) = w.returned(size="42")
    (e44,) = w.returned(size="44")
    _target(w, branch)
    plan = w.preview()
    (act,) = plan.actions
    assert act.publishable is True and act.reason is None
    assert act.unmatched_sizes == ("44",)
    assert [(t.size, t.matched) for t in act.size_targets] == [("42", True), ("44", False)]
    rep = w.apply(plan)
    assert rep.outcomes[0].stamped_event_ids == (e42,)
    assert w.unstamped() == [e44]                                           # the missing size stays pending


def test_a_held_sku_does_not_stop_the_publishable_one_beside_it():
    w = World()
    (e44,) = w.returned(sku="SKU1", size="44")
    (e_ok,) = w.returned(sku="SKU2", size="42")
    _source(w, sizes=("42", "43"), sku="SKU1")
    w.shop.product("Adidas Gazelle", outlet=False, sizes=("42",), sku="SKU2")
    plan, rep = w.run()
    by = {a.sku: a for a in plan.actions}
    assert by["SKU1"].reason == REASON and by["SKU2"].publishable
    st = {o.sku: o.status for o in rep.outcomes}
    assert st["SKU1"] == "SKIPPED" and st["SKU2"] == "APPLIED"
    assert w.unstamped() == [e44]                                           # only the held SKU's event is left


@pytest.mark.parametrize("branch", ["CREATE", "ACTIVE"])
def test_the_held_hash_differs_from_the_publishable_one_and_a_variant_added_after_the_preview_fails_verify(branch):
    w = World()
    events = w.returned(size="44")
    tgt = _target(w, branch)
    plan = w.preview()
    (act,) = plan.actions
    anchor = tgt.gid
    assert act.plan_hash != outlet_service._plan_hash(anchor, branch, "" if branch == "CREATE" else branch)
    w.shop.variant(tgt.gid, "43").title = "44"                              # a person adds / respells the size
    rep = w.apply(plan)
    (o,) = rep.outcomes
    assert o.status == "VERIFY_FAILED" and "re_preview_required" in o.warnings
    assert w.mutated() == [] and w.unstamped() == events


def test_the_plan_json_and_the_batch_hash_carry_the_held_sku():
    w = World()
    w.returned(size="44")
    _target(w, "CREATE")
    plan = w.preview()
    (a,) = serialize_plan(plan)["actions"]
    assert a["publishable"] is False and a["reason"] == REASON
    assert a["unmatched_sizes"] == ["44"] and [(t["size"], t["matched"]) for t in a["size_targets"]] == [("44", False)]
    other = outlet_service.Plan(dry_run=True, actions=(), anomalies=())
    assert publish_plan_hash(plan) != publish_plan_hash(other)
