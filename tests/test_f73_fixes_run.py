"""List 2 (docs/f7.3-fixes-live-check.md) on the offline store: §5's table in its order, every step's
W / R inside the table's counts and the totals inside 17-19 mutations / 63-125 calls, each answer the
list leaves open (C1-C5) recorded as the store gives it, the two skip rules, the summary that states
the answers, the run log opened before any write, the clean-up, the CLI's list selector."""
from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any, Dict, List, Tuple

import pytest

from f73_live import __main__ as cli
from f73_live import contract
from f73_live.check_fixes import FixesRun
from f73_live.guard import FIXES, LIST1
from f73_live.runner import Cleanup, Refused, run_cleanup
from tests.f73_fake import (CDN, NOW, RUN_ID, TOKEN, FixesFakeShop, LiveFakeShop, cleanup_fixes, fake_keys, logical,
                            make_factory, no_network, run_fake, run_fixes)

# -- list 2 §5's table ------------------------------------------------------------------------------------

STEP_ORDER = ["S0.1", "S0.2", "S0.3", "S0.4", "S0.5", "S1.1", "S1.2", "S1.3", "S1.4", "S2.1", "S2.2", "S2.3", "S2.4",
              "S3.1", "S3.2", "S3.3", "S3.4", "S4.1", "S4.2", "S4.3", "S4.4", "S4.5", "S4.6", "S4.7", "S5.1",
              "S6.1", "S6.2", "S6.3", "S6.4", "S7.1", "S7.2", "S8.1", "S8.2", "S8.3", "S8.4"]

# The shortest path: every poll answers at its first read, nothing to zero, S6.3 not applied: 64 calls, 17 mutations.
SHORTEST = [
    ("S0.1", "D8"), ("S0.2", "D20"), ("S0.3", "D18"), ("S0.4", "D6"),
    ("S1.1", "T.productSet"), ("S1.2", "D13"), ("S1.3", "T.mediaStatus"), ("S1.4", "D19"),
    ("S2.1", "D1"), ("S2.2", "T.job"), ("S2.3", "D6"), ("S2.3", "D6"), ("S2.3", "T.mediaStatus"),
    ("S2.4", "D13"), ("S2.4", "D19"),
    ("S3.1", "D12"), ("S3.1", "D10"), ("S3.1", "D12"), ("S3.1", "D12"), ("S3.1", "D10"), ("S3.1", "D12"),
    ("S3.2", "D13"),
    ("S3.3", "D12"), ("S3.3", "D11"), ("S3.3", "D12"), ("S3.3", "D12"), ("S3.3", "D11"), ("S3.3", "D12"),
    ("S3.4", "D13"),
    ("S4.1", "D12"), ("S4.1", "D10"), ("S4.1", "D12"),
    ("S4.2", "D9"), ("S4.2", "D12"),
    ("S4.3", "D11"), ("S4.3", "D12"),
    ("S4.4", "D13"), ("S4.4", "T.levelNoInactive"),
    ("S4.5", "D12"), ("S4.5", "D9"), ("S4.5", "D12"),
    ("S4.6", "D10"), ("S4.6", "D12"),
    ("S4.7", "D12"),
    ("S5.1", "D12"), ("S5.1", "T.activateOld"), ("S5.1", "D12"),
    ("S6.1", "D12"), ("S6.1", "D9"), ("S6.1", "D12"),
    ("S6.2", "D9"), ("S6.2", "D12"),
    ("S6.3", "D9"), ("S6.3", "D12"),
    ("S7.1", "D19"), ("S7.1", "D14"), ("S7.1", "D19"),
    ("S7.2", "D19"), ("S7.2", "D14"), ("S7.2", "D19"),
    ("S8.1", "D20"), ("S8.2", "T.variantsBySku"), ("S8.3", "T.productsByTitle"), ("S8.4", "T.ordersBySku"),
]

# step: (W min, W max, R min, R max) — the table's "W 1", "R 1-12", "W 0-1, R 0-1" …
RANGES = {
    "S0.1": (0, 0, 1, 1), "S0.2": (0, 0, 1, 1), "S0.3": (0, 0, 1, 1), "S0.4": (0, 0, 1, 3), "S0.5": (0, 0, 0, 0),
    "S1.1": (1, 1, 0, 0), "S1.2": (0, 0, 1, 1), "S1.3": (0, 0, 1, 12), "S1.4": (0, 0, 1, 1),
    "S2.1": (1, 1, 0, 0), "S2.2": (0, 0, 0, 40), "S2.3": (0, 0, 3, 3), "S2.4": (0, 0, 2, 2),
    "S3.1": (2, 2, 4, 4), "S3.2": (0, 0, 1, 1), "S3.3": (2, 2, 4, 4), "S3.4": (0, 0, 1, 1),
    "S4.1": (1, 1, 2, 2), "S4.2": (1, 1, 1, 1), "S4.3": (1, 1, 1, 1), "S4.4": (0, 0, 2, 2), "S4.5": (1, 1, 2, 2),
    "S4.6": (1, 1, 1, 1), "S4.7": (0, 1, 1, 2),
    "S5.1": (1, 1, 2, 2),
    "S6.1": (1, 1, 2, 2), "S6.2": (1, 1, 1, 1), "S6.3": (1, 1, 1, 1), "S6.4": (0, 1, 0, 1),
    "S7.1": (1, 1, 2, 2), "S7.2": (1, 1, 2, 2),
    "S8.1": (0, 0, 1, 6), "S8.2": (0, 0, 1, 1), "S8.3": (0, 0, 1, 1), "S8.4": (0, 0, 1, 1),
}
# "Number of calls", by group: step prefix → (W min, W max, R min, R max)
GROUPS = {"S0": (0, 0, 4, 6), "S1": (1, 1, 3, 14), "S2": (1, 1, 5, 45), "S3": (4, 4, 10, 10), "S4": (5, 6, 10, 11),
          "S5": (1, 1, 2, 2), "S6": (3, 4, 4, 5), "S7": (2, 2, 4, 4), "S8": (0, 0, 4, 9)}


@pytest.fixture
def attempts(monkeypatch):
    return no_network(monkeypatch)


def step_counts(run) -> Dict[str, Tuple[int, int]]:
    """(W, R) per step of the run's own calls (the transport's re-sends are not calls)."""
    out: Dict[str, List[int]] = {}
    for c in run.guard.calls:
        if c.mode == "run" and not c.resend:
            w_r = out.setdefault(c.step, [0, 0])
            w_r[0 if c.op == "mutation" else 1] += 1
    return {k: (v[0], v[1]) for k, v in out.items()}


def totals(run) -> Tuple[int, int]:
    """(mutations, calls) of the run."""
    calls = [c for c in run.guard.calls if c.mode == "run" and not c.resend]
    return sum(1 for c in calls if c.op == "mutation"), len(calls)


def outlet(index: int) -> str:
    """The fake's outlet member ``index``: 0 is DRAFT, 1-4 are ACTIVE, in D18's order."""
    return f"gid://shopify/Product/90000000{index}"


def shop_with(**attrs: Any) -> FixesFakeShop:
    shop = FixesFakeShop()
    for name, value in attrs.items():
        if name == "key_policy":
            shop.key_policy.update(value)
        elif name == "outlet_images":                   # {member index: how many image URLs it has}
            for index, n in value.items():
                shop.meta[outlet(index)]["media"] = [f"{CDN}outlet{index}-{i}.jpg" for i in range(1, n + 1)]
        else:
            assert hasattr(shop, name), name
            setattr(shop, name, value)
    return shop


def at(answers: Dict[str, Any], path: str) -> Any:
    node: Any = answers
    for part in path.split("."):
        node = node[part]
    return node


# -- the happy path ---------------------------------------------------------------------------------------------

def test_the_shortest_path_follows_list_2_s_table_in_order(tmp_path, attempts):
    run, shop, code, lines, sleeps = run_fixes(tmp_path, shop_with(media_processing_polls=0, job_done_after_polls=0))
    assert (code, run.verdict, run.residue_empty, run.no_order) == (0, "COMPLETED", True, True)
    assert logical(run) == SHORTEST and len(SHORTEST) == 64
    assert [x.name for x in shop.received] == [d for _, d in SHORTEST]        # what reached the store, in order
    assert totals(run) == (17, 64) and sleeps == []
    assert [r.name for r in run.steps] == STEP_ORDER
    assert {r.name: r.verdict for r in run.steps} == {n: ("SKIPPED" if n == "S6.4" else "PASS") for n in STEP_ORDER}
    assert run.cleanup is None and shop.marker_products() == [] and shop.violations == [] and attempts == []
    assert set(run.ids) >= {"P", "M", "A", "A1", "A2", "I1", "I2", "B", "B1", "B2", "J1", "J2"} and "OS" not in run.ids
    assert run.ids["M"] == contract.MAGAZZINO and run.ids["P"] == contract.PROMO


def test_the_mutations_are_the_lists_and_nothing_is_ever_written_at_magazzino_but_the_two_d11(tmp_path, attempts):
    run, shop, code, _, _ = run_fixes(tmp_path)
    assert code == 0
    roots = [(x.root, x.name) for x in shop.mutations()]
    assert roots == [("productSet", "T.productSet"), ("productDuplicate", "D1"),
                     ("inventoryActivate", "D10"), ("inventoryActivate", "D10"),
                     ("inventoryDeactivate", "D11"), ("inventoryDeactivate", "D11"),
                     ("inventoryActivate", "D10"), ("inventoryAdjustQuantities", "D9"),
                     ("inventoryDeactivate", "D11"), ("inventoryAdjustQuantities", "D9"),
                     ("inventoryActivate", "D10"), ("inventoryActivate", "T.activateOld"),
                     ("inventoryAdjustQuantities", "D9"), ("inventoryAdjustQuantities", "D9"),
                     ("inventoryAdjustQuantities", "D9"), ("productDelete", "D14"), ("productDelete", "D14")]
    at_m = [x for x in shop.mutations() if M_ID in json.dumps(x.variables)]
    assert [(x.root, x.name) for x in at_m] == [("productSet", "T.productSet")]      # the productSet's own quantities
    level_of = {lvl.id: (item, loc) for (item, loc), lvl in shop.levels.items()}
    d11 = [level_of[x.variables["inventoryLevelId"]] for x in shop.mutations() if x.name == "D11"]
    ids = run.ids
    assert d11 == [(ids["J1"], M_ID), (ids["J2"], M_ID), (ids["I1"], contract.PROMO)]   # S3.3's two M levels, S4.3's P level
    # no quantity is written at M: every adjust is at P
    assert {x.variables["input"]["changes"][0]["locationId"] for x in shop.mutations() if x.name == "D9"} == {
        contract.PROMO}
    # the productSet: Magazzino-only quantities of 0 on both variants, no Promo level, the two S0.4 images
    sent = next(x for x in shop.mutations() if x.name == "T.productSet").variables["input"]
    assert [v["inventoryQuantities"] for v in sent["variants"]] == [
        [{"locationId": M_ID, "name": "available", "quantity": 0}]] * 2
    assert [f["originalSource"] for f in sent["files"]] == run.urls and len(run.urls) == 2
    # D1 asked for the images, DRAFT
    dup = next(x for x in shop.mutations() if x.name == "D1").variables
    assert dup["includeImages"] is True and dup["newStatus"] == "DRAFT" and dup["productId"] == run.ids["A"]


M_ID = contract.MAGAZZINO


def test_no_status_write_no_publication_no_price_no_metafield_is_ever_sent(tmp_path, attempts):
    run, shop, code, _, _ = run_fixes(tmp_path)
    sent = {x.name for x in shop.received}
    assert not sent & {"D2", "D3", "D4", "D15", "D16", "D17", "T.publication", "T.unpublish"}
    assert sent == {"D1", "D6", "D8", "D9", "D10", "D11", "D12", "D13", "D14", "D18", "D19", "D20", "T.productSet",
                    "T.levelNoInactive", "T.variantsBySku", "T.productsByTitle", "T.ordersBySku", "T.job",
                    "T.mediaStatus", "T.activateOld"}
    assert {p.status for p in shop.products.values()} <= {"ACTIVE", "DRAFT"} and shop.marker_products() == []


# -- each step inside the table's counts, in every scenario ---------------------------------------------------------

SCENARIOS = [
    # (id, fake switches, answers asserted, (mutations, calls))
    ("shortest-with-an-image-job", dict(media_processing_polls=0, job_done_after_polls=0), [
        ("C1.images_copied", True), ("C1.job_seconds", 0.0), ("C1.job_polls", 1), ("C1.a_polls", 1),
        ("C1.job_done_at_answer", False), ("C3.f4", "kept")], (17, 64)),
    ("the-shortest-path", dict(media_processing_polls=0, duplicate_has_job=False), [       # no job to poll: R 0
        ("C1.job_id", None), ("C1.job_polls", 0), ("C1.a_polls", 1), ("C1.images_copied", True)], (17, 63)),
    ("default", {}, [
        ("C1.images_copied", True), ("C1.a_images", 2), ("C1.a_ready", True), ("C1.a_polls", 3), ("C1.b_images", 2),
        ("C1.b_ready", True), ("C1.job_done", True), ("C1.job_seconds", 6.0), ("C1.job_polls", 3),
        ("C2.promo_only", True), ("C2.refused", []), ("C2.d10", {"J1": "ok", "J2": "ok"}),
        ("C2.d11", {"J1": "ok", "J2": "ok"}),
        ("C3.f4", "kept"), ("C3.f4_units", 2), ("C3.t2.includeInactive_read_returned_the_level", True),
        ("C3.t2.control_null", True), ("C3.t1.ok", True), ("C3.t1.available_before", 2), ("C3.t1.available_after", 3),
        ("C3.activation.result", "dropped"), ("C3.activation.units_before", 3), ("C3.activation.units_after", 0),
        ("C4.answer", "refused"), ("C4.r053_message", True), ("C4.level_after", "absent"),
        ("C5.kind", "the cached result (not applied)"), ("C5.level_after", 0), ("C5.applied", False)], (17, 68)),
    ("f4-cleared", dict(deactivate_clears_units=True), [
        ("C3.f4", "cleared"), ("C3.f4_units", 0), ("C3.t2.includeInactive_read_returned_the_level", True),
        ("C3.t1.ok", True), ("C3.t1.available_before", 0), ("C3.t1.available_after", 1),
        ("C3.activation.units_before", 1), ("C3.activation.result", "dropped")], (17, 68)),
    ("activation-keeps-the-units", dict(activation_keeps_units=True), [
        ("C3.f4", "kept"), ("C3.activation.result", "kept"), ("C3.activation.units_before", 3),
        ("C3.activation.units_after", 3)], (18, 70)),                   # S4.7 zeroes them: a write and its read-back
    ("a-write-to-the-inactive-level-refused", dict(inactive_write_refused=True), [
        ("C3.t1.ok", False), ("C3.t1.available_before", 2), ("C3.t1.available_after", 2),
        ("C3.activation.units_before", 2), ("C3.activation.result", "dropped")], (17, 68)),
    ("the-old-body-accepted-on-an-absent-level", dict(old_body_ok_on_absent=True), [
        ("C4.answer", "accepted"), ("C4.r053_message", False), ("C4.level_after", "active")], (17, 68)),
    ("resend-answers-stale", dict(key_policy={"key-K9": "resend_stale"}), [
        ("C5.resend_codes", ["CHANGE_FROM_QUANTITY_STALE"]), ("C5.resend_ok", False), ("C5.level_after", 0),
        ("C5.applied", False)], (17, 68)),
    ("resend-answers-an-idempotency-error", dict(key_policy={"key-K9": "resend_error"}), [
        ("C5.resend_codes", ["IDEMPOTENCY_KEY_PARAMETER_MISMATCH"]), ("C5.level_after", 0), ("C5.applied", False)],
     (17, 68)),
    ("resend-applied-again", dict(key_policy={"key-K9": "resend_applied"}), [
        ("C5.resend_ok", True), ("C5.level_after", 1), ("C5.applied", True), ("C5.kind", "applied again"),
        ("C5.undo", "ok")], (18, 70)),                                  # S6.4: KC's -1 and its read
    ("the-job-is-never-done", dict(job_never_done=True), [
        ("C1.job_done", False), ("C1.job_polls", 40), ("C1.job_seconds", None), ("C1.images_copied", False),
        ("C1.b_images", 0)], (17, 105)),
    ("no-image-job-in-d1", dict(duplicate_has_job=False), [
        ("C1.job_id", None), ("C1.job_polls", 0), ("C1.images_copied", True)], (17, 65)),
    ("the-images-are-not-copied", dict(duplicate_copies_images=False), [
        ("C1.images_copied", False), ("C1.b_images", 0), ("C1.job_done", True)], (17, 68)),
    ("the-media-never-gets-ready", dict(media_never_ready=True), [
        ("C1.a_ready", False), ("C1.a_polls", 12), ("C1.b_ready", False), ("C1.images_copied", True)], (17, 77)),
    ("slow-media-and-job", dict(media_processing_polls=5, job_done_after_polls=7), [
        ("C1.a_polls", 6), ("C1.job_polls", 8), ("C1.job_seconds", 21.0)], (17, 76)),
    ("the-first-active-member-has-one-image", dict(outlet_images={1: 1}), [("C1.images_copied", True)], (17, 69)),
    ("the-first-two-active-members-have-no-usable-images", dict(outlet_images={1: 0, 2: 1}), [
        ("C1.images_copied", True)], (17, 70)),
    ("the-longest-path", dict(media_never_ready=True, job_never_done=True, activation_keeps_units=True,
                              key_policy={"key-K9": "resend_applied"}, delete_lag=5, outlet_images={1: 0, 2: 1}), [
        ("C1.a_polls", 12), ("C1.job_polls", 40), ("C3.activation.result", "kept"), ("C5.applied", True)],
     (19, 125)),
]


@pytest.mark.parametrize("name,attrs,expected,counts", SCENARIOS, ids=[s[0] for s in SCENARIOS])
def test_every_answer_is_recorded_as_the_store_gives_it_and_every_step_stays_in_the_tables_counts(
        tmp_path, attempts, name, attrs, expected, counts):
    run, shop, code, _, _ = run_fixes(tmp_path, shop_with(**attrs))
    assert (code, run.verdict, run.residue_empty) == (0, "COMPLETED", True), run.verdict
    for path, want in expected:
        assert at(run.answers, path) == want, (path, at(run.answers, path))
    assert totals(run) == counts
    got = step_counts(run)
    for step, (w_lo, w_hi, r_lo, r_hi) in RANGES.items():
        w, r = got.get(step, (0, 0))
        verdict = next(x.verdict for x in run.steps if x.name == step)
        if verdict == "SKIPPED":
            assert (w, r) == (0, 0), step
            continue
        assert w_lo <= w <= w_hi and r_lo <= r <= r_hi, (step, (w, r), RANGES[step])
    for group, (w_lo, w_hi, r_lo, r_hi) in GROUPS.items():
        w = sum(v[0] for k, v in got.items() if k.startswith(group + "."))
        r = sum(v[1] for k, v in got.items() if k.startswith(group + "."))
        assert w_lo <= w <= w_hi and r_lo <= r <= r_hi, (group, (w, r))
    assert 17 <= totals(run)[0] <= 19 and 63 <= totals(run)[1] <= 125
    assert shop.marker_products() == [] and shop.violations == [] and attempts == []
    assert [r.name for r in run.steps] == STEP_ORDER


def test_the_totals_over_the_scenarios_are_17_to_19_mutations_and_63_to_125_calls(tmp_path, attempts):
    seen = []
    for i, (name, attrs, _, _) in enumerate(SCENARIOS):
        run, _, code, _, _ = run_fixes(tmp_path / str(i), shop_with(**attrs))
        assert code == 0
        seen.append(totals(run))
    assert min(m for m, _ in seen) == 17 and max(m for m, _ in seen) == 19
    assert min(c for _, c in seen) == 63 and max(c for _, c in seen) == 125


# -- S0.4: the ACTIVE members in D18's order, at most three D6 reads -------------------------------------------------------

def d6_reads(shop) -> List[str]:
    """The ids of the D6 requests the store received before the productSet — S0.4's reads, in order."""
    names = [x.name for x in shop.received]
    stop = names.index("T.productSet") if "T.productSet" in names else len(names)
    return [x.variables["id"] for x in shop.received[:stop] if x.name == "D6"]


S0_4 = [
    ("the-first-active-member-has-two", {}, [(1, 2)]),
    ("the-first-has-one-the-second-has-two", {1: 1}, [(1, 1), (2, 2)]),
    ("the-first-two-have-fewer-than-two", {1: 0, 2: 1}, [(1, 0), (2, 1), (3, 2)]),
    ("a-later-member-with-images-is-not-read", {1: 2, 2: 2, 3: 2}, [(1, 2)]),
]


@pytest.mark.parametrize("name,images,reads", S0_4, ids=[c[0] for c in S0_4])
def test_s0_4_reads_the_active_members_in_d18_order_until_one_has_two_urls(tmp_path, attempts, name, images, reads):
    run, shop, code, _, _ = run_fixes(tmp_path, shop_with(outlet_images=images))
    assert (code, run.verdict) == (0, "COMPLETED")
    want = [{"member": outlet(i), "urls": n} for i, n in reads]
    chosen = outlet(reads[-1][0])
    assert run.d6_reads == want and run.x == chosen
    assert d6_reads(shop) == [outlet(i) for i, _ in reads] and outlet(0) not in d6_reads(shop)   # DRAFT: never read
    assert step_counts(run)["S0.4"] == (0, len(reads)) and 1 <= len(reads) <= contract.OUTLET_D6_READS
    sent = next(x for x in shop.mutations() if x.name == "T.productSet").variables["input"]["files"]
    assert [f["originalSource"] for f in sent] == run.urls == shop.meta[chosen]["media"][:2]       # X's first two
    others = {u for i, _ in reads[:-1] for u in shop.meta[outlet(i)]["media"]}
    assert not [x for x in shop.mutations() if any(u in json.dumps(x.variables) for u in others)]   # no other member's URL
    logged = json.loads((run.log.dir / "urls.json").read_text(encoding="utf-8"))
    assert logged == {"outlet_member": chosen, "urls": run.urls, "d6_reads": want}


def test_s0_4_aborts_before_any_write_when_none_of_the_first_three_active_members_has_two_urls(tmp_path, attempts):
    run, shop, code, _, _ = run_fixes(tmp_path, shop_with(outlet_images={1: 0, 2: 1, 3: 0}))   # the 4th has two: never read
    assert run.verdict.startswith("ABORTED at S0.4:") and "none in 3 read(s)" in run.verdict and code == 2
    assert d6_reads(shop) == [outlet(1), outlet(2), outlet(3)]
    assert outlet(4) not in [x.variables.get("id") for x in shop.received]
    assert step_counts(run)["S0.4"] == (0, 3) and "S0.5" not in step_counts(run)
    assert shop.mutations() == [] and run.cleanup.result["candidates"] == []        # nothing written, nothing to delete
    assert run.cleanup.result["residue_empty"] is True and shop.marker_products() == [] and attempts == []


def test_s0_4_with_fewer_than_three_active_members_reads_them_all_then_aborts(tmp_path, attempts):
    shop = shop_with(outlet_images={1: 1})
    for index in (2, 3, 4):
        shop.products[outlet(index)].status = "DRAFT"
    run, shop, code, _, _ = run_fixes(tmp_path, shop)
    assert run.verdict.startswith("ABORTED at S0.4:") and "none in 1 read(s)" in run.verdict
    assert d6_reads(shop) == [outlet(1)] and shop.mutations() == [] and code == 2


def test_s0_4_counts_a_member_that_reads_null_as_a_read_with_no_urls(tmp_path, attempts):
    run, shop, code, _, _ = run_fixes(tmp_path, hooks={"S0.4": lambda r: r_shop_of(r).products.pop(outlet(1))})
    assert (code, run.verdict) == (0, "COMPLETED") and run.x == outlet(2)
    assert run.d6_reads == [{"member": outlet(1), "urls": 0, "note": "null"}, {"member": outlet(2), "urls": 2}]


def test_s0_4_s_bound_urls_are_x_s_and_no_other_member_s_even_though_it_was_read(tmp_path, attempts):
    """The member read first had one image: its URL is in an answer (the guard saw it) but is not X's, so it
    is neither bound for the productSet nor allowed in any other mutation."""
    run, shop, code, _, _ = run_fixes(tmp_path, shop_with(outlet_images={1: 1}))
    seen_not_bound = set(shop.meta[outlet(1)]["media"])
    assert code == 0 and seen_not_bound <= run.guard.seen_urls and not seen_not_bound & set(run.guard.urls)
    assert run.guard.urls == run.urls == shop.meta[outlet(2)]["media"][:2]


# -- S2.2 with nothing to poll ------------------------------------------------------------------------------------------------

def test_s2_2_with_no_image_job_in_d1_polls_nothing_and_is_a_fail_row(tmp_path, attempts):
    run, shop, code, _, _ = run_fixes(tmp_path, shop_with(duplicate_has_job=False))
    assert (code, run.verdict) == (0, "COMPLETED")
    assert verdicts(run)["S2.2"] == "FAIL" and "S2.2" not in step_counts(run)            # R 0: not one T.job read
    assert "T.job" not in [x.name for x in shop.received] and "no imageJob returned" in run.answer_texts()["C1"]
    assert run.answers["C1"]["job_polls"] == 0 and run.answers["C1"]["job_done"] is None


# -- S4.7: the level read back after the zeroing --------------------------------------------------------------------------------

def s4_7(run) -> List[str]:
    return [c.doc for c in run.guard.calls if c.mode == "run" and c.step == "S4.7" and not c.resend]


def checks_of(run, step: str) -> Dict[str, Dict[str, Any]]:
    return {c["label"]: c for c in next(r for r in run.steps if r.name == step).checks}


def test_s4_7_reads_the_level_back_after_the_zeroing_because_the_store_answers_null(tmp_path, attempts):
    """Run 202610091404, R059: ``quantityAfterChange`` is null in the store's answer — so it is not the oracle."""
    run, shop, code, _, _ = run_fixes(tmp_path, shop_with(activation_keeps_units=True))
    assert (code, run.verdict) == (0, "COMPLETED") and verdicts(run)["S4.7"] == "PASS"
    assert s4_7(run) == ["D12", "D9", "D12"]                                  # W 1, R 2: before, the zeroing, the read-back
    d9 = next(c for c in run.guard.calls if c.step == "S4.7" and c.doc == "D9")
    answer = json.loads((run.log.dir / d9.ans_file).read_text(encoding="utf-8"))
    changes = answer["data"]["inventoryAdjustQuantities"]["inventoryAdjustmentGroup"]["changes"]
    assert [c["quantityAfterChange"] for c in changes] == [None]               # what the store said: no quantity
    checks = checks_of(run, "S4.7")
    assert not [label for label in checks if "quantityAfterChange" in label]
    assert checks["I1@P after the zeroing"]["ok"] is True
    assert json.loads(checks["I1@P after the zeroing"]["read"]) == {"active": True, "available": 0, "committed": 0,
                                                                     "on_hand": 0}
    assert step_counts(run)["S4.7"] == (1, 2) and totals(run) == (18, 70)


def test_s4_7_fails_its_row_when_the_store_answers_ok_and_applied_nothing(tmp_path, attempts):
    """The row's oracle is the state: an ok answer with the units still there is a FAIL, whatever it echoes."""
    shop = shop_with(activation_keeps_units=True, adjust_ignored={"key-K7"})
    run, shop, code, _, _ = run_fixes(tmp_path, shop)
    assert (code, run.verdict) == (0, "COMPLETED") and verdicts(run)["S4.7"] == "FAIL"
    checks = checks_of(run, "S4.7")
    assert checks["D9 (K7)"]["ok"] is True and checks["I1@P after the zeroing"]["ok"] is False
    assert json.loads(checks["I1@P after the zeroing"]["read"])["available"] == 3
    assert s4_7(run) == ["D12", "D9", "D12"] and totals(run) == (18, 70) and shop.marker_products() == []


def test_a_refused_zeroing_is_recorded_and_the_read_back_says_what_is_left(tmp_path, attempts):
    """S4.6's activation refused leaves the level inactive with its 2 units; S4.7's write to it is refused too."""
    shop = shop_with(inactive_write_refused=True, activate_refused="refused (the fake's)",
                     activate_refused_when=lambda v: v["idempotencyKey"] == "key-K6")
    run, shop, code, _, _ = run_fixes(tmp_path, shop)
    assert (code, run.verdict) == (0, "COMPLETED") and verdicts(run)["S4.7"] == "FAIL"
    checks = checks_of(run, "S4.7")
    assert checks["D9 (K7)"]["ok"] is False and '"ok": false' in checks["D9 (K7)"]["read"]      # the answer, as read
    assert checks["I1@P after the zeroing"]["ok"] is False
    assert json.loads(checks["I1@P after the zeroing"]["read"]) == {"active": False, "available": 2, "committed": 0,
                                                                     "on_hand": 2}
    assert s4_7(run) == ["D12", "D9", "D12"] and totals(run) == (18, 70)


def test_s4_7_with_no_unit_writes_nothing_and_reads_once(tmp_path, attempts):
    run, shop, code, _, _ = run_fixes(tmp_path)
    assert code == 0 and s4_7(run) == ["D12"] and step_counts(run)["S4.7"] == (0, 1)
    assert "I1@P available (no write)" in checks_of(run, "S4.7")


# -- the skip rules -----------------------------------------------------------------------------------------------------

def verdicts(run) -> Dict[str, str]:
    return {r.name: r.verdict for r in run.steps}


def test_a_refused_d10_in_s3_1_skips_s3_2_to_s3_4_and_records_that_create_would_abort(tmp_path, attempts):
    shop = shop_with(activate_refused="The variant couldn't be stocked at Promo (the fake's refusal)",
                     activate_refused_when=lambda v: True)
    run, shop, code, _, _ = run_fixes(tmp_path, shop)
    v = verdicts(run)
    assert (code, run.verdict) == (0, "COMPLETED")
    assert v["S3.1"] == "FAIL" and [v[s] for s in ("S3.2", "S3.3", "S3.4")] == ["SKIPPED"] * 3
    notes = {r.name: r.note for r in run.steps}
    assert all("CREATE would abort on the store" in notes[s] and "C2: no" in notes[s]
               for s in ("S3.2", "S3.3", "S3.4"))
    c2 = run.answers["C2"]
    assert c2["promo_only"] is False and c2["d10"]["J1"].startswith("refused: ") and "CREATE would abort" in c2["skipped"]
    assert "No" not in run.answer_texts()["C2"] and run.answer_texts()["C2"].startswith("no — S3.1's D10 refused")
    counts = step_counts(run)
    assert counts["S3.1"] == (2, 4) and all(s not in counts for s in ("S3.2", "S3.3", "S3.4"))   # nothing sent in the skipped
    assert not [x for x in shop.mutations() if x.name == "D11" and x.variables["inventoryLevelId"] in
                {lvl.id for (item, loc), lvl in shop.levels.items() if loc == M_ID and item in
                 {x.item for p in shop.products.values() for x in p.variants if p.title.endswith("DUP (test tecnico, non vendibile)")}}]
    assert shop.marker_products() == [] and attempts == []


def test_either_d10_refused_in_s3_1_is_enough_and_the_other_variant_is_still_activated(tmp_path, attempts):
    shop = shop_with(activate_refused="refused (the fake's)", activate_refused_when=lambda v: v["idempotencyKey"] == "key-K1")
    run, shop, code, _, _ = run_fixes(tmp_path, shop)
    assert code == 0 and step_counts(run)["S3.1"] == (2, 4)          # both D10 sent: each variant's answer recorded
    assert run.answers["C2"]["d10"]["J1"].startswith("refused") and run.answers["C2"]["d10"]["J2"] == "ok"
    assert [verdicts(run)[s] for s in ("S3.2", "S3.3", "S3.4")] == ["SKIPPED"] * 3
    assert run.d10_refused == ["J1"]


def test_a_d10_that_answers_ok_but_leaves_no_level_is_read_off_the_state_and_c2_is_no(tmp_path, attempts):
    """The oracle is the state, never the echo: D10 says isActive true, the re-read says absent; D11 then meets
    the item's last active level and the store refuses it with its own message — recorded, no skip, no abort."""
    run, shop, code, _, _ = run_fixes(tmp_path, shop_with(activate_noop=True))
    v = verdicts(run)
    assert (code, run.verdict) == (0, "COMPLETED") and v["S3.1"] == "FAIL" and v["S3.2"] == "FAIL"
    assert v["S3.3"] == "FAIL" and v["S3.4"] == "FAIL"
    c2 = run.answers["C2"]
    assert c2["promo_only"] is False and all("need to be stocked at a minimum of 1 location" in r for r in c2["refused"])
    assert [op for op, _ in shop.refused if op == "deactivate"] == ["deactivate", "deactivate"]
    assert "NO" in run.answer_texts()["C2"]


def test_s4_3_refused_records_s4_4_to_s4_6_as_not_constructible_and_s4_7_still_zeroes(tmp_path, attempts):
    run, shop, code, _, _ = run_fixes(tmp_path, shop_with(deactivate_refuses=True))
    v = verdicts(run)
    assert (code, run.verdict) == (0, "COMPLETED")
    assert v["S4.3"] == "FAIL" and [v[s] for s in ("S4.4", "S4.5", "S4.6")] == ["SKIPPED"] * 3 and v["S4.7"] == "PASS"
    notes = {r.name: r.note for r in run.steps}
    assert "S4.3 refused: S4.4–S4.6 not constructible" in notes["S4.3"]
    assert all("S4.3 refused: S4.4–S4.6 not constructible" in notes[s] for s in ("S4.4", "S4.5", "S4.6"))
    c3 = run.answers["C3"]
    assert (c3["f4"], c3["t2"], c3["t1"], c3["activation"]) == ("refused", "not constructible", "not constructible",
                                                                 "not constructible")
    counts = step_counts(run)
    assert counts["S4.7"] == (1, 2)                  # the level still holds the 2 units: zeroed, then read back
    assert all(s not in counts for s in ("S4.4", "S4.5", "S4.6"))
    assert sum(1 for x in shop.mutations() if x.name == "D9" and x.variables["idempotencyKey"] == "key-K7") == 1
    assert shop.marker_products() == [] and attempts == []


def test_s4_3_with_no_p_level_to_deactivate_is_the_same_rule(tmp_path, attempts):
    """S4.1's activation refused: I1 has no P level, there is nothing for S4.3 to deactivate."""
    shop = shop_with(activate_refused="refused (the fake's)", activate_refused_when=lambda v: v["idempotencyKey"] == "key-K3")
    run, shop, code, _, _ = run_fixes(tmp_path, shop)
    v = verdicts(run)
    assert code == 0 and v["S4.3"] == "SKIPPED" and [v[s] for s in ("S4.4", "S4.5", "S4.6")] == ["SKIPPED"] * 3
    assert run.answers["C3"]["f4"] == "not constructible" and v["S4.7"] == "PASS"
    assert "no P level on I1" in {r.name: r.note for r in run.steps}["S4.3"]


def test_c2_is_the_states_of_invariant_b_even_when_the_store_returns_no_quantity_for_an_inactive_level(
        tmp_path, attempts):
    """Promo-only is P active, M inactive; a quantity the store leaves out of an inactive level is that row's
    FAIL, not a "no" to C2."""
    run, shop, code, _, _ = run_fixes(tmp_path, shop_with(hide_inactive_quantities=True))
    assert (code, run.verdict) == (0, "COMPLETED")
    assert run.answers["C2"]["promo_only"] is True and run.answers["C2"]["refused"] == []
    assert verdicts(run)["S3.4"] == "FAIL"                         # its M-level row wants the 0 it cannot read
    assert "Promo-only end state reached: yes" in run.answer_texts()["C2"]


def test_f4_is_not_measurable_when_the_level_did_not_hold_the_units_s4_2_put_there(tmp_path, attempts):
    """S4.2's +2 is refused (STALE: the level already held 5): the deactivation then 'keeps' 5, which says
    nothing about F4 — the answer says so instead of 'kept'."""
    def preload(r):
        lvl = r_shop_of(r).levels[(r.ids["I1"], contract.PROMO)]
        lvl.available = lvl.on_hand = 5

    run, shop, code, _, _ = run_fixes(tmp_path, hooks={"S4.2": preload})
    assert (code, run.verdict) == (0, "COMPLETED")
    c3 = run.answers["C3"]
    assert c3["f4"].startswith("not measurable: I1@P held 5 unit(s) before") and c3["f4_units"] == 5
    assert verdicts(run)["S4.2"] == "FAIL" and verdicts(run)["S4.3"] == "FAIL"
    assert "F4: not measurable" in run.answer_texts()["C3"]


def r_shop_of(run):
    return run.t.sess.adapters["https://"].inner.shop


def test_s6_without_its_precondition_still_runs_and_records(tmp_path, attempts):
    """No skip rule names S6: with J1 at P absent (S3.1's D10 refused) its before-read is a FAIL row, the writes the
    store refuses are answers, and the clean-up leaves nothing."""
    run, shop, code, _, _ = run_fixes(tmp_path, shop_with(activate_refused="refused (the fake's)"))
    v = verdicts(run)
    assert (code, run.verdict) == (0, "COMPLETED") and v["S6.1"] == "FAIL" and v["S6.4"] == "SKIPPED"
    assert step_counts(run)["S6.1"] == (1, 2) and shop.marker_products() == []


# -- the summary and the run log ----------------------------------------------------------------------------------------

def test_the_summary_states_c1_to_c5_and_the_counts_per_step(tmp_path, attempts):
    run, _, _, _, _ = run_fixes(tmp_path)
    md = (run.log.dir / "summary.md").read_text(encoding="utf-8")
    for needle in ("# F7.3 fixes live check 202610091200 — summary", "Verdict: **COMPLETED**",
                   "Residue (S8.1–S8.3): **EMPTY**", "orders (S8.4): True", "Run calls: 68 (mutations 17, queries 51)",
                   "## Answers (C1–C5)",
                   "**C1** — images copied: yes (A 2 → B 2; B READY); image job done after 6.0 s (3 reads)",
                   "**C2** — Promo-only end state reached: yes",
                   "**C3** — F4: kept (units 2); T2: the includeInactive read returned the inactive level",
                   "T1: ok (available 2 → 3, isActive False)", "activation (available 0): ok; units 3 → 0: dropped",
                   "**C4** — the old body on an absent level: refused", "R053's message yes",
                   "**C5** — the re-send: ok → the cached result (not applied); level 0 (not applied)",
                   "## W / R per step", "- S3.1: W 2, R 4", "- S6.3: W 1, R 1", "- S8.1: W 0, R 1",
                   "- S8.4: orders [] (ok)", "no refusal", "| S6.4 "):
        assert needle in md, needle
    summary = json.loads((run.log.dir / "summary.json").read_text(encoding="utf-8"))
    assert summary["list"] == "fixes" and summary["verdict"] == "COMPLETED" and summary["residue_empty"] is True
    assert set(summary["answer_texts"]) == {"C1", "C2", "C3", "C4", "C5"} and summary["answers"]["C5"]["level_after"] == 0
    assert summary["step_counts"]["S4.7"] == {"W": 0, "R": 1} and summary["step_counts"]["S1.1"] == {"W": 1, "R": 0}


def test_the_summary_of_an_aborted_run_says_which_questions_it_never_reached(tmp_path, attempts):
    run, shop, code, _, _ = run_fixes(tmp_path, hooks={"S3.1": lambda r: r.guard.stop("killed")})
    texts = run.answer_texts()
    assert code == 2 and texts["C1"].startswith("images copied: yes") and texts["C2"] == "not reached"
    assert texts["C3"] == texts["C4"] == texts["C5"] == "not reached"
    assert "ABORTED at S3.1" in (run.log.dir / "summary.md").read_text(encoding="utf-8")


def test_the_run_log_has_the_keys_the_urls_and_the_list_before_any_write(tmp_path, attempts):
    run, shop, _, _, _ = run_fixes(tmp_path)
    header = json.loads((run.log.dir / "header.json").read_text(encoding="utf-8"))
    assert header["list"] == "fixes" and header["keys"] == fake_keys(contract.FIXES_KEY_NAMES)
    assert sorted(header["keys"]) == sorted(contract.FIXES_KEY_NAMES) and header["key_aliases"] == {"KA": "K9"}
    assert header["magazzino"] == contract.MAGAZZINO and "online_store" not in header
    assert header["caps"] == {"calls": 130, "mutations": 20, "posts": 190} and len(header["contract_sha256"]) == 64
    assert json.loads((run.log.dir / "urls.json").read_text(encoding="utf-8")) == {
        "outlet_member": outlet(1), "urls": run.urls, "d6_reads": [{"member": outlet(1), "urls": 2}]}
    events = [json.loads(line) for line in (run.log.dir / "events.jsonl").read_text(encoding="utf-8").splitlines()]
    first_write = next(i for i, e in enumerate(events) if e.get("kind") == "step" and e.get("step") == "S1.1")
    kinds = [(e["kind"], e.get("step")) for e in events[:first_write]]
    assert ("bind-urls", "S0.4") in kinds and ("step-end", "S0.5") in kinds
    calls = [json.loads(line) for line in (run.log.dir / "calls.jsonl").read_text(encoding="utf-8").splitlines()]
    assert next(c for c in calls if c["op"] == "mutation")["step"] == "S1.1"


def test_the_token_reaches_no_log_file_and_no_output_line_in_list_2(tmp_path, attempts, caplog):
    caplog.set_level("DEBUG")
    run, shop, code, lines, _ = run_fixes(tmp_path)
    aborted = FixesFakeShop()
    run2, _, code2, lines2, _ = run_fixes(tmp_path / "abort", aborted, hooks={"S3.1": lambda r: r.guard.stop("killed")})
    res, _ = cleanup_fixes(tmp_path / "abort", aborted)
    assert (code, code2, res["residue_empty"]) == (0, 2, True)
    leaks = [str(p) for p in tmp_path.rglob("*") if p.is_file() and TOKEN.encode() in p.read_bytes()]
    assert leaks == [] and TOKEN not in "\n".join(lines + lines2) and TOKEN not in caplog.text
    assert shop.violations == []


# -- refusals before anything -----------------------------------------------------------------------------------------------

def _never(config):
    raise AssertionError("a transport was built")


def test_list_2_refuses_in_the_night_window_and_on_other_code_bytes_before_anything(tmp_path, monkeypatch):
    night = datetime(2026, 10, 9, 1, 30, tzinfo=timezone.utc)          # 03:30 Europe/Rome
    run = FixesRun(token=TOKEN, log_root=tmp_path, transport_factory=_never, now_utc=lambda: night, out=lambda s: None)
    with pytest.raises(Refused, match="could reach 02:45-05:30"):
        run.execute()
    monkeypatch.setitem(contract.CODE_PINS, "backend/shopify/ops.py", "0" * 64)
    run = FixesRun(token=TOKEN, log_root=tmp_path, transport_factory=_never, now_utc=lambda: NOW, out=lambda s: None)
    with pytest.raises(Refused, match="not bbc1cfb's"):
        run.execute()
    assert list(tmp_path.iterdir()) == []


def test_a_second_run_in_the_same_minute_refuses_in_list_2_too(tmp_path, attempts):
    run_fixes(tmp_path)
    run = FixesRun(token=TOKEN, log_root=tmp_path, transport_factory=_never, now_utc=lambda: NOW, out=lambda s: None)
    with pytest.raises(Refused, match="has a log already"):
        run.execute()


def test_the_policy_carries_the_lists_caps_and_documents():
    assert FIXES.budget == (130, 20, 190) and LIST1.budget == (99, 30, 150)
    assert FIXES.live_statuses == ("DRAFT",) and LIST1.live_statuses == ("DRAFT", "ARCHIVED")
    assert FIXES.level_locations == (contract.PROMO, contract.MAGAZZINO) and FIXES.zero_at == (contract.MAGAZZINO,)
    assert FIXES.docs and not FIXES.docs & {"D2", "D3", "D4", "D15", "D16", "D17", "T.publication", "T.unpublish"}
    assert not LIST1.docs & {"T.job", "T.mediaStatus", "T.activateOld"} and {"D17", "D16", "D2"} <= LIST1.docs


# -- the clean-up ---------------------------------------------------------------------------------------------------------------

def test_an_abort_after_both_products_exist_deletes_both_and_the_residue_proof_is_s8(tmp_path, attempts):
    run, shop, code, _, _ = run_fixes(tmp_path, hooks={"S4.2": lambda r: r.guard.stop("killed")})
    assert code == 2 and run.verdict.startswith("ABORTED at S4.2")
    res = run.cleanup.result
    assert sorted(res["deleted"]) == sorted([run.ids["A"], run.ids["B"]]) and res["residue_empty"] is True
    names = [r.name for r in run.cleanup.steps]
    assert names == ["C.1", "C.2", "C.3", "S8.1", "S8.2", "S8.3", "S8.4"]
    md = (run.log.dir / "C1-summary.md").read_text(encoding="utf-8")
    assert "Residue (S8.1–S8.3): **EMPTY**" in md and "S4.1" not in md.split("## Steps")[0]
    assert shop.marker_products() == [] and attempts == []


def test_cleanup_with_the_run_id_alone_finishes_a_list_2_run_that_died(tmp_path, attempts, monkeypatch):
    original = Cleanup.execute
    monkeypatch.setattr(Cleanup, "execute", lambda self: {"residue_empty": False})       # the process died here
    run, shop, code, _, _ = run_fixes(tmp_path, hooks={"S3.1": lambda r: r.guard.stop("killed")})
    monkeypatch.setattr(Cleanup, "execute", original)
    assert code == 3 and len(shop.marker_products()) == 2
    res, _ = cleanup_fixes(tmp_path, shop)                                  # a fresh process: nothing but RUN_ID and the log
    assert res["tag"] == "C1" and len(res["deleted"]) == 2 and res["residue_empty"] is True
    again, _ = cleanup_fixes(tmp_path, shop)                                # re-runnable, idempotent by state
    assert again["tag"] == "C2" and again["deleted"] == [] and again["residue_empty"] is True
    assert shop.marker_products() == [] and shop.violations == [] and attempts == []


def test_a_cleanup_refuses_another_list_s_run_log(tmp_path, attempts):
    run, shop, code, _, _ = run_fixes(tmp_path)
    with pytest.raises(Refused, match="is list 'fixes', not 'f73'"):
        run_cleanup(run_id=RUN_ID, token=TOKEN, log_root=tmp_path, transport_factory=make_factory(shop))
    run1, shop1, code1, _, _ = run_fake(tmp_path / "one")
    assert code1 == 0
    with pytest.raises(Refused, match="is list 'f73', not 'fixes'"):
        cleanup_fixes(tmp_path / "one", shop1)
    assert json.loads((run1.log.dir / "header.json").read_text(encoding="utf-8"))["list"] == "f73"


def test_a_list_1_run_log_without_the_key_is_list_1_s(tmp_path, attempts):
    """The historical run's header has no ``list``: its clean-up is list 1's, and list 2's refuses it."""
    shop = LiveFakeShop()
    log_dir = tmp_path / f"f73-live-{RUN_ID}"
    log_dir.mkdir()
    (log_dir / "header.json").write_text(json.dumps({"run_id": RUN_ID}), encoding="utf-8")
    with pytest.raises(Refused, match="is list 'f73', not 'fixes'"):
        cleanup_fixes(tmp_path, shop)
    res = run_cleanup(run_id=RUN_ID, token=TOKEN, log_root=tmp_path, transport_factory=make_factory(shop),
                      out=lambda s: None)
    assert res["residue_empty"] is True


# -- the CLI ----------------------------------------------------------------------------------------------------------------------

@pytest.fixture
def token_file(tmp_path):
    f = tmp_path / ".env.local"
    f.write_text('export SHOPIFY_ADMIN_TOKEN="shpat_cli_test_value"\n')  # guard-secrets: allow
    return f


@pytest.fixture
def which(monkeypatch):
    """What each entry point is called with, and for which list."""
    calls: List[Tuple[str, str]] = []
    monkeypatch.setattr("f73_live.runner.Run.execute", lambda self: calls.append(("run", type(self).__name__)) or 0)
    monkeypatch.setattr("f73_live.runner.run_cleanup", lambda **kw: calls.append(("cleanup", "f73")) or {"residue_empty": True})
    monkeypatch.setattr("f73_live.check_fixes.run_fixes_cleanup",
                        lambda **kw: calls.append(("cleanup", "fixes")) or {"residue_empty": True})
    return calls


def test_the_list_is_chosen_after_the_subcommand_or_before_it(token_file, tmp_path, which):
    base = ["--live", "--token-file", str(token_file), "--log-root", str(tmp_path)]
    assert cli.main(["run", "--list", "fixes", *base]) == 0
    assert cli.main(["--list", "fixes", "run", *base]) == 0
    assert cli.main(["run", "--list", "f73", *base]) == 0
    assert cli.main(["--list", "f73", "run", *base]) == 0
    assert cli.main(["cleanup", "--list", "fixes", "--run-id", RUN_ID, *base]) == 0
    assert cli.main(["--list", "f73", "cleanup", "--run-id", RUN_ID, *base]) == 0
    assert which == [("run", "FixesRun"), ("run", "FixesRun"), ("run", "Run"), ("run", "Run"),
                     ("cleanup", "fixes"), ("cleanup", "f73")]


def test_a_command_without_a_list_or_with_two_is_refused_and_nothing_runs(token_file, which, capsys):
    base = ["--live", "--token-file", str(token_file)]
    assert cli.main(["run", *base]) == 1 and "--list is required" in capsys.readouterr().out
    assert cli.main(["cleanup", "--run-id", RUN_ID, *base]) == 1 and "--list is required" in capsys.readouterr().out
    assert cli.main(["--list", "f73", "run", "--list", "fixes", *base]) == 1
    assert "one list per command" in capsys.readouterr().out
    assert cli.main(["--list", "fixes", "run", "--list", "fixes", *base]) == 0           # the same list twice: fine
    with pytest.raises(SystemExit) as exc:
        cli.main(["run", "--list", "other", *base])
    assert exc.value.code == 1 and which == [("run", "FixesRun")]


def test_the_fixes_list_keeps_the_live_and_token_file_refusals(token_file, which, capsys):
    assert cli.main(["run", "--list", "fixes", "--token-file", str(token_file)]) == 1
    assert "--live is required" in capsys.readouterr().out
    assert cli.main(["run", "--list", "fixes", "--live"]) == 1
    assert "--token-file is required" in capsys.readouterr().out
    assert which == []


def test_the_cleanup_of_one_list_refusing_the_other_exits_1_with_nothing_sent(token_file, tmp_path, capsys, monkeypatch):
    run, shop, _, _, _ = run_fixes(tmp_path / "logs")
    monkeypatch.setattr("f73_live.runner.ShopifyTransport", lambda config: (_ for _ in ()).throw(AssertionError("sent")))
    assert cli.main(["cleanup", "--list", "f73", "--run-id", RUN_ID, "--live", "--token-file", str(token_file),
                     "--log-root", str(tmp_path / "logs")]) == 1
    assert "is list 'fixes', not 'f73'; nothing sent" in capsys.readouterr().out


def test_the_offline_demo_runs_a_whole_list_2_run(tmp_path, capsys):
    """``python -m tests.f73_fake --list fixes --log-root <dir>`` — what the report names as the offline CLI."""
    from tests import f73_fake

    saved = __import__("requests").adapters.HTTPAdapter.send
    try:
        assert f73_fake.main(["--list", "fixes", "--log-root", str(tmp_path)]) == 0
    finally:
        __import__("requests").adapters.HTTPAdapter.send = saved
    out = capsys.readouterr().out
    assert "verdict: COMPLETED; residue EMPTY" in out and "offline run of list fixes: exit 0" in out
    assert (tmp_path / f"f73-live-{RUN_ID}" / "summary.md").is_file()
