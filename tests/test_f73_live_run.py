"""The F7.3 run on the offline store (brief item 1, offline proof (d)-(f)): every
abort condition stops the run and the clean-up leaves no product; the clean-up
never deletes a product without this run's marker and finds a product whose
create answer was lost; the happy path follows list §5's table in order, inside
the call bounds; the token reaches no log line and no file; the command refuses
to start without its flags."""
from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import List

import pytest

from backend.shopify import ops
from f73_live import __main__ as cli
from f73_live import contract
from f73_live.runner import Cleanup, Refused, Run
from tests.f73_fake import (MAG, NOW, RUN_ID, TOKEN, LiveFakeShop, assert_stopped_and_clean, cleanup_fake, fake_keys,
                            logical, no_network, run_fake)

HAPPY = [
    ("S0.1", "D8"), ("S0.2", "D15"), ("S0.3", "D20"), ("S0.4", "D18"), ("S0.5", "D19"),
    ("S1.1", "T.productSet"), ("S1.2", "D13"), ("S1.3", "D19"), ("S1.4", "T.publication"), ("S1.5", "D2"),
    ("S1.6", "D4"), ("S1.7", "D6"),
    ("S2.1", "D1"), ("S2.2", "D13"), ("S2.3", "D19"), ("S2.4", "D3"), ("S2.5", "D2"), ("S2.5", "D13"),
    ("S2.6", "D3"), ("S2.7", "D2"), ("S2.8", "D17"), ("S2.8", "D19"), ("S2.9", "D17"), ("S2.9", "D19"),
    ("S2.10", "D16"), ("S2.10", "T.publication"), ("S2.11", "T.unpublish"), ("S2.11", "T.publication"),
    ("S2.12", "D20"), ("R6", "D19"), ("S2.13", "D14"), ("S2.14", "D19"), ("S2.14", "D13"), ("S2.14", "D12"),
    ("S3.1", "D12"), ("S3.1", "D9"), ("S3.1", "D12"), ("S3.2", "D9"), ("S3.2", "D12"), ("S3.3", "D9"), ("S3.3", "D12"),
    ("S3.4", "D12"), ("S3.4", "D9"), ("S3.4", "D9"), ("S3.4", "D12"), ("S3.4", "D9"), ("S3.4", "D12"),
    ("S3.5", "D12"), ("S3.5", "D9"), ("S3.5", "D9"), ("S3.5", "D12"),
    ("S3.6", "D12"), ("S3.6", "D10"), ("S3.6", "D12"), ("S3.7", "D12"),
    ("S3.8", "D12"), ("S3.8", "D9"), ("S3.8", "D12"), ("S3.8", "D11"), ("S3.8", "D12"),
    ("S3.9", "D13"), ("S3.9", "T.levelNoInactive"), ("S3.10", "D9"), ("S3.10", "D12"), ("S3.11", "D10"),
    ("S3.11", "D12"), ("S3.12", "D12"), ("S3.13", "D19"), ("S3.14", "D14"),
    ("S3.15", "D19"), ("S3.15", "D13"), ("S3.15", "D12"), ("S3.16", "D9"),
    ("S4.1", "D20"), ("S4.2", "T.variantsBySku"), ("S4.3", "T.productsByTitle"), ("S4.4", "T.ordersBySku"),
]


@pytest.fixture
def attempts(monkeypatch):
    return no_network(monkeypatch)


def _mutations(run, mode="run"):
    return [c for c in run.guard.calls if c.mode == mode and not c.resend and c.op == "mutation"]


# -- (f) the happy path -------------------------------------------------------------------------------

def test_the_happy_path_follows_list_5_s_table_in_order(tmp_path, attempts):
    run, shop, code, lines, sleeps = run_fake(tmp_path)
    assert (code, run.verdict, run.residue_empty, run.no_order) == (0, "COMPLETED", True, True)
    assert logical(run) == HAPPY
    assert len(HAPPY) == 77 and 72 <= len(logical(run)) <= 99
    assert len(_mutations(run)) == 24 and 23 <= len(_mutations(run)) <= 30
    assert [r.verdict for r in run.steps] == ["PASS"] * len(run.steps)
    assert [r.name for r in run.steps][:6] == ["S0.1", "S0.2", "S0.3", "S0.4", "S0.5", "S0.6"]
    assert run.cleanup is None and shop.marker_products() == [] and shop.violations == [] and attempts == []
    assert sleeps == [contract.CONCURRENT_RESEND_S]
    assert set(run.ids) >= {"P", "OS", "A", "A1", "A2", "I1", "I2", "L1", "L2", "B", "B1", "B2", "J1", "J2"}
    assert [x.name for x in shop.received] == [d for _, d in HAPPY]   # what reached the store, in order
    pair = [x for x in shop.received if x.name == "D9" and x.variables["idempotencyKey"] == "key-K2"]
    assert len(pair) == 3 and {x.tag for x in pair[:2]} == {1, 2} and pair[0].body == pair[1].body


def test_the_longest_path_is_30_mutations_and_99_calls(tmp_path, attempts):
    shop = LiveFakeShop()
    shop.index_lag = 5                   # S2.12: A and B show at the 6th try
    shop.delete_lag = 5                  # S4.1: 0 edges at the 6th try
    shop.activate_keeps_units = True     # T4 keeps N → S3.7 writes; S3.11 keeps the units → S3.12 writes
    run, shop, code, _, sleeps = run_fake(tmp_path, shop, concurrent={"key-K2.3": "concurrent_second"})
    assert (code, run.verdict) == (0, "COMPLETED")
    assert (len(_mutations(run)), len(logical(run))) == (30, 99)
    assert [d for s, d in logical(run) if s == "S2.12"] == ["D20"] * 6
    assert [d for s, d in logical(run) if s == "S4.1"] == ["D20"] * 6
    assert [d for s, d in logical(run) if s == "S3.4"].count("D9") == 7
    assert sleeps.count(contract.SEARCH_POLL_S) == 10 and sleeps.count(contract.CONCURRENT_RESEND_S) == 1
    assert shop.marker_products() == [] and shop.violations == [] and attempts == []


def test_t5_refused_skips_t1_t2_and_the_run_completes(tmp_path, attempts):
    shop = LiveFakeShop()
    shop.deactivate_refuses = True
    run, shop, code, _, _ = run_fake(tmp_path, shop)
    verdicts = {r.name: r.verdict for r in run.steps}
    assert (code, run.verdict) == (0, "COMPLETED")
    assert verdicts["S3.8"] == "FAIL" and [verdicts[s] for s in ("S3.9", "S3.10", "S3.11")] == ["SKIPPED"] * 3
    assert (len(_mutations(run)), len(logical(run))) == (23, 73)
    assert shop.marker_products() == []


def test_the_token_reaches_no_log_file_and_no_output_line(tmp_path, attempts, caplog):
    caplog.set_level("DEBUG")
    run, shop, code, lines, _ = run_fake(tmp_path)
    assert code == 0

    def leaks(root: Path) -> List[str]:
        return [str(p) for p in root.rglob("*") if p.is_file() and TOKEN.encode() in p.read_bytes()]

    assert leaks(tmp_path) == []
    assert TOKEN not in "\n".join(lines) and TOKEN not in caplog.text
    (tmp_path / "control.txt").write_text(f"x{TOKEN}x")          # the scan does find a token
    assert leaks(tmp_path) == [str(tmp_path / "control.txt")]
    assert all(RUN_ID.encode() in (run.log.dir / n).read_bytes() for n in ("header.json", "summary.md"))
    assert shop.violations == []   # the fake saw the token in the header of every request, in no body


def test_the_summary_records_steps_t_files_totals_and_s4(tmp_path, attempts):
    run, _, _, _, _ = run_fake(tmp_path)
    md = (run.log.dir / "summary.md").read_text(encoding="utf-8")
    for needle in ("Verdict: **COMPLETED**", "Residue (S4.1–S4.3): **EMPTY**", "Run calls: 77 (mutations 24",
                   "| S3.4 T3d", "- T3d: R0", "- S4.4: orders []", "no refusal"):
        assert needle in md, needle
    header = (run.log.dir / "header.json").read_text(encoding="utf-8")
    assert all(k in header for k in fake_keys().values())


# -- (d) every abort stops the run before its next write; the clean-up runs ----------------------------

def _set(attr, value):
    return lambda r: setattr(r_shop(r), attr, value)


def r_shop(run):
    return run.t.sess.adapters["https://"].inner.shop


def _status(role, status):
    return lambda r: setattr(r_shop(r).products[r.ids[role]], "status", status)


def _collection(role):
    return lambda r: r_shop(r).add_collection(r.ids[role])


ABORTS = [
    ("header-wrong", "S1.3", _set("version", "2026-07"), r"X-Shopify-API-Version is '2026-07' on D19 at S1\.3"),
    ("header-absent", "S1.3", _set("version", None), r"X-Shopify-API-Version is None on D19 at S1\.3"),
    ("header-on-a-write", "S2.1", _set("version", "2026-07"), r"X-Shopify-API-Version is '2026-07' on D1 at S2\.1"),
    ("status-active-a", "S1.3", _status("A", "ACTIVE"), r"status 'ACTIVE' read on gid://shopify/Product/\d+ at S1\.3"),
    ("status-active-b", "S2.3", _status("B", "ACTIVE"), r"status 'ACTIVE' read on .* at S2\.3"),
    ("status-unlisted-pub-read", "S1.4", _status("A", "UNLISTED"), r"S1\.4: status: expected DRAFT or ARCHIVED"),
    ("status-in-the-search", "S2.12", _status("A", "ACTIVE"), r"status 'ACTIVE' read on .* at S2\.12"),
    ("level-not-promo-a", "S1.2", lambda r: r_shop(r).add_level(r.ids["I1"], MAG),
     r"a non-Promo level \(gid://shopify/Location/61184900001\) read on item"),
    ("level-not-promo-b-first-read", "S2.2",
     lambda r: r_shop(r).add_level(r_shop(r).products[r.ids["B"]].variants[0].item, MAG),
     r"S2\.2: F73-1 non-Promo levels"),
    ("level-not-promo-b-later", "S2.5", lambda r: r_shop(r).add_level(r.ids["J2"], MAG),
     r"a non-Promo level .* read on item .* at S2\.5"),
    ("collection-s1.3", "S1.3", _collection("A"), r"is in collection\(s\) gid://shopify/Collection/77690241136 \(ultimi-arrivi\) at S1\.3"),
    ("collection-s2.3", "S2.3", _collection("B"), r"77690241136 \(ultimi-arrivi\) at S2\.3"),
    ("collection-pre-s2.13", "R6", _collection("B"), r"77690241136 \(ultimi-arrivi\) at R6"),
    ("collection-s3.13", "S3.13", _collection("A"), r"77690241136 \(ultimi-arrivi\) at S3\.13"),
    ("deadline-before-a-write", "S2.4", lambda r: r.clock.advance(901), r"15 minutes elapsed since S1\.1"),
    ("deadline-before-a-read", "S1.3", lambda r: r.clock.advance(901), r"15 minutes elapsed since S1\.1"),
]


@pytest.mark.parametrize("case,step,trigger,reason", ABORTS, ids=[a[0] for a in ABORTS])
def test_every_abort_stops_the_run_and_cleans_up(tmp_path, attempts, case, step, trigger, reason):
    run, shop, code, _, _ = run_fake(tmp_path, hooks={step: trigger})
    assert_stopped_and_clean(run, shop, code, attempts, step, reason)
    run_calls = [c for c in run.guard.calls if c.mode == "run"]
    order = list(dict.fromkeys(s for s, _ in HAPPY))                      # nothing of a later step was sent
    assert {c.step for c in run_calls} <= set(order[: order.index(step) + 1])


def test_an_absent_promo_level_aborts_for_a_and_is_a_finding_for_b(tmp_path, attempts):
    def drop_b_levels(r):
        shop = r_shop(r)
        for x in shop.products[r.ids["B"]].variants:
            shop.levels.pop((x.item, contract.PROMO))

    run, shop, code, _, _ = run_fake(tmp_path, hooks={"S2.2": drop_b_levels})
    assert (code, run.verdict) == (0, "COMPLETED")
    assert {r.name: r.verdict for r in run.steps}["S2.2"] == "FAIL"

    def drop_a_levels(r):
        shop = r_shop(r)
        for x in shop.products[r.ids["A"]].variants:
            shop.levels.pop((x.item, contract.PROMO))

    run, shop, code, _, _ = run_fake(tmp_path / "a", hooks={"S1.2": drop_a_levels})
    assert_stopped_and_clean(run, shop, code, attempts, "S1.2", r"S1\.2: F73-1 levels: expected exactly \[P\]")


def test_the_deadline_refuses_the_write_itself(tmp_path, attempts):
    run, shop, code, _, _ = run_fake(tmp_path, hooks={"S2.4": lambda r: r.clock.advance(901)})
    assert "D3" not in [x.name for x in shop.received]
    assert run.guard.refusals[0]["doc"] == "D3" and code == 2


# -- (e) the clean-up -------------------------------------------------------------------------------------

def test_cleanup_reports_and_never_deletes_a_product_failing_the_marker(tmp_path, attempts):
    shop = LiveFakeShop()
    m = contract.Marker(RUN_ID)
    mine = shop.impostor(m.title, m.vendor, (m.sku, m.sku))                            # this run's: deleted
    wrong_title = shop.impostor(f"Scarpa {m.sku}", m.vendor, (m.sku,))               # found by the SKU search
    wrong_vendor = shop.impostor(m.title, "Nike", (m.sku,))
    wrong_sku = shop.impostor(m.dup_title, m.vendor, (m.sku, "REAL1"))
    other_run = shop.impostor("ZZ-F73-LIVETEST 202610091100 (test tecnico, non vendibile)", m.vendor,
                              ("ZZF73LT202610091100",))                               # found by the title search
    res, _ = cleanup_fake(tmp_path, shop)
    assert res["deleted"] == [mine]
    reported = {r["id"]: r["failed"] for r in res["reported"]}
    assert reported == {wrong_title: ["title"], wrong_vendor: ["vendor"], wrong_sku: ["sku"],
                        other_run: ["title", "sku"]}
    assert set(shop.products) >= {wrong_title, wrong_vendor, wrong_sku, other_run}
    deletes = [x.variables["input"]["id"] for x in shop.received if x.root == "productDelete"]
    assert deletes == [mine]
    assert res["residue_empty"] is False                                             # the impostors still answer
    assert shop.violations == [] and attempts == []


def test_cleanup_refuses_a_delete_that_skipped_the_marker_check(tmp_path, attempts):
    shop = LiveFakeShop()
    m = contract.Marker(RUN_ID)
    stranger = shop.impostor(m.title, "Nike", (m.sku,))
    res, _ = cleanup_fake(tmp_path, shop, hooks={"C.2": lambda c: ops.product_delete(c.t, stranger)})
    assert any("not on the allow-list" in e or "did not pass the marker check" in e for e in res["errors"])
    assert [x for x in shop.received if x.root == "productDelete"] == [] and stranger in shop.products


def test_a_run_that_lost_s1_1_s_answer_finds_a_by_the_searches(tmp_path, attempts):
    shop = LiveFakeShop()
    shop.lose_after.add("T.productSet")   # created, the answer lost: ShopifyOutcomeUnknown
    shop.index_lag = 3                     # and the searches show it only a few polls later
    run, shop, code, _, sleeps = run_fake(tmp_path, shop)
    assert run.verdict.startswith("ABORTED at S1.1: ShopifyOutcomeUnknown")
    assert "A" not in run.ids
    res = run.cleanup.result
    assert len(res["deleted"]) == 1 and res["residue_empty"] is True and code == 2
    assert sleeps.count(contract.CLEANUP_POLL_S) == 6                   # every 10 s for 60 s
    assert [d for s, d in logical(run, "cleanup") if s == "C.1"] == ["T.variantsBySku", "T.productsByTitle"] * 7
    assert shop.marker_products() == [] and shop.violations == [] and attempts == []


def test_cleanup_run_id_alone_finishes_a_run_that_died(tmp_path, attempts, monkeypatch):
    shop = LiveFakeShop()
    shop.lose_after.add("D1")              # B created, its answer lost
    original = Cleanup.execute
    monkeypatch.setattr(Cleanup, "execute", lambda self: {"residue_empty": False})   # the process died here
    run, shop, code, _, _ = run_fake(tmp_path, shop)
    monkeypatch.setattr(Cleanup, "execute", original)
    assert code == 3 and len(shop.marker_products()) == 2
    res, _ = cleanup_fake(tmp_path, shop)              # a fresh process: nothing but RUN_ID and the log
    assert res["tag"] == "C1" and len(res["deleted"]) == 2 and res["residue_empty"] is True
    again, _ = cleanup_fake(tmp_path, shop)            # re-runnable, idempotent by state
    assert again["tag"] == "C2" and again["deleted"] == [] and again["residue_empty"] is True
    assert shop.marker_products() == [] and shop.violations == [] and attempts == []


# -- refusals before any call --------------------------------------------------------------------------------

def _never(config):
    raise AssertionError("a transport was built")


def test_the_night_window_refuses_before_anything(tmp_path):
    night = datetime(2026, 10, 9, 1, 30, tzinfo=timezone.utc)   # 03:30 Europe/Rome
    run = Run(token=TOKEN, log_root=tmp_path, transport_factory=_never, now_utc=lambda: night, out=lambda s: None)
    with pytest.raises(Refused, match="inside 02:45-05:30"):
        run.execute()
    assert list(tmp_path.iterdir()) == []


def test_other_code_bytes_refuse_before_anything(tmp_path, monkeypatch):
    monkeypatch.setitem(contract.CODE_PINS, "backend/shopify/ops.py", "0" * 64)
    run = Run(token=TOKEN, log_root=tmp_path, transport_factory=_never, now_utc=lambda: NOW, out=lambda s: None)
    with pytest.raises(Refused, match="not 619e6ae's"):
        run.execute()
    assert list(tmp_path.iterdir()) == []


def test_a_second_run_in_the_same_minute_refuses(tmp_path, attempts):
    run_fake(tmp_path)
    run = Run(token=TOKEN, log_root=tmp_path, transport_factory=_never, now_utc=lambda: NOW, out=lambda s: None)
    with pytest.raises(Refused, match="has a log already"):
        run.execute()


# -- the command line ------------------------------------------------------------------------------------

@pytest.fixture
def token_file(tmp_path):
    f = tmp_path / ".env.local"
    f.write_text('DB_PASS=hunter2-not-printed\nGOOGLE_SERVICE_ACCOUNT_JSON={"private_key": "-----X-----\n'
                 'more"}\nexport SHOPIFY_ADMIN_TOKEN="shpat_cli_test_value"\n')  # guard-secrets: allow
    return f


@pytest.fixture
def no_run(monkeypatch):
    calls = []
    monkeypatch.setattr("f73_live.runner.Run.execute", lambda self: calls.append("run") or 0)
    monkeypatch.setattr("f73_live.runner.run_cleanup", lambda **kw: calls.append("cleanup") or {"residue_empty": True})
    return calls


def test_run_refuses_without_live(token_file, no_run, capsys):
    assert cli.main(["run", "--token-file", str(token_file)]) == 1
    assert no_run == [] and "--live is required" in capsys.readouterr().out


def test_run_refuses_without_a_token_file(no_run, capsys):
    assert cli.main(["run", "--live"]) == 1
    assert no_run == [] and "--token-file is required" in capsys.readouterr().out


def test_cleanup_needs_its_run_id(token_file, no_run, capsys):
    with pytest.raises(SystemExit) as exc:
        cli.main(["cleanup", "--live", "--token-file", str(token_file)])
    assert exc.value.code == 1 and no_run == []


@pytest.mark.parametrize("content,why", [
    ("OTHER=1\n", "set on 0 lines"),
    ("SHOPIFY_ADMIN_TOKEN=a\nSHOPIFY_ADMIN_TOKEN=b\n", "set on 2 lines"),
    ("SHOPIFY_ADMIN_TOKEN=\n", "empty or malformed"),
    ("SHOPIFY_ADMIN_TOKEN=a b c\n", "empty or malformed"),
])
def test_a_bad_token_file_refuses_without_quoting_it(tmp_path, no_run, capsys, content, why):
    f = tmp_path / "t.env"
    f.write_text("SECRET_PASSWORD=hunter2-not-printed\n" + content)
    assert cli.main(["run", "--live", "--token-file", str(f)]) == 1
    out = capsys.readouterr().out
    assert why in out and "hunter2" not in out and no_run == []


def test_the_token_is_read_off_its_line_only(token_file, tmp_path):
    assert cli.read_token(token_file) == "shpat_cli_test_value"
    for line, want in (("SHOPIFY_ADMIN_TOKEN='v1'", "v1"), ("SHOPIFY_ADMIN_TOKEN=v2 # note", "v2"),
                       ("  export SHOPIFY_ADMIN_TOKEN = v3", "v3"), ("SHOPIFY_ADMIN_TOKEN_OLD=x\nSHOPIFY_ADMIN_TOKEN=v4", "v4")):
        f = tmp_path / "x.env"
        f.write_text(line + "\n")
        assert cli.read_token(f) == want, line


def test_run_and_cleanup_start_with_both_flags(token_file, no_run, tmp_path):
    assert cli.main(["run", "--live", "--token-file", str(token_file), "--log-root", str(tmp_path)]) == 0
    assert cli.main(["cleanup", "--live", "--token-file", str(token_file), "--run-id", RUN_ID]) == 0
    assert no_run == ["run", "cleanup"]
