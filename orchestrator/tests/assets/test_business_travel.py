from datetime import datetime

from dagster import Failure
import pandas as pd
import pandera as pa
import pytest

from orchestrator.assets.business_travel import TravelSpendingData, clean_new_entries, select_new_entries

COLS = ["Expense Amount (reimbursement currency)", "Expense Type", "Sent for Payment Date", "Org Unit 1 - Code"]


def _entries(rows):
    df = pd.DataFrame(rows, columns=COLS)
    df["Sent for Payment Date"] = pd.to_datetime(df["Sent for Payment Date"])
    df["last_update"] = datetime(2026, 11, 1)
    return df


def _month_rows(months, code="2502836"):
    return [[10.0, "Airfare", f"{m}-15", code] for m in months]


def test_clean_new_entries_renames_and_keeps_cost_object_as_text():
    out, dropped = clean_new_entries(_entries(_month_rows(["2025-07", "2025-08"], code="0012345")), pd.Timestamp("2025-06-30"))
    assert dropped == 0
    assert list(out.columns) == ["expense_amount", "expense_type", "trip_end_date", "cost_object", "last_update"]
    assert out["cost_object"].tolist() == ["0012345", "0012345"]


def test_clean_new_entries_counts_rows_dropped_for_missing_values():
    rows = _month_rows(["2025-07"] * 199) + [[10.0, "Airfare", "2025-07-20", None]]
    out, dropped = clean_new_entries(_entries(rows), pd.Timestamp("2025-06-30"))
    assert dropped == 1
    assert len(out) == 199


def test_clean_new_entries_fails_when_many_rows_have_missing_values():
    rows = _month_rows(["2025-07"] * 9) + [[10.0, "Airfare", "2025-07-20", None]]
    with pytest.raises(Failure, match="missing required values"):
        clean_new_entries(_entries(rows), pd.Timestamp("2025-06-30"))


def test_clean_new_entries_fails_on_a_missing_month():
    rows = _month_rows(["2025-07", "2025-09"])
    with pytest.raises(Failure, match="2025-08"):
        clean_new_entries(_entries(rows), pd.Timestamp("2025-06-30"))


def test_clean_new_entries_fails_when_new_data_skips_past_the_last_loaded_month():
    with pytest.raises(Failure, match="2025-07"):
        clean_new_entries(_entries(_month_rows(["2025-08"])), pd.Timestamp("2025-06-30"))


def test_select_new_entries_keeps_blank_dates_for_the_missing_value_guard():
    rows = _month_rows(["2025-06", "2025-07"]) + [[10.0, "Airfare", None, "2502836"]]
    new = select_new_entries(_entries(rows), pd.Timestamp("2025-06-30"))
    assert len(new) == 2  # 2025-07 row plus the blank-date row; 2025-06 is already loaded
    with pytest.raises(Failure, match="1 of 2 new travel rows"):
        clean_new_entries(new, pd.Timestamp("2025-06-30"))


def test_select_new_entries_without_watermark_keeps_everything():
    assert len(select_new_entries(_entries(_month_rows(["2020-01", "2025-07"])), None)) == 2


def test_clean_new_entries_initial_load_checks_continuity_from_first_incoming_month():
    out, dropped = clean_new_entries(_entries(_month_rows(["2025-07", "2025-08"])), None)
    assert (len(out), dropped) == (2, 0)
    with pytest.raises(Failure, match="2025-08"):
        clean_new_entries(_entries(_month_rows(["2025-07", "2025-09"])), None)


def test_schema_rejects_future_dates_and_accepts_text_cost_objects():
    ok = pd.DataFrame(
        {
            "expense_amount": [1.0],
            "expense_type": ["Airfare"],
            "trip_end_date": [pd.Timestamp("2026-06-30")],
            "cost_object": ["S900053"],
            "last_update": [pd.Timestamp("2026-11-01")],
        }
    )
    TravelSpendingData.validate(ok)
    with pytest.raises(pa.errors.SchemaError):
        TravelSpendingData.validate(ok.assign(trip_end_date=pd.Timestamp.now() + pd.Timedelta(days=30)))
    with pytest.raises(pa.errors.SchemaError):
        TravelSpendingData.validate(ok.assign(cost_object="25 02836"))
