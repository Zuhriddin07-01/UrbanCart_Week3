"""My own tests for edge cases of the rules in DATASET.md."""
import datetime as dt
from decimal import Decimal

import pytest

from urbancart import files, parsing, transform

D = dt.date(2026, 12, 5)


def test_empty_newer_version_is_ignored(tmp_path):
    folder = tmp_path / "sales" / D.isoformat()
    folder.mkdir(parents=True)
    (folder / "s01.csv").write_text("x")
    (folder / "S01_v2.csv").write_text("")          # failed upload
    (folder / "S02.csv.part").write_text("x")       # still uploading
    assert {s: p.name for s, p in files.list_sales_files(tmp_path, D).items()} == {"S01": "s01.csv"}


@pytest.mark.parametrize("text", ["1 000", "1.000,5", "-", "abc", "", ".5", "5."])
def test_bad_numbers(text):
    with pytest.raises(ValueError):
        parsing.parse_decimal(text)


@pytest.mark.parametrize("text", ["1", "1.5", "-0.1", "120%"])
def test_bad_discounts(text):
    with pytest.raises(ValueError):
        parsing.parse_discount(text)


def test_reasons_duplicates_and_rounding(tmp_path):
    path = tmp_path / "S01.csv"
    path.write_text(
        "receipt_id;line_no;sold_at;sku;qty;unit_price;discount;payment\n"
        "R1;1;05.12.2026 10:00:00; sku-1 ;0,5;0,25;;cash\n"
        "R1;1;05.12.2026 10:00:00;SKU-1;9;100;;cash\n"
        "R2;1;05.12.2026 03:59:59;BAD;0;0;5;cash\n"
        "R3;1;05.12.2026 10:00:00;BAD;0;0;5;cash\n",
        encoding="utf-8")
    batch = transform.read_sales_file(path, D, {"SKU-1": "kg"})
    assert batch.rows[0]["amount"] == Decimal("0.13")       # 0.125 rounds half up
    assert batch.rows[0]["payment"] == "CASH"
    assert batch.duplicates == 1
    assert batch.rejects == [(4, "WRONG_DATE"), (5, "UNKNOWN_SKU")]
    assert batch.rows_read == 4
