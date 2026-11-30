"""`bad_rows`: compressed SAS rows a damaged file keeps from being decoded.

The Rust tests (`sas_damaged_rows.rs`) cover the read paths; these cover the Python argument.
"""
from __future__ import annotations

import struct
from pathlib import Path

import polars as pl
import pytest

import polars_readstat as prs

RS_TESTS_ROOT = Path(__file__).resolve().parents[1] / "crates/polars_readstat_rs/tests"
RLE_PATH = RS_TESTS_ROOT / "sas/data/data_pandas/test2.sas7bdat"


def _compressed_row_data_offsets(raw: bytes) -> list[int]:
    """File offsets of the data of every compressed row (pointer compression 4, type 1)."""
    is64 = raw[32] == 0x33
    little = raw[37] == 0x01
    align = 4 if raw[35] == 0x33 else 0
    header_len, page_len = struct.unpack_from("<II" if little else ">II", raw, 196 + align)
    int_size = 8 if is64 else 4
    bit_offset = 32 if is64 else 16
    order = "<" if little else ">"
    fmt_int = order + ("Q" if is64 else "I")
    out = []
    for page in range(header_len, len(raw) - page_len + 1, page_len):
        (count,) = struct.unpack_from(order + "H", raw, page + bit_offset + 4)
        for i in range(count):
            at = page + bit_offset + 8 + i * 3 * int_size
            if at + 3 * int_size > page + page_len:
                break
            (offset,) = struct.unpack_from(fmt_int, raw, at)
            (length,) = struct.unpack_from(fmt_int, raw, at + int_size)
            if raw[at + 2 * int_size] == 4 and raw[at + 2 * int_size + 1] == 1 and length:
                out.append(page + offset)
    return out


@pytest.fixture(scope="module")
def damaged() -> tuple[bytes, pl.DataFrame]:
    if not RLE_PATH.exists():
        pytest.skip(f"Missing SAS fixture: {RLE_PATH}")
    raw = bytearray(RLE_PATH.read_bytes())
    offsets = _compressed_row_data_offsets(bytes(raw))
    assert len(offsets) > 2
    raw[offsets[len(offsets) // 2]] = 0x30  # RLE command 3 does not exist
    return bytes(raw), prs.read_readstat(RLE_PATH)


def test_default_errors_and_names_the_option(damaged) -> None:
    raw, _ = damaged
    with pytest.raises(Exception, match='bad_rows="null"'):
        prs.read_readstat(str(RLE_PATH), data=raw)


def _all_null(df: pl.DataFrame) -> pl.Expr:
    return pl.all_horizontal([pl.col(c).is_null() for c in df.columns])


def _differing_rows(df: pl.DataFrame, expected: pl.DataFrame) -> list[int]:
    return [
        i for i in range(df.height) if not df.slice(i, 1).equals(expected.slice(i, 1))
    ]


def test_null_reads_the_row_as_missing(damaged) -> None:
    raw, expected = damaged
    expected = prs.read_readstat(RLE_PATH, missing_string_as_null=True, preserve_order=True)
    df = prs.read_readstat(
        str(RLE_PATH), data=raw, bad_rows="null", missing_string_as_null=True,
        preserve_order=True,
    )
    assert df.height == expected.height
    differing = _differing_rows(df, expected)
    assert len(differing) == 1
    assert df.slice(differing[0], 1).select(_all_null(df)).item()


def test_null_unordered_keeps_the_row_count(damaged) -> None:
    raw, expected = damaged
    df = prs.read_readstat(str(RLE_PATH), data=raw, bad_rows="null", missing_string_as_null=True)
    assert df.height == expected.height
    assert df.filter(_all_null(df)).height == 1


def test_null_row_has_no_informative_null_tag(damaged) -> None:
    raw, _ = damaged
    opts = {"columns": "all", "mode": "separate_column"}
    expected = prs.read_readstat(RLE_PATH, informative_nulls=opts, preserve_order=True)
    df = prs.read_readstat(
        str(RLE_PATH), data=raw, bad_rows="null", informative_nulls=opts, preserve_order=True,
    )
    indicators = [c for c in df.columns if c.endswith("_null")]
    assert indicators
    (bad,) = _differing_rows(df.drop(indicators), expected.drop(indicators))
    # The row reads as system missing (`.`), which carries no indicator.
    assert df.slice(bad, 1).select(indicators).null_count().sum_horizontal().item() == len(indicators)


def test_invalid_value_is_rejected() -> None:
    with pytest.raises(ValueError, match="bad_rows"):
        prs.scan_readstat(str(RLE_PATH), bad_rows="skip")
