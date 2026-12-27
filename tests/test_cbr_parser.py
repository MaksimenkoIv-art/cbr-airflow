from datetime import date
import pytest

from src.cbr_parser import parse_cbr_xml, validate_rates


def _sample_xml(usd_val: str = "92,5000", jpy_val: str = "61,2000", extra_count: int = 30) -> str:
    extra = "\n".join(
        f'''
        <Valute ID="R0{i:04d}">
            <NumCode>{100 + i}</NumCode>
            <CharCode>C{i:02d}</CharCode>
            <Nominal>1</Nominal>
            <Name>Currency {i}</Name>
            <Value>10,0000</Value>
        </Valute>
        '''
        for i in range(extra_count)
    )
    return f'''<?xml version="1.0" encoding="windows-1251"?>
    <ValCurs Date="26.12.2026" name="Foreign Currency Market">
        <Valute ID="R01235">
            <CharCode>USD</CharCode>
            <Nominal>1</Nominal>
            <Name>Доллар США</Name>
            <Value>{usd_val}</Value>
        </Valute>
        <Valute ID="R01239">
            <CharCode>EUR</CharCode>
            <Nominal>1</Nominal>
            <Name>Евро</Name>
            <Value>98,0000</Value>
        </Valute>
        <Valute ID="R01375">
            <CharCode>CNY</CharCode>
            <Nominal>1</Nominal>
            <Name>Китайский юань</Name>
            <Value>12,8000</Value>
        </Valute>
        <Valute ID="R01820">
            <CharCode>JPY</CharCode>
            <Nominal>100</Nominal>
            <Name>Японская иена</Name>
            <Value>{jpy_val}</Value>
        </Valute>
        {extra}
    </ValCurs>
    '''


def test_parse_nominal_and_comma_and_date():
    resp_date, rows = parse_cbr_xml(_sample_xml(), fallback_date=date(2026, 12, 27))
    assert resp_date == date(2026, 12, 26)
    by_code = {r["char_code"]: r for r in rows}
    assert by_code["USD"]["value_per_unit"] == pytest.approx(92.5)
    assert by_code["JPY"]["value_per_unit"] == pytest.approx(0.612)
    assert by_code["JPY"]["rate_date"] == "2026-12-26"


def test_validate_ok_and_jump_failure():
    _, rows = parse_cbr_xml(_sample_xml(usd_val="100,0000"))
    validate_rates(rows, prev_usd_per_unit=95.0)
    with pytest.raises(ValueError, match="USD jump too large"):
        validate_rates(rows, prev_usd_per_unit=80.0)


def test_validate_missing_currency_and_non_positive():
    xml = _sample_xml().replace("<CharCode>CNY</CharCode>", "<CharCode>XXX</CharCode>")
    _, rows = parse_cbr_xml(xml)
    with pytest.raises(ValueError, match="Missing required currencies"):
        validate_rates(rows)

    _, bad_rows = parse_cbr_xml(_sample_xml(usd_val="0,0000"))
    with pytest.raises(ValueError, match="Non-positive rate"):
        validate_rates(bad_rows)
