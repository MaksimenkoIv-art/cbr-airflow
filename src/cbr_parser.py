from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
import xml.etree.ElementTree as ET
from typing import Any
from urllib.request import Request, urlopen

CBR_DAILY_URL = "https://www.cbr.ru/scripts/XML_daily.asp?date_req={date_str}"
REQUIRED_CURRENCIES = ("USD", "EUR", "CNY")


@dataclass(frozen=True)
class ParsedRate:
    rate_date: date
    char_code: str
    name: str
    nominal: int
    value: float
    value_per_unit: float


def fetch_cbr_xml(target_date: date, timeout: int = 20) -> str:
    url = CBR_DAILY_URL.format(date_str=target_date.strftime("%d/%m/%Y"))
    req = Request(url, headers={"User-Agent": "Mozilla/5.0 (Airflow-DE6)"})
    with urlopen(req, timeout=timeout) as resp:
        raw_bytes = resp.read()
    return raw_bytes.decode("windows-1251", errors="strict")


def parse_cbr_xml(xml_text: str, fallback_date: date | None = None) -> tuple[date | None, list[dict[str, Any]]]:
    root = ET.fromstring(xml_text)
    date_attr = root.attrib.get("Date")
    response_date: date | None = None
    if date_attr:
        response_date = datetime.strptime(date_attr.strip(), "%d.%m.%Y").date()
    effective_date = response_date or fallback_date
    if effective_date is None:
        raise ValueError("Cannot determine rate_date: XML has no Date attribute and fallback_date is None")

    rows: list[dict[str, Any]] = []
    for valute in root.findall("Valute"):
        char_code = (valute.findtext("CharCode") or "").strip().upper()
        name = (valute.findtext("Name") or "").strip()
        nominal_raw = (valute.findtext("Nominal") or "").strip()
        value_raw = (valute.findtext("Value") or "").strip().replace(",", ".")

        if not char_code or not nominal_raw or not value_raw:
            continue

        nominal = int(nominal_raw)
        value = float(value_raw)
        if nominal <= 0:
            raise ValueError(f"Invalid nominal for {char_code}: {nominal}")

        rows.append(
            {
                "rate_date": effective_date.isoformat(),
                "char_code": char_code,
                "name": name,
                "nominal": nominal,
                "value": value,
                "value_per_unit": value / nominal,
            }
        )

    return response_date, rows


def validate_rates(
    rows: list[dict[str, Any]],
    prev_usd_per_unit: float | None = None,
    min_currencies: int = 30,
    max_usd_delta_pct: float = 10.0,
) -> None:
    if len(rows) < min_currencies:
        raise ValueError(f"Too few currencies: {len(rows)} < {min_currencies}")

    by_code: dict[str, float] = {}
    for row in rows:
        code = row["char_code"]
        val = float(row["value"])
        per_unit = float(row["value_per_unit"])
        if val <= 0 or per_unit <= 0:
            raise ValueError(f"Non-positive rate for {code}: value={val}, per_unit={per_unit}")
        by_code[code] = per_unit

    missing = [code for code in REQUIRED_CURRENCIES if code not in by_code]
    if missing:
        raise ValueError(f"Missing required currencies: {', '.join(missing)}")

    if prev_usd_per_unit is not None and prev_usd_per_unit > 0:
        usd_now = by_code["USD"]
        delta_pct = abs(usd_now - prev_usd_per_unit) / prev_usd_per_unit * 100.0
        if delta_pct > max_usd_delta_pct:
            raise ValueError(
                f"USD jump too large: {prev_usd_per_unit:.4f} -> {usd_now:.4f} ({delta_pct:.2f}% > {max_usd_delta_pct}%)"
            )
