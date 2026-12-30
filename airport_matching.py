"""Airport code <-> city name matching for parsed tickets.

The tickets page applies the same rules in static/tickets.js
(normalizeCityName / cityMatchesAirport); change both together.
"""
import re

from mappings import AIRPORT_CODES, CITY_ALIASES


# Codes we used to store that belong to a different airport: wrong -> right.
_RETIRED_CODES = {"DPA": "RDP", "SOH": "OHS"}
_EMPTY = {"", "N/A", "NA", "NONE", "NULL", "-", "--"}


def normalize_city_name(value):
    text = str(value or "").lower()
    text = re.sub(r"\(.*?\)", " ", text)
    text = re.sub(r"\b(?:terminal\s*\w+|t\d[a-z]?)\b", " ", text)
    text = re.sub(r"\b(?:international|intl|airport|airfield|metro)\b", " ", text)
    return " ".join(re.sub(r"[^a-z0-9]", " ", text).split())


def _names_for(code):
    names = [AIRPORT_CODES.get(code, "")] + CITY_ALIASES.get(code, [])
    return [n for n in (normalize_city_name(name) for name in names) if n]


def city_matches_code(city, code):
    wanted = normalize_city_name(city)
    if not wanted:
        return False
    return any(
        name == wanted or name.startswith(wanted + " ") or wanted.startswith(name + " ")
        for name in _names_for(str(code or "").strip().upper())
    )


def codes_for_city(city):
    """Airports a city name can refer to. Exact name matches win over prefixes."""
    wanted = normalize_city_name(city)
    if not wanted:
        return []
    exact, prefix = [], []
    for code in AIRPORT_CODES:
        names = _names_for(code)
        if wanted in names:
            exact.append(code)
        elif any(name.startswith(wanted + " ") for name in names):
            prefix.append(code)
    return exact or prefix


def normalize_point(point):
    """Fill what is missing on one departure/arrival dict, in place.

    A printed, valid-looking code is never replaced, so a real mismatch still
    reaches the tickets page as a warning.
    """
    if not isinstance(point, dict):
        return point
    raw_code = str(point.get("airport") or "").strip()
    code = raw_code.upper()
    city = str(point.get("city") or "").strip()
    has_city = city.upper() not in _EMPTY

    if code in _RETIRED_CODES and (not has_city or city_matches_code(city, _RETIRED_CODES[code])):
        code = _RETIRED_CODES[code]

    if not re.fullmatch(r"[A-Z]{3}", code):
        # Missing, or a city name ended up in the code field.
        lookup = city if has_city else raw_code
        matches = codes_for_city(lookup) if lookup.upper() not in _EMPTY else []
        if len(matches) == 1:
            code = matches[0]
        elif code in _EMPTY:
            code = "N/A"

    point["airport"] = code
    if not has_city and code in AIRPORT_CODES:
        point["city"] = AIRPORT_CODES[code]
    return point


def normalize_segment_airports(segments):
    for segment in segments or []:
        if isinstance(segment, dict):
            normalize_point(segment.get("departure"))
            normalize_point(segment.get("arrival"))
    return segments
