"""Ticket text in, checked ticket payloads out."""
from airport_verifier import verify_ticket
from gds_iep_parser import try_gds_iep_parse
from gds_parser import try_gds_parse
from indigo_parser import try_indigo_parse
from llm_extractor import extract as parse_ticket_llm

_PARSERS = (
    ("IndiGo", try_indigo_parse),
    ("GDS-IEP", try_gds_iep_parse),
    ("GDS", try_gds_parse),
)


def _as_list(parsed):
    if isinstance(parsed, list):
        return [t for t in parsed if isinstance(t, dict)]
    if isinstance(parsed, dict):
        tickets = parsed.get("tickets")
        if isinstance(tickets, list):
            return [t for t in tickets if isinstance(t, dict)]
        return [parsed]
    return []


def parse_ticket_text(raw_text):
    for name, parser in _PARSERS:
        parsed = parser(raw_text)
        if parsed is not None:
            print(f"[PARSER] Ticket parsed via {name} parser", flush=True)
            break
    else:
        parsed = parse_ticket_llm(raw_text)
        print("[PARSER] Ticket parsed via LLM (or fallback)", flush=True)

    return [verify_ticket(ticket, raw_text) for ticket in _as_list(parsed)]
