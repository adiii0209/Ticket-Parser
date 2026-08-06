import re
from gds_parser import _parse_pir_segments, _RE_DEP, _RE_ARR

text = """AGARWAL MODA/SONAL MS 10OCT CCU DOH
------------------------------------------------------------------------------ This document is automatically generated. Please do not respond to this mail. ELECTRONIC TICKET PASSENGER ITINERARY RECEIPT TIME TOURS TECH PRIVATE DATE: 01 AUG 2026 LIMITED RAJKAMAL BUILDING, 1ST AGENT: 0001 FLOOR,, 13, CAMAC STREET NAME: AGARWAL MODA/SONAL MS KOLKATA , WEST BENGAL 700017 IATA : 140 25023 TELEPHONE : +91 9831020012 ISSUING AIRLINE : QATAR AIRWAYS TICKET NUMBER : ETKT 157 4848057203-04 BOOKING REF : AMADEUS: 7T6WT4, AIRLINE: QR/7T6WT4 FROM /TO FLIGHT CL DATE DEP FARE BASIS NVB NVA BAG ST KOLKATA SUBHAS QR 541 O 10OCT 0400 OJINN4RE 10FEB 25K OK CHANDRA BOSE DOHA HAMAD ARRIVAL TIME: 0700 ARRIVAL DATE: 10OCT INTERNATIONAL DOHA HAMAD QR 39 O 10OCT 0835 OJINN4RE 10FEB 25K OK INTERNATIONAL PARIS CHARLES ARRIVAL TIME: 1425 ARRIVAL DATE: 10OCT DE GAULLE TERMINAL:1 VIENNA QR 190 O 20OCT 0955 OJINN4RE 14OCT 10FEB 25K OK SCHWECHAT INTL TERMINAL:3 DOHA HAMAD ARRIVAL TIME: 1615 ARRIVAL DATE: 20OCT INTERNATIONAL DOHA HAMAD QR 540 O 20OCT 1910 OJINN4RE 14OCT 10FEB 25K OK INTERNATIONAL KOLKATA SUBHAS ARRIVAL TIME: 0230 ARRIVAL DATE: 21OCT CHANDRA BOSE"""

_MONTHS = r'(?:JAN|FEB|MAR|APR|MAY|JUN|JUL|AUG|SEP|OCT|NOV|DEC)'
import gds_parser

gds_parser._RE_DEP = re.compile(
    r'^[ \t]*'
    r'([A-Z][A-Z \'\-]{2,45}?)'         # dep city
    r'[ \t]+'                            # gap
    r'([A-Z0-9]{2})\s+'                 # airline code
    r'(\d{1,4}[A-Z]?)\s+'              # flight number
    r'([A-Z])\s+'                       # booking class
    r'(\d{1,2}(?:' + _MONTHS + r'))\s+' # date DDMON
    r'(\d{4})\s+'                       # dep time HHMM
    r'([A-Z0-9/]+)'                     # fare basis
    r'(?:\s+.*?)?'                      # optional NVB/NVA
    r'\s+'                               # space before baggage
    r'(\d+(?:K[Gg]?|PC|pc|L|LB)?|NIL)\s+' # baggage
    r'(OK|HK|RR|HL|WL|TK|KL|DK|UN)',  # status
    re.MULTILINE | re.I
)

gds_parser._RE_ARR = re.compile(
    r'^[ \t]*'
    r'([A-Z][A-Z \'\-]{2,45}?)'
    r'(?:[ \t]{3,}(?:SEAT:\s*(\w+)\s+)?)?'
    r'ARRIVAL\s+TIME:\s*(\d{4})'
    r'.*?ARRIVAL\s+DATE:\s*(\d{1,2}(?:' + _MONTHS + r'))',
    re.MULTILINE | re.I
)

print(gds_parser._parse_pir_segments(text))
