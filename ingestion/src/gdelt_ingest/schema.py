"""GDELT 2.0 column definitions and row -> dict parsing."""
from __future__ import annotations

from datetime import datetime, timezone

_ACTOR = ["Code", "Name", "CountryCode", "KnownGroupCode", "EthnicCode",
          "Religion1Code", "Religion2Code", "Type1Code", "Type2Code", "Type3Code"]
_GEO = ["Type", "FullName", "CountryCode", "ADM1Code", "ADM2Code",
        "Lat", "Long", "FeatureID"]

EVENT_COLUMNS: list[str] = (
    ["GLOBALEVENTID", "SQLDATE", "MonthYear", "Year", "FractionDate"]
    + [f"Actor1{c}" for c in _ACTOR]
    + [f"Actor2{c}" for c in _ACTOR]
    + ["IsRootEvent", "EventCode", "EventBaseCode", "EventRootCode", "QuadClass",
       "GoldsteinScale", "NumMentions", "NumSources", "NumArticles", "AvgTone"]
    + [f"Actor1Geo_{c}" for c in _GEO]
    + [f"Actor2Geo_{c}" for c in _GEO]
    + [f"ActionGeo_{c}" for c in _GEO]
    + ["DATEADDED", "SOURCEURL"]
)  # 61 columns

MENTION_COLUMNS: list[str] = [
    "GLOBALEVENTID", "EventTimeDate", "MentionTimeDate", "MentionType",
    "MentionSourceName", "MentionIdentifier", "SentenceID", "Actor1CharOffset",
    "Actor2CharOffset", "ActionCharOffset", "InRawText", "Confidence",
    "MentionDocLen", "MentionDocTone", "MentionDocTranslationInfo", "Extras",
]  # 16 columns

COLUMNS = {"export": EVENT_COLUMNS, "mentions": MENTION_COLUMNS}
# Column holding the event-time stamp (YYYYMMDDHHMMSS, UTC) per kind.
EVENT_TIME_COL = {"export": "DATEADDED", "mentions": "MentionTimeDate"}
KEY_COL = "GLOBALEVENTID"


def parse_ts(value: str) -> str | None:
    """YYYYMMDDHHMMSS (UTC) -> ISO-8601, None if malformed."""
    try:
        return datetime.strptime(value, "%Y%m%d%H%M%S").replace(
            tzinfo=timezone.utc).isoformat()
    except (ValueError, TypeError):
        return None


def parse_line(line: str, kind: str) -> dict | None:
    """Parse one tab-separated GDELT line. Returns None for malformed rows.

    All values are kept as strings (raw fidelity); typing/cleaning is done in
    the Silver layer. Empty strings become None. ``event_time`` is added.
    """
    cols = COLUMNS[kind]
    parts = line.rstrip("\r\n").split("\t")
    if len(parts) < len(cols) - (1 if kind == "mentions" else 0):
        return None
    parts = (parts + [""] * len(cols))[: len(cols)]
    rec = {c: (v if v != "" else None) for c, v in zip(cols, parts)}
    if not rec[KEY_COL]:
        return None
    ts = parse_ts(rec[EVENT_TIME_COL[kind]] or "")
    if ts is None:
        return None
    rec["event_time"] = ts
    return rec
