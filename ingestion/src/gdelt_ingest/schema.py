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

# GKG 2.1 has 27 columns. Names are normalised (no dots) so that they are
# valid Spark/ClickHouse identifiers.
GKG_COLUMNS: list[str] = [
    "GKGRECORDID", "DATE", "SourceCollectionIdentifier", "SourceCommonName",
    "DocumentIdentifier", "Counts", "V2Counts", "Themes", "V2Themes",
    "Locations", "V2Locations", "Persons", "V2Persons", "Organizations",
    "V2Organizations", "Tone", "Dates", "GCAM", "SharingImage", "RelatedImages",
    "SocialImageEmbeds", "SocialVideoEmbeds", "Quotations", "AllNames",
    "Amounts", "TranslationInfo", "Extras",
]  # 27 columns
# Only these GKG fields are forwarded to Kafka. The heavy columns (GCAM,
# Extras XML, images, quotations...) make up most of the bytes and are not
# needed by the analytics; they remain available in the immutable raw zips.
GKG_KEEP: list[str] = [
    "GKGRECORDID", "DATE", "SourceCollectionIdentifier", "SourceCommonName",
    "DocumentIdentifier", "Themes", "Locations", "Persons", "Organizations",
    "Tone",
]

COLUMNS = {"export": EVENT_COLUMNS, "mentions": MENTION_COLUMNS, "gkg": GKG_COLUMNS}
KEEP = {"export": EVENT_COLUMNS, "mentions": MENTION_COLUMNS, "gkg": GKG_KEEP}
# Column holding the event-time stamp (YYYYMMDDHHMMSS, UTC) per kind.
EVENT_TIME_COL = {"export": "DATEADDED", "mentions": "MentionTimeDate", "gkg": "DATE"}
# Kafka message key per kind.
KEY_COLS = {"export": "GLOBALEVENTID", "mentions": "GLOBALEVENTID", "gkg": "GKGRECORDID"}
# Number of trailing columns that may be missing on otherwise valid rows.
_OPTIONAL_TAIL = {"export": 0, "mentions": 1, "gkg": 0}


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
    if not len(cols) - _OPTIONAL_TAIL[kind] <= len(parts) <= len(cols):
        return None
    parts = parts + [""] * (len(cols) - len(parts))
    full = dict(zip(cols, parts))
    rec = {c: (full[c] if full[c] != "" else None) for c in KEEP[kind]}
    if not rec[KEY_COLS[kind]]:
        return None
    ts = parse_ts(rec[EVENT_TIME_COL[kind]] or "")
    if ts is None:
        return None
    rec["event_time"] = ts
    return rec
