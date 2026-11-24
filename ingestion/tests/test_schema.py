import io, zipfile
from gdelt_ingest import schema, downloader, storage
from gdelt_ingest.producer import iter_records


def test_column_counts():
    assert len(schema.EVENT_COLUMNS) == 61
    assert len(schema.MENTION_COLUMNS) == 16


def _event_line(**over):
    vals = [""] * 61
    vals[0] = "1234"
    vals[schema.EVENT_COLUMNS.index("DATEADDED")] = "20261124063000"
    vals[schema.EVENT_COLUMNS.index("EventRootCode")] = "04"
    for k, v in over.items():
        vals[schema.EVENT_COLUMNS.index(k)] = v
    return "\t".join(vals) + "\n"


def test_parse_event_ok():
    r = schema.parse_line(_event_line(ActionGeo_CountryCode="VM"), "export")
    assert r["GLOBALEVENTID"] == "1234"
    assert r["ActionGeo_CountryCode"] == "VM"
    assert r["Actor1Code"] is None
    assert r["event_time"] == "2026-11-24T06:30:00+00:00"


def test_parse_event_malformed():
    assert schema.parse_line("a\tb\tc\n", "export") is None
    assert schema.parse_line(_event_line(DATEADDED="garbage"), "export") is None
    assert schema.parse_line(_event_line(GLOBALEVENTID=""), "export") is None


def test_parse_mention_with_missing_trailing_col():
    vals = ["1", "20261124000000", "20261124063000", "1", "bbc", "http://x", "1", "0", "0", "0", "1", "100", "500", "1.5", "", ]
    r = schema.parse_line("\t".join(vals), "mentions")
    assert r["MentionSourceName"] == "bbc" and r["Extras"] is None


def test_listing_and_keys():
    txt = ("1 aa http://data.gdeltproject.org/gdeltv2/20261124063000.export.CSV.zip\n"
           "2 bb http://data.gdeltproject.org/gdeltv2/20261124063000.gkg.csv.zip\n"
           "3 cc http://data.gdeltproject.org/gdeltv2/20261125000000.mentions.CSV.zip\n\n")
    es = downloader.parse_listing(txt)
    assert [e.kind for e in es] == ["export", "mentions"]
    from datetime import date
    assert len(downloader.filter_range(es, date(2026, 11, 24), date(2026, 11, 25))) == 1
    assert storage.raw_key(es[0].fname) == "export/2026/11/24/20261124063000.export.CSV.zip"


def test_iter_records_zip():
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("x.export.CSV", _event_line() + _event_line(GLOBALEVENTID="5"))
    assert len(list(iter_records(buf.getvalue(), "export"))) == 2
