import io, zipfile
from gdelt_ingest import schema, downloader, storage
from gdelt_ingest.producer import iter_lines


def test_column_counts():
    assert len(schema.EVENT_COLUMNS) == 61
    assert len(schema.MENTION_COLUMNS) == 16
    assert len(schema.GKG_COLUMNS) == 27
    assert set(schema.GKG_KEEP) <= set(schema.GKG_COLUMNS)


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
    # an embedded tab shifts columns -> row is rejected, not silently truncated
    assert schema.parse_line(_event_line().rstrip("\n") + "\textra", "export") is None


def test_parse_gkg_keeps_subset():
    vals = [""] * 27
    vals[0], vals[1], vals[3] = "20261124063000-0", "20261124063000", "bbc.co.uk"
    vals[7] = "ECON_TAXATION;WB_904_HOUSING_MARKETS;"
    vals[17] = "wc:685,c1.1:1"  # GCAM (dropped)
    r = schema.parse_line("\t".join(vals), "gkg")
    assert r["GKGRECORDID"] == "20261124063000-0"
    assert r["Themes"].startswith("ECON_TAXATION")
    assert "GCAM" not in r and r["event_time"] == "2026-11-24T06:30:00+00:00"


def test_parse_mention_with_missing_trailing_col():
    vals = ["1", "20261124000000", "20261124063000", "1", "bbc", "http://x", "1", "0", "0", "0", "1", "100", "500", "1.5", "", ]
    r = schema.parse_line("\t".join(vals), "mentions")
    assert r["MentionSourceName"] == "bbc" and r["Extras"] is None


def test_listing_and_keys():
    txt = ("1 aa http://data.gdeltproject.org/gdeltv2/20261124063000.export.CSV.zip\n"
           "2 bb http://data.gdeltproject.org/gdeltv2/20261124063000.gkg.csv.zip\n"
           "2 bb http://data.gdeltproject.org/gdeltv2/20261124063000.other.txt\n"
           "3 cc http://data.gdeltproject.org/gdeltv2/20261125000000.mentions.CSV.zip\n\n")
    es = downloader.parse_listing(txt)
    assert [e.kind for e in es] == ["export", "gkg", "mentions"]
    from datetime import date
    assert len(downloader.filter_range(es, date(2026, 11, 24), date(2026, 11, 25))) == 2
    assert storage.raw_key(es[0].fname) == "export/2026/11/24/20261124063000.export.CSV.zip"


def test_iter_records_zip():
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("x.export.CSV", _event_line() + _event_line(GLOBALEVENTID="5"))
    assert len(list(iter_lines(buf.getvalue()))) == 2


def test_recent_filter():
    from datetime import datetime, timezone
    es = downloader.parse_listing(
        "1 a http://x/20261126060000.export.CSV.zip\n1 b http://x/20261126074500.export.CSV.zip\n")
    now = datetime(2026, 11, 26, 8, 0, tzinfo=timezone.utc)
    assert [e.ts for e in downloader.recent(es, 1, now)] == ["20261126074500"]


def test_group_ready():
    from datetime import datetime, timezone
    from gdelt_ingest.producer import group_ready
    kinds = ["export", "mentions", "gkg"]
    now = datetime(2026, 11, 26, 8, 20, tzinfo=timezone.utc)
    partial = [("gkg", "k")]
    assert not group_ready("20261126081500", partial, kinds, 45, now)      # young, incomplete
    assert group_ready("20261126070000", partial, kinds, 45, now)          # past grace
    full = [("export", "a"), ("mentions", "b"), ("gkg", "c")]
    assert group_ready("20261126081500", full, kinds, 45, now)


def test_group_ready_uses_arrival_time():
    from datetime import datetime, timezone
    from gdelt_ingest.producer import group_ready
    kinds = ["export", "mentions", "gkg"]
    now = datetime(2026, 11, 30, 9, 0, tzinfo=timezone.utc)
    partial = [("export", "a")]
    # old group (catch-up after an outage) whose first file landed 1 minute ago: wait
    assert not group_ready("20261127000000", partial, kinds, 20, now,
                           arrived=datetime(2026, 11, 30, 8, 59, tzinfo=timezone.utc))
    assert group_ready("20261127000000", partial, kinds, 20, now,
                       arrived=datetime(2026, 11, 30, 8, 30, tzinfo=timezone.utc))
