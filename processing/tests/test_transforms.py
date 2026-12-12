"""Unit tests for Silver transforms and window parsing (local Spark).
Run: ./processing/run-tests.sh"""
import json
import unittest

from pyspark.sql import SparkSession

import gdelt_common as C
from stream_gold import _terms, parse_window, term_types_for


class T(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.s = (SparkSession.builder.master("local[1]")
                 .config("spark.sql.session.timeZone", "UTC").getOrCreate())

    def kafka_df(self, kind, recs):
        rows = [(json.dumps(r).encode(), None) for r in recs]
        df = self.s.createDataFrame(rows, "value binary, timestamp timestamp")
        return C.parse_kafka(df, kind)

    def ev(self, **o):
        r = {"GLOBALEVENTID": "1", "SQLDATE": "20261123", "EventRootCode": "04",
             "QuadClass": "1", "GoldsteinScale": "1.9", "NumMentions": "3",
             "ActionGeo_Lat": "45.1", "ActionGeo_Long": "200", "ActionGeo_CountryCode": "VM",
             "event_time": "2026-11-23T00:15:00+00:00", "ingest_ts": 1764000000000}
        r.update(o)
        return r

    def test_events_typing_and_quality(self):
        recs = [self.ev(), self.ev(GLOBALEVENTID="2", EventRootCode="99"),
                self.ev(GLOBALEVENTID="3", QuadClass="7"),
                self.ev(GLOBALEVENTID="4", GoldsteinScale="55"),
                self.ev(GLOBALEVENTID=None)]
        out = C.silver_events(self.kafka_df("events", recs)).collect()
        self.assertEqual([r.event_id for r in out], [1])
        r = out[0]
        self.assertEqual(str(r.event_time), "2026-11-23 00:15:00")
        self.assertEqual(r.num_mentions, 3)
        self.assertAlmostEqual(r.action_lat, 45.1)
        self.assertIsNone(r.action_lon)  # out of range longitude -> null

    def test_gkg_lists(self):
        rec = {"GKGRECORDID": "x-1", "DATE": "20261123001500", "SourceCommonName": "BBC.co.uk",
               "Themes": "A;B;A;", "Persons": "John Doe;;", "Organizations": "",
               "Locations": "1#Vietnam#VM#VM#16#106#VM;4#Hanoi#VM#VM44#21#105#-1;2#Texas#US#USTX#31#-99#TX",
               "Tone": "-1.5,2,3.5,5.5,20,0.5,300", "event_time": "2026-11-23T00:15:00+00:00",
               "ingest_ts": 1}
        r = C.silver_gkg(self.kafka_df("gkg", [rec])).first()
        self.assertEqual(sorted(r.themes), ["A", "B"])
        self.assertEqual(r.persons, ["john doe"])
        self.assertEqual(r.organizations, [])
        self.assertEqual(sorted(r.countries), ["US", "VM"])
        self.assertEqual(r.source, "bbc.co.uk")
        self.assertEqual((r.tone, r.polarity, r.word_count), (-1.5, 5.5, 300))
        terms = _terms(C.silver_gkg(self.kafka_df("gkg", [rec]))).collect()
        self.assertEqual(sorted((t.term_type, t.term) for t in terms),
                         [("person", "john doe"), ("theme", "A"), ("theme", "B")])

    def test_mentions_require_url(self):
        recs = [{"GLOBALEVENTID": "5", "MentionIdentifier": "http://a", "MentionSourceName": "A.com",
                 "EventTimeDate": "20261122000000", "event_time": "2026-11-23T00:00:00+00:00"},
                {"GLOBALEVENTID": "6", "event_time": "2026-11-23T00:00:00+00:00"}]
        out = C.silver_mentions(self.kafka_df("mentions", recs)).collect()
        self.assertEqual(len(out), 1)
        self.assertEqual(out[0].source, "a.com")

    def test_parse_window(self):
        self.assertEqual(parse_window("15m"), ("15m", "15 minutes", "15 minutes"))
        self.assertEqual(parse_window("1h"), ("1h", "1 hours", "15 minutes"))
        self.assertEqual(parse_window("24h"), ("24h", "24 hours", "1 hours"))
        self.assertEqual(parse_window("30m/5m"), ("30m/5m", "30 minutes", "5 minutes"))

    def test_term_types_for(self):
        self.assertEqual(term_types_for("terms", "24h", "theme"), ["theme"])
        self.assertIsNone(term_types_for("terms", "24h", ""))
        self.assertIsNone(term_types_for("terms", "1h", "theme"))
        self.assertIsNone(term_types_for("events", "24h", "theme"))


class Progress(unittest.TestCase):
    """Which progress events monitor() records (live mode waits ~15 min between GDELT updates)."""

    def test_idle_trigger_is_not_a_batch(self):
        idle = {"batchId": 716, "numInputRows": 0,
                "durationMs": {"latestOffset": 9, "triggerExecution": 13}}
        ran = {"batchId": 716, "numInputRows": 812,
               "durationMs": {"addBatch": 12900, "latestOffset": 8, "triggerExecution": 13521}}
        self.assertFalse(C._ran_batch(idle))
        self.assertTrue(C._ran_batch(ran))
        self.assertEqual(C._progress_row("silver", ran)["num_input_rows"], 812)


if __name__ == "__main__":
    unittest.main()
