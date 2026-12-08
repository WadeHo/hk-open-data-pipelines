"""Offline unit tests for legacy Parquet migration, schema normalization, Quality Gate, and Watchdog v2."""

from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import run_cat1_hk_weather_env as cat1
import run_cat2_hk_transport_border as cat2
import run_cat3_hk_public_civic as cat3
import run_cat4_hk_daily_macro as cat4
import run_cat5_global_grid_cloud as cat5
import watchdog
from hf_sync import has_cjk, merge_and_validate_df, validate_schema_quality_gate


class TestSchemaNormalizationAndMigration(unittest.TestCase):
    def _parquet_roundtrip(self, df: pd.DataFrame) -> tuple[pa.Table, pd.DataFrame]:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "test.parquet"
            table = pa.Table.from_pandas(df, preserve_index=False)
            pq.write_table(table, path, compression="snappy")
            read_tbl = pq.read_table(path)
            return read_tbl, read_tbl.to_pandas()

    def test_hk_lightning_legacy_trilingual_migration_zero_row_loss(self) -> None:
        legacy_df = pd.DataFrame(
            [
                {
                    "DateTime from (Year)": 2026,
                    "DateTime from (Month)": 12,
                    "DateTime from (Day)": 5,
                    "DateTime from (Hour)": 14,
                    "DateTime from (Minute)": 0,
                    "DateTime from (Second)": None,
                    "DateTime from (Time Zone)": "UTC+8",
                    "DateTime to (Year)": 2026,
                    "DateTime to (Month)": 12,
                    "DateTime to (Day)": 5,
                    "DateTimeto (Hour)": 14,  # HKO typo without space
                    "DateTime to (Minute)": 59,
                    "DateTime to (Second)": None,
                    "DateTime to (Time Zone)": "UTC+8",
                    "Type": "Cloud-to-cloud",
                    "Region": "Hong Kong territory",
                    "lightning count": "0",
                    "日期時間 從 (年)": 2026,
                    "類別": "雲間",
                    "區域": "香港境內",
                    "閃電次數": 0,
                    "日期时间 从 (年)": 2026,
                    "类别": "云间",
                    "区域": "香港境内",
                    "闪电次数": 0,
                    "ingested_utc": "2026-12-05T07:57:51Z",
                    "ingested_hkt": "2026-12-05T15:57:51+08:00",
                },
                {
                    "DateTime from (Year)": 2026,
                    "DateTime from (Month)": 12,
                    "DateTime from (Day)": 5,
                    "DateTime from (Hour)": 15,
                    "DateTime from (Minute)": 0,
                    "DateTime from (Second)": None,
                    "DateTime from (Time Zone)": "UTC+8",
                    "DateTime to (Year)": 2026,
                    "DateTime to (Month)": 12,
                    "DateTime to (Day)": 5,
                    "DateTimeto (Hour)": 15,
                    "DateTime to (Minute)": 59,
                    "DateTime to (Second)": None,
                    "DateTime to (Time Zone)": "UTC+8",
                    "Type": "Cloud-to-ground",
                    "Region": "Hong Kong territory",
                    "lightning count": "4",
                    "日期時間 從 (年)": 2026,
                    "類別": "雲對地",
                    "區域": "香港境內",
                    "閃電次數": 4,
                    "日期时间 从 (年)": 2026,
                    "类别": "云对地",
                    "区域": "香港境内",
                    "闪电次数": 4,
                    "ingested_utc": "2026-12-05T08:57:51Z",
                    "ingested_hkt": "2026-12-05T16:57:51+08:00",
                },
            ]
        )
        new_df = cat1.normalize_lightning(
            pd.DataFrame(
                [
                    {
                        "DateTime from (Year)": 2026,
                        "DateTime from (Month)": 12,
                        "DateTime from (Day)": 5,
                        "DateTime from (Hour)": 16,
                        "DateTime from (Minute)": 0,
                        "DateTime to (Year)": 2026,
                        "DateTime to (Month)": 12,
                        "DateTime to (Day)": 5,
                        "DateTimeto (Hour)": 16,
                        "DateTime to (Minute)": 59,
                        "Type": "Cloud-to-cloud",
                        "Region": "Hong Kong territory",
                        "lightning count": 2,
                        "ingested_utc": "2026-12-05T09:57:51Z",
                        "ingested_hkt": "2026-12-05T17:57:51+08:00",
                    }
                ]
            )
        )
        cfg = cat1.FEED_CONFIGS["hk-lightning"]
        merged = merge_and_validate_df(
            old_df=legacy_df,
            new_df=new_df,
            repo_id="WadeHo/hk-lightning",
            pk_cols=cfg["pk_cols"],
            enforce_dtypes=cfg["dtypes"],
            normalizer=cfg["normalizer"],
        )

        self.assertEqual(len(merged), 3)
        self.assertFalse(any(has_cjk(c) for c in merged.columns))
        self.assertTrue(pd.api.types.is_integer_dtype(merged["lightning_count"]))
        self.assertIsInstance(merged["timestamp_utc"].dtype, pd.DatetimeTZDtype)
        self.assertEqual(merged.loc[0, "timestamp_hkt"], "2026-12-05T14:00:00+08:00")

        # Verify Parquet Arrow schema + idempotent re-merge
        tbl, rt_df = self._parquet_roundtrip(merged)
        self.assertTrue(pa.types.is_integer(tbl.schema.field("lightning_count").type))
        self.assertTrue(pa.types.is_timestamp(tbl.schema.field("timestamp_utc").type))
        merged_again = merge_and_validate_df(
            old_df=rt_df,
            new_df=new_df,
            repo_id="WadeHo/hk-lightning",
            pk_cols=cfg["pk_cols"],
            enforce_dtypes=cfg["dtypes"],
            normalizer=cfg["normalizer"],
        )
        self.assertEqual(len(merged_again), 3)

    def test_hk_traffic_speed_legacy_string_migration_zero_row_loss(self) -> None:
        legacy_df = pd.DataFrame(
            [
                {
                    "date": "2026-12-05",
                    "time": "15:59:00",
                    "irn_version": "20221210",
                    "segment_id": "103495",
                    "speed": "67.6",
                    "valid": "Y",
                    "ingested_utc": "2026-12-05T08:05:02Z",
                    "ingested_hkt": "2026-12-05T16:05:02+08:00",
                },
                {
                    "date": "2026-12-05",
                    "time": "15:59:00",
                    "irn_version": "20221210",
                    "segment_id": "103496",
                    "speed": "42.3",
                    "valid": "N",
                    "ingested_utc": "2026-12-05T08:05:02Z",
                    "ingested_hkt": "2026-12-05T16:05:02+08:00",
                },
            ]
        )
        new_df = pd.DataFrame(
            [
                {
                    "date": "2026-12-05",
                    "time": "16:59:00",
                    "irn_version": "20221210",
                    "segment_id": "103495",
                    "speed": "71.2",
                    "valid": "Y",
                    "ingested_utc": "2026-12-05T09:05:02Z",
                    "ingested_hkt": "2026-12-05T17:05:02+08:00",
                }
            ]
        )
        cfg = cat2.FEED_CONFIGS["hk-traffic-speed"]
        merged = merge_and_validate_df(
            old_df=legacy_df,
            new_df=new_df,
            repo_id="WadeHo/hk-traffic-speed",
            pk_cols=cfg["pk_cols"],
            enforce_dtypes=cfg["dtypes"],
            normalizer=cfg["normalizer"],
        )

        self.assertEqual(len(merged), 3)
        self.assertEqual(str(merged["speed"].dtype), "float64")
        self.assertTrue(pd.api.types.is_bool_dtype(merged["valid"]))
        self.assertIsInstance(merged["timestamp_utc"].dtype, pd.DatetimeTZDtype)
        self.assertAlmostEqual(float(merged.loc[0, "speed"]), 67.6, places=2)
        self.assertTrue(bool(merged.loc[0, "valid"]))
        self.assertFalse(bool(merged.loc[1, "valid"]))

        tbl, _ = self._parquet_roundtrip(merged)
        self.assertTrue(pa.types.is_floating(tbl.schema.field("speed").type))
        self.assertTrue(pa.types.is_boolean(tbl.schema.field("valid").type))
        self.assertTrue(pa.types.is_timestamp(tbl.schema.field("timestamp_utc").type))

    def test_cat1_to_cat5_dirty_schema_normalizers(self) -> None:
        # Cat 1: hk-visibility & hk-epd-pollutants
        vis_df = cat1.normalize_visibility(
            pd.DataFrame(
                [
                    {"Date time": 202612062120, "Automatic Weather Station": "Central", "10 minute mean visibility": "25 km"},
                    {"Date time": 202612062120, "Automatic Weather Station": "Waglan Island", "10 minute mean visibility": "500 m"},
                ]
            )
        )
        self.assertEqual(vis_df.loc[0, "visibility_km"], 25.0)
        self.assertEqual(vis_df.loc[1, "visibility_km"], 0.5)

        epd_df = cat1.normalize_epd_pollutants(
            pd.DataFrame(
                [{"StationName": "Central/Western", "DateTime": "Fri, 04 Dec 2026 16:00:00 +0800", "NO2": "40.7", "O3": "81.2", "SO2": "3.7", "CO": "-", "PM10": "33.1", "PM2.5": "17.0"}]
            )
        )
        self.assertEqual(str(epd_df["pm25_ug_m3"].dtype), "float64")
        self.assertTrue(pd.isna(epd_df.loc[0, "co_ug_m3"]))

        # Cat 2: hk-traffic-news drops *_CN and casts coords
        news_df = cat2.normalize_traffic_news(
            pd.DataFrame(
                [{"ID": "151130", "INCIDENT_NUMBER": "IN-1", "INCIDENT_HEADING_EN": "Road Incident", "INCIDENT_HEADING_CN": "道路事故", "ANNOUNCEMENT_DATE": "2026-12-05T15:51:00", "LATITUDE": "22.306", "LONGITUDE": "114.187"}]
            )
        )
        self.assertNotIn("INCIDENT_HEADING_CN", news_df.columns)
        self.assertEqual(str(news_df["latitude"].dtype), "float64")

        # Cat 3: hk-water-suspension recovers legacy comma-split pipe rows
        legacy_wsd = pd.DataFrame(
            [
                {
                    "2026112616376|Fresh Water|食水|Central|中西區|Planned|計劃|07-12-2026 22:00||No.1": "2026120316709|Salt Water|鹹水|Eastern|東區|Emergency|緊急|03-12-2026 15:40|03-12-2026 22:30|NO.1",
                    "1A": "MODEL LANE|模範里|Main burst|爆水管|Supply resumed|已恢復",
                    "ingested_utc": "2026-12-06T13:36:58Z",
                    "ingested_hkt": "2026-12-06T21:36:58+08:00",
                }
            ]
        )
        wsd_clean = cat3.normalize_water_suspension(legacy_wsd)
        self.assertEqual(len(wsd_clean), 1)
        self.assertEqual(wsd_clean.loc[0, "case_id"], "2026120316709")
        self.assertEqual(wsd_clean.loc[0, "district"], "Eastern")
        self.assertFalse(any("|" in c for c in wsd_clean.columns))

        # Cat 4: hk-gld-tenders drops *Chinese & casts indicators to boolean
        gld_df = cat4.normalize_gld_tenders(
            pd.DataFrame(
                [{"snapshot_date": "2026-12-05", "TenderNo": "HKP 202605", "IssueDateTime": "2026-11-16 00:00:00", "ClosingDateTime": "2026-12-08 12:00:00", "SubjectEnglish": "Media", "SubjectChinese": "媒體", "DownloadOnly": "N", "NewTenderIndicator": "Y"}]
            )
        )
        self.assertNotIn("SubjectChinese", gld_df.columns)
        self.assertTrue(pd.api.types.is_bool_dtype(gld_df["new_tender_indicator"]))
        self.assertTrue(bool(gld_df.loc[0, "new_tender_indicator"]))

        # Cat 5: tw-taipower-generation translates Chinese headers & strips '%'
        tw_legacy = pd.DataFrame(
            [
                {
                    "機組類型": "燃氣",
                    "機組名稱": "大潭CC#1",
                    "裝置容量(MW)": "742.7",
                    "淨發電量(MW)": "689.2",
                    "淨發電量/裝置容量比(%)": "92.797%",
                    "備註": " ",
                    "snapshot_hkt": "2026-12-07T22:00:00+08:00",
                }
            ]
        )
        tw_clean = cat5.normalize_tw_taipower(tw_legacy)
        self.assertFalse(any(has_cjk(c) for c in tw_clean.columns))
        self.assertAlmostEqual(float(tw_clean.loc[0, "utilization_pct"]), 92.797, places=3)

        # Cat 5: jp-tepco-grid JST -> UTC & numeric cast
        jp_clean = cat5.normalize_jp_tepco(
            pd.DataFrame(
                [{"grid_area": "TEPCO", "date_jst": "2026/12/5", "time_jst": "0:00", "actual_demand_10mw": "2656", "forecast_demand_10mw": "2700", "usage_rate_pct": "75", "supply_capacity_10mw": "3500"}]
            )
        )
        self.assertEqual(jp_clean.loc[0, "timestamp_hkt"], "2026-12-04T23:00:00+08:00")
        self.assertEqual(str(jp_clean["actual_demand_10mw"].dtype), "float64")

    def test_quality_gate_rejects_cjk_and_string_numerics(self) -> None:
        with self.assertRaises(ValueError):
            validate_schema_quality_gate(
                pd.DataFrame({"閃電次數": [1]}),
                repo_id="WadeHo/hk-lightning",
            )

        with self.assertRaises(ValueError):
            validate_schema_quality_gate(
                pd.DataFrame({"Unnamed: 7": [None], "total": [10]}),
                repo_id="WadeHo/hk-passenger-traffic",
            )

        with self.assertRaises(TypeError):
            validate_schema_quality_gate(
                pd.DataFrame({"speed": pd.Series(["67.6"], dtype="string")}),
                repo_id="WadeHo/hk-traffic-speed",
                enforce_dtypes={"speed": "float64"},
            )

    def test_row_loss_guard_blocks_silent_drops(self) -> None:
        old_df = pd.DataFrame({"k": ["a", "b"], "v": [1.0, 2.0]})
        new_df = pd.DataFrame({"k": ["c"], "v": [3.0]})

        def buggy_normalizer(df: pd.DataFrame) -> pd.DataFrame:
            return df.iloc[:1].copy()

        with self.assertRaises(AssertionError):
            merge_and_validate_df(
                old_df=old_df,
                new_df=new_df,
                repo_id="WadeHo/test",
                pk_cols=["k"],
                normalizer=buggy_normalizer,
            )

    def test_watchdog_schema_and_coverage_self_test(self) -> None:
        watchdog.run_self_test()


if __name__ == "__main__":
    unittest.main()
