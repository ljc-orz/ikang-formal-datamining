from pathlib import Path
import tempfile
import unittest
from unittest.mock import MagicMock, patch

import pandas as pd
import pyarrow.parquet as pq

from split_lab_items import (
    ZONES,
    RAW_VALUE_FIELDS,
    SPLITS,
    build_parquet_schema,
    run_item,
    parse_item_mapping,
    read_lab,
    split_rows,
)


class SplitTest(unittest.TestCase):
    def setUp(self):
        self.item = parse_item_mapping("lab_item_alt=result_alt")
        rows = []
        for i, zone in enumerate(ZONES):
            for j in range(5):
                # 低于下限、仅上限可判定异常、边界正常、缺失无法判定。
                for value, low, high in [
                    (1, 2, 3),
                    (4, None, 3),
                    (2, 2, 3),
                    (3, 2, 3),
                    (2.5, 2, 3),
                    (2, None, 3),
                ]:
                    rows.append((zone, i * 10 + j, value, low, high))
        frame = pd.DataFrame(
            rows, columns=["economic_zone", "hospid", *RAW_VALUE_FIELDS]
        )
        self.frame = frame.assign(
            uid="u",
            id=frame.index.astype(str),
            usex="MAN",
            examage=36.0,
            image_path_1="a",
            image_path_2="b",
            image_match="both",
        )
        self.addCleanup(patch.stopall)
        self.connect = patch("split_lab_items._connect_mysql").start()
        self.lab = patch(
            "split_lab_items.read_lab",
            side_effect=lambda *_: self.frame.drop(
                columns=["image_path_1", "image_path_2", "image_match"]
            ),
        ).start()
        self.images = patch(
            "split_lab_items.read_batches",
            side_effect=lambda *_: self.frame.loc[
                self.frame.image_match == "both",
                ["uid", "id", "image_path_1", "image_path_2"],
            ],
        ).start()

    def export(self, directory, seed=42):
        run_item("datas_900k", self.item, "ikang.ALT_final", directory, seed)

    def test_paired_exports(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp) / "alt"
            self.export(directory)
            labels = pq.read_table(directory / "binary.parquet")
            raw = pq.read_table(directory / "raw.parquet")
        self.assertEqual(labels.schema, build_parquet_schema([self.item]))
        self.assertEqual(raw.schema, build_parquet_schema([self.item], "raw"))
        self.assertEqual(labels.select(["uid", "id"]), raw.select(["uid", "id"]))
        df = labels.to_pandas()
        self.assertTrue(df.id.is_unique)
        self.assertEqual(
            set(df[df.result_alt == 1].id),
            set(self.frame[self.frame.itemresult.isin([1, 4])].id),
        )
        hospitals = []
        for split, count in zip(SPLITS, [24, 8, 8]):
            subset = df[df.split == split]
            self.assertEqual(
                subset.result_alt.value_counts().to_dict(), {0: count, 1: count}
            )
            self.assertEqual(set(subset.hospid // 10), set(range(4)))
            hospitals.append(set(subset.hospid))
        self.assertEqual(hospitals[0], hospitals[1])
        self.assertFalse(hospitals[0] & hospitals[2])

    def test_missing_image(self):
        self.frame.loc[0, "image_path_1"] = None
        self.frame.loc[2, "image_match"] = "left_only"
        self.frame.loc[2, ["image_path_1", "image_path_2"]] = None
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp) / "alt"
            with self.assertRaisesRegex(ValueError, "缺少双眼路径"):
                self.export(directory)
            self.assertFalse(directory.exists())
            report = pd.read_csv(Path(tmp) / "alt_missing_images.csv")
            self.assertEqual(
                report.reason.tolist(), ["image_path_1_empty", "unmatched"]
            )
            self.assertEqual(report.label.tolist(), [1, 0])
            self.frame.loc[0, "image_path_1"] = "a"
            self.export(directory)
            self.lab.assert_called_once()
            self.assertEqual(self.images.call_count, 2)

    def test_ignore_missing_images_after_strict_failure(self):
        self.frame.loc[0, "image_match"] = "left_only"
        self.frame.loc[2, "image_path_2"] = " "
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp) / "alt"
            with self.assertRaisesRegex(ValueError, "缺少双眼路径"):
                self.export(directory)
            run_item(
                "datas_900k",
                self.item,
                "ikang.ALT_final",
                directory,
                42,
                ignore_missing_images=True,
            )
            self.lab.assert_called_once()
            report = pd.read_csv(Path(tmp) / "alt_missing_images.csv")
            self.assertEqual(
                report.reason.tolist(), ["unmatched", "image_path_2_empty"]
            )
            self.assertEqual(report.label.tolist(), [1, 0])
            self.assertEqual(report.action.tolist(), ["excluded", "excluded"])
            for mode in ("binary", "raw"):
                table = pq.read_table(directory / f"{mode}.parquet")
                self.assertEqual(table.num_rows, 78)
                self.assertTrue({"0", "2"}.isdisjoint(table["id"].to_pylist()))
            with self.assertRaisesRegex(ValueError, "参数"):
                self.export(directory)

    def test_resume_after_allocation(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp) / "alt"
            with patch(
                "split_lab_items.np.random.default_rng", side_effect=KeyboardInterrupt
            ):
                with self.assertRaises(KeyboardInterrupt):
                    self.export(directory)
            with patch("split_lab_items.allocate", side_effect=AssertionError):
                self.export(directory)
            self.connect.assert_called_once()
            self.assertEqual(pq.read_metadata(directory / "raw.parquet").num_rows, 80)

    def test_resume_raw_write(self):
        write = pq.write_table

        def fail_raw(table, path, **kwargs):
            if str(path).endswith("raw.parquet.part"):
                Path(path).write_bytes(b"incomplete")
                raise OSError("disk full")
            write(table, path, **kwargs)

        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp) / "alt"
            with patch("split_lab_items.pq.write_table", side_effect=fail_raw):
                with self.assertRaisesRegex(OSError, "disk full"):
                    self.export(directory)
            self.assertFalse(directory.exists())
            with self.assertRaisesRegex(ValueError, "参数"):
                self.export(directory, seed=11)
            with patch("split_lab_items.split_rows", side_effect=AssertionError), patch(
                "split_lab_items.pq.write_table", wraps=write
            ) as writes:
                self.export(directory)
                self.export(directory)
                writes.assert_called_once()
            self.connect.assert_called_once()
            self.assertEqual(
                pq.read_table(directory / "binary.parquet")["id"],
                pq.read_table(directory / "raw.parquet")["id"],
            )

    def test_missing_normal_rebalanced(self):
        self.frame.loc[2, "image_path_2"] = "  "
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp) / "alt"
            self.export(directory)
            labels = pq.read_table(directory / "binary.parquet")
            self.assertNotIn("2", labels["id"].to_pylist())
            self.assertEqual(labels.num_rows, 80)

    def test_missing_hospital(self):
        conn = MagicMock()
        conn.cursor.return_value.__enter__.return_value.fetchall.return_value = [
            {"hospid": 99, "hospname": "未登记", "affected_rows": 3}
        ]
        with self.assertRaisesRegex(ValueError, "datas.hospital"):
            read_lab(conn, "datas_900k", self.item)

    def test_insufficient_negatives(self):
        with self.assertRaisesRegex(ValueError, "正常样本不足"):
            split_rows(self.frame[self.frame.itemresult == 1], 42)
