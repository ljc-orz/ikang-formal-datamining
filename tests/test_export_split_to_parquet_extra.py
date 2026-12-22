import sqlite3
import tempfile
import unittest
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from export_split_to_parquet_extra import (
    BASE_FIELDS,
    ItemMapping,
    build_parser,
    build_parquet_schema,
    build_select_sql,
    export_parquet,
    parse_item_mapping,
    validate_args,
)


class FakeCursor:
    def __init__(self, rows):
        self.rows = rows
        self.offset = 0
        self.sql = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        return False

    def execute(self, sql):
        self.sql = sql

    def fetchmany(self, size):
        result = self.rows[self.offset : self.offset + size]
        self.offset += len(result)
        return result


class FakeConnection:
    def __init__(self, rows):
        self.rows = rows
        self.cursor_instance = FakeCursor(rows)
        self.closed = False

    def cursor(self):
        return self.cursor_instance

    def close(self):
        self.closed = True


def make_row(uid, result_ldl_c, result_ua, split):
    row = {
        "uid": uid,
        "id": f"id-{uid}",
        "hospid": 944,
        "usex": "MAN",
        "examage": 36.0,
        "image_path_1": f"/{uid}-1.jpg",
        "image_path_2": f"/{uid}-2.jpg",
        "split": split,
    }
    row["result_ldl_c"] = result_ldl_c
    row["result_ua"] = result_ua
    return row


class ExportSplitToParquetExtraTest(unittest.TestCase):
    def test_mapping_and_dynamic_schema(self):
        items = [
            parse_item_mapping("lab_item_ldl_c=result_ldl_c"),
            parse_item_mapping("lab_item_ua=result_ua"),
        ]
        self.assertEqual(items[0], ItemMapping("lab_item_ldl_c", "result_ldl_c"))
        schema = build_parquet_schema(items)
        self.assertEqual(
            schema.names,
            BASE_FIELDS + ["result_ldl_c", "result_ua", "split"],
        )
        self.assertEqual(schema.names[-3:], ["result_ldl_c", "result_ua", "split"])
        self.assertEqual(schema.field("result_ldl_c").type, pa.int8())
        self.assertNotIn("result_alt", schema.names)

        sql = build_select_sql("datas", "base_table", "extras", items)
        self.assertIn("LEFT JOIN `extras`.`lab_item_ldl_c`", sql)
        self.assertIn("LEFT JOIN `extras`.`lab_item_ua`", sql)
        self.assertIn("extra_0.`itemresult` IS NULL", sql)
        self.assertIn("extra_0.`normallowvalue` IS NULL", sql)
        self.assertIn("extra_0.`normalhighvalue` IS NULL", sql)
        self.assertIn(
            "extra_0.`itemresult` BETWEEN extra_0.`normallowvalue` "
            "AND extra_0.`normalhighvalue` THEN 0 ELSE 1 END AS `result_ldl_c`",
            sql,
        )
        self.assertIn("extra_1.`uid` = base.`uid`", sql)
        self.assertIn("base.`split`", sql)
        self.assertNotIn("base.`result_alt`", sql)
        self.assertTrue(sql.endswith("ORDER BY base.`uid`, base.`id`"))

    def test_select_preserves_all_base_rows_with_missing_items(self):
        items = [ItemMapping(f"lab_item_{name}", f"result_{name}") for name in "abc"]
        connection = sqlite3.connect(":memory:")
        self.addCleanup(connection.close)
        connection.execute("ATTACH DATABASE ':memory:' AS datas")
        connection.execute("ATTACH DATABASE ':memory:' AS extras")
        connection.execute(
            "CREATE TABLE datas.base_table (uid TEXT, id TEXT, hospid INTEGER, "
            "usex TEXT, examage REAL, image_path_1 TEXT, image_path_2 TEXT, "
            "split TEXT, PRIMARY KEY (uid, id))"
        )
        connection.executemany(
            "INSERT INTO datas.base_table VALUES (?, ?, 944, 'MAN', 36, "
            "'left.jpg', 'right.jpg', ?)",
            [("u1", "id1", "train"), ("u1", "id2", "train"),
             ("u2", "id3", "internal_validation"),
             ("u3", "id4", "external_validation")],
        )
        item_rows = {
            "a": [("u1", "id1", 2, 2, 4), ("u2", "id3", 5, 2, 4)],
            "b": [("u1", "id2", 3, None, 4)],
            "c": [("u1", "id1", 4, 2, 4), ("u1", "id2", 1, 2, 4),
                  ("u9", "id9", 3, 2, 4)],
        }
        for name, rows in item_rows.items():
            connection.execute(
                f"CREATE TABLE extras.lab_item_{name} (uid TEXT, id TEXT, "
                "itemresult REAL, normallowvalue REAL, normalhighvalue REAL, "
                "PRIMARY KEY (uid, id))"
            )
            connection.executemany(
                f"INSERT INTO extras.lab_item_{name} VALUES (?, ?, ?, ?, ?)", rows
            )

        rows = connection.execute(
            build_select_sql("datas", "base_table", "extras", items)
        ).fetchall()
        self.assertEqual(
            [(row[0], row[1], *row[-4:]) for row in rows],
            [("u1", "id1", 0, None, 0, "train"),
             ("u1", "id2", None, None, 1, "train"),
             ("u2", "id3", 1, None, None, "internal_validation"),
             ("u3", "id4", None, None, None, "external_validation")],
        )

        # Exercise the same joins in raw mode, including a partially missing
        # reference range and patients with no matching measurement at all.
        connection.row_factory = sqlite3.Row
        raw_items = [items[1]]
        raw_rows = [
            dict(row) for row in connection.execute(
                build_select_sql("datas", "base_table", "extras", raw_items, "raw")
            )
        ]
        self.assertEqual(
            raw_rows,
            [
                {"uid": "u1", "id": "id1", "itemresult": None,
                 "normallowvalue": None, "normalhighvalue": None},
                {"uid": "u1", "id": "id2", "itemresult": 3.0,
                 "normallowvalue": None, "normalhighvalue": 4.0},
                {"uid": "u2", "id": "id3", "itemresult": None,
                 "normallowvalue": None, "normalhighvalue": None},
                {"uid": "u3", "id": "id4", "itemresult": None,
                 "normallowvalue": None, "normalhighvalue": None},
            ],
        )
        with tempfile.TemporaryDirectory() as temp_dir:
            output = Path(temp_dir) / "raw.parquet"
            exported = export_parquet(
                base_database="datas",
                base_table="base_table",
                extra_database="extras",
                items=raw_items,
                output=output,
                batch_size=2,
                expected_rows=4,
                connection_factory=lambda: FakeConnection(raw_rows),
                label_mode="raw",
            )
            table = pq.read_table(output)
        self.assertEqual(exported, 4)
        self.assertEqual(table.schema, pa.schema([
            ("uid", pa.string()), ("id", pa.string()),
            ("itemresult", pa.float64()), ("normallowvalue", pa.float64()),
            ("normalhighvalue", pa.float64()),
        ]))
        self.assertEqual(table.to_pylist(), raw_rows)

    def test_raw_mode_requires_one_item(self):
        args = build_parser().parse_args([
            "--label-mode", "raw",
            "--item", "lab_item_a=result_a",
            "--item", "lab_item_b=result_b",
        ])
        with self.assertRaisesRegex(ValueError, "恰好一个 --item"):
            validate_args(args)

    def test_streaming_export(self):
        items = [
            ItemMapping("lab_item_ldl_c", "result_ldl_c"),
            ItemMapping("lab_item_ua", "result_ua"),
        ]
        rows = [
            make_row("u1", 0, 1, "train"),
            make_row("u2", None, None, "internal_validation"),
        ]
        connection = FakeConnection(rows)

        with tempfile.TemporaryDirectory() as temp_dir:
            output = Path(temp_dir) / "extra.parquet"
            exported = export_parquet(
                base_database="datas",
                base_table="base_table",
                extra_database="extras",
                items=items,
                output=output,
                batch_size=1,
                expected_rows=2,
                connection_factory=lambda: connection,
            )
            table = pq.read_table(output)

        self.assertEqual(exported, 2)
        self.assertTrue(connection.closed)
        self.assertEqual(table["result_ldl_c"].to_pylist(), [0, None])
        self.assertEqual(table["result_ua"].to_pylist(), [1, None])
        self.assertEqual(table.schema.field("result_ldl_c").type, pa.int8())
        self.assertEqual(table.schema.names[-3:], ["result_ldl_c", "result_ua", "split"])

    def test_invalid_mapping(self):
        with self.assertRaisesRegex(Exception, "表名=输出字段名"):
            parse_item_mapping("lab_item_tc")


if __name__ == "__main__":
    unittest.main()
