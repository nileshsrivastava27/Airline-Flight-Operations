import json
import re
import unittest

from genie.genie_config import (
    BENCHMARK,
    EXAMPLE_QUERIES,
    TABLES,
    build_serialized_space,
    results_match,
)


class GenieConfigTests(unittest.TestCase):
    def setUp(self):
        self.space = json.loads(build_serialized_space())

    def test_lists_are_sorted_and_ids_are_valid(self):
        instructions = self.space["instructions"]
        all_ids = []
        for items in (
            self.space["config"]["sample_questions"],
            instructions["text_instructions"],
            instructions["example_question_sqls"],
        ):
            ids = [item["id"] for item in items]
            self.assertEqual(ids, sorted(ids))
            all_ids += ids
        self.assertEqual(len(all_ids), len(set(all_ids)))
        for value in all_ids:
            self.assertRegex(value, r"^[0-9a-f]{32}$")

        tables = self.space["data_sources"]["tables"]
        names = [table["identifier"] for table in tables]
        self.assertEqual(names, sorted(names))
        for table in tables:
            columns = [column["column_name"] for column in table["column_configs"]]
            self.assertEqual(columns, sorted(columns))

    def test_definition_is_the_same_every_time(self):
        self.assertEqual(build_serialized_space(), build_serialized_space())

    def test_queries_only_use_the_agents_tables(self):
        for item in EXAMPLE_QUERIES + BENCHMARK:
            for table in re.findall(r"airline_ops\.\w+\.\w+", item.sql):
                self.assertIn(table, TABLES)

    def test_benchmark_is_not_taught_to_the_agent(self):
        self.assertEqual(len(BENCHMARK), 10)
        for item in BENCHMARK:
            self.assertNotIn(item.question, json.dumps(self.space))
            self.assertNotIn(item.sql, [example.sql for example in EXAMPLE_QUERIES])

    def test_match_ignores_order_extra_columns_and_rounding(self):
        self.assertTrue(
            results_match([("AA", 42.1965), ("VS", 43.0)], [["43.0", "VS"], ["AA", "x", "42.2"]])
        )

    def test_match_rejects_wrong_answers(self):
        self.assertFalse(results_match([(8,)], [["7"]]))
        self.assertFalse(results_match([(8,)], []))
        self.assertFalse(results_match([(8,)], [["8"], ["8"]]))
        self.assertFalse(results_match([("AA", 42.2)], [["VS", "42.2"]]))


if __name__ == "__main__":
    unittest.main()
