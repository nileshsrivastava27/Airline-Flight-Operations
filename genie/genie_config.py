"""
Configuration and benchmark helpers for the airline Genie Agent.

Plain Python with no Spark or Databricks dependency, so it can be unit tested
locally. The notebooks in this folder import from here.
"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from typing import Any, Iterable

GOLD = "airline_ops.gold"
AGENT_TITLE = "Airline Operations Assistant"
AGENT_DESCRIPTION = (
    "Answers plain-English questions about flight delays, cancellations and "
    "on-time performance using the Gold layer."
)

INSTRUCTIONS = """\
Data covers 2025-01-01 to 2025-03-01 and is synthetic. March has only one day.
Never use the current date to interpret a question. If no dates are given, use all the data.
Airline codes: VS = Virgin Atlantic, DL = Delta, AA = American, UA = United. Show the code in results.
A flight is delayed when it arrives more than 15 minutes late.
completed_flights excludes cancelled flights but includes diverted flights.
On-time % = SUM(on_time_arrival_flights) * 100.0 / SUM(completed_flights). Never average daily percentages.
Never average the avg_* columns across rows, because rows cover different numbers of flights.
Routes are written ORIGIN-DEST, for example JFK-LAX. JFK-LAX and LAX-JFK are different routes.
Use cancellation_summary for cancellation reasons, route_delay_summary for routes,
and on_time_performance_daily for airline or overall totals.
If the tables cannot answer a question, say so instead of guessing."""

# Column hints for names that are easy to misread.
TABLES: dict[str, dict[str, Any]] = {
    f"{GOLD}.cancellation_summary": {
        "description": "Cancelled flights by day, airline, route and reason.",
        "columns": {
            "cancellation_count": "Number of cancelled flights. Sum this; do not count rows.",
            "cancellation_reason": "Carrier, Weather, National Air System or Security.",
        },
    },
    f"{GOLD}.on_time_performance_daily": {
        "description": "One row per day and airline with flight counts and delay minutes.",
        "columns": {
            "delayed_arrival_flights": "Flights that arrived more than 15 minutes late.",
            "on_time_arrival_percentage": "Daily percentage. Do not average across days.",
            "reporting_airline": "Airline code: VS, DL, AA or UA.",
        },
    },
    f"{GOLD}.route_delay_summary": {
        "description": "One row per day, route and airline with delay measures.",
        "columns": {
            "max_arrival_delay_minutes": "Longest single arrival delay in minutes.",
            "route_code": "Origin and destination, for example JFK-LAX.",
        },
    },
}


@dataclass(frozen=True)
class SqlQuestion:
    question: str
    sql: str


# Taught to the agent. Kept different from the benchmark so the test is fair.
EXAMPLE_QUERIES = (
    SqlQuestion(
        "Which 5 routes had the most delayed arrivals?",
        f"SELECT route_code, SUM(delayed_arrival_flights) AS delayed_flights "
        f"FROM {GOLD}.route_delay_summary GROUP BY route_code "
        f"ORDER BY delayed_flights DESC, route_code LIMIT 5",
    ),
    SqlQuestion(
        "What was the on-time percentage each month?",
        f"SELECT DATE_TRUNC('MONTH', flight_date) AS month, "
        f"ROUND(SUM(on_time_arrival_flights) * 100.0 / SUM(completed_flights), 1) AS on_time_pct "
        f"FROM {GOLD}.on_time_performance_daily GROUP BY 1 ORDER BY 1",
    ),
    SqlQuestion(
        "Why were flights from Seattle cancelled?",
        f"SELECT cancellation_reason, SUM(cancellation_count) AS cancelled_flights "
        f"FROM {GOLD}.cancellation_summary WHERE origin_airport = 'SEA' "
        f"GROUP BY cancellation_reason ORDER BY cancelled_flights DESC",
    ),
    SqlQuestion(
        "How many flights were diverted for each airline?",
        f"SELECT reporting_airline, SUM(diverted_flights) AS diverted_flights "
        f"FROM {GOLD}.on_time_performance_daily GROUP BY reporting_airline "
        f"ORDER BY diverted_flights DESC",
    ),
)

# Never shown to the agent as examples. Answers come from running this SQL.
BENCHMARK = (
    SqlQuestion(
        "How many flights are there in total?",
        f"SELECT SUM(total_flights) FROM {GOLD}.on_time_performance_daily",
    ),
    SqlQuestion(
        "How many Virgin Atlantic flights were cancelled?",
        f"SELECT SUM(cancelled_flights) FROM {GOLD}.on_time_performance_daily "
        f"WHERE reporting_airline = 'VS'",
    ),
    SqlQuestion(
        "What was Virgin Atlantic's overall on-time arrival percentage?",
        f"SELECT SUM(on_time_arrival_flights) * 100.0 / SUM(completed_flights) "
        f"FROM {GOLD}.on_time_performance_daily WHERE reporting_airline = 'VS'",
    ),
    SqlQuestion(
        "Which single airline had the lowest on-time arrival percentage, and what was it?",
        f"SELECT reporting_airline, "
        f"SUM(on_time_arrival_flights) * 100.0 / SUM(completed_flights) AS pct "
        f"FROM {GOLD}.on_time_performance_daily GROUP BY reporting_airline "
        f"ORDER BY pct ASC LIMIT 1",
    ),
    SqlQuestion(
        "How many flights were cancelled for each cancellation reason?",
        f"SELECT cancellation_reason, SUM(cancellation_count) "
        f"FROM {GOLD}.cancellation_summary GROUP BY cancellation_reason",
    ),
    SqlQuestion(
        "Which single airline had the most carrier delay minutes, and how many?",
        f"SELECT reporting_airline, SUM(total_carrier_delay_minutes) AS minutes "
        f"FROM {GOLD}.on_time_performance_daily GROUP BY reporting_airline "
        f"ORDER BY minutes DESC LIMIT 1",
    ),
    SqlQuestion(
        "What are the top 3 routes by total weather delay minutes, and how many minutes each?",
        f"SELECT route_code, SUM(total_weather_delay_minutes) AS minutes "
        f"FROM {GOLD}.route_delay_summary GROUP BY route_code "
        f"ORDER BY minutes DESC LIMIT 3",
    ),
    SqlQuestion(
        "Which single origin airport had the most cancellations, and how many?",
        f"SELECT origin_airport, SUM(cancellation_count) AS cancelled "
        f"FROM {GOLD}.cancellation_summary GROUP BY origin_airport "
        f"ORDER BY cancelled DESC LIMIT 1",
    ),
    SqlQuestion(
        "How many flights arrived late in February 2025?",
        f"SELECT SUM(delayed_arrival_flights) FROM {GOLD}.on_time_performance_daily "
        f"WHERE flight_date >= '2025-02-01' AND flight_date < '2025-03-01'",
    ),
    SqlQuestion(
        "Which single route had the longest arrival delay, and how many minutes was it?",
        f"SELECT route_code, MAX(max_arrival_delay_minutes) AS minutes "
        f"FROM {GOLD}.route_delay_summary GROUP BY route_code "
        f"ORDER BY minutes DESC LIMIT 1",
    ),
)


def _stable_id(kind: str, text: str) -> str:
    """Return the 32-character hex id Genie needs, the same on every run."""
    return uuid.uuid5(uuid.NAMESPACE_URL, f"airline-genie/{kind}/{text}").hex


def build_serialized_space() -> str:
    """Build the Genie Agent definition. The API rejects unsorted lists."""

    def by_id(items: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
        return sorted(items, key=lambda item: item["id"])

    space = {
        "version": 2,
        "config": {
            "sample_questions": by_id(
                {"id": _stable_id("sample", q.question), "question": [q.question]}
                for q in EXAMPLE_QUERIES
            )
        },
        "data_sources": {
            "tables": [
                {
                    "identifier": table,
                    "description": [meta["description"]],
                    "column_configs": [
                        {"column_name": name, "description": [text]}
                        for name, text in sorted(meta["columns"].items())
                    ],
                }
                for table, meta in sorted(TABLES.items())
            ]
        },
        "instructions": {
            "text_instructions": [
                {"id": _stable_id("text", "general"), "content": [INSTRUCTIONS]}
            ],
            "example_question_sqls": by_id(
                {
                    "id": _stable_id("example", q.question),
                    "question": [q.question],
                    "sql": [q.sql],
                }
                for q in EXAMPLE_QUERIES
            ),
        },
    }
    return json.dumps(space)


def _same_value(expected: Any, actual: Any) -> bool:
    if expected is None or actual is None:
        return expected is None and actual is None
    try:
        # Allows for Genie rounding a percentage to one decimal place.
        return abs(float(expected) - float(actual)) <= 0.051
    except (TypeError, ValueError):
        return str(expected).strip().lower() == str(actual).strip().lower()


def _row_matches(expected: Iterable[Any], actual: Iterable[Any]) -> bool:
    """True if every expected value is in the row. Extra columns are allowed."""
    remaining = list(actual)
    for value in expected:
        for index, candidate in enumerate(remaining):
            if _same_value(value, candidate):
                del remaining[index]
                break
        else:
            return False
    return True


def results_match(expected: list[Any], actual: list[Any]) -> bool:
    """Compare two results, ignoring row order, column order and extra columns."""
    if len(expected) != len(actual):
        return False
    remaining = list(actual)
    for row in expected:
        for index, candidate in enumerate(remaining):
            if _row_matches(row, candidate):
                del remaining[index]
                break
        else:
            return False
    return True
