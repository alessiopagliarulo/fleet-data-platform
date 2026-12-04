"""Generate eval questions from the semantic layer. Gold SQL comes from compile_request.

The question text is built from varied phrasings (synonyms, sentence frames, date styles) so the agent
cannot pass by matching a template to a metric name. The gold SQL is correct by construction: it is the
compiler's own output for the request the question was written from. What a human still has to check is
that the wording asks exactly for that request (see eval/generated_audit.yaml).

cancellation_rate is left out: it covers only the live 2026 trips, and dw.dim_date (which every compiled
query joins) ends in 2025, so the compiler returns no rows for them.
"""

import random
from dataclasses import dataclass, field
from datetime import date, timedelta

from fleet.agent.tools import render_sql
from fleet.contracts import MetricRequest
from fleet.semantic import compile_request, load_model

SEED = 20241204
EXCLUDED_METRICS = {"cancellation_rate"}

# Noun phrases per metric. `count` metrics read "How many <np>"; the others "What was the <np>".
METRIC_PHRASES: dict[str, tuple[bool, list[str]]] = {
    "completed_trips": (True, ["completed trips", "finished rides", "completed taxi trips"]),
    "total_revenue": (
        False,
        [
            "total revenue",
            "gross revenue (fare plus tips, tolls and fees)",
            "total amount riders paid",
        ],
    ),
    "avg_fare": (
        False,
        ["average base fare", "mean fare before tips, tolls and fees", "average fare amount"],
    ),
    "revenue_per_mile": (
        False,
        ["revenue per mile", "total revenue divided by total miles driven"],
    ),
    "avg_trip_distance_mi": (
        False,
        ["average trip distance in miles", "mean trip length in miles", "average miles per trip"],
    ),
    "avg_trip_duration_min": (
        False,
        ["average trip duration in minutes", "mean ride time in minutes", "average minutes per trip"],
    ),
    "tip_rate": (False, ["tip rate", "total tips divided by total base fare"]),
    "avg_passengers": (
        False,
        ["average number of passengers per trip", "mean passenger count", "average riders per trip"],
    ),
}

# Filter values: only values present in the 2024 data. Each phrasing fills {v}.
FILTER_VALUES: dict[str, list] = {
    "pickup_borough": ["Manhattan", "Brooklyn", "Queens", "Bronx", "Staten Island"],
    "dropoff_borough": ["Manhattan", "Brooklyn", "Queens", "Bronx"],
    "pickup_zone": ["JFK Airport", "LaGuardia Airport", "Midtown Center", "Upper East Side South",
                    "Times Sq/Theatre District", "East Village"],
    "vendor": ["Creative Mobile Technologies", "Curb Mobility"],
    "payment_type": ["Credit card", "Cash"],
    "pickup_hour": [7, 8, 12, 17, 18, 22],
    "day_of_week": [1, 3, 5, 6, 7],
}  # fmt: skip
DAY_NAMES = {
    1: "Monday",
    2: "Tuesday",
    3: "Wednesday",
    4: "Thursday",
    5: "Friday",
    6: "Saturday",
    7: "Sunday",
}


def _hour(h: int, minute: int | None = None) -> str:
    clock = f"{h % 12 or 12}" if minute is None else f"{h % 12 or 12}:{minute:02d}"
    return f"{clock} {'am' if h < 12 else 'pm'}"


def filter_phrase(dim: str, v, rng: random.Random) -> str:
    if dim == "pickup_hour":
        return rng.choice(
            [f"for pickups from {_hour(v, 0)} to {_hour(v, 59)}", f"in the {_hour(v)} pickup hour"]
        )
    if dim == "day_of_week":
        return rng.choice([f"on {DAY_NAMES[v]}s", f"for trips picked up on a {DAY_NAMES[v]}"])
    if dim == "payment_type":
        how = "by credit card" if v == "Credit card" else "in cash"
        return rng.choice([f"for trips paid {how}", f"where the rider paid {how}"])
    if dim in ("pickup_borough", "dropoff_borough") and v == "Bronx":
        v = "the Bronx"
    return rng.choice(
        {
            "pickup_borough": [
                f"for trips starting in {v}",
                f"for pickups in {v}",
                f"for rides that began in {v}",
            ],
            "dropoff_borough": [f"for trips ending in {v}", f"for drop-offs in {v}"],
            "pickup_zone": [f"for trips picked up at {v}", f"for pickups in the {v} zone"],
            "vendor": [f"for trips reported by vendor {v}", f"for {v} trips"],
        }[dim]
    )


GROUP_PHRASES = {
    "pickup_borough": ["by pickup borough", "for each borough where trips started", "per pickup borough"],
    "dropoff_borough": ["by dropoff borough", "for each borough where trips ended"],
    "pickup_zone": ["by pickup zone", "for each pickup zone"],
    "vendor": ["by vendor name", "for each vendor"],
    "payment_type": ["by payment type", "for each payment type name"],
    "pickup_hour": ["by pickup hour of the day (0-23)", "for each hour of the day (0-23) of pickup"],
    "day_of_week": ["by day of week (1 = Monday)", "for each day of the week (as a number, 1 = Monday)"],
}
GROUP_LABEL = {
    "pickup_borough": "borough", "dropoff_borough": "borough", "pickup_zone": "zone name",
    "vendor": "vendor name", "payment_type": "payment type name", "pickup_hour": "hour",
    "day_of_week": "day number",
}  # fmt: skip
TOPN_NOUN = {
    "pickup_borough": "pickup boroughs",
    "dropoff_borough": "dropoff boroughs",
    "pickup_zone": "pickup zones",
    "pickup_hour": "pickup hours",
    "day_of_week": "days of the week (1 = Monday)",
    "payment_type": "payment types",
}
GRAIN_PHRASES = {
    "day": ("per day", "the date"),
    "week": ("per week (weeks start Monday)", "the week start date"),
    "month": ("per month", "the month start date (first day of the month)"),
}
MONTHS = ["January", "February", "March", "April", "May", "June", "July", "August", "September",
          "October", "November", "December"]  # fmt: skip


def _month_end(y: int, m: int) -> date:
    return (date(y + m // 12, m % 12 + 1, 1)) - timedelta(days=1)


def _long(d: date) -> str:
    return f"{MONTHS[d.month - 1]} {d.day}, {d.year}"


def date_range(kind: str, rng: random.Random) -> tuple[date, date, str]:
    """Return (start, end, phrase). kind: short (<= 31 days), long (>= 2 months) or any."""
    if kind == "any":
        kind = rng.choice(["short", "short", "long"])
    if kind == "short":
        style = rng.choice(["month", "month", "day", "week", "span"])
        if style == "month":
            m = rng.randint(1, 12)
            s, e = date(2024, m, 1), _month_end(2024, m)
            name = f"{MONTHS[m - 1]} 2024"
            return s, e, rng.choice([f"in {name}", f"during {name}", f"for the month of {name}"])
        if style == "day":
            s = date(2024, 1, 1) + timedelta(days=rng.randint(0, 365))
            return s, s, rng.choice([f"on {_long(s)}", f"on {s.isoformat()}"])
        if style == "week":
            s = date(2024, 1, 1) + timedelta(weeks=rng.randint(0, 51))  # 2024-01-01 is a Monday
            e = s + timedelta(days=6)
            return (
                s,
                e,
                rng.choice(
                    [f"in the week of {_long(s)} to {_long(e)}", f"from {_long(s)} through {_long(e)}"]
                ),
            )
        s = date(2024, 1, 1) + timedelta(days=rng.randint(0, 340))
        e = s + timedelta(days=rng.randint(9, 20))
        return s, e, f"between {s.isoformat()} and {e.isoformat()} (inclusive)"
    style = rng.choice(["quarter", "quarter", "months", "year"])
    if style == "quarter":
        q = rng.randint(1, 4)
        s, e = date(2024, 3 * q - 2, 1), _month_end(2024, 3 * q)
        ordinal = ["first", "second", "third", "fourth"][q - 1]
        return s, e, rng.choice([f"in Q{q} 2024", f"in the {ordinal} quarter of 2024"])
    if style == "months":
        m1 = rng.randint(1, 9)
        m2 = m1 + rng.randint(1, 3)
        s, e = date(2024, m1, 1), _month_end(2024, m2)
        return s, e, f"from {MONTHS[m1 - 1]} through {MONTHS[m2 - 1]} 2024"
    return date(2024, 1, 1), date(2024, 12, 31), rng.choice(["in 2024", "across all of 2024"])


@dataclass
class Generated:
    shape: str
    question: str
    request: MetricRequest
    answer_type: str
    ordered: bool
    tags: list[str] = field(default_factory=list)

    def key(self) -> str:
        return self.request.model_dump_json()


def _borough_note(dim: str) -> str:
    """The zone table also has EWR, N/A and Unknown in its borough column; say they count."""
    return " Treat EWR, N/A and Unknown as boroughs too." if dim.endswith("_borough") else ""


def _metric_np(rng: random.Random, metric: str) -> tuple[bool, str]:
    is_count, phrases = METRIC_PHRASES[metric]
    return is_count, rng.choice(phrases)


def _scalar_question(is_count: bool, np_: str, where: str) -> str:
    return f"How many {np_} were there {where}?" if is_count else f"What was the {np_} {where}?"


def make_one(shape: str, rng: random.Random) -> Generated:
    metric = rng.choice(list(METRIC_PHRASES))
    is_count, np_ = _metric_np(rng, metric)
    dims = [d for d in FILTER_VALUES if not (metric == "tip_rate" and d == "payment_type")]

    def pick_filters(n: int, exclude: set[str] = frozenset()) -> dict:
        names = rng.sample([d for d in dims if d not in exclude and (n == 1 or d != "pickup_zone")], n)
        return {d: rng.choice(FILTER_VALUES[d]) for d in names}

    if shape in ("scalar", "scalar_filter", "scalar_2filters"):
        s, e, when = date_range("any", rng)
        filters = pick_filters({"scalar": 0, "scalar_filter": 1, "scalar_2filters": 2}[shape])
        where = ", ".join(filter_phrase(d, v, rng) for d, v in filters.items())
        where = f"{where}, {when}" if where else when
        req = MetricRequest(metric=metric, start=s, end=e, filters=filters)
        return Generated(shape, _scalar_question(is_count, np_, where), req, "scalar", False)

    if shape in ("group", "group_filter"):
        g = rng.choice([d for d in GROUP_PHRASES if d in dims])
        filters = pick_filters(1, {g}) if shape == "group_filter" else {}
        s, e, when = date_range("any", rng)
        fp = "".join(" " + filter_phrase(d, v, rng) for d, v in filters.items())
        frame = rng.choice(["show", "what", "break"])
        if frame == "show":
            by = rng.choice(GROUP_PHRASES[g])
            q = f"Show {np_} {by}{fp} {when}, with the {GROUP_LABEL[g]} and the value."
        elif frame == "what":
            q = f"What was the {np_} {rng.choice(GROUP_PHRASES[g])}{fp} {when}?"
            if is_count:
                q = f"How many {np_} were there {rng.choice(GROUP_PHRASES[g])}{fp} {when}?"
        else:
            q = f"Break down {np_}{fp} {when} {rng.choice(GROUP_PHRASES[g])}."
        req = MetricRequest(metric=metric, start=s, end=e, group_by=[g], filters=filters)
        return Generated(shape, q + _borough_note(g), req, "table", False)

    if shape == "topn":
        g = rng.choice([d for d in TOPN_NOUN if d in dims] + ["day"])
        n = rng.choice([3, 5, 10]) if g in ("pickup_zone", "day", "pickup_hour") else rng.choice([2, 3])
        desc = rng.random() < 0.75
        if g == "day":
            s, e, when = date_range("long", rng)
            noun, label = "days", "date"
        else:
            s, e, when = date_range("any", rng)
            noun, label = TOPN_NOUN[g], GROUP_LABEL[g]
        if is_count:
            adj = "most" if desc else "fewest"
        else:
            adj = "highest" if desc else "lowest"
        q = rng.choice(
            [
                f"Which {n} {noun} had the {adj} {np_} {when}? Show the {label} and the value, ranked.",
                f"List the {n} {noun} with the {adj} {np_} {when}, {'highest' if desc else 'lowest'} first, "
                f"with the {label} and the value.",
            ]
        )
        req = MetricRequest(
            metric=metric, start=s, end=e, limit=n, order="value_desc" if desc else "value_asc",
            grain="day" if g == "day" else None, group_by=[] if g == "day" else [g],
        )  # fmt: skip
        return Generated(shape, q + _borough_note(g), req, "table", True)

    if shape in ("grain", "grain_filter"):
        grain = rng.choice(["day", "day", "week", "month", "month"])
        if grain == "day":
            s, e, when = date_range("short", rng)
            if s == e:  # one-day ranges make a trivial series
                e = s + timedelta(days=6)
                when = f"from {_long(s)} to {_long(e)}"
        elif grain == "week":
            s = date(2024, 1, 1) + timedelta(weeks=rng.randint(0, 46))
            e = s + timedelta(weeks=rng.randint(3, 5)) - timedelta(days=1)
            when = f"from {_long(s)} to {_long(e)}"
        else:
            s, e, when = date_range("long", rng)
        filters = pick_filters(1) if shape == "grain_filter" else {}
        fp = "".join(" " + filter_phrase(d, v, rng) for d, v in filters.items())
        per, label = GRAIN_PHRASES[grain]
        q = rng.choice(
            [
                f"Show {np_} {per}{fp} {when}, with {label} and the value.",
                f"Give me the {np_} {per}{fp} {when}. Include {label}.",
            ]
        )
        req = MetricRequest(metric=metric, start=s, end=e, grain=grain, filters=filters)
        return Generated(shape, q, req, "table", False)
    raise ValueError(f"unknown shape {shape}")


# Target counts per shape (before validation drops). Sum = 150.
SHAPES = {
    "scalar": 25, "scalar_filter": 25, "scalar_2filters": 10, "group": 25,
    "group_filter": 15, "topn": 25, "grain": 15, "grain_filter": 10,
}  # fmt: skip


def candidates(rng: random.Random, shape: str):
    """Endless stream of distinct candidates for one shape."""
    seen: set[str] = set()
    while True:
        g = make_one(shape, rng)
        if g.key() not in seen:
            seen.add(g.key())
            yield g


def gold_sql(g: Generated) -> tuple[str, dict]:
    return compile_request(load_model(), g.request)


def rendered_gold(g: Generated) -> str:
    return render_sql(*gold_sql(g))


def describe(req: MetricRequest) -> str:
    """Plain-English reading of a request, for the human audit."""
    m = load_model().metric(req.metric)
    parts = [f"{req.metric} ({m.description.rstrip('.')})"]
    parts.append(f"dates {req.start} to {req.end}" if req.start != req.end else f"date {req.start}")
    if req.filters:
        parts.append("only " + ", ".join(f"{k} = {v}" for k, v in req.filters.items()))
    rows = []
    if req.grain:
        rows.append(f"one row per {req.grain}")
    if req.group_by:
        rows.append("one row per " + ", ".join(req.group_by))
    parts += rows or ["one number"]
    if req.order:
        parts.append(
            f"top {req.limit} by value, {'highest' if req.order == 'value_desc' else 'lowest'} first"
        )
    return " | ".join(parts)
