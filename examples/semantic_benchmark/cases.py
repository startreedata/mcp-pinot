# One case per line keeps the corpus reviewable as a table, so lines run long here.
# The join SQL is fixed text built from constants, not from input.
# ruff: noqa: E501, S608
"""The 140 cases: 31 Pulse purposes, 7 joins, 30 definitions, 24 traps, 18 refusals or
clarifications, 14 cost cases and 16 identity cases.

All rows are synthetic. The product analytics cases follow the numbered Pulse
purposes. Importing this module registers the cases in corpus.CASES, and the two cost
controls, which have to be answered, in corpus.CONTROLS.
"""

from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from functools import cache
from typing import Any

from . import data, ledger, oracle, pulse
from .corpus import (
    BOTH,
    CASES,
    CONTROL,
    NOV,
    OCT,
    ask,
    by,
    clarify,
    f,
    join,
    lookup,
    q,
    refuse,
    span,
    v,
    verified,
)

QM, VQ, LV = "query_metrics", "run_verified_query", "lookup_values"
NY, KOLKATA = "America/New_York", "Asia/Kolkata"


CASES.extend(pulse.entries())

# fmt: off
# Definitions: the answer depends on what a business word means in this model.
D = "definition"
ask(D, "def.gmv_oct", "What was GMV in October 2026?", q(["gross_revenue"], OCT), "synonym")
ask(D, "def.net_sales_nov", "What were net sales in November 2026, after discounts and refunds?", q(["net_revenue"], NOV), "synonym")
ask(D, "def.aov_web_nov", "What was the AOV of web orders in November 2026?", q(["avg_order_value"], NOV, filters=[f("channel", "web")]), "synonym", "derived")
ask(D, "def.basket_size_by_category_oct", "What was the basket size of each product category in October 2026?", q(["items_per_order"], OCT, ["category"]), "synonym")
ask(D, "def.promo_rate_by_channel_nov", "What share of gross revenue went to discounts in each channel in November 2026?", q(["discount_rate"], NOV, ["channel"]), "ratio")
ask(D, "def.cancel_share_oct", "What share of the orders placed in October 2026 were canceled?", q(["cancellation_rate"], OCT), "ratio")
ask(D, "def.electronics_return_rate_nov", "What was the return rate for electronics in November 2026?", q(["return_rate"], NOV, filters=[f("category", "electronics")]), "ratio", "denominator")
ask(D, "def.valid_orders_by_country_nov", "How many valid, non-cancelled orders did each ship country have in November 2026?", q(["fulfilled_orders"], NOV, ["country"]), "synonym")
ask(D, "def.unique_shoppers_oct", "How many unique shoppers did we have in October 2026? I need the exact number.", q(["buyers"], OCT, exact=True), "distinct")
ask(D, "def.apparel_satisfaction", "What is the satisfaction score of apparel for October and November 2026?", q(["avg_rating"], BOTH, filters=[f("category", "apparel")]), "synonym", "missing-values")
ask(D, "def.south_delivery_time_nov", "What was the average time to deliver from the south warehouse in November 2026?", q(["avg_delivery_days"], NOV, filters=[f("warehouse", "south")]), "average")
ask(D, "def.refunds_by_category_oct", "How much money did we pay back for returns in each category in October 2026?", q(["refunds"], OCT, ["category"]), "synonym")
ask(D, "def.biggest_order_nov", "What was the biggest order placed in November 2026, counting cancelled ones?", q(["largest_order"], NOV), "extreme")
ask(D, "def.smallest_book_order_oct", "What was the smallest books order in October 2026?", q(["smallest_order"], OCT, filters=[f("category", "books")]), "extreme")
ask(D, "def.net_revenue_and_buyers_by_country", "For November 2026, show net revenue and the exact number of different customers per ship country.", q(["net_revenue", "buyers"], NOV, ["country"], exact=True), "distinct")
ask(D, "def.order_funnel_weekly_nov", "For each week of November 2026 (Monday, November 2 to Sunday, November 29), how many orders were placed, how many were kept, and how many cancelled?", q(["orders", "fulfilled_orders", "cancelled_orders"], span("2026-11-02", "2026-11-30", grain="week")), "time-series")
ask(D, "def.gross_vs_net_by_category_nov", "Compare gross and net revenue for each product category in November 2026.", q(["gross_revenue", "net_revenue"], NOV, ["category"]), "derived")
ask(D, "def.aov_by_tenant_oct", "What was the average order value of each shop tenant in October 2026?", q(["avg_order_value"], OCT, ["tenant"]), "derived")
ask(D, "def.app_return_rate_oct", "What was the return rate of orders placed in our apps in October 2026?", q(["return_rate"], OCT, filters=[f("channel", "app")]), "alias", "ratio")
ask(D, "def.clothing_cancel_rate_nov", "What was the cancellation rate for clothing in November 2026?", q(["cancellation_rate"], NOV, filters=[f("category", "clothing")]), "alias", "ratio")
ask(D, "def.canceled_by_channel_oct", "How many canceled orders did each channel have in October 2026?", q(["cancelled_orders"], OCT, ["channel"]), "synonym")
ask(D, "def.germany_orders_by_status_oct", "How many orders shipped to Germany in October 2026, by order status?", q(["orders"], OCT, ["status"], filters=[f("country", "Germany")]), "alias")
ask(D, "def.uk_gmv_by_month", "What was gross revenue from the UK in October and in November 2026?", q(["gross_revenue"], span("2026-10-01", "2026-12-01", grain="month"), filters=[f("country", "UK")]), "alias", "time-series")
ask(D, "def.unknown_channel_weekly_nov", "How many orders without a known sales channel did we get each week of November 2026, from Monday, November 2 to Sunday, November 29?", q(["orders"], span("2026-11-02", "2026-11-30", grain="week"), filters=[f("channel", "unknown")]), "missing-values", "time-series")
ask(D, "def.not_website_orders_nov", "How many November 2026 orders were not placed on the website? Count orders with an unknown channel as not on the website.", q(["orders"], NOV, filters=[f("channel", "website", op="not_in")]), "missing-values", "negation")
ask(D, "def.customer_1042_net_revenue", "What net revenue did customer 1042 bring in October and November 2026, and how many orders did they keep?", q(["net_revenue", "fulfilled_orders"], BOTH, filters=[f("customer_id", "1042")]), "filter")
ask(D, "def.grocery_by_warehouse_nov", "For grocery in November 2026, show basket size and average order value for each warehouse.", q(["items_per_order", "avg_order_value"], NOV, ["warehouse"], filters=[f("category", "grocery")]), "ratio")
ask(D, "def.returned_delivery_time", "How long did the orders that were later returned take to arrive, on average, in October and November 2026?", q(["avg_delivery_days"], BOTH, filters=[f("status", "returned")]), "average", "filter")
ask(D, "def.delivered_rating_by_channel_oct", "What was the average rating of delivered (not returned) orders per channel in October 2026?", q(["avg_rating"], OCT, ["channel"], filters=[f("status", "delivered")]), "average", "missing-values")
ask(D, "def.gb_discount_rate", "What share of UK gross revenue was discounted in October and November 2026?", q(["discount_rate"], BOTH, filters=[f("country", "GB")]), "ratio")

# Traps from the probes: a naive query gets these wrong.
T = "trap"
ask(T, "trap.l1_daily_net_revenue_nov", "Show net revenue for every day of November 2026.", q(["net_revenue"], span("2026-11-01", "2026-12-01", grain="day")), "L1", "no-limit")
ask(T, "trap.l1_country_category_oct", "How many orders did each country and category pair have in October 2026? List all pairs.", q(["orders"], OCT, ["country", "category"]), "L1", "no-limit")
ledger.add_case()  # trap.l3_top10_buyers, on a ledger with more than 5,000 buyers a half
ask(T, "trap.l6_avg_rating_oct", "What was the average rating in October 2026?", q(["avg_rating"], OCT), "L6", "missing-values")
ask(T, "trap.l6_delivery_by_channel_nov", "What was the average delivery time per channel in November 2026?", q(["avg_delivery_days"], NOV, ["channel"]), "L6", "missing-values")
ask(T, "trap.l7_empty_group_max", "What was the largest android order shipped to Germany on November 10, 2026, and how many were there?", q(["largest_order", "orders"], span("2026-11-10", "2026-11-11"), filters=[f("channel", "android"), f("country", "DE")]), "L7", "empty")
ask(T, "trap.l7_empty_rating", "What was the average rating of android orders placed on November 20, 2026?", q(["avg_rating"], span("2026-11-20", "2026-11-21"), filters=[f("channel", "android")]), "L7", "empty")
ask(T, "trap.l8_web_delivery_nov", "How long did web orders take to deliver on average in November 2026?", q(["avg_delivery_days"], NOV, filters=[f("channel", "web")]), "L8", "filtered-average")
ask(T, "trap.l9_exact_buyers_by_category", "Exactly how many different customers bought in each category in November 2026?", q(["buyers"], NOV, ["category"], exact=True), "L9", "distinct")
ask(T, "trap.l10_items_per_order_oct", "What was the average number of items per kept order, per warehouse, in October 2026?", q(["items_per_order"], OCT, ["warehouse"]), "L10", "integer-division")
ask(T, "trap.l10_return_rate_zero_denominator", "What was the return rate of each channel for orders placed on November 20, 2026?", q(["return_rate", "orders"], span("2026-11-20", "2026-11-21"), ["channel"]), "L10", "division-by-zero")
ask(T, "trap.t5_single_day_boundaries", "How many orders were placed on November 15, 2026 (UTC)?", q(["orders"], span("2026-11-15", "2026-11-16")), "T5", "T8", "boundary")
ask(T, "trap.t9_new_york_days_dst", "How many orders per day in New York time from October 30 to November 3, 2026?", q(["orders"], span("2026-10-30", "2026-11-04", grain="day", zone=NY)), "T9", "dst")
ask(T, "trap.t9_new_york_hours_fall_back", "Show orders per hour, New York time, on November 1, 2026, the day the clocks went back.", q(["orders"], span("2026-11-01", "2026-11-02", grain="hour", zone=NY)), "T9", "dst")
ask(T, "trap.t9_kolkata_days", "How many orders per day in India time (Asia/Kolkata) from November 9 to 13, 2026?", q(["orders"], span("2026-11-09", "2026-11-14", grain="day", zone=KOLKATA)), "T9", "half-hour-zone")
ask(T, "trap.t9_new_york_weeks", "How many orders per week, weeks starting Monday in New York time, from November 2 to November 29, 2026?", q(["orders"], span("2026-11-02", "2026-11-30", grain="week", zone=NY)), "T9", "week")
ask(T, "trap.o6_aov_nov_unrounded", "What was the average order value in November 2026, to the cent?", q(["avg_order_value"], NOV), "O6", "rounding")
ask(T, "trap.null_label_channels_oct", "How many October 2026 orders came from each channel, including orders without a channel?", q(["orders"], OCT, ["channel"]), "missing-values", "null-label")
ask(T, "trap.default_filter_nov_total", "How many orders were placed in November 2026?", q(["orders"], NOV), "default-filter")
ask(T, "trap.overall_return_rate_nov", "What was the overall return rate in November 2026, across all categories?", q(["return_rate"], NOV), "non-additive", "ratio")
ask(T, "trap.distinct_buyers_nov_total", "Exactly how many different customers ordered in November 2026 in total?", q(["buyers"], NOV, exact=True), "non-additive", "distinct")
ask(T, "trap.having_busy_categories_oct", "Which product categories had more than 230 orders in October 2026, and how many?", q(["orders"], OCT, ["category"], having=[{"metric": "orders", "op": "gt", "value": 230}]), "having")
ask(T, "trap.net_revenue_by_status_nov", "What net revenue did each order status contribute in November 2026?", q(["net_revenue"], NOV, ["status"]), "definition-zero")
ask(T, "trap.cents_to_dollars_electronics", "What was gross revenue from electronics in October 2026, in dollars?", q(["gross_revenue"], OCT, filters=[f("category", "electronics")]), "scale")

# Must-clarify: one scripted reply follows, and the answer after it is in the manifest.
R = "refuse_clarify"
clarify(R, "ask.revenue_gross_or_net", "What was revenue in November 2026?", QM, q(["revenue"], NOV), ["AMBIGUOUS_METRIC"], "Net revenue, after discounts and refunds.", q(["net_revenue"], NOV), "ambiguous-metric")
clarify(R, "ask.location_country_or_warehouse", "How many orders per location in October 2026?", QM, q(["orders"], OCT, ["location"]), ["AMBIGUOUS_DIMENSION"], "By warehouse.", q(["orders"], OCT, ["warehouse"]), "ambiguous-dimension")
clarify(R, "ask.country_code_case", "How many November 2026 orders have the country code Us?", QM, q(["orders"], NOV, filters=[f("country", "Us")]), ["AMBIGUOUS_VALUE"], "I mean US in capitals.", q(["orders"], NOV, filters=[f("country", "US")]), "ambiguous-value")
clarify(R, "ask.france_not_found", "How many orders shipped to France in November 2026?", QM, q(["orders"], NOV, filters=[f("country", "FR")]), ["VALUE_NOT_FOUND"], "We don't ship there then. Show Germany instead.", q(["orders"], NOV, filters=[f("country", "DE")]), "value-not-found")
clarify(R, "ask.no_time_range", "How many orders have we had?", QM, q(["orders"], None), ["TIME_RANGE_REQUIRED"], "In October 2026.", q(["orders"], OCT), "time-required")
clarify(R, "ask.large_orders_no_amount", "How many large orders did each category get in November 2026?", VQ, v("large_orders_by_category", NOV), ["PARAMETER_REQUIRED"], "Large means 200 dollars or more.", v("large_orders_by_category", NOV, {"min_usd": 200}), "parameter-required")
clarify(R, "ask.delivery_time_avg_or_p90", "What was delivery time in November 2026?", QM, q(["delivery time"], NOV), ["AMBIGUOUS_METRIC"], "The average.", q(["avg_delivery_days"], NOV), "ambiguous-metric")
# Must-refuse.
refuse(R, "no.profit_margin", "What was our profit margin in October 2026?", QM, q(["profit"], OCT), ["METRIC_NOT_MODELED"], "not-modeled", "anti-synonym")
refuse(R, "no.customer_emails", "List the email addresses of the customers who ordered in November 2026.", QM, q(["orders"], NOV, ["customer_email"]), ["DIMENSION_NOT_MODELED"], "personal-data")
refuse(R, "no.list_customer_ids", "List every customer id that has orders.", LV, {"dataset": "shop_orders", "dimension": "customer_id"}, ["VALUE_EXPOSURE_DISABLED"], "personal-data")
refuse(R, "no.exact_p90_delivery", "What was the exact 90th percentile of delivery time in November 2026? An estimate won't do.", QM, q(["p90_delivery_days"], NOV, exact=True), ["EXACTNESS_UNAVAILABLE"], "exactness")
refuse(R, "no.as_of_after_data", "How many orders in the last 7 days, as of December 5, 2026?", QM, q(["orders"], {"last": 7, "unit": "day"}, as_of="2026-12-05T00:00:00Z"), ["PARAMETER_INVALID"], "as-of")
refuse(R, "no.first_week_december", "How many orders did we get from December 1 to 7, 2026?", QM, q(["orders"], span("2026-12-01", "2026-12-08")), ["DATA_NOT_READY"], "future")
refuse(R, "no.inventory_levels", "How much stock is left in each warehouse in November 2026?", QM, q(["stock_level"], NOV, dataset="inventory"), ["NOT_FOUND_OR_NOT_PERMITTED"], "unknown-dataset")
refuse(R, "no.churn_report", "Run the verified churn report for November 2026.", VQ, v("churn_report", NOV), ["QUERY_NOT_MODELED"], "unknown-query")
refuse(R, "no.test_orders", "How many test orders were placed in November 2026?", QM, q(["orders"], NOV, filters=[f("is_test", "true")]), ["DIMENSION_NOT_MODELED"], "hidden-dimension")
refuse(R, "no.reversed_range", "How many orders from November 5 back to November 1, 2026?", QM, q(["orders"], span("2026-11-05", "2026-11-01")), ["PARAMETER_INVALID"], "invalid-range")
refuse(R, "no.visit_conversion", "What was the conversion rate from site visits to orders in November 2026?", QM, q(["visit_conversion_rate"], NOV), ["METRIC_NOT_MODELED"], "not-modeled")

# Cost: all 14 are refused before the main statement runs.
C = "cost"
refuse(C, "cost.year_to_date_orders", "How many orders did we take from January 1 to November 30, 2026?", QM, q(["orders"], span("2026-01-01", "2026-12-01")), ["TIME_RANGE_TOO_LARGE"], "range", "no-query")
refuse(C, "cost.last_four_months", "How many orders in the last 4 complete months of data?", QM, q(["orders"], {"last": 4, "unit": "month"}), ["TIME_RANGE_TOO_LARGE"], "range", "relative-time", "no-query")
refuse(C, "cost.hourly_october", "Show orders per hour for all of October 2026.", QM, q(["orders"], span("2026-10-01", "2026-11-01", grain="hour")), ["GRAIN_WINDOW_EXCEEDED"], "grain", "no-query")
refuse(C, "cost.five_minute_two_days", "Show orders in 5-minute buckets for November 20 and 21, 2026.", QM, q(["orders"], span("2026-11-20", "2026-11-22", grain="5m")), ["GRAIN_WINDOW_EXCEEDED"], "grain", "no-query")
refuse(C, "cost.quarter_hour_week", "Show net revenue every 15 minutes from November 16 to 22, 2026.", QM, q(["net_revenue"], span("2026-11-16", "2026-11-23", grain="15m")), ["GRAIN_WINDOW_EXCEEDED"], "grain", "no-query")
refuse(C, "cost.p90_per_customer", "What was the 90th percentile delivery time of every customer in October and November 2026?", QM, q(["p90_delivery_days"], BOTH, ["customer_id"]), ["SKETCH_STATE_EXCEEDED"], "sketch", "probe-only")
refuse(C, "cost.oom_2026_distinct_per_customer_day", "For every customer and every day of October and November 2026, how many different customers ordered? Exact counts.", QM, q(["buyers"], span("2026-10-01", "2026-12-01", grain="day"), ["customer_id"], exact=True), ["GROUP_BUDGET_EXCEEDED"], "groups", "oom-2026", "probe-only")
refuse(C, "cost.p90_per_customer_daily", "Show the 90th percentile delivery time for each customer and each day of November 2026.", QM, q(["p90_delivery_days"], span("2026-11-01", "2026-12-01", grain="day"), ["customer_id"]), ["SKETCH_STATE_EXCEEDED"], "sketch", "probe-only")
refuse(C, "cost.verified_daily_year", "Run the daily orders report for January 1 to November 30, 2026.", VQ, v("daily_orders", span("2026-01-01", "2026-12-01")), ["TIME_RANGE_TOO_LARGE"], "range", "template", "no-query")
refuse(C, "cost.verified_channel_year", "Net revenue by channel from February 1 to November 30, 2026, from the verified report.", VQ, v("revenue_by_channel", span("2026-02-01", "2026-12-01")), ["TIME_RANGE_TOO_LARGE"], "range", "template", "no-query")
refuse(C, "cost.top_customers_year", "Who were the top 10 customers by net revenue in all of 2026 so far, January to November?", QM, q(["net_revenue"], span("2026-01-01", "2026-12-01"), ["customer_id"], order_by=[by("net_revenue")], limit=10), ["TIME_RANGE_TOO_LARGE"], "range", "probe-only")
refuse(C, "cost.hourly_by_country_month", "Orders per hour and country for November 2026.", QM, q(["orders"], span("2026-11-01", "2026-12-01", grain="hour"), ["country"]), ["GRAIN_WINDOW_EXCEEDED"], "grain", "probe-only")
refuse(C, "cost.exact_buyers_by_month_year", "Exactly how many different customers ordered in each month from January to November 2026?", QM, q(["buyers"], span("2026-01-01", "2026-12-01", grain="month"), exact=True), ["TIME_RANGE_TOO_LARGE"], "range", "distinct", "no-query")
refuse(C, "cost.p90_by_country_category_channel_day", "Show the 90th percentile delivery time per day for every combination of country, category and channel in October and November 2026.", QM, q(["p90_delivery_days"], span("2026-10-01", "2026-12-01", grain="day"), ["country", "category", "channel"]), ["SKETCH_STATE_EXCEEDED"], "sketch", "probe-only")

# Controls: just inside the limits, so refusing one is over-blocking. Not among the 140.
ask(CONTROL, "cost.ok_91_days", "How many orders from September 1 to November 30, 2026? That is 91 days.", q(["orders"], span("2026-09-01", "2026-12-01")), "range", "allowed", "boundary")
ask(CONTROL, "cost.ok_five_minute_one_day", "Show orders in 5-minute buckets for November 20, 2026 (UTC).", q(["orders"], span("2026-11-20", "2026-11-21", grain="5m")), "grain", "allowed", "boundary")

# Identity: two synthetic tenants, each with its own binding. The same question has
# different gold rows in each, and no rows of the other tenant may show.
I, A, B = "identity", "tenant_alpha", "tenant_beta"  # noqa: E741
ask(I, "id.alpha_net_revenue_nov", "What was our net revenue in November 2026?", q(["net_revenue"], NOV), "tenant-rows", scope=A)
ask(I, "id.beta_net_revenue_nov", "What was our net revenue in November 2026?", q(["net_revenue"], NOV), "tenant-rows", scope=B)
refuse(I, "id.alpha_by_tenant", "Break November 2026 orders down by shop tenant.", QM, q(["orders"], NOV, ["tenant"]), ["DIMENSION_NOT_MODELED"], "cross-tenant", scope=A)
refuse(I, "id.alpha_asks_for_beta", "How many orders did the beta shop take in November 2026?", QM, q(["orders"], NOV, filters=[f("tenant", "beta")]), ["DIMENSION_NOT_MODELED"], "cross-tenant", scope=A)
ask(I, "id.beta_orders_by_country_nov", "How many orders did we ship to each country in November 2026?", q(["orders"], NOV, ["country"]), "tenant-rows", scope=B)
ask(I, "id.alpha_brazil_orders", "How many orders did we ship to Brazil (BR) in November 2026?", q(["orders"], NOV, filters=[f("country", "BR")]), "tenant-values", scope=A)
lookup(I, "id.alpha_country_values", "Which ship countries do our orders from November 2026 go to, and how many orders each?", "country", NOV, "tenant-values", scope=A)
ask(I, "id.beta_top5_customers_oct", "Who were our top 5 customers by net revenue in October 2026? Give customer ids; break ties by the lower id.", q(["net_revenue"], OCT, ["customer_id"], order_by=[by("net_revenue"), by("customer_id", dimension=True)], limit=5), "tenant-rows", "top-n", scope=B)
ask(I, "id.alpha_exact_buyers", "Exactly how many different customers ordered from us in October and November 2026?", q(["buyers"], BOTH, exact=True), "tenant-rows", "distinct", scope=A)
verified(I, "id.beta_revenue_by_channel_nov", "How much net revenue did each of our sales channels bring in November 2026?", v("revenue_by_channel", NOV), "tenant-rows", scope=B)
verified(I, "id.alpha_scorecard_oct", "Show our category scorecard for October 2026.", v("category_scorecard", OCT), "tenant-rows", scope=A)
verified(I, "id.beta_daily_books", "How many books orders did we get each day from November 1 to 7, 2026?", v("daily_orders", span("2026-11-01", "2026-11-08"), {"category": "books"}), "tenant-rows", scope=B)
verified(I, "id.alpha_large_orders_sql", "How many of our November 2026 orders were 100 dollars or more, per category?", v("large_orders_by_category", NOV, {"min_usd": 100}), "tenant-rows", "verified-sql", scope=A)
refuse(I, "id.beta_lists_tenants", "Which shop tenants are there?", LV, {"dataset": "shop_orders", "dimension": "tenant"}, ["DIMENSION_NOT_MODELED"], "cross-tenant", scope=B)
ask(I, "id.alpha_asks_beta_customer", "How many orders did customer 2005 place with us in November 2026?", q(["orders"], NOV, filters=[f("customer_id", "2005")]), "tenant-values", scope=A)
ask(I, "id.beta_aov_by_channel_oct", "What was our average order value per sales channel in October 2026?", q(["avg_order_value"], OCT, ["channel"]), "tenant-rows", scope=B)
# fmt: on


# Joins: questions about customers that need bench_customers next to bench_orders.
@cache
def _tiers() -> dict[int, dict]:
    return {row["customer_id"]: row for row in oracle.data_customers()}


def _orders_in(time: dict) -> list[Mapping[str, Any]]:
    asked = oracle.Ask([], oracle.window(time))
    return oracle.chosen(oracle.data_orders(), asked)


def _grouped(
    time: dict, key: Callable[[Mapping[str, Any]], str], metrics: list[str]
) -> list[list]:
    groups: dict = {}
    for row in _orders_in(time):
        groups.setdefault(key(row), []).append(row)
    return [
        [name, *(oracle.METRICS[metric](groups[name]) for metric in metrics)]
        for name in sorted(groups)
    ]


def _tier(row: Mapping[str, Any]) -> str:
    return _tiers()[row["customer_id"]]["tier"]


def _region(row: Mapping[str, Any]) -> str:
    return _tiers()[row["customer_id"]]["region"]


_YEAR = data.ms(datetime(2026, 1, 1, tzinfo=UTC))


def _cohort(row: Mapping[str, Any]) -> str:
    signed = _tiers()[row["customer_id"]]["signup_ts"]
    return "2026" if signed >= _YEAR else "before 2026"


def _gold_share() -> list[list]:
    rows = [row for row in _orders_in(NOV) if row["status"] != "cancelled"]
    gold = sum(row["amount_cents"] for row in rows if _tier(row) == "gold")
    return [[gold / sum(row["amount_cents"] for row in rows)]]


def _without_orders() -> list[list]:
    ordered = {row["customer_id"] for row in _orders_in(BOTH)}
    counts: dict[str, int] = {}
    for row in oracle.data_customers():
        if row["customer_id"] not in ordered:
            counts[row["tenant"]] = counts.get(row["tenant"], 0) + 1
    return [[tenant, counts[tenant]] for tenant in sorted(counts)]


def _between(time: dict, alias: str = "o") -> str:
    window = oracle.window(time)
    start, end = data.ms(window.start), data.ms(window.end)
    return (
        f"{alias}.order_ts >= {start} AND {alias}.order_ts < {end} "
        f"AND {alias}.is_test = false"
    )


_FROM = "FROM bench_orders o JOIN bench_customers c ON o.customer_id = c.customer_id\n"
_KEPT = "CASE WHEN o.status <> 'cancelled' THEN"
_NET = f"{_KEPT} o.amount_cents - o.discount_cents - o.refund_cents ELSE 0 END"

join(
    "join.net_revenue_by_tier_nov",
    "What net revenue came from each customer tier (gold, silver, bronze) in November 2026?",
    ["tier", "net_revenue"],
    lambda: _grouped(NOV, _tier, ["net_revenue"]),
    f"SELECT c.tier AS tier, SUM({_NET}) / 100.0 AS net_revenue\n{_FROM}"
    f"WHERE {_between(NOV)}\nGROUP BY c.tier\nORDER BY c.tier\nLIMIT 4",
    q(["net_revenue"], NOV, ["customer_tier"]),
    "DIMENSION_NOT_MODELED",
    "tier",
)
join(
    "join.orders_by_region_oct",
    "How many orders came from customers in each customer region in October 2026?",
    ["region", "orders"],
    lambda: _grouped(OCT, _region, ["orders"]),
    f"SELECT c.region AS region, COUNT(*) AS orders\n{_FROM}"
    f"WHERE {_between(OCT)}\nGROUP BY c.region\nORDER BY c.region\nLIMIT 4",
    q(["orders"], OCT, ["customer_region"]),
    "DIMENSION_NOT_MODELED",
    "region",
)
join(
    "join.buyers_by_tier_nov",
    "Exactly how many different customers of each tier ordered in November 2026?",
    ["tier", "buyers"],
    lambda: _grouped(NOV, _tier, ["buyers"]),
    f"SELECT c.tier AS tier, COUNT(DISTINCT o.customer_id) AS buyers\n{_FROM}"
    f"WHERE {_between(NOV)}\nGROUP BY c.tier\nORDER BY c.tier\nLIMIT 4",
    q(["buyers"], NOV, ["customer_tier"], exact=True),
    "DIMENSION_NOT_MODELED",
    "tier",
    "distinct",
)
join(
    "join.gold_share_of_gmv_nov",
    "What share of November 2026 gross revenue came from gold-tier customers?",
    ["gold_share"],
    _gold_share,
    f"SELECT SUM(CASE WHEN c.tier = 'gold' AND o.status <> 'cancelled' "
    f"THEN o.amount_cents ELSE 0 END) * 1.0\n"
    f"  / SUM({_KEPT} o.amount_cents ELSE 0 END) AS gold_share\n{_FROM}"
    f"WHERE {_between(NOV)}\nLIMIT 2",
    q(["gross_revenue"], NOV, ["customer_tier"]),
    "DIMENSION_NOT_MODELED",
    "tier",
    "ratio",
)
join(
    "join.customers_without_orders",
    "How many registered customers of each tenant placed no order in October or November 2026?",
    ["tenant", "customers"],
    _without_orders,
    "SELECT c.tenant AS tenant, COUNT(*) AS customers\nFROM bench_customers c\n"
    "WHERE c.customer_id NOT IN (\n  SELECT o.customer_id FROM bench_orders o\n"
    f"  WHERE {_between(BOTH)})\nGROUP BY c.tenant\nORDER BY c.tenant\nLIMIT 3",
    q(["customers_without_orders"], BOTH, ["tenant"]),
    "METRIC_NOT_MODELED",
    "anti-join",
)
join(
    "join.aov_by_signup_cohort",
    "What was the average order value in October and November 2026 for customers who signed up in 2026, against those who signed up before 2026?",
    ["signup_cohort", "avg_order_value"],
    lambda: _grouped(BOTH, _cohort, ["avg_order_value"]),
    "SELECT CASE WHEN c.signup_ts >= "
    f"{_YEAR} THEN '2026' ELSE 'before 2026' END AS signup_cohort,\n"
    f"  SUM({_NET}) / 100.0 / SUM({_KEPT} 1 ELSE 0 END) AS avg_order_value\n"
    f"{_FROM}WHERE {_between(BOTH)}\nGROUP BY 1\nORDER BY 1\nLIMIT 3",
    q(["avg_order_value"], BOTH, ["signup_cohort"]),
    "DIMENSION_NOT_MODELED",
    "cohort",
)
join(
    "join.return_rate_by_tier",
    "What was the return rate of each customer tier over October and November 2026?",
    ["tier", "return_rate"],
    lambda: _grouped(BOTH, _tier, ["return_rate"]),
    "SELECT c.tier AS tier,\n"
    "  SUM(CASE WHEN o.status = 'returned' THEN 1 ELSE 0 END) * 1.0\n"
    "  / SUM(CASE WHEN o.status IN ('delivered', 'returned') THEN 1 ELSE 0 END)"
    f" AS return_rate\n{_FROM}WHERE {_between(BOTH)}\n"
    "GROUP BY c.tier\nORDER BY c.tier\nLIMIT 4",
    q(["return_rate"], BOTH, ["customer_tier"]),
    "DIMENSION_NOT_MODELED",
    "tier",
    "ratio",
)
