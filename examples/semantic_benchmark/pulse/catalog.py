"""Fresh questions for 31 product analytics purposes in their Pulse order."""

from dataclasses import dataclass
from datetime import UTC, datetime

START, END = "2026-11-02", "2026-11-09"
HOUR, FIVE = "2026-11-08T23:00:00Z", "2026-11-08T23:55:00Z"
TABLE = "pulse_events"
CAP = 256


def ms(text: str) -> int:
    return int(datetime.fromisoformat(text).replace(tzinfo=UTC).timestamp()) * 1000


@dataclass(frozen=True)
class Purpose:
    title: str
    ask: str
    select: str
    where: str = ""
    group: str = ""
    order: str = "events"
    top: int = 0
    start: str = START

    @property
    def question(self) -> str:
        return f"From {self.start} to {END} (UTC, end excluded), {self.ask}"

    def sql(self, *, template: bool = False) -> str:
        bounds = f"event_ms >= {ms(self.start)} AND event_ms < {ms(END)}"
        limit = "{{limit}}" if template else str(CAP + 1)
        where = ("{{time_range}}" if template else bounds) + (
            f" AND {self.where}" if self.where else ""
        )
        group = f" GROUP BY {self.group}" if self.group else ""
        return (
            f"SELECT {self.select} FROM {TABLE} WHERE {where}"  # noqa: S608
            f"{group} ORDER BY {self.order} LIMIT {limit}"
        )


COUNT = "COUNT(*) AS events"
SALES = COUNT + ", SUM(sale_cents) AS sales"
ENGAGED = SALES + ", AVG(points) AS mean_points"
DETAIL = "event_id, user_id, account_id, page_path"
PURPOSES = {
    1: Purpose("Total event volume", "how many events occurred?", COUNT),
    2: Purpose(
        "Number of checkout failures",
        "how many events recorded a checkout fault?",
        COUNT,
        "fault <> 'none'",
    ),
    3: Purpose(
        "Declined card count and associated cart value",
        "how many card rejections occurred and how many basket cents were at risk?",
        COUNT + ", SUM(cart_cents) AS at_risk",
        "fault = 'declined' AND cart_cents >= 0",
    ),
    4: Purpose(
        "Count of marked events, including marker zero",
        "how often was the optional instrumentation marker present?",
        COUNT,
        "has_marker = 1",
    ),
    5: Purpose(
        "Plum trial exposure, revenue and engagement",
        "for the plum trial, give exposures, sales cents and mean points.",
        ENGAGED,
        "trial = 'plum'",
        start=HOUR,
    ),
    6: Purpose(
        "Business subscriptions in experiment group B",
        "how many events and sales cents came from business plans in arm B?",
        SALES,
        "plan_name = 'business' AND variant = 'B'",
    ),
    7: Purpose(
        "Activity and sales with express checkout",
        "give events and sales cents for sessions with express checkout enabled.",
        SALES,
        "express = 1",
    ),
    8: Purpose(
        "Event baskets above 120 dollars",
        "how many baskets exceeded 12,000 cents?",
        COUNT,
        "cart_cents > 12000",
    ),
    9: Purpose(
        "Mobile checkout failures per country",
        "count mobile checkout faults by country, most first, then country.",
        "country, " + COUNT,
        "platform IN ('ios', 'android') AND fault <> 'none'",
        "country",
        "events DESC, country",
    ),
    10: Purpose(
        "Recent checkout timeout details",
        "list the latest 50 timeouts with event, user, account, path, basket cents "
        "and UTC epoch milliseconds. Break ties by event id.",
        DETAIL + ", cart_cents, event_ms",
        "fault = 'timeout'",
        order="event_ms DESC, event_id",
        top=50,
    ),
    11: Purpose(
        "Volume and sales for each subscription tier",
        "show event count and sales cents by plan, alphabetically.",
        "plan_name, " + SALES,
        group="plan_name",
        order="plan_name",
    ),
    12: Purpose(
        "Page family revenue and engagement",
        "show events, sales cents and mean points per page group, alphabetically. "
        "Include unknown pages.",
        "page_group, " + ENGAGED,
        group="page_group",
        order="page_group",
    ),
    13: Purpose(
        "Activity by plan and experiment assignment",
        "break down events and sales cents by plan then experiment arm, in order.",
        "plan_name, variant, " + SALES,
        group="plan_name, variant",
        order="plan_name, variant",
    ),
    14: Purpose(
        "Sales and engagement by loyalty segment",
        "compare events, sales cents and mean points by loyalty band, A to Z.",
        "loyalty, " + ENGAGED,
        group="loyalty",
        order="loyalty",
    ),
    15: Purpose(
        "Average churn risk across lifecycle stages",
        "give events and mean churn risk in percent by lifecycle stage. "
        "Rank highest risk first, then by stage.",
        "stage, " + COUNT + ", AVG(risk_pct) AS mean_risk",
        "risk_pct >= 0",
        group="stage",
        order="mean_risk DESC, stage",
    ),
    16: Purpose(
        "Experiment inventory",
        "list distinct active trial names in alphabetical order.",
        "DISTINCT trial",
        order="trial",
        start=HOUR,
    ),
    17: Purpose(
        "Device ranking with average latency",
        "show the five busiest device models, event counts and mean duration "
        "in ms. Rank by count descending then model.",
        "device, " + COUNT + ", AVG(duration_ms) AS mean_ms",
        group="device",
        order="events DESC, device",
        top=5,
    ),
    18: Purpose(
        "Industry performance for variant B",
        "list events and sales cents by industry for arm B, sorted by industry.",
        "industry, " + SALES,
        "variant = 'B'",
        "industry",
        "industry",
    ),
    19: Purpose(
        "Activity types per platform",
        "count events by action name then platform, sorted by both.",
        "action_name, platform, " + COUNT,
        group="action_name, platform",
        order="action_name, platform",
        start=HOUR,
    ),
    20: Purpose(
        "Acquisition performance and merchandise units",
        "show events, sales cents and items by acquisition channel, A to Z.",
        "channel, " + SALES + ", SUM(items) AS units",
        group="channel",
        order="channel",
        start=HOUR,
    ),
    21: Purpose(
        "Per-platform minute buckets for traffic and sales",
        "give event count and sales cents per minute and platform. Sort by "
        "minute start in UTC epoch ms, then platform.",
        "minute_ms, platform, " + SALES,
        group="minute_ms, platform",
        order="minute_ms, platform",
        start=FIVE,
    ),
    22: Purpose(
        "Platform duration percentiles and sample sizes",
        "give p50, p95 and p99 of event duration in ms and count by platform, "
        "sorted by platform.",
        "platform, "
        + ", ".join(
            f"PERCENTILETDIGEST(duration_ms, {p}, 100) AS p{p}" for p in (50, 95, 99)
        )
        + ", "
        + COUNT,
        group="platform",
        order="platform",
        start=HOUR,
    ),
    23: Purpose(
        "Full details of the event numbered 601",
        "for event 601, return its id, session, user, account, action, path, "
        "sales cents, raw event and profile JSON, and UTC epoch ms.",
        "event_id, session_id, user_id, account_id, action_name, page_path, "
        "sale_cents, properties, profile, event_ms",
        "event_id = 601",
        order="event_id",
    ),
    24: Purpose(
        "Timeline of session 151",
        "reconstruct session 151 in time then id order. Give event id, action, "
        "path, duration ms, scroll percent, sales cents and UTC epoch ms.",
        "event_id, action_name, page_path, duration_ms, scroll_pct, "
        "sale_cents, event_ms",
        "session_id = 151",
        order="event_ms, event_id",
    ),
    25: Purpose(
        "Last-event gap to midnight UTC on 9 November 2026",
        "how many milliseconds separate the last event from the window end?",
        f"{ms(END)} - MAX(event_ms) AS lag_ms",
        order="lag_ms",
    ),
    26: Purpose(
        "Activity, sales, basket size, latency and points",
        "give total events, sales cents, items, mean duration ms and mean points.",
        SALES + ", SUM(items) AS units, AVG(duration_ms) AS mean_ms, "
        "AVG(points) AS mean_points",
    ),
    27: Purpose(
        "Distinct visitors and sessions",
        "how many distinct users and distinct sessions were active?",
        "COUNT(DISTINCT user_id) AS users, COUNT(DISTINCT session_id) AS sessions",
        "user_id > 0 AND session_id > 0",
        order="users",
        start=HOUR,
    ),
    28: Purpose(
        "Busiest accounts with their sales totals",
        "give the top five accounts by event count with sales cents. "
        "Break ties by account id.",
        "account_id, " + SALES,
        group="account_id",
        order="events DESC, account_id",
        top=5,
        start=HOUR,
    ),
    29: Purpose(
        "Highest value transactions",
        "list the top five sales by cents, then event id. Include event, user, "
        "account, path, cents and duration ms.",
        DETAIL + ", sale_cents, duration_ms",
        order="sale_cents DESC, event_id",
        top=5,
        start=FIVE,
    ),
    30: Purpose(
        "Account 3 activity and performance by action",
        "for account 3 give events, sales cents and mean points by action, A to Z.",
        "action_name, " + ENGAGED,
        "account_id = 3",
        "action_name",
        "action_name",
    ),
    31: Purpose(
        "Plum trial plan breakdown for account 3",
        "for account 3 in the plum trial, give events and sales cents by plan "
        "in alphabetical order.",
        "plan_name, " + SALES,
        "account_id = 3 AND trial = 'plum'",
        "plan_name",
        "plan_name",
    ),
}
