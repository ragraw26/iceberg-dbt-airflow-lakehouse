"""Deterministic synthetic data for a fictional streaming subscription service.

The simulator walks forward one day at a time from START, so the output for any
date is identical no matter how far ahead you simulate. Each record carries an
``ingest_date``: the day it lands in the raw zone. Most records land the same day,
but the feed is deliberately messy, the way real feeds are:

* ~6% of viewing events arrive 1-2 days late
* ~1% of viewing events are re-sent the next day (same event_id)
* customer profiles change over time (country moves, marketing opt-in toggles),
  delivered as a CDC-style log of full rows
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta

START = date(2025, 1, 1)
SEED = 42

PLANS = ["ads", "basic", "standard", "premium"]
PLAN_WEIGHTS = [0.25, 0.25, 0.35, 0.15]
COUNTRIES = ["US", "CA", "GB", "IN", "DE", "BR", "AU"]
COUNTRY_WEIGHTS = [0.40, 0.08, 0.12, 0.18, 0.08, 0.09, 0.05]
CHANNELS = ["organic", "paid_search", "social", "referral", "partner"]
DEVICES = ["tv", "mobile", "web", "tablet"]
N_TITLES = 400


@dataclass
class Customer:
    customer_id: str
    signup_day: date
    country: str
    channel: str
    email_opt_in: bool
    plan: str | None = None
    billing_day: int = 1
    changes: int = 0


@dataclass
class Batches:
    customers: list[dict] = field(default_factory=list)
    subscription_events: list[dict] = field(default_factory=list)
    payments: list[dict] = field(default_factory=list)
    viewing_events: list[dict] = field(default_factory=list)

    def tables(self) -> dict[str, list[dict]]:
        return {
            "customers": self.customers,
            "subscription_events": self.subscription_events,
            "payments": self.payments,
            "viewing_events": self.viewing_events,
        }


PLAN_PRICE = {"ads": 6.99, "basic": 9.99, "standard": 15.49, "premium": 22.99}


def _ts(day: date, rng: random.Random) -> datetime:
    return datetime.combine(day, datetime.min.time()) + timedelta(seconds=rng.randrange(86_400))


def simulate(until: date, seed: int = SEED) -> Batches:
    """Simulate every day from START through ``until`` (inclusive)."""
    if until < START:
        raise ValueError(f"until must be on or after {START}")

    rng = random.Random(seed)
    out = Batches()
    customers: list[Customer] = []
    seq = {"sub": 0, "pay": 0, "view": 0}

    def next_id(kind: str, prefix: str) -> str:
        seq[kind] += 1
        return f"{prefix}{seq[kind]:09d}"

    def emit_customer(c: Customer, day: date, ts: datetime) -> None:
        out.customers.append(
            {
                "customer_id": c.customer_id,
                "country": c.country,
                "acquisition_channel": c.channel,
                "email_opt_in": c.email_opt_in,
                "signup_date": c.signup_day,
                "updated_at": ts,
                "ingest_date": day,
            }
        )

    def emit_sub(c: Customer, day: date, event_type: str, plan: str | None) -> None:
        out.subscription_events.append(
            {
                "event_id": next_id("sub", "se_"),
                "customer_id": c.customer_id,
                "event_type": event_type,
                "plan_id": plan,
                "event_ts": _ts(day, rng),
                "ingest_date": day,
            }
        )

    day = START
    while day <= until:
        # 1. New signups. Volume grows slowly with a weekend bump.
        base = 14 + (day - START).days * 0.03 + (5 if day.weekday() >= 5 else 0)
        for _ in range(max(0, int(rng.gauss(base, 3)))):
            c = Customer(
                customer_id=f"c_{len(customers) + 1:07d}",
                signup_day=day,
                country=rng.choices(COUNTRIES, COUNTRY_WEIGHTS)[0],
                channel=rng.choice(CHANNELS),
                email_opt_in=rng.random() < 0.55,
                billing_day=min(day.day, 28),
            )
            customers.append(c)
            emit_customer(c, day, _ts(day, rng))
            c.plan = rng.choices(PLANS, PLAN_WEIGHTS)[0]
            emit_sub(c, day, "start", c.plan)

        for c in customers:
            if c.signup_day == day:
                continue

            # 2. Subscription lifecycle.
            r = rng.random()
            if c.plan is None:
                if r < 0.004:
                    c.plan = rng.choices(PLANS, PLAN_WEIGHTS)[0]
                    emit_sub(c, day, "reactivate", c.plan)
            elif r < 0.0035:
                c.plan = None
                emit_sub(c, day, "cancel", None)
            elif r < 0.0060 and c.plan != "premium":
                c.plan = PLANS[PLANS.index(c.plan) + 1]
                emit_sub(c, day, "upgrade", c.plan)
            elif r < 0.0075 and c.plan != "ads":
                c.plan = PLANS[PLANS.index(c.plan) - 1]
                emit_sub(c, day, "downgrade", c.plan)

            # 3. Monthly billing on the customer's billing day.
            if c.plan is not None and day.day == c.billing_day:
                status = "succeeded" if rng.random() < 0.96 else "failed"
                out.payments.append(
                    {
                        "payment_id": next_id("pay", "pm_"),
                        "customer_id": c.customer_id,
                        "amount": PLAN_PRICE[c.plan],
                        "currency": "USD",
                        "status": status,
                        "paid_at": _ts(day, rng),
                        "ingest_date": day,
                    }
                )

            # 4. Profile changes (CDC log of full rows).
            if rng.random() < 0.0012:
                if rng.random() < 0.5:
                    c.country = rng.choices(COUNTRIES, COUNTRY_WEIGHTS)[0]
                else:
                    c.email_opt_in = not c.email_opt_in
                emit_customer(c, day, _ts(day, rng))

        # 5. Viewing activity for active subscribers, with late and duplicate events.
        for c in customers:
            if c.plan is None:
                continue
            for _ in range(rng.choices([0, 1, 2, 3, 4], [0.35, 0.30, 0.20, 0.10, 0.05])[0]):
                event = {
                    "event_id": next_id("view", "ve_"),
                    "customer_id": c.customer_id,
                    "title_id": f"t_{rng.randrange(1, N_TITLES):04d}",
                    "device": rng.choice(DEVICES),
                    "event_ts": _ts(day, rng),
                    "watch_seconds": int(min(14_400, rng.expovariate(1 / 2_400)) + 30),
                }
                lag = rng.choices([0, 1, 2], [0.94, 0.045, 0.015])[0]
                out.viewing_events.append({**event, "ingest_date": day + timedelta(days=lag)})
                if rng.random() < 0.01:
                    out.viewing_events.append({**event, "ingest_date": day + timedelta(days=lag + 1)})

        day += timedelta(days=1)

    # Drop anything scheduled to land after the simulation window.
    for rows in out.tables().values():
        rows[:] = [r for r in rows if r["ingest_date"] <= until]
    return out
