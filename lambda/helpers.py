from datetime import datetime, timezone
from decimal import Decimal


def to_dt(iso_text):
    return datetime.strptime(iso_text, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)


def minutes_between(start_iso, end_iso):
    return (to_dt(end_iso) - to_dt(start_iso)).total_seconds() / 60.0


def dec(value):
    return Decimal(str(round(float(value), 2)))


def now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def detection_latency_seconds(event):
    sent_at = event.get("sent_at")
    if not sent_at:
        return None
    sent = datetime.strptime(sent_at, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=timezone.utc)
    return round((datetime.now(timezone.utc) - sent).total_seconds(), 3)