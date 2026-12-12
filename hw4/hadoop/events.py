import datetime as dt
import re

TYPES = ("view", "click", "add_to_cart", "purchase", "refund")
AMOUNT = re.compile(r"([0-9]{1,10})\.([0-9]{2})\Z")
TIMESTAMP = re.compile(r"2026-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z\Z")


def parse_event(line):
    fields = line.rstrip("\r\n").split(",")
    if len(fields) != 5:
        raise ValueError("expected five fields")

    event_id, user_id, kind, produced_at, amount = fields

    if not event_id.isascii() or not event_id.isdigit() or int(event_id) < 1:
        raise ValueError("bad event id")
    if not user_id.isascii() or not user_id.isdigit() or not 1 <= int(user_id) <= 100_000:
        raise ValueError("bad user id")
    if kind not in TYPES or not TIMESTAMP.fullmatch(produced_at):
        raise ValueError("bad type or timestamp")

    dt.datetime.fromisoformat(produced_at[:-1])
    match = AMOUNT.fullmatch(amount)

    if match is None:
        raise ValueError("bad amount")

    cents = int(match[1]) * 100 + int(match[2])
    return kind, cents
