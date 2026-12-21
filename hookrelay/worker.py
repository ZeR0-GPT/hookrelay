import argparse
import logging
import random
import time
from contextlib import closing

import httpx

from hookrelay import store

log = logging.getLogger(__name__)

MAX_ATTEMPTS = 8


def backoff(attempts):
    # 10s, 20s, 40s... capped at an hour. Jitter keeps retries from one outage
    # from all hitting the destination at the same moment.
    return min(10 * 2 ** (attempts - 1), 3600) * random.uniform(0.8, 1.2)


def run_once(db, client, limit=20):
    jobs = store.claim(db, limit)
    for job in jobs:
        event = store.get_event(db, job["event_id"])
        attempt = job["attempts"] + 1
        headers = {
            "content-type": event["content_type"] or "application/octet-stream",
            "x-hookrelay-event": str(event["id"]),
            "x-hookrelay-attempt": str(attempt),
        }
        try:
            client.post(job["url"], content=event["body"], headers=headers).raise_for_status()
        except httpx.HTTPError as e:
            retry_at = time.time() + backoff(attempt) if attempt < MAX_ATTEMPTS else None
            store.mark_failed(db, job["id"], str(e), retry_at)
            log.warning(
                "delivery %d to %s failed (attempt %d): %s", job["id"], job["url"], attempt, e
            )
        else:
            store.mark_delivered(db, job["id"])
    return len(jobs)


def main():
    p = argparse.ArgumentParser(description="Deliver queued webhook events.")
    p.add_argument("--db", default="hookrelay.db")
    p.add_argument("--interval", type=float, default=1.0, help="seconds to sleep when idle")
    args = p.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    store.init(args.db)
    with closing(store.connect(args.db)) as db, httpx.Client(timeout=10) as client:
        log.info("worker started")
        while True:
            if not run_once(db, client):
                time.sleep(args.interval)


if __name__ == "__main__":
    main()
