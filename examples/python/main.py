"""VAZI Python example (Phase C): connection pool, query builder,
and the WebSocket change feed against a live server.

  VAZI_PASSWORD=… VAZI_TOKEN=… python3 main.py
"""
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "sdk" / "python"))

from vazi import ChangeFeedClient, ConnectOptions, Pool, insert_into, select  # noqa: E402


def main():
    pool = Pool(
        ConnectOptions(
            host=os.environ.get("VAZI_HOST", "127.0.0.1"),
            port=int(os.environ.get("VAZI_PORT", "7654")),
            username=os.environ.get("VAZI_USER", "admin"),
            password=os.environ.get("VAZI_PASSWORD", ""),
        ),
        max_size=4,
    )
    with pool.acquire() as conn:
        conn.query(
            "CREATE TABLE IF NOT EXISTS example_items "
            "(id BIGINT PRIMARY KEY, label TEXT, pts BIGINT)")
        conn.query("DELETE FROM example_items")
        insert_into("example_items").columns("id", "label", "pts") \
            .values(1, "alpha", 10).execute(conn)
        insert_into("example_items").columns("id", "label", "pts") \
            .values(2, "beta", 20).execute(conn)
        result = select("example_items").columns("id", "label", "pts") \
            .where("pts", ">=", 10).order_by("id").execute(conn)
        print("rows:", result.rows)
    print("pool stats:", pool.stats())
    pool.close()

    token = os.environ.get("VAZI_TOKEN")
    if token:
        feed = ChangeFeedClient.connect(
            os.environ.get("VAZI_HOST", "127.0.0.1"),
            int(os.environ.get("VAZI_HTTP_PORT", "7655")),
            token,
        )
        feed.subscribe_changes(table="example_items", since=0)
        event = feed.next_event(timeout=5)
        print("change event:", event.op, event.table, "seq", event.seq)
        feed.close()
    print("example ok")


if __name__ == "__main__":
    main()
