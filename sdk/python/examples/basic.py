"""vazi-python example. Start a server first:
  VAZI_ADMIN_PASSWORD=... vazi server start --data-dir /tmp/vazi-demo --detach
Then: VAZI_PASSWORD=... python3 sdk/python/examples/basic.py
"""

import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from vazi import ConnectOptions, VaziClient, Money  # noqa: E402


def main():
    client = VaziClient.connect(
        ConnectOptions(
            port=int(os.environ.get("VAZI_PORT", "7654")),
            username="admin",
            password=os.environ["VAZI_PASSWORD"],
        )
    )
    print(
        f"connected database={client.database} "
        f"revision={client.pinned_revision} role={client.role}"
    )
    client.query(
        "CREATE TABLE IF NOT EXISTS users "
        "(id BIGINT PRIMARY KEY, name TEXT, balance MONEY(USD))"
    )
    client.transaction(
        lambda tx: tx.query(
            "INSERT INTO users VALUES (?, ?, ?)", [1, "Ibrahim", Money(1050, "USD")]
        )
    )
    result = client.query("SELECT id, name, balance FROM users ORDER BY id")
    for row in result.rows:
        print(row)
    client.ping()
    client.close()


if __name__ == "__main__":
    main()
