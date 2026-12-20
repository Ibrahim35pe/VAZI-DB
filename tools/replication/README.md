# vazi-replicate

Async WAL-shipping standby + manual failover for Vazi DB, built only
on existing backup/incremental/restore surfaces. Full documentation,
consistency model, and honest limits: [docs/REPLICATION.md](../../docs/REPLICATION.md).

```bash
python3 tools/replication/vazi-replicate.py --help
python3 tests/replication/test_replication.py
```
