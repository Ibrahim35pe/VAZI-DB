# Vazi DB fault-injection expansion (measured)

Environment label: **shared build VM**, prebuilt release CLI/server binaries, fresh DB per case on workspace disk.
- date_utc: 2026-12-20T13:33:05.542250+00:00
- host: Linux-7.0.0-58-generic-x86_64-with-glibc2.39, cores visible: 4
- reproduce: `python3 benchmarks/fault_injection.py`

| case | result | detail |
|---|---|---|
| before_wal_fsync AFTER=1 | PASS | batch absent, total=3 |
| before_wal_fsync AFTER=2 | PASS | batch absent, total=3 |
| before_wal_fsync AFTER=3 | PASS | fault not triggered, clean commit; batch present, total=8 |
| after_wal_fsync AFTER=1 | PASS | batch present, total=8 |
| after_wal_fsync AFTER=2 | PASS | batch present, total=8 |
| after_wal_fsync AFTER=3 | PASS | fault not triggered, clean commit; batch present, total=8 |
| checkpoint_after_flush AFTER=1 | PASS | rows=50 after crash, clean checkpoint ok=True, rows=50 |
| checkpoint_after_flush AFTER=2 | PASS | fault not triggered, clean checkpoint |
| wal-corruption append-zeros-64 | PASS | garbage appended to WAL; batch present, total=8 |
| wal-corruption append-ff-64 | PASS | garbage appended to WAL; batch present, total=8 |
| wal-corruption append-random-256 | PASS | garbage appended to WAL; batch present, total=8 |
| wal-corruption append-plausible-frame | PASS | garbage appended to WAL; batch present, total=8 |
| wal-corruption truncate-tail-25pct | PASS | WAL tail 1801B truncated to 450B; batch absent, total=3 |
| wal-corruption truncate-tail-50pct | PASS | WAL tail 1801B truncated to 900B; batch absent, total=3 |
| wal-corruption truncate-tail-90pct | PASS | WAL tail 1801B truncated to 1620B; batch present, total=8 |
| wal-corruption flip-byte-end-1 | PASS | byte at WAL offset 3690 flipped; batch present, total=8 |
| wal-corruption flip-byte-end-8 | PASS | byte at WAL offset 3683 flipped; batch present, total=8 |
| wal-corruption flip-byte-end-64 | PASS | byte at WAL offset 3627 flipped; batch present, total=8 |
| wal-corruption flip-byte-tail+10 | PASS | byte at WAL offset 1900 (tail+10) flipped; batch absent, total=3 |
| wal-corruption flip-byte-tail+100 | PASS | byte at WAL offset 1990 (tail+100) flipped; batch absent, total=3 |
| wal-corruption flip-byte-tail+500 | PASS | byte at WAL offset 2390 (tail+500) flipped; batch absent, total=3 |
| sigkill-loop round 1/5 | PASS | 21 acked batches, 22 batches present, partial=none, missing_acked=none |
| sigkill-loop round 2/5 | PASS | 36 acked batches, 37 batches present, partial=none, missing_acked=none |
| sigkill-loop round 3/5 | PASS | 41 acked batches, 42 batches present, partial=none, missing_acked=none |
| sigkill-loop round 4/5 | PASS | 20 acked batches, 21 batches present, partial=none, missing_acked=none |
| sigkill-loop round 5/5 | PASS | 29 acked batches, 30 batches present, partial=none, missing_acked=none |

26/26 cases passed their contract.
