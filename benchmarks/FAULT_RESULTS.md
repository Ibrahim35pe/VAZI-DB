# Vazi DB fault-injection expansion (measured)

Environment label: **shared build VM**, prebuilt release CLI/server binaries, fresh DB per case on workspace disk.
- date_utc: 2026-12-20T14:15:30.600166+00:00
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
| wal-corruption truncate-tail-25pct | PASS | WAL tail 1418B truncated to 354B; batch absent, total=3 |
| wal-corruption truncate-tail-50pct | PASS | WAL tail 1421B truncated to 710B; batch absent, total=3 |
| wal-corruption truncate-tail-90pct | PASS | WAL tail 1418B truncated to 1276B; batch present, total=8 |
| wal-corruption flip-byte-end-1 | PASS | byte at WAL offset 2989 flipped; batch present, total=8 |
| wal-corruption flip-byte-end-8 | PASS | byte at WAL offset 2984 flipped; batch present, total=8 |
| wal-corruption flip-byte-end-64 | PASS | byte at WAL offset 2932 flipped; batch present, total=8 |
| wal-corruption flip-byte-tail+10 | PASS | byte at WAL offset 1584 (tail+10) flipped; batch absent, total=3 |
| wal-corruption flip-byte-tail+100 | PASS | byte at WAL offset 1674 (tail+100) flipped; batch absent, total=3 |
| wal-corruption flip-byte-tail+500 | PASS | byte at WAL offset 2074 (tail+500) flipped; batch absent, total=3 |
| sigkill-loop round 1/5 | PASS | 12 acked batches, 13 batches present, partial=none, missing_acked=none |
| sigkill-loop round 2/5 | PASS | 5 acked batches, 6 batches present, partial=none, missing_acked=none |
| sigkill-loop round 3/5 | PASS | 11 acked batches, 12 batches present, partial=none, missing_acked=none |
| sigkill-loop round 4/5 | PASS | 6 acked batches, 7 batches present, partial=none, missing_acked=none |
| sigkill-loop round 5/5 | PASS | 8 acked batches, 9 batches present, partial=none, missing_acked=none |
| kill-during-checkpoint round 1/3 | PASS | SIGKILLed mid-checkpoint (rc=-9); rows=4500/4500, clean checkpoint ok=True |
| kill-during-checkpoint round 2/3 | PASS | SIGKILLed mid-checkpoint (rc=-9); rows=5000/5000, clean checkpoint ok=True |
| kill-during-checkpoint round 3/3 | PASS | SIGKILLed mid-checkpoint (rc=-9); rows=5500/5500, clean checkpoint ok=True |
| kill-during-vacuum round 1/2 | PASS | SIGKILLed mid-vacuum (rc=-9); rows=4000/4000, sum(grp)=22000, clean vacuum ok=True |
| kill-during-vacuum round 2/2 | PASS | vacuum finished before kill (rc=0); rows=4000/4000, sum(grp)=26000, clean vacuum ok=True |
| kill-during-migration round 1/2 | PASS | SIGKILLed mid-stage/backfill (rc=-9); rows=4000/4000, exactly-once transformed=4000/4000 |
| kill-during-migration round 2/2 | PASS | SIGKILLed mid-stage/backfill (rc=-9); rows=4000/4000, exactly-once transformed=4000/4000 |
| disk-full batch insert (RLIMIT_FSIZE) | PASS | insert failed loudly (rc!=0: True, error mentions file size: True); base intact=True, rows after=401 (batch absent-or-whole), writable after=True |
| disk-full checkpoint (RLIMIT_FSIZE) | PASS | checkpoint under limit ok=False (either outcome is acceptable if data survives); rows=3000/3000, clean checkpoint ok=True, rows after=3000 |
| disk-full tiny limit single row (RLIMIT_FSIZE) | PASS | tiny-limit insert ok=False; committed rows=100/100 (unacked row absent), writable after=True |
| clock-skew TTL sweep (data-level simulation) | PASS | sweep1 ok=True rows 4->2 (expired deleted, future kept=2/2); sweep2 idempotent rows=2; writable after=True; note: OS clock not controlled (no libfaketime), skew simulated via expiry values |

37/37 cases passed their contract.

## Disk-full finding — fixed (wave 2, workstream G)

The previously failing `disk-full batch insert (RLIMIT_FSIZE)` case
(36/37, data file left at exactly the 300000-byte limit, database
refusing to open with VAZI-2003) is fixed and the full run above is
37/37. Root cause: page/WAL writes were bare `write_all` calls, so
hitting the limit tore the trailing page (and could tear an
in-place page or leave torn WAL bytes mid-file). Fix, in
`vazi-storage` + `vazi-wal`: all-or-nothing page writes
(reserve-before-extend via fallocate/set_len, truncate-back on
extending failure, previous-image restore on in-place failure),
all-or-nothing WAL frame appends (truncate back to the last good
offset), clean `disk full: ...` errors, committed-but-unapplied
ops deferred and retried after space is freed (checkpoint never
truncates the WAL over them), and open-time recovery that
truncates a torn trailing partial page only after every complete
page CRC-verifies (AEAD too when encrypted), with WAL replay
restoring committed work. Corrupt complete pages still refuse the
open with the file untouched. In the batch-insert case the insert
now fails loudly with a disk-full error, the base row is intact,
the batch replays whole from the WAL (401 rows), and the database
is writable after the limit is raised.
