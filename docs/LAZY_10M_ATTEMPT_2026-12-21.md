# محاولة تحميل 10 ملايين صف بعد النسخ الكسولة — 2026-12-21 (إعادة)

> الخلاصة بصدق: **لم يكتمل تحميل 10M**. توقفت المحاولة عمدًا بحارس
> RSS عند **848,000 صف** لأن الذاكرة المتاحة فعليًا على هذه الـVM
> وقت التشغيل كانت نحو 0.55GiB فقط (Balloon يحجز أغلب الـ8GiB).
> نقطة التوقف حدٌّ فرضه الحارس وموارد الـVM، وليست سقفًا مقاسًا
> للمحرك. لا توجد أرقام 10M مقاسة في هذه المحاولة المحلية، وأي
> رقم لـ10M في أقسامها تقدير موسوم بوضوح. (لاحقًا في اليوم نفسه
> أكمل تشغيل GitHub Actions #3 تحميل 10M كاملة ثم قُتل قبل
> التحقق — التفاصيل في آخر المستند.)

## الإعداد

- الكود: HEAD `3d3a43c` (يشمل النسخ الكسولة `09d9179`)، أُعيد بناء
  الأداة من المصدر الحالي قبل التشغيل:
  `cargo build --release -j 1 -p vazi-sql --example perf_suite`
  (نجح في 4.62s).
- الأداة: `perf_suite` (لا `lazy_load_probe`) لأن حارسها الداخلي
  `VAZI_PERF_RSS_LIMIT_KB` يُفحص بعد كل دفعة 1000 صف فيعطي عدد
  صفوف دقيقًا عند الإيقاف، بينما `lazy_load_probe` يفحص كل
  500,000 صف. نفس شكل جدول `items` ودفعات 1000 في الأداتين.
  المحاولة توقفت أثناء مرحلة التحميل، فلم تُشغَّل أعباء التحليل
  ولا إعادة الفتح في المجموعة الكاملة.
- الأمر:
  `VAZI_PERF_RSS_LIMIT_KB=450000 ./target/release/examples/perf_suite --rows 10000000 --dir ~/workspace/vazi-lazy-10m-retry-2026-12-21`
- حارس خارجي إضافي (عينة كل ثانية): إيقاف قسري لو تجاوز RSS
  ‏500,000kB أو هبط `MemAvailable` تحت 102,400kB أو تجاوز الزمن
  1800s. **لم يُفعَّل أيٌّ منها**؛ الإيقاف كان بالحارس الداخلي.
- حد الحارس الداخلي 450,000kB اختير من الذاكرة المتاحة المقاسة
  قبل البدء (أدناه) بهامش أمان، لا من قدرة المحرك.

## الموارد المقاسة قبل البدء (2026-12-21 10:54 UTC)

| | مقاس |
|---|---|
| MemTotal | 8,189,760 kB |
| Balloon (محجوز للمضيف) | 6,277,388 kB |
| MemAvailable عند البدء | 557,852 kB (تراوح 318–642MiB في الدقائق قبلها) |
| SwapFree | 624,580 kB |
| القرص الحر (`~/workspace`) | 113GiB من 150GiB |
| load average | 0.16 / 0.13 / 0.21 |

## النتيجة المقاسة

- **توقف**: `{"kind":"aborted","reason":"rss_limit","rows_loaded":848000,"rss_kb":450652}`
  (رمز خروج 3 من الأداة نفسها).
- الصفوف المحمّلة: **848,000 / 10,000,000** (8.48%).
- الزمن حتى الإيقاف: **162.2s** ⇒ معدل تحميل تقريبي
  **≈5,228 صف/s** (يشمل الفتح وإنشاء الجدول؛ تقريبي لا قياس
  معزول لمرحلة التحميل وحدها).
- RSS عند الإيقاف (مُبلَّغ من الأداة): **450,652 kB ‏(≈440MiB)**.
  ذروة العينات الخارجية (كل ثانية): 448,244 kB؛ العينة الأخيرة
  فاتها الرقم النهائي بين عينتين، فرقم الأداة هو المعتمد.
- أدنى `MemAvailable` أثناء التشغيل (عينات كل ثانية):
  168,912 kB — لم تُخنق الـVM ولم يُفعَّل الحارس الخارجي.
  بعد الخروج عاد المتاح إلى ~697MiB.
- القرص عند الإيقاف: **608,174,375 بايت ‏(580.0MiB)** في
  `~/workspace/vazi-lazy-10m-retry-2026-12-21`
  (`data.vazi` ‏351MiB + `wal.log` ‏230MiB + ملفات صغيرة).
  هذا حجم لحظة إيقاف بلا checkpoint/إغلاق نظيف، لا حجم قاعدة
  مكتملة ومُغلقة.

نقاط RSS المقاسة أثناء التحميل (من الأداة):

| صفوف | RSS (kB) |
|---|---|
| 100,000 | 142,208 |
| 200,000 | 173,600 |
| 300,000 | 234,540 |
| 400,000 | 286,540 |
| 500,000 | 341,844 |
| 600,000 | 361,524 |
| 700,000 | 399,924 |
| 800,000 | 448,152 |
| 848,000 (إيقاف) | 450,652 |

الميل المقاس بين 100k و848k: **≈0.41KiB/صف** (متعرج بين
النقاط: 0.05–0.61KiB/صف، تخصيصات دفعية). متسق مع قياس
`docs/LAZY_VERSIONS_DESIGN.md` السابق (540MiB عند 1M).

## تقديرات (ليست قياسات)

- **تقدير** RSS عند 10M بتمديد الميل المقاس 0.41KiB/صف من نقطة
  100k: ≈4.2M kB ‏(≈4.0GiB). تقدير خطي فقط؛ الميل قد يتغير مع
  الحجم، ولم يُقَس أي شيء فوق 848k في هذه المحاولة.
- **تقدير** قرص عند 10M بتمديد 717 بايت/صف المقاسة عند
  الإيقاف: ≈6.7GiB، ويشمل WAL غير مُcheckpointed فهو حد أعلى
  تقريبي لا حجمًا نهائيًا.
- بناءً على التقديرين: إكمال 10M يحتاج VM بذاكرة متاحة فعليًا
  فوق ~4.5GiB على الأقل (RSS تقديري + هامش)، وهي غير متوفرة
  هنا وقت المحاولة (~0.55GiB متاحة). إعادة المحاولة بالأمر
  نفسه مع رفع `VAZI_PERF_RSS_LIMIT_KB` بما يناسب المتاح فعليًا
  عندها.

## ملفات الأدلة

سجلات التشغيل الخام (stdout/stderr، عينات RSS/MemAvailable كل
ثانية CSV، فحص ما قبل التشغيل، سكربت الحارس الخارجي) في
`~/workspace/vazi-10m-attempt-2026-12-21/` على جهاز البناء،
وبيانات المحاولة المتوقفة في
`~/workspace/vazi-lazy-10m-retry-2026-12-21/` (580MiB، قابلة
للحذف؛ لا تُستخدم كقاعدة مكتملة).

## GitHub Actions runs #1/#2 (2026-12-21)
- Run #1 (50788215672): Load rows 27m08s, exit 143 (SIGTERM), no artifact.
- Run #2 (50795927132, checkpoint fix in probe, old workflow):
  Load rows 18m49s, exit 143 (SIGTERM), no artifact.
- Same external termination both times; not RSS guard (exit 3),
  not panic (101), not timeout (240 min). Cause not proven from
  public annotations; consistent with runner reclaim under
  disk/memory pressure. Local measure: 1M rows = 459 MiB on disk,
  RSS 727 MiB after load; 200k with --batch 5000
  --checkpoint-every 100000 completed, 91 MiB disk.
- Next attempt: free runner disk, live monitor, larger batch,
  checkpoint every 100k (workflow in vazi-bench10m-fix2).

## GitHub Actions run #3 (2026-12-21) — load completed, run failed

- The load itself **completed all 10,000,000 / 10,000,000 rows**
  (from Ibrahim's screenshot of the probe progress line):
  RSS **7,129,920 kB** (≈6.8 GiB), disk **4,725 MiB**, elapsed
  **5,256.2s** (≈87.6 min, ≈1,903 rows/s) at the 10M mark.
  These supersede the linear estimates above (RSS ≈4.0 GiB /
  disk ≈6.7 GiB): measured RSS per row at 10M is higher than the
  100k–848k local slope suggested, and measured disk is lower
  (periodic checkpoints truncate the WAL).
- The process was then **killed with exit 143 (SIGTERM) after the
  load finished**, during the final checkpoint / close /
  reopen + `SELECT COUNT(*)` phase inside the same process.
- So **verification never completed**: no reopen time and no
  COUNT result were ever printed, and the run **officially
  failed**. "10M rows loaded" is proven by the progress line;
  "10M rows reopen and count correctly" is not proven by this run.
- Cause of the SIGTERM is not proven from the available evidence
  (same external termination as runs #1/#2; not the RSS guard,
  exit 3, and not a panic, exit 101).
- Fix applied locally after this run (not yet pushed):
  `lazy_load_probe` gained `--mode load|verify|all` (default
  `all`). `load` loads, does a final checkpoint, prints
  `lazy_load_probe_load` JSON and exits without reopening;
  `verify` opens the existing database in a separate process
  (no delete) and prints `lazy_load_probe_verify` JSON. A killed
  verify step can no longer lose the load result. The same change
  fixed `count_rows`, which previously reported `rows.len()`
  (always 1 for `COUNT(*)`) instead of the actual count value.
- Local split-mode test (release build, this VM, 2026-12-21,
  two separate processes, `--batch 5000 --checkpoint-every 100000`,
  dir `/tmp/vazi-lazy-probe-200k-2026-12-21`):
  - `load` 200,000 rows: `load_secs` **169.237**,
    **1,181.8 rows/s**, RSS **290,348 kB**, disk **90 MiB**
    after the final checkpoint (111 MiB on the last progress
    line, before that checkpoint truncated the WAL). Exit 0.
    The VM was memory-tight during this run, so the rate is a
    local lower bound, not a benchmark claim.
  - `verify` (separate process, no delete): `count_rows`
    **200,000** (the real COUNT value, not 1), `open_secs`
    **2.372**, `reopen_secs` (open + COUNT) **3.266**, RSS
    **328,208 kB**, disk **90 MiB**. Exit 0.
  - Default `all` mode spot-checked at 2,000 rows:
    `count_rows` **2,000**, load 0.231s, reopen+count 0.012s.

## GitHub Actions run #4 (2026-12-21, split load/verify)

- Load step **completed**: 10,000,000 rows in **1h33m56s**
  (job screenshot from Ibrahim; at 9,000,000 rows RSS was
  6,537,604 kB, disk 4,249 MiB, elapsed 4,957.5s).
- The run then entered **Verify reopen and COUNT (separate
  process)** and Ibrahim reported it **failed** inside that step
  (~2 minutes in). At diagnosis time the public annotations /
  artifacts could not be read (GitHub API rate limit on this VM;
  the public run page still showed a stale "In progress" crawl),
  so the exact exit code is **not confirmed** — 143 (runner
  SIGTERM, as in runs #1–#3) is consistent but not proven.
- Root cause found in code, independent of the exit code:
  `SELECT COUNT(*) FROM items` took the general scan path, which
  materialises **every record** plus a context row per row
  (`engine.scan` → `fetch_owned` → `materialize`), on top of the
  reopen metadata (storage record index + MVCC chains + PK index
  tree, all RAM-resident). Measured locally on a 101,200-row
  database (release probe, `--mode verify`): before the fix RSS
  after verify was **277,912 kB** vs **150,712 kB** right after
  open — the COUNT alone added ~127 MB at 101k rows
  (~1.25 KiB/row, i.e. a ~12 GiB spike extrapolated to 10M,
  labelled extrapolation, not a 10M measurement). On a ~16 GiB
  runner already holding several GiB of reopen metadata, that
  spike is sufficient to get the process killed.
- Fix applied locally after this run (not yet pushed):
  1. Bare `SELECT COUNT(*) FROM t` (single real table, no
     filter/join/group/order/limit/locking/time-travel; RLS and
     WHERE predicates keep the general path via `plan.pushed`)
     is answered from MVCC version metadata
     (`MvccEngine::count_visible`: snapshot + own-writes overlay,
     serializable read-set recording, compat read gate) fetching
     **no row payloads**.
  2. Reopen builds version chains inline (`Chain::One`) instead
     of a `Vec` per row converted afterwards (10M simultaneous
     heap allocations removed from the open path).
  3. The probe prints RSS right after open and after COUNT, and
     the workflow verify step gained the same live monitor +
     peak-RSS sampling the load step has, so a verify kill
     leaves evidence.
- Local verification of the fix (release, same 101,200-row DB):
  verify RSS **151,876 kB** (COUNT adds ~1 MB), reopen+COUNT
  **2.153s** vs 2.558s before, `count_rows` **101,200** correct.
  New tests `crates/vazi-sql/tests/count_star_fast_path.rs`
  (snapshot isolation, own uncommitted writes, delete/update,
  alias, filtered count, reopen with multi-version rows) pass;
  `vazi-txn` tests and `vazi-sql` e2e pass; clippy clean.
- Still **not proven**: a green 10M run end-to-end. Reopen
  metadata itself remains RAM-resident (storage index + chains +
  index tree); only the COUNT spike and the per-row Vec
  allocations were removed. The next run is the proof.
- Follow-up (2026-12-21): `parallel_explain_and_threshold` in
  `crates/vazi-sql/tests/parallel_query.rs` asserted the
  below-threshold serial plan via bare `SELECT count(*) FROM t`,
  which the metadata-count fix now answers without a scan, so it
  never reaches the parallel threshold check. The assertion now
  uses `SELECT sum(val) FROM t` (a real scan aggregate); the count
  fix itself is untouched. Verified locally: the named test
  passes, `count_star_fast_path` 2/2 passes, and the full
  `parallel_query` suite passes 8/8.
