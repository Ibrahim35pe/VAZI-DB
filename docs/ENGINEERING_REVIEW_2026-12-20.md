# مراجعة هندسية فعلية — VAZI-DB (2026-12-20)

> مراجعة بفحص الكود وتشغيل اختبارات/قياسات حقيقية، لا اعتمادًا على الوثائق وحدها.
> المشروع: 16 crate، نحو 130 ألف سطر Rust. التصنيف في كل محور: **مثبت بالاختبار ✅ / جزئي ⚠️ / غير مثبت ❌**.
> الحكم العام: محرك حقيقي واسع الميزات وتفوقه في تطور المخطط حقيقي، لكنه اليوم «محرك MVCC في الذاكرة مُصار بـWAL» بسقف RAM وقفل عالمي، وتوزيع مثبت على جهاز واحد فقط، وأمان قوي لكنه opt-in. ليس بعد منافسًا إنتاجيًا لـ PostgreSQL/MySQL، ولا موزعًا كـ TiDB/CockroachDB، ولا تحليليًا كـ ClickHouse، وأبطأ من SQLite المدمج بفارق كبير في القياس الحالي.

## ما شُغّل فعليًا أثناء المراجعة

- `cargo test -p vazi-wal -p vazi-storage -p vazi-txn` ← 57/57؛ `-p vazi-schema -p vazi-catalog -p vazi-transform -p vazi-evolution` ← 43/43 عند الإعادة (اختبار `branching_verification` فشل مرة ثم نجح: flaky موثّق).
- أمان/استعادة: `phase_c_fault` 6/6، `phase13` (backup/PITR/kill-9) 5/5، `ops_security` 3/3، `mtls_wal_archive` 4/4، `disk_full` 4/4، RLS وgrants، وفازر 20 ألف حالة `panics=0`.
- بناء Android: `cargo build --release -p vazi-cli -p vazi-server --target aarch64-linux-android` نجح (ELF aarch64، مفسّر `/system/bin/linker64`)؛ نسخ جاهزة في `~/workspace/vazi-termux-bin/` (vazi ‏9.6MB + vazi-server ‏8.5MB + SHA256SUMS).
- سجل المشروع: 431 اختبار Rust، fault injection ‏37/37، soak ‏120 ثانية بلا فقد — لكن ذلك لا يعوض غياب اختبار متعدد الأجهزة.

## 1) محرك التخزين والمعاملات

المعمارية فعليًا: سلاسل نسخ MVCC كاملة في `BTreeMap` داخل `Mutex` واحد (`vazi-txn/src/lib.rs:375`)؛ القراءات لا تلمس الصفحات؛ عند الفتح يُمسح الـheap كله ويُفكّ ترميز كل سجل. WAL منطقي (سجل كامل لكل Put)، والكتابة غير الملتزمة لا تصل للـheap فلا undo. تصميم متماسك، لكن **الحجم العملي محدود بالـRAM مضروبًا في عدة نسخ، ولا توازي قراءة حقيقي**.

**مثبت ✅:** WAL بإطار CRC وذيل ممزق يُقتطع وضغط LZ77 وتشفير AEAD وتراجع عند امتلاء القرص؛ fsync قبل ack واسترداد بعد crash وcheckpoint؛ MVCC بـ RC/RR/Serializable تحققي (SSI-lite) وfirst-committer-wins وأقفال no-wait وsavepoints؛ صفحات slotted ‏8KiB بـCRC وbuffer pool وoverflow حتى 256MiB/1GiB؛ B+Tree مركّب/unique مع إصرار bulk عند checkpoint وتحقق عند التحميل؛ تطور مخطط بـ FieldId ثابت وrevisions ببصمة وtransforms دلالية بتحقق عكسي وجلستين قديمة/جديدة على قاعدة واحدة (سيناريو §27).

**جزئي ⚠️:** Serializable على مستوى الجدول (إجهاضات كاذبة)، RC يجهض تعارض الكتابة بدل الانتظار، `FOR UPDATE` no-wait؛ فهارس B+Tree فقط (لا partial/expression/covering/GIN/BRIN ولا بناء متزامن، وكل checkpoint يعيد كتابة صفحات كل الفهارس)؛ vacuum يدوي حاجب يعيد الكتابة كاملة، لا FSM؛ blobs المتدفقة ملفات جانبية خارج WAL/backup/replication/التشفير؛ الكتالوج يُعاد كتابته كاملًا مع كل DDL وتاريخ revisions بلا تقليم.

**غير مثبت / مخاطر ❌:**
1. سباق فهرس/لقطة: فحص `snapshot >= commit_seq` خارج القفل (`vazi-sql/src/query.rs:4179`) قد يُخفي صفًا مرئيًا؛ لا اختبار يغطيه.
2. صفحة meta وحيدة بلا نسخة ثانية: تمزّقها = فشل فتح كامل رغم سلامة WAL؛ لا fsync لمجلد البيانات.
3. لا اختبار حمل/حجم حقيقي (أكبره 10 آلاف سجل)؛ الحجم على القرص 28.6MB مقابل 5.3MB لـ SQLite (×5.4) في نفس الحمل.

## 2) الأمان والاستعادة بعد الأعطال

**مثبت ✅:** Argon2id بمعايير OWASP وdummy-verify وإقلاع fail-closed؛ API tokens بـ SHA-256 فقط؛ TLS/mTLS بـ rustls بلا وضع insecure؛ تشفير at-rest بـ ChaCha20-Poly1305 لكل صفحة وإطار WAL مع AAD وتدوير مفتاح offline؛ backup ساخن/incremental بسلسلة LSN وبصمات SHA256 ونسخ مشفرة؛ crash recovery بـ kill-9 حقيقي؛ fault injection بنقاط abort حقيقية.

**جزئي ⚠️:** كل الحماية **opt-in ومطفأة افتراضيًا**؛ GRANT/RLS موجودة لكن بلا default-deny حقيقي وadmin يتجاوز RLS دائمًا وجلسة embedded غير مقيدة؛ audit بلا hash-chain وfail-open عند فشل الكتابة؛ PITR حتى LSN لا بالوقت، والأرشفة snapshot كل 60 ثانية (RPO = الفاصل)؛ blobs خارج backup/PITR وبلا تشفير؛ fuzz ‏mutation فقط لـ SQL/VZP وليس في CI.

**أخطر الفجوات:** كلمات مرور نص صريح على السلك افتراضيًا (VZP/PG cleartext) بلا تحذير عند الربط غير loopback؛ `fault_point` مدمج في الباينري الإنتاجي بلا feature-gate (من يتحكم في env يسقط العملية عند كل commit)؛ استنزاف Argon2 قبل المصادقة؛ كريبتو يدوي (SHA-256/HMAC/PBKDF2) بلا تدقيق؛ لا LDAP/OIDC/KMS ولا تدقيق خارجي.

مقارنة: PostgreSQL يتفوق في SCRAM وRLS FORCE وPITR بالوقت ونضج التشغيل؛ VAZI يتفوق في Argon2id وتشفير at-rest المدمج وRLS مقابل MySQL. صالح لتجربة على شبكة موثوقة مع تفعيل TLS+التشفير يدويًا؛ غير صالح بعد لبيانات إنتاج حساسة مكشوفة.

## 3) الأداء

قياس SQLite المسجل (20 ألف صف، VM مشتركة؛ SQLite مدمج داخل العملية وVazi عبر loopback+Python — منحاز ضد Vazi في point ops لكن الفجوات أكبر من تفسير TCP وحده):

| الحمل | SQLite | Vazi | الفجوة |
|---|---:|---:|---:|
| Insert batch | 67,677 صف/ث | 4,606 | ‏14.7× |
| Point read | 223,412 op/s | 11,899 | ‏18.8× |
| Range scan | 2,404 q/s | 159 | ‏15.1× |
| GROUP BY | 203 q/s | 46 | ‏4.4× |
| Join+GROUP BY | 135 q/s | 27 | ‏5.1× |
| حجم القرص | 5.32MB | 28.61MB | ‏5.4× |

Embedded عند 100 ألف صف: bulk ‏5,216 صف/ث، point read p95 ‏14.2µs. إشارة التزامن مقلقة: soak ‏120 ثانية (4 كتّاب+4 قراء) أعطى point read ‏36 op/s فقط وRSS ‏191→430MB — صحة بلا فقد، لكن انهيار أداء يشير إلى serialization حول engine/commit/fsync ونسخ MVCC.

**جزئي ⚠️:** CBO بإحصاءات min/max/MCV في الذاكرة تضيع عند restart وإعادة ترتيب join ثنائي فقط؛ vectorized ضيق (جدول واحد، GROUP BY عمود واحد) بلا columnar/SIMD؛ parallel مثبت محليًا بتسريع 1.13–2.78×؛ plan cache per-session. لا قياسات PostgreSQL/TiDB/Cockroach/ClickHouse (غير متاحة على VM، ولا ادعاءات مخترعة).

## 4) التوزيع

**مثبت محليًا ✅:** Raft داخل السيرفر (كتابة من follower، forwarding، ReadIndex، قتل leader وfailover، minority لا يcommit ولا يقرأ stale، snapshots/membership) — لكن loopback/in-process وmulti-process على جهاز واحد. Leader–follower replication (sync ack بعد apply، async replicas وlag، registry وmTLS، promotion يدوي وfencing) — loopback فقط. Multi-model موحد وظيفيًا في معاملة واحدة.

**جزئي ⚠️:** sharding نموذج محلي (consistent hashing وdual-write وrebalance) لكن العقد داخل نفس العملية والسجلات key→bytes؛ لا RPC ولا SQL routing ولا distributed transactions. Raft بلا group-commit وsnapshot في frame واحد بحد 320MiB في RAM وبلا pre-vote؛ users/tokens/blobs محلية لكل عقدة. Replication: promotion يدوي وfencing best-effort (split-brain تشغيلي ممكن)، log بلا pruning.

**غير مثبت ❌:** multi-host/multi-region بالكامل: لا WAN latency ولا partitions بين أجهزة ولا rolling upgrade ولا قياسات throughput/lag/failover للتوزيع.

## 5) جدول الفجوات مرتبًا بالأولوية والجهد

| # | الفجوة | الأولوية | الجهد التقريبي |
|---|---|---|---|
| 1 | سقف الذاكرة والقفل العالمي (MVCC/فهارس/vacuum في RAM) | P0 | مرحلي 2–4 أسابيع؛ محرك صفحات حقيقي 3–6 أشهر |
| 2 | فك اختناق التزامن والكتابة (profiling، group commit لـSQL، تقليل النسخ) | P0 | 4–8 أسابيع |
| 3 | افتراضيات آمنة: تحذير/رفض بلا TLS خارج loopback، feature-gate لـfault_point، حد استنزاف Argon2 | P0 | أيام–أسبوعان |
| 4 | إصلاح سباق الفهرس/اللقطة + meta مزدوجة وfsync مجلد | P0 | أيام–أسبوعان (فهرس versioned: 4–8 أسابيع) |
| 5 | خفض تضخم الكتابة/الحجم ×5.4 (autovacuum/FSM/حمل سجل) | P0 | 3–6 أسابيع |
| 6 | إثبات multi-host (3–5 أجهزة، partition/latency/rolling upgrade + قياسات) | P0 | 2–4 أسابيع إن لم تظهر أعطال |
| 7 | نموذج صلاحيات strict (default-deny، FORCE RLS، embedded مقيد) | P1 | متوسط |
| 8 | دمج blobs في backup/PITR/التشفير والتكرار | P1 | 2–4 أسابيع |
| 9 | Raft إنتاجي (pipelining، snapshot متدفق، pre-vote، هوية عقد) | P1 | 4–8 أسابيع |
| 10 | Replication تشغيلية (pruning، snapshot غير حاجب، failover آمن) | P1 | 2–5 أسابيع |
| 11 | CBO وتنفيذ أوسع (histograms دائمة، join متعدد، vectorized أوسع) | P1 | 6–12 أسبوعًا |
| 12 | Sharding شبكي SQL (RPC، scatter-gather، distributed txn) | P1 | 2–4 أشهر+ |
| 13 | Audit مقاوم للعبث، fuzz تغطية في CI، cargo-audit، استبدال كريبتو يدوي | P2 | صغير–متوسط |
| 14 | Benchmarks قابلة للنشر (جهاز مخصص، PG server-to-server، 1M–100M صف) | P2 | 1–3 أسابيع |

## 6) Android عبر Termux — الحالة والخطة

**الموجود:** قسم Termux في `INSTALL.md` و`README.md` يصرّح «untested — لم يُختبر على جهاز». لا سكربتات Termux ولا binary أندرويد في CI؛ `dist/` الحالي x86-64 glibc ولن يعمل على الهاتف، و`install.sh` قد ينسخ معمارية خاطئة دون تحذير (فجوة توثيق/سكربت).
**المثبت هنا:** البناء المتقاطع لهدف `aarch64-linux-android` نجح للـCLI والسيرفر، والنسخ الجاهزة في `~/workspace/vazi-termux-bin/`. الهدف `aarch64-unknown-linux-gnu` طريق خاطئ (glibc مقابل bionic).
**الممانع:** لا جهاز متصل (`adb devices` فارغ)؛ سلوك bionic وfsync/flock وقتل الخلفية والمنافذ تحتاج الهاتف.

**خطة الهاتف — مسار أ (binary جاهز، الأسرع):**
```bash
pkg update && pkg install -y procps curl
mkdir -p ~/vazi-test && cd ~/vazi-test   # داخل Termux home لا /sdcard (noexec)
chmod +x vazi vazi-server && sha256sum -c SHA256SUMS
./vazi --help
./vazi demo ./demo-data
export VAZI_ADMIN_PASSWORD='اختر-كلمة-سر'
./vazi server start --data-dir ./data --detach
./vazi server status --data-dir ./data
VAZI_PASSWORD=$VAZI_ADMIN_PASSWORD ./vazi query --user admin "CREATE TABLE notes (id BIGINT PRIMARY KEY, body TEXT)"
VAZI_PASSWORD=$VAZI_ADMIN_PASSWORD ./vazi query --user admin "INSERT INTO notes VALUES (1, 'من الهاتف')"
VAZI_PASSWORD=$VAZI_ADMIN_PASSWORD ./vazi query --user admin "SELECT * FROM notes"
curl -s http://127.0.0.1:7655/portal/ | head
./vazi server stop --data-dir ./data
./vazi server start --data-dir ./data --detach   # البيانات يجب أن تبقى
VAZI_PASSWORD=$VAZI_ADMIN_PASSWORD ./vazi query --user admin "SELECT * FROM notes"
./vazi server stop --data-dir ./data
```
النجاح: demo يطبع leaderboard، الصف يبقى بعد إعادة التشغيل، Portal/Studio يفتحان. الفشل: `Permission denied` = ملف على /sdcard؛ `exec format error` = معمارية خاطئة؛ موت السيرفر بعد إغلاق الشاشة = قتل خلفية (جرّب `termux-wake-lock`).

**مسار ب (بناء داخل Termux):** `pkg install -y rust git clang procps` ثم clone ثم `CARGO_BUILD_JOBS=2 cargo build --release -p vazi-cli -p vazi-server` ثم `./target/release/vazi demo` — مع الشاحن وwake-lock؛ بناء حزمتين فقط أخف من `--workspace` الموثق.

## 7) تطبيقات وموقع مقترحان (دون تكرار demo-game/portal/studio)

1. **متجر إلكتروني عربي كامل (ويب)** — أولًا: أقوى إثبات تجاري؛ يختبر MONEY ثم تطوره أثناء العمل، معاملات مخزون/طلب، FTS عربي، blobs صور، change feed حي.
2. **تطبيق أندرويد offline-first embedded** (ملاحظات/مصروفات، محرك داخل التطبيق JNI) — قصة Vazi الأقوى: نسختان من التطبيق على نفس البيانات دون كسر؛ يعتمد على نجاح اختبار Termux.
3. **منصة حجوزات محلية (ويب)** — geo near + TTL + RLS لكل عيادة + WebSocket حي.
4. **لعبة جماعية باقتصاد داخلي** — معاملات SERIALIZABLE وتزامن حقيقي (تختلف عن leaderboard الحالي).
5. **منصة دورات عربية ببحث دلالي** — VECTOR + FTS + GraphQL.
6. **لوحة حساسات IoT** — time-series + TTL + تجميعات متوازية.

## الخلاصة

نقاط القوة الحقيقية: تطور مخطط بجلستين حيتين وtransforms متحقق منها (لا مقابل مباشر عند الكبار)، نواة متانة واسترداد مختبرة بصدق، Raft داخل السيرفر، multi-model موحد، ووثائق تصرّح بالحدود. الفارق عن المنافسين ليس قائمة الميزات بل: سقف الذاكرة/القفل العالمي، أداء التزامن والتضخم، الافتراضيات الآمنة، وإثبات التوزيع على أجهزة حقيقية. الأولوية ليست ميزات جديدة بل إغلاق فجوات P0 أعلاه.
