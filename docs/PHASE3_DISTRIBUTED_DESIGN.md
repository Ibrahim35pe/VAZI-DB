# المرحلة الثالثة — تصميم Distributed Database Architecture

> **حالة التنفيذ (2026-12-21):** نُفذت حزم WP-0..WP-9 ودُمجت
> (هوية/mTLS، نقل pooled/DNS، pre-vote/CheckQuorum/group-commit/
> Hello، snapshot متدفق مربوط خلف قدرة Hello، replication
> LSN/تقليم/timeline/promotion آمن، sharding شبكي بخريطة مستمرة
> محليًا لا Raft، SQL routing كمكتبة غير مربوطة بمسار عميل
> السيرفر بعد، fault proxy محلي، تكامل سيرفر/CLI). حدود الإثبات
> كما في أسفل هذه الوثيقة: loopback/عمليات محلية فقط، لا
> multi-host مثبت. التفاصيل التشغيلية في `docs/CONSENSUS_HA.md`
> و`docs/DISTRIBUTED_REPLICATION.md` و`docs/SHARDING_MULTI_DB_POOLING.md`.

> الحالة قبل (فحص كود فعلي 2026-12-21، بعد hardening 1 `eba9dd9` و2 `9567b35`):
> التوزيع ليس هيكلًا فارغًا؛ توجد ثلاث منظومات عاملة ومختبرة محليًا — Raft داخل
> السيرفر عبر TCP، وleader–follower replication بـTCP/TLS، وsharding محلي داخل
> العملية. الفجوات الحقيقية محددة: هوية مستقلة لكل عقدة في Raft، نقل شبكي
> إنتاجي (اتصالات دائمة/TLS/DNS/snapshot متدفق)، pre-vote وgroup-commit،
> تقليم سجل الـreplication وfailover آمن، وsharding شبكي مع SQL routing.
> هذه الوثيقة تصميم فقط؛ لا تعديل كود فيها.

## ضمانات لا تُمس (إضافات فقط، لا حذف، لا كسر توافق)

- كل وضع حالي يبقى يعمل كما هو: consensus بالسر المشترك أو plaintext على
  loopback، replication sync/async بـmTLS أو بدونه، sharding داخل العملية،
  والسيرفر بلا أي توزيع (standalone) هو الافتراضي.
- صيغ على القرص لا تتغير: `raft-state.txt`/`raft-log.bin`/`snapshots/`، سجل
  replication (`log-<db>.bin`) وwatermarks (`_vazi_consensus_applied`،
  `_vazi_replication_applied`)، وجدول `vazi_shard_kv`. أي بيانات جديدة
  في ملفات جانبية جديدة أو بصيغة إصدار جديدة خلف بوابة قدرات.
- على السلك: envelope الإصدار 1 وtags الـRPC الحالية ثابتة؛ أي قدرة جديدة
  tag جديد لا يُرسل إلا لمن أعلنه، ولا حقول تُلحق بترميز قائم (فكّ
  الترميز الحالي يرفض trailing bytes؛ انظر «التوافق والترقية المتدحرجة»).
- لا ack قبل fsync/أغلبية كما اليوم؛ لا ميزة أمنية جديدة تُضعف رفضًا قائمًا
  (plaintext عن بُعد بلا سر مرفوض أصلًا في تكامل السيرفر).
- حدود الإثبات الصادقة: كل ما يُبنى هنا يُثبت على عمليات وشبكة محلية
  (loopback، عمليات متعددة على جهاز واحد، proxy أعطال محلي). لا ادعاء
  multi-host ولا WAN ولا أجهزة مستقلة ولا انقطاع كهرباء حقيقي حتى يُختبر
  فعلًا على أجهزة مستقلة.

## الحالة الحالية بدقة

### 1) Raft / consensus — `crates/vazi-consensus` (~5,670 سطر مصدر + ~1,080 اختبار)

- `src/lib.rs` (3,202): `Node::start(ClusterConfig, Arc<dyn Transport>, applier)`،
  `propose/propose_batch/read/read_barrier/wait_applied/add_member/remove_member/
  snapshot_now/status/shutdown/handle_envelope`. `ClusterConfig { id: u64, peers,
  peer_addrs, data_dir, election 1500–3000ms, heartbeat 200ms, sync, auth_key,
  snapshot_threshold=1024, snapshot_retention=3 }`. انتخاب بمهلة عشوائية،
  تصويت مقيد بعضوية المصوتين وبحداثة السجل، commit بأغلبية fsync، no-op
  عند انتخاب leader، عضوية single-server (learner يلحق ثم يُضاف)، config
  entries داخل السجل نفسه، إعادة بناء العضوية من snapshot+سجل عند الإقلاع.
- `src/wire.rs` (863): إطار `[len u32 BE][payload]`، `Envelope { sender_id,
  boot_id, seq, nonce, sealed, body }`، ختم AEAD ChaCha20-Poly1305 بمفتاح
  مشتق Argon2id من سر مشترك واحد (`AuthKey::from_secret/from_key_bytes`)،
  نافذة replay لكل `(sender, boot)`، ربط `sender_id` بهوية RPC الداخلية
  (candidate/leader)، وفحص أن مرسِل الرد هو العقدة المقصودة. RPCs:
  `RequestVote, AppendEntries, InstallSnapshot, ClientWrite, ClientRead,
  ClientReadBarrier, ClientMembership, Status` — العميل والـpeer على نفس
  المستمع، و`CLIENT_SENDER_ID=0`. حد الإطار 320MiB.
- `src/transport.rs` (308): واجهة `Transport::send/send_with_timeout/add_peer`.
  تنفيذان: `InProcessTransport` (مع `block_pair/isolate/heal` لمحاكاة
  partitions في الاختبارات) و`TcpTransport` — اتصال TCP جديد لكل RPC
  (`send_tcp`: connect timeout 300ms، `set_nodelay`)، خادم thread-per-connection
  (`serve_tcp/serve_tcp_until`) بلا حد لعدد الخيوط، والعناوين `SocketAddr`
  حرفية فقط (لا DNS؛ `add_peer` يرفض اسم مضيف بصمت مع تحذير).
- `src/sql.rs` (994): `SqlApplier` — كل entry عبارة SQL كتابة حتمية واحدة
  (SQL2: عبارة + معاملات مربوطة + actor موثّق) أو batch ذرّي، watermark في
  نفس معاملة التطبيق، رفض الدوال المتطايرة (`now()`, `random()`, sequences…)
  و`validate_write/validate_read`. Snapshot = نسخة دليل قاعدة كاملة.
- `src/snapshot.rs` (303): `VAZISNAP1` + checksum + عضوية، احتفاظ بـN،
  `InstallSnapshot` في إطار واحد كامل في RAM (حد 320MiB).
- `src/bin/vazi-consensus-node.rs` (300): عقدة مستقلة + عميل
  (`status/write/batch/read/add-member/remove-member`)، السر من
  `VAZI_CONSENSUS_SECRET`/`--secret-file`.
- تكامل السيرفر `crates/vazi-server/src/consensus.rs` (1,386): `start_consensus`،
  `RouterState/classify/execute_routed` — كتابات autocommit تُقترح على leader
  (follower يحوّل)، قراءات بحاجز ReadIndex ثم تنفيذ محلي (read-your-writes
  على أي عقدة)، معاملات صريحة تُخزَّن مؤقتًا وتُقترح batch ذرّيًا عند COMMIT،
  DDL/GRANT داخل معاملة مرفوض، TEMP/SET/cursors محلية، PREPARE/COPY/volatile
  مرفوضة بوضوح. إعدادات `consensus_*` في `ServerConfig` + CLI/env في
  `main.rs`/`lib.rs`؛ plaintext عن بُعد بلا سر يرفض الإقلاع إلا بـ
  `allow_insecure_plaintext_remote`. حدود موثقة: users/tokens/audit/blobs
  محلية لكل عقدة، قواعد إضافية (multidb) مرفوضة في وضع consensus، وكتابة
  عميل consensus المباشرة تتجاوز auth/grants السيرفر (حامل السر = cluster-admin).

### 2) Leader–follower replication — `crates/vazi-server/src/replication.rs` (3,821)

- سجل منطقي لكل قاعدة: `<data_dir>/replication/log-<db>.bin`، مداخل مرقمة
  بـ`seq` متسلسل (هو الـLSN الفعلي لهذه المنظومة) ومربوطة بسلسلة hash
  (`hash_entry(prev, epoch, seq, commands)`)، fsync قبل اكتمال commit المحلي،
  تطبيق على standby في معاملة واحدة مع watermark `_vazi_replication_applied`.
- Standbys مسجلة بهوية مستقلة: `id + secret` (يُخزن SHA-256 فقط) + بصمة
  شهادة mTLS مثبّتة اختياريًا + قواعد مسموحة؛ غير المسجل/الخاطئ لا يستلم بيانات.
- نقل TCP مخصص، TLS/mTLS عند إعداد TLS السيرفر (`src/tls.rs`: rustls/ring،
  `ConnStream`، `WebPkiClientVerifier`، بصمة SHA-256)، و`replication_tls_require`
  يرفض plaintext. بروتوكول إطارات: `HELLO/ACK/FENCE` و`HELLO_OK/ENTRY/
  SNAPSHOT_BEGIN/CHUNK/END/HEARTBEAT/ERROR/FENCE_OK`؛ snapshot ابتدائي
  مقسّم chunks (4MiB) تحت قفل كتابة القاعدة.
- Sync standby: لا ack للعميل قبل تأكيد apply؛ غير متصل = رفض قبل التنفيذ
  (`sync_policy=fail`) أو حجب (`block`)؛ متصل متوقف = انتظار حتى timeout
  بلا ack مبكر أبدًا. Async: streaming خلفي + lag (entries/ms/عمر آخر ack)
  في admin status والتدقيق. إعادة اتصال بـbackoff (200ms→5s)، استئناف من
  `applied_seq` مع تحقق hash-chain، والتباعد يُرفض ولا يُدمج صامتًا.
- Promotion يدوي فقط: epoch+1، رسالة fence للأولي القديم best-effort؛ إن
  كان غير قابل للوصول يبقى يكتب — حد split-brain موثق. سجل replication
  ينمو بلا تقليم. لا cascading standbys، لا multi-primary.

### 3) Sharding المحلي — `crates/vazi-cluster/src/lib.rs` (1,067، ملف واحد)

- `hash64` (FNV-1a+splitmix64 ثابت عبر العمليات)، `Ring` بـvirtual nodes
  (128 افتراضيًا)، `ShardMap { epoch, assignments }`، owners = أول RF عقد
  متميزة، `Cluster::put/get/delete/route/plan_add_node/plan_remove_node/
  execute_rebalance/add_node/remove_node/fail_node/recover_node/verify`.
- Rebalance أونلاين: dual-write لاتحاد المالكين القدامى والجدد مختومًا
  بالـepoch الجديد، نسخ مفحوص بالإصدار، cutover + fencing بالـepoch
  (كتابة epoch قديم مرفوضة = حارس split-brain)، حذف من غير المالكين.
  فشل عقدة: أول replica حي يصبح acting primary؛ `recover_node` anti-entropy.
- حدود صريحة في الكود نفسه: العقد `VaziDb` داخل نفس العملية، السجلات
  key→bytes في `vazi_shard_kv`، منسّق واحد يملك الخريطة (لا consensus عليها،
  ولا استمرارية للخريطة نفسها)، كتابات متزامنة لكل المالكين الأحياء (لا
  quorum/async)، ولا أي استعمال من `vazi-server` (لا SQL routing إطلاقًا).

### 4) SQL routing الحالي

- داخل عقدة consensus: `classify` يفرّق كتابة/قراءة/محلي/مرفوض ويحوّل
  للـleader (أعلاه). داخل replication: standby يرفض كتابات العميل ويخدم قراءات.
- لا routing عبر shards، لا scatter-gather، لا معاملات موزعة، لا استخراج
  shard key من SQL. `multidb.rs` توجيه لقواعد مسماة داخل عملية واحدة فقط،
  ويتعارض مع consensus (مرفوض) ولا علاقة له بالـsharding.

### 5) الهوية والمصادقة الحالية

| المنظومة | هوية العقدة | مصادقة متبادلة |
|---|---|---|
| Raft | `id: u64` يدوي + `boot_id` عشوائي لكل إقلاع | سر مشترك واحد لكل العنقود؛ أي حامل له يستطيع انتحال أي `sender_id` (بما فيه leader) أو عميل كاتب — لا هوية مستقلة ولا إلغاء لعقدة واحدة |
| Replication | `replication_id` + سر لكل standby + بصمة mTLS اختيارية | نعم فعليًا عند TLS: شهادة السيرفر + شهادة عميل مثبّتة البصمة + سر مسجل |
| Sharding | `NodeId: String` داخل العملية | لا شبكة أصلًا |
| سيرفر (عملاء) | users/tokens + mTLS اختياري (`tls.rs`) | للعملاء لا للعقد |

`vazi-crypto` لا يوفر توقيعًا غير متماثل (Argon2/AEAD/stream فقط)؛
`vazi-consensus` و`vazi-cluster` بلا أي اعتماد TLS/شبكة خارج `std`.

### 6) اختبارات التوزيع القائمة

- `vazi-consensus/tests/raft_cluster.rs`: انتخاب/تكرار/قتل leader/إعادة
  إقلاع بلا تطبيق مكرر، minority partition لا يcommit ثم يشفى ويتقارب، عقدة واحدة.
- `vazi-consensus/tests/hardening.rs`: compaction+snapshot لمتأخر، snapshot
  فاسد مرفوض، مفتاح خاطئ/plaintext/عبث/replay/leader مزوّر مرفوض، عضوية
  add/remove/re-add + failover، batch ذرّي على كل عقدة.
- `vazi-consensus/tests/multi_process.rs`: 3 عمليات `vazi-consensus-node`
  عبر TCP بسر، قتل عملية leader، انضمام رابعة learner ثم add-member.
- `vazi-server/tests/consensus_server.rs` (1,085): 3 سيرفرات، كتابة عبر
  follower (HTTP/VZP/PG)، read-your-writes، grants قبل الاقتراح، minority
  لا يcommit ولا يقرأ stale، عقدة ممسوحة تعود بـsnapshot، multi-process
  قتل leader وإعادة إقلاع.
- `vazi-server/tests/replication.rs` (1,373): sync ack، standby متوقف لا
  ack مبكر، lag مقاس ومدقّق، غير مسجل مرفوض، عزل قواعد، promotion+fence+
  rejoin، mTLS (plaintext وشهادة خاطئة مرفوضان).
- `vazi-cluster/tests/sharding.rs` (384): توازن ring، إعادة رسم أقلية عند
  الإضافة، rebalance بلا فقدان مع كتّاب متزامنين، إزالة أونلاين، فشل/استرداد،
  fencing، بقاء البيانات بعد إعادة الفتح.
- الغائب: latency/تأخير شبكي، انقطاع TCP فعلي أثناء RPC (لا partition
  منطقي فقط)، إعادة اتصال Raft بعد انقطاع طويل، rolling upgrade مختلط
  الإصدارات، DNS، TLS على قناة Raft، هوية عقدة منتحلة بسر صحيح،
  snapshot أكبر من حد الإطار، تقليم سجل replication، sharding عبر عمليات.

## الفجوات مقابل المطلوب

1. **RPC شبكي فعلي TCP/TLS**: TCP موجود لكن اتصالًا لكل RPC (كلفة handshake
   لكل heartbeat 200ms×peers، لا pipelining، لا تجميع)، بلا TLS، بلا DNS،
   خيوط قبول بلا حد، وsnapshot في إطار واحد ≤320MiB في RAM. Replication
   وحدها لديها TLS وstreaming وchunks.
2. **هوية مستقلة ومصادقة متبادلة**: غائبة في Raft (سر عنقودي واحد) وفي
   sharding (لا شبكة). موجودة في replication كنموذج يُحتذى.
3. **Raft عبر الشبكة**: يعمل عبر TCP بين عمليات؛ ينقصه pre-vote (عقدة
   معزولة ترفع term وتزعج العنقود عند عودتها)، leader step-down عند فقدان
   quorum (CheckQuorum — اليوم يكتشف عبر timeouts الكتابة/القراءة)،
   group-commit للكتابات المتزامنة، وتفاوض قدرات/إصدار.
4. **Leader election/failover**: تلقائي في Raft ومختبَر بقتل عملية؛ في
   replication يدوي بـfence best-effort (split-brain تشغيلي ممكن).
5. **Partitions ومنع split-brain**: Raft آمن بالأغلبية (minority لا يcommit
   ولا يقرأ stale — مختبَر)؛ replication معرّضة عند promotion مع أولي
   معزول حي؛ sharding محمي بـepoch fencing داخل عملية واحدة فقط، وخريطته
   بلا consensus ولا استمرارية.
6. **Replication بمتابعة LSN**: `seq`+hash-chain+watermark موجودة ومختبَرة؛
   ينقص تقليم السجل (نمو غير محدود)، snapshot ابتدائي غير حاجب للكتابات،
   تسمية LSN صريحة موحدة في الواجهات/الحالة، وسجل timeline عند promotion
   لرفض إعادة انضمام متباعدة تلقائيًا بدل التحقق اليدوي.
7. **Sharding شبكي**: غائب كليًا — لا RPC، لا عقد بعيدة، لا خريطة متفق
   عليها، لا استمرارية منسّق.
8. **SQL routing**: غائب عبر shards؛ موجود فقط leader-routing داخل Raft.
9. **اختبارات disconnect/latency/reconnect/rolling upgrade**: partitions
   منطقية وقتل عمليات موجودان؛ latency وانقطاع TCP وترقية مختلطة غائبة.

## التصميم المقترح

### مبادئ

- إعادة استعمال ما ثبت: envelope الـAEAD ونافذة replay، بروتوكول إطارات
  replication، نموذج هوية standby (سر مسجل + بصمة مثبّتة)، و`Transport`
  كخياطة (seam) — لا بروتوكول موازٍ جديد حيث يكفي تمديد.
- كل قدرة جديدة opt-in بإعداد؛ الافتراضيات الحالية لا تتغير.
- ترتيب الأمان قبل الأداء قبل الـsharding الشبكي: هوية → نقل → Raft
  تشغيلي → replication تشغيلية → sharding شبكي → SQL routing.

### أ) هوية عقدة مستقلة لـRaft (ومصادقة متبادلة)

- كل عقدة تولّد/تُعطى شهادة TLS خاصة بها (ملفات PEM، كما في `tls.rs`
  للسيرفر)؛ بصمة SHA-256 لشهادتها تُسجَّل مقابل `NodeId` في سجل هوية.
  تنبيه توافق مُتحقق منه في الكود: فكّ ترميز config entries والـenvelope
  والـRPC يرفض أي trailing bytes (`Reader::done` وفحص طول exact في
  `decode_config`)، فإضافة حقل في نهاية config entry تجعل عقدة قديمة
  تتجاهل تغيير العضوية صامتًا — ممنوع. لذلك: (أ) أولًا سجل هوية محلي
  يوزّعه المشغّل على كل عقدة (على نمط سجل standbys في replication،
  ملف جانبي جديد لا يمسّ صيغًا قائمة)؛ (ب) بعد ترقية كل العقد وإعلان
  قدرة الهوية عبر Hello، ينتقل السجل إلى السجل نفسه بـconfig entry
  بإصدار جديد (`\x00VAZI-CFG2\x00`) لا تراه عقدة قديمة أصلًا لأن
  البوابة تمنع إصداره قبل اكتمال الترقية.
- قناة Raft تصبح mTLS اختياريًا (`consensus_tls_*` على نمط
  `replication_tls_*`): الطرفان يقدمان شهادة، والمستقبِل يطابق البصمة
  بالمسجلة لـ`sender_id` المدّعى؛ عدم التطابق = رفض قبل dispatch. بهذا
  لا يستطيع حامل السر المشترك انتحال عقدة أخرى.
- السر المشترك يبقى طبقة ثانية اختيارية (دفاع بالعمق) ولا يُلغى؛ وضع
  السر فقط ووضع plaintext-loopback يبقيان كما هما للتوافق.
- إلغاء عقدة = إزالة عضوية (موجودة) + حذف بصمتها من سجل الهوية عند كل
  عقدة؛ تدوير شهادة = تسجيل البصمة الجديدة بجانب القديمة مؤقتًا ثم حذف
  القديمة بعد تأكد التبديل (نفس نمط سجل standbys، لا آلية جديدة).
- عميل consensus المباشر: هوية عميل مسجلة ببصمة أيضًا، وصلاحية كتابة
  صريحة؛ بلا تسجيل يبقى السلوك الحالي فقط عند غياب إعداد TLS (توافق)،
  ومع TLS يُرفض غير المسجل — إغلاق تجاوز auth السيرفر الموثق كحدّ.

### ب) نقل شبكي إنتاجي

- `Transport` يبقى الواجهة؛ تنفيذ جديد `PooledTcpTransport` (و`TlsTransport`
  فوقه عند تفعيل mTLS): اتصال دائم لكل peer، طلبات متزامنة موسومة برقم
  تسلسلي داخل الاتصال (multiplexing بسيط: إطار طلب/رد يحمل `seq` الـenvelope
  نفسه)، إعادة اتصال بـbackoff وجitter، وحدّ خيوط قبول + حدّ اتصالات لكل
  peer على الخادم. التنفيذ الحالي `TcpTransport` يبقى كما هو (توافق واختبارات).
- عناوين peers تقبل `host:port` بأسماء DNS: الحلّ عند الاتصال (لا عند
  الإقلاع) مع إعادة حلّ عند فشل الاتصال؛ `SocketAddr` الحرفي يبقى مقبولًا.
  `peer_addrs` تصبح `String` كما هي أصلًا في `ClusterConfig` — التغيير في
  طبقة النقل وتكامل السيرفر فقط.
- Snapshot متدفق: RPCs جديدة `InstallSnapshotBegin/Chunk/End` (tags جديدة،
  chunks ‏4MiB على نمط replication) تكتب لملف مؤقت وتتحقق checksum قبل
  الاستبدال؛ الإطار الواحد الحالي يبقى للتوافق مع عقد قديمة عندما يصغر الحجم.
- حدود موارد: حدّ إطار أصغر قابل للإعداد للـRPC العادي، مهلة قراءة إطار
  كاملة (slow-loris)، ورفض اتصالات فوق حدّ مع عدّاد في الحالة.

### ج) Raft تشغيلي

- **Pre-vote**: RPC جديد `PreVote` (tag جديد؛ عقدة قديمة ترفضه فيسقط
  المرشح للسلوك الحالي — توافق خلفي بالتجربة والرجوع). عقدة معزولة لا
  ترفع term بعد اليوم.
- **CheckQuorum**: leader لم يتلقَّ ack أغلبية خلال مهلة انتخاب يتنحى
  طوعًا؛ يمنع leader معزولًا من إبقاء العملاء معلّقين حتى timeout الكتابة.
- **Group-commit**: تجميع اقتراحات متزامنة واردة خلال نافذة قصيرة
  (قابلة للإعداد، افتراضيًا معطلة أو 1ms) في جولة replication واحدة؛
  دلالة ack لا تتغير (أغلبية fsync + apply). قياس قبل/بعد إلزامي.
- **تفاوض قدرات**: RPC `Hello { protocol_min, protocol_max, features }`
  عند أول اتصال بين عقدتين (وفي ردّه)؛ الميزات الجديدة (pre-vote، snapshot
  متدفق، mTLS إلزامي) تُفعَّل فقط إذا أعلنها الطرفان. غياب Hello (عقدة
  قديمة) = مجموعة قدرات الإصدار الحالي بالضبط.

### د) Replication تشغيلية (LSN)

- تسمية صريحة: `seq` يُعرَّف في الوثائق والواجهة كـLSN لكل قاعدة
  (`lsn` في admin status بجانب `seq` الحالي، إضافي لا استبدالي).
- **تقليم السجل**: حذف مداخل ≤ أدنى `applied_seq` مؤكد من كل standbys
  المسجلة (sync وasync) مع هامش أمان قابل للإعداد، وحدّ أدنى للاحتفاظ؛
  standby متأخر beyond الحدّ يُجبر على snapshot resync (موجود) بدل كسر
  صامت. التقليم لا يمسّ مداخل فوق أي watermark.
- **Snapshot ابتدائي غير حاجب**: أخذ نسخة منطقية متسقة عند LSN معروف
  دون إبقاء قفل الكتابة طوال الإرسال (قفل قصير لالتقاط نقطة الاتساق،
  ثم إرسال chunks بينما الكتابات تستمر وتُبثّ بعدها من ذلك LSN).
- **Timeline**: كل promotion يفتح timeline ‏(epoch) يُسجَّل في سجل
  replication وحالة standby؛ إعادة انضمام أولي قديم تتحقق آليًا من
  نقطة التفرع بالـhash-chain وتُرفض/تُعاد مزامنتها بقرار صريح، لا يدويًا.
- **Failover آمن**: لا أتمتة promotion في هذه المرحلة (قرار تشغيلي)؛
  بدلًا: فحص قبل promotion يعرض lag كل standby وحالة قابلية وصول الأولي
  القديم، ورفض promotion لstandby متأخر عن sync-acked LSN معروف، وتوثيق
  أن الأتمتة الحقيقية هي وضع consensus. (أي witness/أتمتة لاحقًا مرحلة مستقلة.)

### هـ) Sharding شبكي

- استخراج خياطة عقدة: `trait ShardNode` (put/get/delete/scan/fence بنفس
  دلالات `Node` الحالية)؛ التنفيذ المحلي الحالي يبقى، وتنفيذ بعيد
  `RemoteShardNode` عبر RPC إطارات بنفس envelope الـAEAD + هوية mTLS
  (إعادة استعمال `vazi-consensus::wire` بدل بروتوكول ثالث).
- خريطة shards تصبح حالة متفقًا عليها: مجموعة Raft صغيرة (إعادة استعمال
  `vazi-consensus` بـ`Applier` للخريطة: epoch + assignments + عضوية عقد)
  أو — كخطوة أولى أضيق — خريطة مستمرة على قرص المنسّق مع epoch fencing
  كما اليوم لكن ناجية من إعادة إقلاعه. القرار: Raft للخريطة هو الهدف؛
  الاستمرارية المحلية خطوة وسيطة إن لزم تقسيم العمل، ولا تُقدَّم كإجماع.
- Rebalance عبر الشبكة بنفس المراحل الأربع الحالية (dual-write → copy
  مفحوص بالإصدار → cutover/fence → cleanup) مع استئناف بعد انقطاع
  المنسّق من حالة خطة مستمرة، ونسخ chunks لا scan كامل في الذاكرة.
- كل shard مجموعة replicas متزامنة كما اليوم أولًا؛ تحويل replica set
  إلى Raft group لكل shard مرحلة لاحقة منفصلة (لا تُدمج هنا).

### و) SQL routing

- طبقة routing في السيرفر (وحدة جديدة، لا تعديل `classify` القائم):
  تعريف جدول مشرّد بمفتاح (`CREATE TABLE ... SHARD KEY (col)` أو سجل
  إداري جانبي — يُحسم في WP-7 بتوافق SQL؛ الأرجح سجل إداري أولًا حتى لا
  تتغير صيغة الكتالوج)، استخراج قيمة المفتاح من `WHERE col = ?`/قيم
  INSERT، وتوجيه عبارة أحادية الـshard لمالكيها مع epoch fencing.
- قراءات بلا مفتاح: scatter-gather مقيد صراحة (تجميع/ترتيب/حدّ عند
  المنسّق، سقف صفوف واضح، خطأ صريح عند تجاوزه) — لا ادعاء SQL موزع كامل.
- معاملات عبر shards: مرفوضة بخطأ واضح في هذه المرحلة (لا 2PC)؛ معاملة
  أحادية الـshard تعمل كما اليوم على عقدتها.
- DDL على جدول مشرّد يُبثّ لكل المالكين بترتيب epoch؛ فشل جزئي يُبلَّغ
  ولا يُخفى، مع إعادة محاولة idempotent.

### التوافق والترقية المتدحرجة (rolling upgrade)

- قاعدة: عقدة جديدة تتكلم مع قديمة بمجموعة قدرات القديمة (Hello أو غيابه)؛
  tags جديدة لا تُرسل إلا لمن أعلنها. فكّ الترميز الحالي يرفض trailing
  bytes في كل مكان (`Reader::done`) ويتجاهل config entry غير مطابق
  الطول صامتًا (`decode_config` يعيد `None`) — لذلك لا حقول تُلحق
  بترميز قائم أبدًا؛ أي توسعة بصيغة/بادئة إصدار جديدة وبوابة قدرات،
  وWP-0 يثبّت هذا السلوك باختبارات توصيف قبل أي اعتماد عليه.
- ترتيب ترقية موثق: followers ثم leader (تنحٍّ طوعي أو إعادة انتخاب)،
  وstandbys قبل primary، مع اختبار مختلط الإصدارات آلي (WP-8).
- أي تغيير يمنع الرجوع لنسخة أقدم (downgrade) يُمنع في هذه المرحلة؛
  ملفات جديدة جانبية فقط.

## حزم العمل (تنفيذ متوازٍ بلا تعارض ملفات)

كل حزمة تملك ملفاتها حصرًا؛ الملفات المشتركة القليلة (`lib.rs` لإعادة
التصدير، `Cargo.toml`، تسجيل الإعدادات في سيرفر) يدمجها مُدمج واحد في
نهاية كل موجة، ولا تعدّلها الحزم المتوازية مباشرة إلا الحزمة المالكة
المذكورة. الاعتماديات بين الحزم على الواجهات لا على الملفات.

| الحزمة | العمل | الملفات المملوكة حصرًا | تعتمد على |
|---|---|---|---|
| WP-0 تحقق توافق | اختبارات توصيف: trailing bytes في config/snapshot/envelope، رفض tag مجهول، سلوك عقدة قديمة أمام Hello — بلا تغيير سلوك | `crates/vazi-consensus/tests/compat_wire.rs` (جديد) | — |
| WP-1 هوية Raft | سجل هوية محلي (بصمة↔NodeId)، مطابقة بصمة↔sender، تسجيل عميل، إلغاء/تدوير؛ نقل السجل للسجل بـCFG2 بعد بوابة قدرات | `crates/vazi-consensus/src/identity.rs` (جديد)، `tests/node_identity.rs` (جديد)؛ تعديلات محددة في `src/lib.rs` (مالك وحيد له في الموجة) | WP-0 |
| WP-2 نقل دائم/TLS/DNS | `PooledTcpTransport` + mTLS اختياري (feature `tls` بـrustls) + حلّ DNS + حدود خيوط/اتصالات | `crates/vazi-consensus/src/transport.rs`، `src/tls_transport.rs` (جديد)، `crates/vazi-consensus/Cargo.toml`، `tests/transport_pool.rs` (جديد) | واجهة WP-1 (بصمة) |
| WP-3 Raft تشغيلي | Pre-vote، CheckQuorum، group-commit، Hello/قدرات | `crates/vazi-consensus/src/wire.rs`، `tests/prevote_quorum.rs` (جديد)؛ خطافات `lib.rs` عبر مُدمج الموجة بعد WP-1 | WP-0، WP-2 (Hello على الاتصال الدائم) |
| WP-4 Snapshot متدفق | `InstallSnapshotBegin/Chunk/End` + كتابة ملف مؤقت + تحقق قبل الاستبدال | `crates/vazi-consensus/src/snapshot.rs`، `src/sql.rs` (استعادة من ملف)، `tests/snapshot_stream.rs` (جديد) | WP-3 (قدرات) |
| WP-5 Replication LSN | تقليم سجل، snapshot غير حاجب، timeline، فحص قبل promotion، `lsn` في الحالة | `crates/vazi-server/src/replication.rs`، `crates/vazi-server/tests/replication_lsn.rs` (جديد) | — (متوازية مع 1–4) |
| WP-6 Sharding شبكي | `ShardNode` trait + `RemoteShardNode` + خريطة Raft/مستمرة + rebalance مستأنف | `crates/vazi-cluster/src/lib.rs` (تقسيم لوحدات: `node.rs/remote.rs/map.rs` جديدة)، `crates/vazi-cluster/Cargo.toml`، `tests/network_sharding.rs` (جديد) | WP-1/WP-2 (envelope+هوية) |
| WP-7 SQL routing | سجل جداول مشرّدة، استخراج مفتاح، توجيه أحادي، scatter-gather مقيد، رفض cross-shard txn | `crates/vazi-server/src/shard_router.rs` (جديد)، `crates/vazi-server/tests/shard_routing.rs` (جديد)؛ تسجيل في `lib.rs` السيرفر عبر المُدمج | WP-6 |
| WP-8 اختبارات أعطال وترقية | proxy أعطال محلي (تأخير/إسقاط/قطع TCP)، disconnect/reconnect، latency، rolling upgrade مختلط، توثيق تشغيل | `crates/vazi-server/tests/fault_proxy.rs` + `tests/rolling_upgrade.rs` (جديدان)، `docs/CONSENSUS_HA.md`، `docs/DISTRIBUTED_REPLICATION.md`، `docs/SHARDING_MULTI_DB_POOLING.md` | كل ما سبق (تُكتب هياكلها مبكرًا بالتوازي) |
| WP-9 تكامل سيرفر/CLI | إعدادات `consensus_tls_*` وshard routing في `ServerConfig`/CLI/env، حالة admin موسعة | `crates/vazi-server/src/lib.rs`، `src/main.rs`، `src/consensus.rs`، `src/http.rs` (حالة فقط) | WP-1، WP-2، WP-7 |

موجات تنفيذ مقترحة: (1) WP-0 + WP-5 + هياكل WP-8 بالتوازي؛ (2) WP-1 ثم
WP-2؛ (3) WP-3 + WP-6 بالتوازي (ملفات منفصلة)؛ (4) WP-4 + WP-7؛
(5) WP-9 + إكمال WP-8 + توثيق. كل حزمة: اختباراتها خضراء + المجموعة
الكاملة للـcrate المتأثرة قبل الدمج، وقياس قبل/بعد حيث ادّعي أداء
(group-commit، نقل دائم).

## خطة الاختبارات المطلوبة (إضافة لما هو قائم)

- **Disconnect**: قطع TCP فعلي عبر proxy أثناء AppendEntries وsnapshot
  وstreaming replication؛ لا commit مفقود، لا تطبيق مكرر، استئناف نظيف.
- **Latency**: تأخير محقون 50/200/1000ms وjitter؛ لا انتخابات زائفة ضمن
  المهلات المضبوطة، وقياس زمن failover وack عند كل مستوى (أرقام محلية
  موثقة كمحلية).
- **Reconnect**: عقدة غائبة طويلًا تعود (سجل فقط، ثم snapshot متدفق، ثم
  snapshot أكبر من 320MiB)، standby يعود بعد تقليم تجاوزه → resync صريح.
- **Partitions**: minority/majority بقطع proxy لا بمنطق داخلي فقط؛ leader
  معزول يتنحى بـCheckQuorum؛ عودة معزول لا ترفع term (pre-vote).
- **هوية**: بصمة خاطئة/منتحلة بسر صحيح مرفوضة؛ عقدة ملغاة مرفوضة؛ تدوير
  شهادة بلا توقف عنقود.
- **Rolling upgrade**: عنقود مختلط (ثنائي قديم من commit حالي + جديد)
  يكتب ويقرأ وينتخب أثناء الترقية عقدة-عقدة، ثم downgrade لعقدة واحدة.
- **Sharding شبكي**: عمليات منفصلة عقدًا، rebalance مع قتل منسّق أثناء
  النسخ واستئناف، fencing عبر الشبكة، SQL أحادي الـshard وscatter-gather
  ورفض cross-shard txn.
- كل اختبار جديد يصرّح في اسمه/توثيقه أنه loopback/عمليات محلية.

## حدود الإثبات الصادقة

- أقصى ما تثبته هذه المرحلة هنا: عمليات متعددة وشبكة محلية على جهاز
  واحد، مع proxy أعطال محلي. لا أجهزة مستقلة، لا WAN، لا فقدان كهرباء،
  لا أقراص مختلفة، لا ساعة جدارية منحرفة بين أجهزة — كلها تبقى غير
  مختبَرة حتى بيئة حقيقية، ويجب أن تقول الوثائق التشغيلية ذلك صراحة.
- mTLS والهوية يثبتان «من يتكلم» لا سلامة عقدة مخترقة من الداخل؛
  Byzantine خارج النطاق كما اليوم (crash-fault فقط).
- Sharding الشبكي في هذه المرحلة: replicas متزامنة وخريطة متفق عليها،
  بلا معاملات عبر shards وبلا Raft لكل shard — لا يُقدَّم كقاعدة موزعة
  كاملة (مقارنة Spanner/Cockroach خارج الادعاء).
- أرقام latency/failover المقاسة محليًا حدود دنيا متفائلة، لا وعود إنتاج.
