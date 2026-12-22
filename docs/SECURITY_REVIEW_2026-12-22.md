# مراجعة أمنية شاملة — 2026-12-22

مراجعة إضافية بأولوية الأمان والخصوصية والحماية، على كل القنوات
عدا `crates/vazi-cluster/**` و`shard_router.rs`/`shard_wiring.rs`
واختبارات `shard_*` (عمل متوازٍ لوكلاء آخرين) وعدا
`.github/workflows`. كل ادعاء تُحقق منه في الكود قبل الإصلاح؛
إضافات فقط دون حذف ميزات؛ اختبار انحدار لكل إصلاح؛
`clippy -D warnings` نظيف للحزم المعدلة
(`vazi-server`، `vazi-protocol`، `vazi-consensus`).
النسخة الاحتياطية: `~/workspace/backups-2026-12-22-security-all`.

## ما كان سليمًا أصلًا (تحقق ولم يُمس)

- VZP/HTTP/PG والتكرار والإجماع: النص العادي على loopback فقط
  افتراضيًا، ورفض البدء على مضيف غير loopback بلا TLS إلا
  بتجاوز صريح مسجل بصوت عالٍ؛ PG يرفض التخفيض لنص عادي.
- الإجماع في الخادم الرئيسي: سر مشترك (AEAD) أو mTLS إلزامي
  لأي عنوان غير loopback (استماعًا وأقرانًا).
- كلمات المرور Argon2id مع حد تزامن وحد فشل قبل التجزئة
  وdummy verify؛ التوكنات SHA-256 فقط ومقارنة ثابتة الزمن؛
  أسرار التكرار/الإجماع مقارنة ثابتة الزمن.
- حدود ما قبل المصادقة القائمة: إطار VZP ‏64KiB، جسم HTTP
  ‏1MiB قبل التحقق، ترويسات 64KiB، رسالة كلمة مرور PG
  ‏4KiB، إطار HELLO للتكرار 256KiB، سقف اتصالات لكل مستمع،
  مهلات مصافحة 30 ثانية.
- لا وضع insecure/skip-verify في أي SDK؛ التدقيق يعقّم ويحجب
  الأسرار؛ صلاحيات HTTP الإدارية والمنح مفلترة في
  `/v1/changes` وWebSocket.

## العيوب المؤكدة والإصلاحات

| # | العيب | الدليل | الإصلاح | الاختبار |
|---|---|---|---|---|
| 1 | حقن أسطر اللوج: CN شهادة mTLS واسم مستخدم PG ومعرّفات الأقران تُكتب في اللوج بلا تعقيم، فيمكن تزوير أسطر لوج | `log()` في `lib.rs` كان يطبع الحقول كما هي؛ `subject_cn` من الشهادة في `tls.rs` | تعقيم مركزي في `log()`: هروب `\n`/`\r`/`\t`/أحرف التحكم في كل الحقول | `log_fields_cannot_forge_lines` |
| 2 | تسرب هاشات في رسائل خطأ: صف تالف في `users.vazi`/`tokens.vazi` كان يُعاد كاملًا (PHC/هاش التوكن) في الخطأ الذي يصل للوج البدء | `parse_users`/`parse_tokens` تضمّنا `{line:?}` | حجب الصف؛ الخطأ يذكر عدد الحقول فقط | `corrupt_users_row_error_never_echoes_the_hash`، `duplicate_token_names_rejected_and_corrupt_row_redacted` |
| 3 | `ServerConfig` يشتق `Debug` فيطبع `admin_password` و`encryption_passphrase` و`shard_secret` نصيًا عند أي تنسيق `{:?}` | `#[derive(Debug)]` على البنية الحاملة للأسرار | `Debug` يدوي يحجب الأسرار الثلاثة | `config_debug_redacts_secrets` |
| 4 | أسماء توكنات مكررة: توكنان بنفس الاسم ودورين مختلفين يلتبسان في منح الوصول لقواعد البيانات وملكية معاملات REST ودلاء المعدل والتدقيق | `TokenStore::create` بلا فحص تفرد؛ مالك REST = `token:<name>` | رفض اسم توكن حي مكرر؛ مالك REST يشمل الدور؛ رفض تصادم اسم توكن/مستخدم في نقطتي الإنشاء HTTP | `duplicate_token_names_rejected_and_corrupt_row_redacted` |
| 5 | إلغاء لا يسري على الاتصالات المفتوحة: حذف مستخدم/تغيير دور/إلغاء توكن لا يوقف جلسات VZP/PG/WebSocket القائمة (بث تغييرات مستمر) | الهوية تُفحص عند الدخول فقط | `identity_still_valid` يعيد التحقق: قبل رسائل استعلام VZP، قبل كل رسالة PG، وكل 5 ثوانٍ في WebSocket | وحدة عبر `role_of`/`identity_still_valid` في اختبارات التوكنات + مسارات قائمة |
| 6 | اختطاف WebSocket عبر المواقع (CSWSH): لا فحص Origin، والمتصفحات لا تقيّد WebSocket بنفس الأصل | `handle_websocket` بلا Origin | Origin إن حضر يجب أن يطابق Host (عملاء غير المتصفح بلا Origin لا يتأثرون؛ Studio نفس الأصل) | `origin_must_match_host` + تكامل 403 في `security_defaults` |
| 7 | إطارات تحكم WebSocket عملاقة/مجزأة (ping حتى 192MiB) واستبدال صامت لرسالة مجزأة | `FrameParser` بلا حد للتحكم؛ إطار بيانات جديد يستبدل الجزء | تحكم ≤125 بايت وغير مجزأ (RFC 6455 §5.5)؛ إطار بيانات أثناء تجزئة = خطأ بروتوكول | `control_frames_are_bounded` |
| 8 | تهريب طلبات HTTP: `Content-Length` مكرر، أو مع `Transfer-Encoding`، أو TE غير chunked يُتجاهل بصمت | `read_request` يأخذ أول CL ويتجاهل الباقي | رفض 400 للثلاثة قبل قراءة الجسم | تكامل في `security_defaults` |
| 9 | جسم HTTP بلا مهلة إجمالية: تنقيط بايت كل مهلة خمول يمسك خانة اتصال للأبد | مهلة خمول لكل قراءة فقط | مهلة إجمالية متناسبة مع الحجم (أرضية 30ث، سقف ساعة، ~16KiB/ث) للـCL والـchunked معًا | مسار قراءة قائم + اختبارات HTTP كاملة |
| 10 | ردود API بلا `no-store`: توكن/سر مولّد حديثًا قد يستقر في كاش متصفح/وكيل | `write_json`/`write_error` بلا ترويسات أمان | `Cache-Control: no-store` + `nosniff` + CSP `default-src 'none'` على ردود JSON/الخطأ | تكامل في `security_defaults` |
| 11 | VZP قبل المصادقة بلا ميزانية إجمالية: PING/‏AUTH فاشل متكرر داخل مهلة الخمول يمسك الخانة للأبد؛ وAUTH مرفوض لصلاحية قاعدة بيانات يترك الاتصال نصف مصادق (يرفع سقف الإطار) | حلقة `handle_connection`؛ ضبط `username` قبل فحص الوصول | ميزانية 30 ثانية + 32 إطارًا قبل المصادقة؛ فحص الوصول قبل ضبط الهوية وتصفيرها عند فشل فتح الجلسة | اختبارات بروتوكول/أمان قائمة |
| 12 | PG: تكرار SSLRequest/GSS بلا حد قبل المصادقة | حلقة بدء بلا عدّاد | حد 3 حزم تفاوض ثم إغلاق | اختبارات PG قائمة |
| 13 | فيضان سجل التدقيق: كل محاولة AUTH فاشلة بمعدل محدود تُدقَّق أيضًا (VZP/PG) | تدقيق قبل فحص كود الخطأ | تدقيق فشل بيانات الاعتماد الحقيقي فقط، لا `RateLimited` | مسارات قائمة |
| 14 | التكرار: تخمين سر الاحتياطي بلا حد محاولات، وسر مُدخل يدويًا بأي طول (حتى حرف) | لا محدّد في HELLO/FENCE/PROBE؛ `register_standby` بلا حد أدنى | حد 10 فشل/دقيقة لكل (IP، معرّف) قبل المقارنة ودون تدقيق عند الحد؛ حد أدنى 16 حرفًا للسر المُدخل (المولّد 48) | اختبارات `replication` كاملة 8/8 (أسرار الاختبار حُدّثت للحد) |
| 15 | تخصيص ذاكرة من طول معلن غير موثوق: `vec![0u8; len]` في VZP والتكرار (حتى 384MiB) قبل وصول أي بايت | `read_frame` في `vazi-protocol` و`replication.rs` (الإجماع كان سليمًا أصلًا) | نمو تدريجي مع البايتات الواصلة فعلًا (سقف أولي 64KiB) | اختبارات بروتوكول/تكرار قائمة |
| 16 | عقدة الإجماع المستقلة: أقران بعيدون بنص عادي إن كان الاستماع loopback؛ وضع العميل لعنوان بعيد بلا سر/mTLS؛ ملف سر فارغ = سقوط صامت لغير مصادق | `vazi-consensus-node` يفحص الاستماع فقط؛ `load_auth_key` يعيد `None` للفارغ | رفض أي قرين/عنوان عميل غير loopback بلا سر أو mTLS إلا بتجاوز صريح؛ ملف سر فارغ خطأ | `loopback_detection_never_trusts_hostnames`، `empty_secret_file_is_an_error_not_plaintext_fallback` |
| 17 | لا إلغاء شهادات: شهادة عميل mTLS مخترقة لا تُلغى إلا بتدوير CA | rustls يدعم CRL فعليًا (`with_crls`) ولم يكن موصولًا | `tls_client_crl` لشهادات العملاء و`replication_tls_crl` لشهادة الأساسي: حزمة PEM ‏X.509 CRL، فشل مغلق عند المدرج/المجهول/المنتهي، تحميل عند البدء | `mtls_crl_rejects_revoked_client_cert_accepts_valid` (شهادة ملغاة تُرفض في المصافحة، سليمة تُقبل) |
| 18 | خادم Studio الثابت: فحص بادئة مسار بلا حد فاصل (`<root>-evil` يطابق) | `file.startsWith(root)` في `studio/serve.mjs` | فحص على حد `root + sep` | مراجعة كود (المسار كان مقيدًا أصلًا بتطبيع URL) |

## الحدود المتبقية بصدق

- **لا OCSP**: rustls لا يملك عميل OCSP؛ الإلغاء CRL فقط،
  يُحمَّل عند البدء (تدوير CRL = إعادة تشغيل)، ولا خيار CRL
  بعد في SDKs العملاء ولا على قناتي الإجماع/الشارد المثبتتين
  بالبصمة (الإلغاء هناك بسجل الهوية/تدوير CA).
- توكن في `?token=` لـWebSocket المتصفح يظهر في URL (موثق
  أصلًا؛ تفضيل الترويسة خارج المتصفح).
- أسماء هوية قديمة مكررة/متصادمة في ملفات قائمة لا تُرحَّل
  تلقائيًا؛ الإنشاء الجديد محمي، والقديم يحتاج تدقيق مشغّل.
- إنشاء مستخدم/توكن عبر CLI المحلي يتجاوز فحص تصادم الأسماء
  (CLI وصول محلي إداري أصلًا).
- سر احتياطي قديم قصير مسجل سابقًا يبقى يعمل حتى يُدوَّر؛
  الحد الأدنى يطبق على التسجيل الجديد فقط.
- مهلة جسم HTTP تسمح برفع بطيء شرعي حتى ساعة؛ اتصالات
  WebSocket/PG LISTEN طويلة العمر مقصودة ومحدودة بالخمول
  وإعادة تحقق الهوية.
- قناة WP-6 في `vazi-cluster` والشارد خارج نطاق هذه المراجعة
  (وكلاء متوازون)؛ لا ادعاء عنهما هنا.
- لا تدقيق خارجي، لا LDAP/OIDC، لا KMS/HSM (كما في LIMITS).

## الملفات المعدلة

- `crates/vazi-server/src/lib.rs` — تعقيم لوج، Debug محجوب،
  إعدادا CRL، إعادة تحقق هوية، حدود VZP قبل المصادقة.
- `crates/vazi-server/src/tls.rs` — تحميل CRL وتوصيله
  لمتحققَي العميل والخادم.
- `crates/vazi-server/src/http.rs` — تأطير صارم، مهلة جسم،
  ترويسات أمان، مالك REST بالدور، فحص تصادم أسماء.
- `crates/vazi-server/src/ws.rs` — Origin، حدود تحكم/تجزئة،
  إعادة تحقق هوية.
- `crates/vazi-server/src/pg.rs` — حد تفاوض بدء، تدقيق،
  إعادة تحقق هوية.
- `crates/vazi-server/src/replication.rs` — محدّد فشل مصادقة،
  حد أدنى للسر، CRL للأساسي، قراءة إطار تدريجية.
- `crates/vazi-server/src/auth.rs` / `tokens.rs` — حجب صفوف
  تالفة، `role_of`، تفرد أسماء التوكنات، صلاحية هوية.
- `crates/vazi-protocol/src/lib.rs` — قراءة إطار تدريجية.
- `crates/vazi-consensus/src/bin/vazi-consensus-node.rs` —
  أقران/عميل بعيد، ملف سر فارغ.
- `crates/vazi-server/tests/mtls_wal_archive.rs` (اختبار CRL)،
  `tests/security_defaults.rs` (تأطير/Origin/ترويسات)،
  `tests/replication.rs` (أسرار اختبار ≥16).
- `studio/serve.mjs` — حد مسار.
- `docs/SECURITY_REVIEW_2026-12-22.md` (هذه)، `docs/LIMITS.md`،
  `docs/SECURITY_GUIDE.md`، `SECURITY.md` — حدود CRL/OCSP محدثة.

## التحقق المنفذ

- وحدة: `vazi-server --lib` ‏48/48، `vazi-protocol --lib`
  ‏10/10، `vazi-consensus --bin vazi-consensus-node` ‏2/2.
- تكامل: `security_defaults`، `mtls_wal_archive` (منه CRL)،
  `phase9_api`، `protocol_server`، `multidb`، `phase_b`،
  `security_phase5`، `replication` ‏8/8، `consensus_server`،
  `phase13_audit` — ناجحة.
- `cargo clippy -p vazi-server -p vazi-protocol
  -p vazi-consensus --all-targets -- -D warnings` — نظيف.
- لم يُرفع شيء إلى GitHub.
