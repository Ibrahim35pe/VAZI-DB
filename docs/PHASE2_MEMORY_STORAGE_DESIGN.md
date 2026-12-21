# المرحلة الثانية — تصميم Memory & Storage Engine Architecture

> الحالة قبل (مراجعة 2026-12-20 + فحص كود 2026-12-21): محرك MVCC كامل في RAM
> فوق heap مُصفح. `MvccEngine { inner: Mutex<Inner> }` قفل عالمي واحد يحمي
> السلاسل والمعاملات والفهارس والتخزين وWAL، ويُحتجز أثناء fsync والنسخ
> والـ vacuum. عند الفتح يُمسح الـ heap كله وتُفك كل النسخ (بما فيها الميتة)
> إلى `chains`، والفهارس تُبنى كاملة في RAM، وblobs/كتالوج مكررة. الـ buffer
> pool حقيقي لكن قراءات SQL لا تمر به. مسح جدول يمر على سلاسل كل الجداول.

## ضمانات لا تُمس

- دلالة MVCC كما هي: رؤية `xmin_seq <= S && (xmax_seq غائب || > S)`،
  first-committer-wins، RC/RR/Serializable، savepoints، أقفال no-wait.
- WAL: fsync قبل ack، إطارات CRC، ذيل ممزق يُقتطع، لا undo (غير الملتزم لا
  يصل heap). أي group commit يجب أن يبقي: لا ack قبل fsync يشمل إطاراته.
- صيغ الملفات: `data.vazi`/`wal.log`/صفحات الفهارس والنسخ الاحتياطية بلا
  تغيير صيغة في هذه المرحلة؛ قواعد قديمة تُفتح كما هي.
- نشر commit ذرّي بالنسبة للـ snapshot: لا قارئ يرى نصف commit.

## خطة التنفيذ (مراحل فرعية مختبرة، قياس قبل/بعد)

1. **P0-أ مسح بنطاق الجدول**: `chains.range((t,0)..=(t,MAX))` في scan/
   scan_at/table_row_count/تحقق Serializable/بناء فهرس/heap_ids/index supplement.
2. **P0-ب `Version.data: Arc<Record>`**: القراءات تجمع Arcs تحت القفل وتنسخ
   بعد تحريره؛ scan_with_workers يحرر القفل قبل النسخ المتوازي؛ إلغاء نسخ
   commit المتكررة. Arc يُبقي النسخة حية بعد vacuum — دلالة snapshot محفوظة.
3. **P0-ج checkpoint لا يعيد كتابة فهرس نظيف** (`persisted && stamp==commit_seq`).
4. **P1 فصل الأقفال**: `RwLock<State{chains,indexes,commit_seq,...}>` +
   `Mutex<TxnRegistry>` + `Mutex<Database>` + بوابة كتابة تسلسل
   commit/vacuum/checkpoint/register/save. القراء بلا انتظار fsync؛ النشر
   تحت `State.write` قصيرًا؛ إعادة تحقق unique/write-write تحت البوابة.
   ترتيب أقفال ثابت: write-gate ← state ← registry ← database (لا عكس).
5. **P1 خفض ذروة RAM الفتح**: مسح متدفق `scan_each` بدل تجسيد مضاعف،
   blobs كـ `Arc<str>`/إسقاط النص بعد فكّه حيث آمن، WAL replay متدفق إن أمكن
   دون تغيير صيغة.
6. **Vacuum تدريجي**: `vacuum_step(max_versions)` يقلم نسخًا ميتة بدفعات
   محدودة دون إعادة كتابة كاملة؛ الـ vacuum الكامل يبقى كما هو.
7. **WAL/group commit**: تجميع commits متزامنة خلف fsync واحد إن أمكن دون
   كسر ack-after-fsync؛ وإلا توثيق العائق وقياس كلفة fsync لكل commit.
8. **حجم القرص**: قياس مصدر التضخم (صفحات فهارس معادة، heap، WAL) وخفض ما
   يمكن دون تغيير صيغة (checkpoint نظيف، vacuum تدريجي، قص WAL).
9. **P2 نسخ كسولة عبر buffer pool** (metadata فقط في RAM + جلب عند الطلب):
   تغيير أكبر؛ يُنفذ فقط إن بقي وقت واختبارات كافية، وإلا يُوثق كخطوة تالية
   بتصميمه هنا ولا يُدّعى إنجازه.

## القياس

`crates/vazi-cli/examples/phase2_bench.rs`: تحميل جدولين، RSS، حجم قرص،
قراء نقطيون متزامنون، مسح متزامن، كتابات صغيرة متزامنة، زمن إعادة فتح.
يُشغّل قبل/بعد على نفس الجهاز بنفس المعاملات، وتُسجل الأرقام في تقرير المرحلة.

## نتائج التنفيذ (2026-12-21)

نُفذ: مسح بنطاق الجدول؛ إصلاح إزالة صف الفهرس التربيعية عند إعادة الفتح
(كانت O(n²): مسح شجرة كامل لكل صف متغير)؛ `Version.data: Arc<Record>`؛
فصل الأقفال (RwLock حالة + Mutex تخزين + بوابة كتابة، القراء لا ينتظرون
fsync الـ commit، النشر ذرّي)؛ read-sets خلف Mutex داخلي؛ checkpoint يتخطى
الفهارس النظيفة؛ `scan_each` متدفق لفتح المحرك؛ `vacuum_step` تدريجي
محدود الدفعات؛ WAL `sync_data` بدل `sync_all` للإلحاق؛
`VAZI_BUFFER_POOL_PAGES` لضبط الـ pool.

قياس قبل/بعد (`phase2_bench`، جدولان × 50 ألف صف، نفس الجهاز، VM مشتركة
فالأرقام متذبذبة عدا إعادة الفتح): إعادة الفتح 239.1s ← 1.7s؛ قراء نقطيون
متزامنون 66k ← 74–80k op/s؛ كتابات صغيرة متزامنة 1429 ← 672–2138 txn/s
(تذبذب عالٍ، لا ادعاء تحسن مؤكد)؛ RSS بعد التحميل ~330MB كما هو تقريبًا
(النسخ ما زالت في RAM)؛ حجم القرص ~63.8MB كما هو تقريبًا.

لم يُنفذ وبقي صراحة: نسخ كسولة عبر buffer pool (P2 — الحد الحقيقي للذاكرة،
يحتاج Database::get بـ &self وإلغاء ترقية cold عند القراءة)، group-commit
coalescing تلقائي لcommitters SQL المتزامنين (البدائية commit_batch موجودة
في التخزين)، تقليص صيغة السجل على القرص (يحتاج تغيير صيغة/ترحيل)،
auto-vacuum/auto-checkpoint دوري في السيرفر. RAM المستقرة ما زالت بحجم
البيانات تقريبًا؛ ما تحسن فعليًا: زمن إعادة الفتح، توازي القراء، عدم حجب
القراء بـ fsync، ذروة RAM الفتح، وكتابة checkpoint.
