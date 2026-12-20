# Vazi DB — Evolution Fabric Specification / مواصفة نسيج التطوّر

> Source: Ibrahim's specification for the four Evolution Fabric
> components, saved faithfully (Arabic + English headings). This is the
> *specification*; implementation status and honest limits live in
> [EVOLUTION_FABRIC.md](EVOLUTION_FABRIC.md). Additions only: existing
> behaviour is preserved, nothing is mock/fake, nothing is published or
> pushed by this work.
>
> المصدر: مواصفة إبراهيم لمكوّنات نسيج التطوّر الأربعة، محفوظة كما هي
> (عناوين بالعربية والإنجليزية). هذه هي *المواصفة*؛ حالة التنفيذ
> والحدود الصادقة في [EVOLUTION_FABRIC.md](EVOLUTION_FABRIC.md).
> إضافات فقط: السلوك الحالي محفوظ، لا شيء وهمي، ولا يُنشر أو يُدفع شيء.

The Evolution Fabric builds on what VAZI already has: revision
pinning/leases, branches (copy-on-write), workload record/replay,
compatibility report, field lineage, and the REST API.

يبني نسيج التطوّر على ما لدى VAZI أصلًا: تثبيت النسخ/عقود الجلسات،
الفروع (نسخ عند الكتابة)، تسجيل عبء العمل وإعادة تشغيله، تقرير
التوافق، تتبّع أصل الحقول، وواجهة REST.

---

## 1. Schema Compatibility Fabric / نسيج توافق المخطط

Multiple client generations keep working against one evolving schema.

أجيال متعددة من العملاء تظل تعمل على مخطط واحد يتطوّر.

- **Client Schema Identity / هوية مخطط العميل** — registered clients
  pinned to schema revisions. / عملاء مسجَّلون مثبَّتون على نسخ مخطط.
- **Schema Dependency Graph / رسم اعتماديات المخطط** — which
  tables/columns each registered client depends on, derived from
  registered queries/contracts. / الجداول/الأعمدة التي يعتمد عليها كل
  عميل مسجَّل، مستنتجة من الاستعلامات/العقود المسجَّلة.
- **Compatibility Mapper / مُحوِّل التوافق** — translate old/new
  requests to current storage, extending the existing projection. /
  ترجمة الطلبات القديمة/الجديدة إلى التخزين الحالي، امتدادًا للإسقاط
  الموجود.
- **Schema Retirement Guard / حارس تقاعد المخطط** — block retiring a
  column/revision while a registered consumer depends on it. / منع
  تقاعد عمود/نسخة ما دام مستهلك مسجَّل يعتمد عليه.
- **Compatibility Validator / مُتحقِّق التوافق** — pre-activation check
  across all registered consumers. / فحص قبل التفعيل عبر كل
  المستهلكين المسجَّلين.

Acceptance: 3 concurrent client generations (v1/v2/v3) reading/writing
the same logical data correctly; retirement blocked while dependent,
allowed after deregistration.

القبول: 3 أجيال عملاء متزامنة (v1/v2/v3) تقرأ/تكتب نفس البيانات
المنطقية بشكل صحيح؛ التقاعد ممنوع أثناء الاعتماد، ومسموح بعد إلغاء
التسجيل.

## 2. Verified Evolution Gate / بوابة التطوّر المُتحقَّق منها

A dangerous structural change is proven in an isolated copy-on-write
branch first, before it ever touches the real database:

يُبرهَن على التغيير الهيكلي الخطير أولًا في فرع معزول (نسخ عند
الكتابة)، قبل أن يلمس قاعدة البيانات الحقيقية:

- apply the change on the branch / تطبيق التغيير على الفرع
- replay recorded real queries / إعادة تشغيل استعلامات حقيقية مسجَّلة
- compare before/after results / مقارنة النتائج قبل/بعد
- check constraints / foreign keys / integrity / فحص القيود والمفاتيح
  الخارجية والسلامة
- measure performance/resource impact / قياس أثر الأداء/الموارد
- produce an evidence report (JSON + human, Arabic + English summary) /
  إنتاج تقرير أدلة (JSON + نص مقروء، ملخص بالعربية والإنجليزية)
- fail-closed: real application only after configurable safety
  thresholds pass / الإغلاق عند الشك: التطبيق الحقيقي فقط بعد اجتياز
  عتبات أمان قابلة للضبط

Available via CLI + API. / متاحة عبر CLI + API.

Acceptance: a breaking change is blocked with evidence; a safe change
passes and applies.

القبول: تغيير كاسر يُمنع مع الأدلة؛ تغيير آمن يجتاز ويُطبَّق.

## 3. Privacy-Preserving Data Twin / توأم البيانات الحافظ للخصوصية

A synthetic database preserving relations/foreign keys, statistical
distributions, correlations, record-size variance, rare values/edge
cases, and constraints.

قاعدة بيانات اصطناعية تحافظ على العلاقات/المفاتيح الخارجية،
والتوزيعات الإحصائية، والارتباطات، وتباين حجم السجلات، والقيم
النادرة/الحالات الحدّية، والقيود.

- **Schema-Aware Generator / مولّد واعٍ بالمخطط**
- **Statistical Distribution Learner / متعلّم التوزيعات الإحصائية**
- **Relational Dependency Preserver / حافظ الاعتماديات العلائقية**
- **Privacy Budget Manager / مدير ميزانية الخصوصية** — DP-style noise
  with a measurable epsilon budget + report; label honestly what
  guarantee is/isn't provided; do not claim formal differential
  privacy if the mechanism doesn't provide it. / ضوضاء بأسلوب الخصوصية
  التفاضلية مع ميزانية إبسيلون قابلة للقياس + تقرير؛ تسمية صادقة لما
  يُقدَّم وما لا يُقدَّم من ضمان؛ لا ادّعاء خصوصية تفاضلية رسمية إن لم
  توفّرها الآلية.
- **Synthetic Data Validator / مُتحقِّق البيانات الاصطناعية** —
  FK/constraint integrity. / سلامة المفاتيح الخارجية/القيود.
- **Data Similarity Analyzer / محلّل تشابه البيانات** — utility vs
  leakage report. / تقرير المنفعة مقابل التسرّب.

Available via CLI. / متاح عبر CLI.

Acceptance: the twin passes FK checks; distributions within stated
tolerance of the source; no original personal values copied (verified
programmatically); privacy report produced.

القبول: التوأم يجتاز فحوص المفاتيح الخارجية؛ التوزيعات ضمن التسامح
المُعلن من المصدر؛ لا قيم شخصية أصلية منسوخة (يُتحقَّق برمجيًا)؛
يُنتَج تقرير الخصوصية.

## 4. Evolution Coordinator / منسّق التطوّر

Coordinates Fabric + Gate + Twin:

ينسّق النسيج + البوابة + التوأم:

- manages/orders evolution operations / يدير/يرتّب عمليات التطوّر
- tracks approvals / يتتبّع الموافقات
- monitors component status/results / يراقب حالة/نتائج المكوّنات
- serializes evolution operations (locking) so there is no conflict
  with integrity or running transactions / يُسلسِل عمليات التطوّر
  (قفل) فلا تعارض مع السلامة أو المعاملات الجارية
- gate approval required before activation via the coordinator /
  موافقة البوابة مطلوبة قبل التفعيل عبر المنسّق

CLI/API status view. / عرض حالة عبر CLI/API.

Acceptance: concurrent evolution attempts are serialized (one
waits/is rejected clearly); activation without gate approval is
refused.

القبول: محاولات التطوّر المتزامنة تُسلسَل (واحدة تنتظر/تُرفض
بوضوح)؛ التفعيل دون موافقة البوابة مرفوض.
