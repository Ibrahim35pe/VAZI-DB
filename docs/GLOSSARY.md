# Vazi DB — Glossary / مسرد المصطلحات

Plain-language definitions of the terms Vazi uses, in English and
Arabic. تعريفات مبسطة للمصطلحات المستخدمة في Vazi، بالإنجليزية والعربية.

| Term | Meaning | بالعربية |
|---|---|---|
| **Schema revision** | An immutable, fingerprinted snapshot of the schema. Every DDL change commits a new revision; old ones stay readable while clients pin them. | نسخة ثابتة من بنية البيانات؛ كل تغيير ينشئ نسخة جديدة والقديمة تفضل شغالة لمن يعتمد عليها |
| **FieldId / TableId** | Stable identities for fields/tables, never reused. A rename changes the name, never the identity. | هوية ثابتة للحقل أو الجدول لا تتغير مع إعادة التسمية ولا تُستخدم مرة أخرى |
| **CanonicalPropertyId** | The identity of a logical property across representations (e.g. `price_cents` and `price` are one property). | هوية الخاصية المنطقية نفسها عبر أشكالها المختلفة |
| **Revision pinning** | A session declares which schema revision it speaks; names/types resolve against that revision. | تثبيت الجلسة على نسخة مخطط معينة تتكلم بلغتها |
| **Lease** | A live session's hold on a revision; a revision cannot retire while leases pin it. | عقد جلسة حيّة يمنع تقاعد النسخة ما دامت مستخدمة |
| **Transform** | A deterministic, typed conversion between representations of one property, classified lossless/lossy/etc. | تحويل محدد النوع بين شكلين للخاصية نفسها، مصنّف حسب فقدان البيانات |
| **Projection** | Translating stored canonical values into a pinned revision's shape (and back on write). | ترجمة القيم المخزنة إلى شكل النسخة المثبّتة والعكس عند الكتابة |
| **Migration lifecycle** | DRAFT → VALIDATED → STAGED → SERVING → DRAINING → RETIRED, with rollback only via a verified inverse. | دورة حياة الترحيل من المسودة حتى التقاعد، والتراجع بعكس مُتحقق منه فقط |
| **Compatibility Fabric** | Registered client generations (v1/v2/v3) on the same data, with a dependency graph and retirement guard. | نسيج التوافق: أجيال تطبيقات مسجلة على البيانات نفسها مع حارس تقاعد |
| **Verified Evolution Gate** | A dangerous schema change must first pass on an isolated copy — recorded queries replayed, results compared — before it may touch real data. Fail-closed. | بوابة التطور الموثّقة: التغيير الخطير يثبت سلامته في نسخة معزولة أولًا |
| **Privacy Data Twin** | A synthetic test database preserving relations/distributions without copying personal records, with a measurable privacy budget. | التوأم الحافظ للخصوصية: قاعدة اختبار صناعية بنفس الخصائص دون بيانات شخصية |
| **Evolution Coordinator** | Serializes and approval-tracks evolution operations across Fabric, Gate and Twin. | منسق التطور: يرتب العمليات ويتتبع الاعتمادات ويمنع التعارض |
| **MVCC** | Multi-version concurrency control: readers see a snapshot, writers create new versions. | التحكم في التزامن متعدد النسخ: القراءة من لقطة والكتابة بنسخ جديدة |
| **WAL** | Write-ahead log: commits are fsynced to the log before the reply; recovery replays committed work. | سجل الكتابة المسبقة: الحفظ في السجل قبل الرد، والاسترجاع بإعادة التشغيل |
| **LSN** | Log sequence number: the position of a WAL frame; PITR restores up to a target LSN. | رقم تسلسل السجل: موضع الإطار، والاسترجاع الزمني حتى نقطة معينة |
| **PITR** | Point-in-time recovery: base backup + archived WAL replayed to a target moment. | الاسترجاع لنقطة زمنية: نسخة أساسية + إعادة سجل حتى لحظة محددة |
| **VZP/1** | Vazi's native framed binary wire protocol (revision pin, prepared statements, coded errors). | بروتوكول الاتصال الثنائي الأصلي لقاعدة فازي |
| **Semantic type** | A type carrying meaning and rules: `MONEY(USD)`, `LENGTH`, `TEMPERATURE`, `EMAIL`, `GEO`… Dimensions cannot mix; conversion is exact. | نوع دلالي يحمل معنى وقواعد، مثل الفلوس بالعملة والطول والحرارة |
| **Flashback** | `AS OF TIMESTAMP` row history, as far back as vacuum retention allows. | السفر الزمني لقيم الصفوف في لحظة سابقة |
| **Branch (database)** | A copy-on-write fork of a database for testing migrations; promote or discard. | فرع قاعدة بيانات للتجربة الآمنة قبل التطبيق |
| **Change feed** | A resumable stream of changes, translated to each subscriber's pinned revision. | بث تغييرات قابل للاستئناف، مترجم لنسخة كل مشترك |
| **Lineage** | Per-field record of who wrote a value, when, and under which revision. | تتبع أصل كل قيمة: من كتبها ومتى وبأي نسخة مخطط |
| **Data-quality contract** | A declared rule (non-null, unique, range, freshness…) evaluated against live data. | عقد جودة بيانات: قاعدة معلنة تُفحص على البيانات الحية |
| **Epsilon (ε)** | The Data Twin's measurable privacy budget: smaller means stronger privacy, less statistical utility. DP-style accounting, not a formal DP guarantee. | ميزانية الخصوصية القابلة للقياس في التوأم الصناعي |
| **Honest label** | Vazi's rule that unbuilt/untested/partial features are labelled as such everywhere. | قاعدة الصراحة: كل ما لم يُبنَ أو يُختبر يُسمّى باسمه |

See also: [ARCHITECTURE.md](ARCHITECTURE.md),
[SCHEMA_EVOLUTION.md](SCHEMA_EVOLUTION.md),
[EVOLUTION_FABRIC.md](EVOLUTION_FABRIC.md),
[SQL_REFERENCE.md](SQL_REFERENCE.md).
