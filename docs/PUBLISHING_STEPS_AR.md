# خطوات النشر الرسمي لـ Vazi DB — دليل عربي

الحالة الحالية: **غير منشور (NOT PUBLISHED)** على أي سجل.
هذا الدليل يجهّز كل خطوة قبل التنفيذ. النشر نفسه قرار إبراهيم
حسابًا بحساب، ولا يُنفَّذ إلا بأمره الصريح لكل سجل.

## فحص توفر الأسماء (علني، بتاريخ إعداد هذا الدليل)

فُحصت الأسماء عبر واجهات السجلات العامة؛ كلها رجعت
«غير موجود» (404)، أي لا توجد حزمة بهذا الاسم وقت الفحص.
هذا **ليس حجزًا ولا ضمانًا**: الاسم يُحجز فعليًا لحظة أول نشر،
وقد يأخذه غيرك قبل ذلك.

| السجل | الاسم | نتيجة الفحص |
|---|---|---|
| crates.io | vazi وكل vazi-* (‏17 اسمًا: core/types/crypto/wal/storage/catalog/transform/schema/txn/sql/protocol/server/cli/rs/cluster/consensus/evolution) | غير مستخدم وقت الفحص |
| npm | ‎@vazi/database‎ | غير مستخدم؛ نطاق ‎@vazi‎ لم يظهر له حزم (توفر إنشاء المنظمة يُحسم عند التسجيل) |
| PyPI | vazi-python (وvazi أيضًا) | غير مستخدم وقت الفحص |
| NuGet | Vazi.Database | غير مستخدم وقت الفحص |
| pub.dev | vazi | غير مستخدم وقت الفحص |
| Packagist | vazi/vazi-php | غير مستخدم وقت الفحص |
| Docker Hub | ibrahim35pe/vazi | غير مستخدم وقت الفحص |
| Maven Central | io.vazi / com.vazi | **غير مفحوص كاسم**؛ يحتاج إثبات ملكية نطاق vazi.io / vazi.com أو تغيير groupId إلى io.github.ibrahim35pe |
| VS Code Marketplace | vazi-db | غير مفحوص؛ يُحسم عند إنشاء الناشر |
| Go / SwiftPM | عبر مستودع GitHub | لا سجل ولا حساب؛ يعتمد على الوسوم (tags) |

## قبل أي نشر (قائمة إلزامية)

- [ ] فحص العلامة التجارية الرسمي لاسم Vazi (المبدئي في
      `docs/TRADEMARK_PRELIMINARY.md` ليس تصريحًا قانونيًا):
      بحث رسمي في مصر وUSPTO وEUIPO وWIPO، وحجز النطاقات
      المرغوبة (مثل vazi.dev / vazi.io إن توفرت) قبل إعلان الاسم.
- [ ] CI أخضر كامل على المستودع (آخر تشغيل معروف 16/16).
- [ ] توحيد رقم الإصدار: `python3 scripts/check-versions.py --expect 0.1.0`
- [ ] تحديث CHANGELOG وملاحظات الإصدار.
- [ ] وسم الإصدار `v0.1.0` وإنشاء GitHub Release مسودة تُراجع
      قبل الإعلان، مرفقًا بها ثنائيات `dist/` و`SHA256SUMS`
      وSBOM إن توفر.
- [ ] إنشاء بيئة `release` محمية في إعدادات المستودع بمراجعين
      مطلوبين، وإضافة الأسرار (secrets) لكل سجل كما هو موضح
      أدناه — **الأسرار تُدخل في GitHub Secrets فقط، ولا تُرسل
      في المحادثة أبدًا ولا تُكتب في الكود**.

## ترتيب النشر المقترح

1. GitHub Release (الثنائيات والملاحظات) — الأساس الذي تشير
   إليه بقية القنوات.
2. GHCR (صورة Docker) — بلا حساب إضافي.
3. crates.io ثم npm ثم PyPI — القنوات الأساسية الثلاث.
4. NuGet وpub.dev وPackagist وGo وSwiftPM.
5. Maven Central وVS Code Marketplace أخيرًا (الأكثر إجراءات).

## لكل سجل: الحساب والخطوات

### 1) GitHub Release
- الحساب: موجود (Ibrahim35pe/VAZI-DB).
- إبراهيم: مراجعة المسودة والضغط على Publish.
- Muse: تجهيز الملاحظات والثنائيات والبصمات والوسم.

### 2) Docker — GHCR ثم Docker Hub اختياريًا
- GHCR: بلا حساب جديد؛ مهمة الإصدار تدفع
  `ghcr.io/ibrahim35pe/vazi:<tag>` و`:latest` بتوكن GitHub
  المدمج. بعد أول دفع: جعل الحزمة عامة من إعدادات الحزم.
- Docker Hub (اختياري): حساب + توكن وصول يُضاف كأسرار
  `DOCKERHUB_USERNAME` / `DOCKERHUB_TOKEN`.

### 3) crates.io
- الحساب: تسجيل بدخول GitHub وتأكيد البريد.
- إبراهيم: إنشاء توكن نشر وإضافته سرًّا باسم
  `CARGO_REGISTRY_TOKEN` في GitHub Secrets.
- Muse: تشغيل workflow الإصدار يدويًا بوسم `v*` وخيار
  `publish_registries=true`؛ ينشر بترتيب الاعتماديات.
- تنبيه: إصدارات crates دائمة؛ الخاطئ يُسحب (yank) ولا يُحذف.
  تجربة جافة أولًا: `cargo package --list -p vazi-core`.

### 4) npm — ‎@vazi/database‎
- الحساب: حساب npm ثم إنشاء منظمة ‎@vazi‎ (إن كانت متاحة).
- إبراهيم: توكن دقيق بصلاحية نشر لنطاق ‎@vazi‎، يُضاف سرًّا
  `NPM_TOKEN`.
- Muse: `npm pack --dry-run` للمراجعة ثم النشر عبر workflow.

### 5) PyPI — vazi-python
- الحساب: حساب PyPI مع تفعيل التحقق بخطوتين (إلزامي).
- إبراهيم: توكن API يُضاف سرًّا `PYPI_API_TOKEN`، أو إعداد
  Trusted Publishing للمستودع (الأفضل، بلا توكن).
- Muse: النشر عبر workflow بعد الإعداد.

### 6) NuGet — Vazi.Database
- الحساب: nuget.org بدخول Microsoft/GitHub.
- إبراهيم: مفتاح API بصلاحية دفع `Vazi.*` يُضاف سرًّا
  `NUGET_API_KEY`.
- Muse: النشر عبر workflow.

### 7) pub.dev — vazi
- الحساب: حساب Google وناشر موثّق على pub.dev.
- إبراهيم: تسجيل الدخول محليًا مرة واحدة؛ بيانات الاعتماد
  تُضاف سرًّا `PUB_CREDENTIALS` أو يُفعَّل النشر الآلي OIDC.
- Muse: `dart pub publish --dry-run` ثم النشر.

### 8) Packagist — vazi/vazi-php
- الحساب: Packagist بدخول GitHub.
- ملحوظة بنيوية: Packagist يتوقع `composer.json` في جذر
  المستودع؛ الحل فصل `sdk/php` في مستودع مستقل أو التحقق من
  قبول المجلد الفرعي — قرار إبراهيم.
- لا أسرار؛ الإصدار من وسوم git.

### 9) Go modules
- لا حساب ولا سجل. الوسم الفرعي إلزامي:
  `git tag sdk/go/v0.1.0 && git push origin sdk/go/v0.1.0`
- التحقق بعدها: `go list -m github.com/Ibrahim35pe/vazi/sdk/go@v0.1.0`

### 10) SwiftPM
- لا حساب. `Package.swift` في `sdk/swift/` وSwiftPM يشترط
  الجذر للاعتماديات البعيدة؛ الحل مستودع مرآة (مثل
  Ibrahim35pe/vazi-swift) يُوسم، أو Package.swift جذري —
  قرار إبراهيم.

### 11) Maven Central — Java/Kotlin/JDBC
- الحساب: Sonatype Central Portal.
- عقبة النطاق: `io.vazi` و`com.vazi` يشترطان ملكية
  vazi.io / vazi.com (سجل DNS TXT). البديل بلا نطاق:
  تغيير groupId إلى `io.github.ibrahim35pe` قبل النشر.
- إبراهيم: مفتاح GPG ونشر المفتاح العام، وأسرار
  `MAVEN_USERNAME` / `MAVEN_PASSWORD` / `GPG_PRIVATE_KEY` /
  `GPG_PASSPHRASE`.
- Muse: تعديل groupId إن اختار البديل، والنشر عبر workflow.

### 12) VS Code Marketplace
- الحساب: منظمة Azure DevOps وناشر `vazi-db`.
- إبراهيم: توكن PAT بصلاحية Marketplace Manage يُضاف سرًّا
  `VSCE_PAT`.
- قبل النشر: تجربة الإضافة في VS Code حقيقي (لم تُجرَّب بعد).

## من يفعل ماذا

- **إبراهيم فقط**: إنشاء الحسابات، إثبات الهوية/النطاقات،
  إنشاء التوكنات وإدخالها في GitHub Secrets بنفسه، قرارات
  الاسم والعلامة التجارية، والضغط النهائي على Publish.
  لا يُطلب منه إرسال أي توكن في المحادثة أبدًا.
- **Muse**: تجهيز الحزم والبيانات والوسوم والملاحظات،
  التجارب الجافة (dry-run)، تشغيل workflows بعد إضافة
  الأسرار، والتحقق من ظهور كل حزمة بعد نشرها ومتابعة CI.

## بعد النشر

- تحديث README: إزالة «NOT PUBLISHED» وروابط التثبيت الحقيقية.
- إعلان الإصدار ومراقبة أول تقارير مستخدمين.
- أي إصلاح بعد النشر يكون إصدارًا جديدًا (0.1.1) لا تعديلًا
  على المنشور.
