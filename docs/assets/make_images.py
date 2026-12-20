#!/usr/bin/env python3
"""Vazi DB infographic images: 5 topics x EN/AR = 10 images (1280x720 JPG).
Reuses themes from make_media_pack; each topic carries its own concrete
example (leaderboard / shop+name-split+synthetic customers / orders API /
Arabic search+units / architecture layers) so nothing repeats one example."""
import os
from PIL import ImageDraw
import make_media_pack as mp

HERE = os.path.dirname(os.path.abspath(__file__))

ARCH = dict(slug="5-architecture",
 theme=dict(bg=(16, 20, 30), ink=(235, 240, 248), sub=(155, 168, 188),
      accent=(96, 165, 250), accent2=(52, 211, 153),
      card=(24, 31, 46), line=(42, 54, 76), dark=True),
 en=dict(title="Architecture", subtitle="Every layer is Vazi's own code"),
 ar=dict(title="المعمارية", subtitle="كل طبقة من كود فازي نفسه"))

ROWS = {
 "1-intro": dict(
  en=[("The problem", "score = 8450, but V2 wants a league"),
      ("The idea", "Stable FieldId across revisions"),
      ("See it live", "V1 sees 8450, V2 sees 84.50 + gold"),
      ("Engine", "Native Rust, WAL, MVCC, full SQL")],
  ar=[("المشكلة", "نقاط صحيحة، والجديد يريد دوريًا"),
      ("الفكرة", "هوية حقل ثابتة عبر الإصدارات"),
      ("شاهدها تعمل", "القديم والجديد على نفس الصفوف"),
      ("المحرك", "راست أصلي وتخزين ومعاملات")]),
 "2-features": dict(
  en=[("Compatibility Fabric", "Shop V1 + mobile V2 + web V3"),
      ("Evolution Gate", "Split full_name? Prove it first"),
      ("Privacy Twin", "Synthetic customers, no real phones"),
      ("Coordinator", "Approvals tracked, Raft HA")],
  ar=[("نسيج التوافق", "متجر وموبايل وويب معًا"),
      ("بوابة التطور", "تقسيم الاسم؟ أثبته أولًا"),
      ("التوأم الحافظ", "عملاء اصطناعيون بلا بيانات حقيقية"),
      ("المنسق", "اعتمادات متتبعة وتوفر عالٍ")]),
 "3-connect": dict(
  en=[("SDKs", "Rust, TypeScript, Python + 7 more"),
      ("GraphQL", "{ orders { id total status } }"),
      ("REST", "POST /v1/query, revision pinned"),
      ("Run it", "Docker compose, Prisma, frameworks")],
  ar=[("مكتبات", "راست وتايب سكريبت وبايثون وغيرها"),
      ("واجهة رسومية", "من الكتالوج الحي مباشرة"),
      ("واجهة رست", "تثبيت إصدار المخطط لكل عميل"),
      ("التشغيل", "دوكر وبريزما وأطر عمل جاهزة")]),
 "4-demo": dict(
  en=[("Arabic search", "Loose spelling still finds المدرسة"),
      ("Time travel", "SELECT ... AS OF REVISION 3"),
      ("Semantic types", "25 °C = 77 °F, 5 km = 5000 m"),
      ("Resilience", "Change feed + replica failover")],
  ar=[("بحث عربي", "ابحث بلا همزة أو تشكيل"),
      ("سفر زمني", "استعلم كما كانت قبل التعديل"),
      ("أنواع دلالية", "حرارة وطول ووزن بتحويل دقيق"),
      ("صمود", "تغذية تغييرات ونسخة احتياطية")]),
 "5-architecture": dict(
  en=[("Storage", "8 KiB CRC pages, WAL, B+Tree"),
      ("Transactions", "MVCC, three isolation levels"),
      ("Compatibility", "Pinned revisions, verified transforms"),
      ("Access", "SQL, REST, GraphQL, VZP, change feed")],
  ar=[("التخزين", "صفحات وسجل كتابة وفهارس شجرية"),
      ("المعاملات", "عزل متعدد المستويات وآمن"),
      ("التوافق", "إصدارات مثبتة وتحويلات موثّقة"),
      ("الوصول", "استعلامات وواجهات وتغذية تغييرات")]),
}

def image(topic, lang):
    th, c = topic["theme"], topic[lang]
    rtl = lang == "ar"
    img, d = mp.bg_frame(2.0, th)
    latin = c["title"].isascii()
    mp.txt(d, (mp.W/2, 92), c["title"],
           mp.font(mp.DEJA_B if latin else mp.KUFI_XB, 62), th["accent"],
           rtl and not latin)
    mp.txt(d, (mp.W/2, 152), c["subtitle"],
           mp.font(mp.KUFI_B if rtl else mp.DEJA_R, 32), th["sub"], rtl)
    y = 205
    for head, sub in ROWS[topic["slug"]][lang]:
        mp.card(d, [170, y, 1110, y + 104], th, 1.0, 20)
        dotx = 1040 if rtl else 240
        d.ellipse([dotx - 14, y + 38, dotx + 14, y + 66], fill=th["accent2"] + (255,))
        if rtl:
            mp.txt(d, (990, y + 34), head, mp.font(mp.KUFI_B, 36), th["ink"], True, anchor="rm")
            mp.txt(d, (990, y + 76), sub, mp.font(mp.SANS_R, 29), th["sub"], True, anchor="rm")
        else:
            mp.txt(d, (290, y + 34), head, mp.font(mp.DEJA_B, 34), th["ink"], False, anchor="lm")
            mp.txt(d, (290, y + 76), sub, mp.font(mp.DEJA_R, 29), th["sub"], False, anchor="lm")
        y += 122
    mp.txt(d, (mp.W/2, 700), "Vazi DB", mp.font(mp.DEJA_B, 26), th["sub"], False)
    return img

def main():
    for topic in mp.TOPICS + [ARCH]:
        for lang in ("en", "ar"):
            name = f"vazi-{topic['slug']}-{lang}-image.jpg"
            image(topic, lang).save(os.path.join(HERE, name), quality=85)
            print(name, os.path.getsize(os.path.join(HERE, name)))

if __name__ == "__main__":
    main()
