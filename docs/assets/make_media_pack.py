#!/usr/bin/env python3
"""Vazi DB media pack: 4 topics x 2 languages = 8 videos (30s, 1280x720)
+ 8 posters. PIL + ffmpeg. Each topic has its own theme; the EN/AR pair
shares the theme so they look matching side by side in the README.

Outputs in this folder:
  vazi-1-intro-en.mp4 / vazi-1-intro-ar.mp4 (+ -poster.jpg each)
  vazi-2-features-{en,ar}.mp4, vazi-3-connect-{en,ar}.mp4,
  vazi-4-demo-{en,ar}.mp4
"""
import math, os, subprocess, sys
from PIL import Image, ImageDraw, ImageFont

W, H, FPS, DUR = 1280, 720, 24, 30.0
HERE = os.path.dirname(os.path.abspath(__file__))
FD = "/usr/share/fonts/truetype/noto/"
KUFI_XB = FD + "NotoKufiArabic-ExtraBold.ttf"
KUFI_B = FD + "NotoKufiArabic-Bold.ttf"
SANS_B = FD + "NotoSansArabic-Bold.ttf"
SANS_R = FD + "NotoSansArabic-Regular.ttf"
DEJA_B = "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf"
DEJA_R = "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf"
MONO_B = "/usr/share/fonts/truetype/dejavu/DejaVuSansMono-Bold.ttf"
MONO_R = "/usr/share/fonts/truetype/dejavu/DejaVuSansMono.ttf"

_fonts = {}
def font(path, size):
    k = (path, size)
    if k not in _fonts:
        _fonts[k] = ImageFont.truetype(path, size)
    return _fonts[k]

def ease(x):
    x = max(0.0, min(1.0, x))
    return 1 - (1 - x) ** 3

def fade(t, t0, t1, dur=0.5):
    return ease((t - t0) / dur) * (1 - ease((t - (t1 - dur)) / dur))

def mix(c, bg, a):
    return tuple(int(bg[i] + (c[i] - bg[i]) * a) for i in range(3))

# ---------------------------------------------------------------- content
# scene = (heading, [(kind, text), ...])  kind: b=bullet c=code big=big line
TOPICS = [
 dict(slug="1-intro", theme=dict(bg=(13, 22, 38), ink=(235, 242, 248),
      sub=(160, 178, 198), accent=(0, 200, 180), accent2=(255, 160, 60),
      card=(22, 34, 54), line=(40, 58, 84), dark=True),
  en=dict(title="Vazi DB", subtitle="The database that evolves with your app",
   scenes=[
    ("The problem", [("b", "Change the schema, break the old app"),
                     ("b", "Flag-day migrations stop everything"),
                     ("b", "price_cents = 1050 vs price = 10.50 USD"),
                     ("b", "Same fact, two generations")]),
    ("The idea", [("big", "One database. Every generation."),
                  ("b", "Stable field identity, never reused"),
                  ("b", "Immutable schema revisions"),
                  ("b", "Verified semantic transforms")]),
    ("See it live", [("c", "V1 writes  price_cents = 1050"),
                     ("c", "V2 reads   price = 10.50 USD"),
                     ("c", "V2 writes  price = 12.75 USD"),
                     ("c", "V1 reads   price_cents = 1275")]),
    ("Built from scratch", [("b", "Native Rust engine, own storage + WAL"),
                            ("b", "MVCC transactions, full SQL"),
                            ("b", "No SQLite or Postgres underneath"),
                            ("b", "Open source, Apache-2.0")]),
   ], cta="Evolve your schema. Keep every app running."),
  ar=dict(title="Vazi DB", subtitle="قاعدة بيانات تتطوّر مع تطبيقك",
   scenes=[
    ("المشكلة", [("b", "غيّرت المخطط، فانكسر التطبيق القديم"),
                 ("b", "الترحيل الإجباري يوقف كل شيء"),
                 ("b", "السعر بالسنت أو بالدولار؟"),
                 ("b", "نفس الحقيقة بصيغتين مختلفتين")]),
    ("الفكرة", [("big", "قاعدة واحدة، وكل الأجيال تعمل"),
                ("b", "هوية حقول ثابتة لا تُعاد أبدًا"),
                ("b", "إصدارات مخطط لا تتغيّر"),
                ("b", "تحويلات دلالية موثّقة")]),
    ("شاهدها تعمل", [("c", "V1 writes  price_cents = 1050"),
                     ("c", "V2 reads   price = 10.50 USD"),
                     ("c", "V2 writes  price = 12.75 USD"),
                     ("c", "V1 reads   price_cents = 1275")]),
    ("مبنية من الصفر", [("b", "محرك أصلي بلغة راست وتخزين خاص"),
                        ("b", "معاملات ولغة استعلام كاملة"),
                        ("b", "بدون أي قاعدة أخرى تحتها"),
                        ("b", "مفتوحة المصدر برخصة أباتشي")]),
   ], cta="طوّر مخططك، ودَع كل تطبيقاتك تعمل")),
 dict(slug="2-features", theme=dict(bg=(250, 247, 240), ink=(24, 38, 52),
      sub=(96, 110, 124), accent=(124, 58, 237), accent2=(245, 124, 0),
      card=(255, 255, 255), line=(224, 216, 200), dark=False),
  en=dict(title="Top Features", subtitle="What makes Vazi different",
   scenes=[
    ("Compatibility Fabric", [("b", "V1, V2 and V3 clients together"),
                              ("b", "Dependency graph per application"),
                              ("b", "Retirement guard blocks unsafe drops"),
                              ("b", "Compatibility checked before activation")]),
    ("Verified Evolution Gate", [("b", "Dangerous change? Prove it first"),
                                 ("b", "Isolated copy-on-write test space"),
                                 ("b", "Real recorded queries replayed"),
                                 ("b", "Results, integrity, speed compared")]),
    ("Privacy Data Twin", [("b", "Synthetic test database, safely"),
                            ("b", "Relations and distributions preserved"),
                            ("b", "Zero original personal values"),
                            ("b", "Measurable privacy budget report")]),
    ("And much more", [("b", "Evolution Coordinator for approvals"),
                       ("b", "Time travel, branches, flashback"),
                       ("b", "GraphQL, full-text, geo, partitioning"),
                       ("b", "Replication and consensus HA")]),
   ], cta="Schema evolution, enforced by the database."),
  ar=dict(title="أهم المميزات", subtitle="ما الذي يميّز فازي؟",
   scenes=[
    ("نسيج التوافق", [("b", "ثلاثة أجيال تطبيقات تعمل معًا"),
                      ("b", "رسم اعتماد لكل تطبيق"),
                      ("b", "حارس يمنع الحذف غير الآمن"),
                      ("b", "فحص التوافق قبل التفعيل")]),
    ("بوابة التطور الموثّقة", [("b", "تغيير خطير؟ أثبت سلامته أولًا"),
                               ("b", "نسخة اختبار معزولة تمامًا"),
                               ("b", "إعادة تشغيل استعلامات حقيقية"),
                               ("b", "مقارنة النتائج والسلامة والسرعة")]),
    ("التوأم الحافظ للخصوصية", [("b", "قاعدة اختبار اصطناعية آمنة"),
                                ("b", "العلاقات والتوزيعات محفوظة"),
                                ("b", "صفر قيم شخصية أصلية"),
                                ("b", "تقرير خصوصية قابل للقياس")]),
    ("والمزيد", [("b", "منسق تطور يدير الاعتمادات"),
                 ("b", "سفر زمني وفروع واسترجاع"),
                 ("b", "بحث نصي وجغرافي وتقسيم جداول"),
                 ("b", "تكرار وتوفر عالٍ بالتوافق")]),
   ], cta="تطوّر المخطط، تفرضه القاعدة نفسها")),
 dict(slug="3-connect", theme=dict(bg=(10, 26, 24), ink=(232, 245, 240),
      sub=(150, 185, 175), accent=(45, 212, 160), accent2=(251, 191, 36),
      card=(16, 40, 36), line=(30, 66, 58), dark=True),
  en=dict(title="Connect Anything", subtitle="SDKs, APIs and frameworks",
   scenes=[
    ("Official SDKs", [("c", "Rust        vazi"),
                       ("c", "TypeScript  @vazi/database"),
                       ("c", "Python      vazi"),
                       ("b", "Plus Go, Java, Kotlin, PHP, .NET, Swift, Dart")]),
    ("Query in seconds", [("c", "const db = await Vazi.connect(url)"),
                          ("c", "await db.query("),
                          ("c", "  'SELECT * FROM products')"),
                          ("b", "Pin a schema revision per client")]),
    ("APIs built in", [("b", "REST and WebSocket change feed"),
                       ("b", "GraphQL from the live catalog"),
                       ("b", "PostgreSQL wire compatibility"),
                       ("b", "Native VZP protocol with TLS")]),
    ("Frameworks", [("b", "Prisma, Drizzle, Express, Fastify"),
                    ("b", "Django, FastAPI, Flask, SQLAlchemy"),
                    ("b", "Docker image and CI included"),
                    ("b", "VS Code extension for tooling")]),
   ], cta="Your stack. Vazi underneath."),
  ar=dict(title="اربط أي شيء", subtitle="مكتبات وواجهات وأطر عمل",
   scenes=[
    ("مكتبات رسمية", [("c", "Rust        vazi"),
                      ("c", "TypeScript  @vazi/database"),
                      ("c", "Python      vazi"),
                      ("b", "ومعها لغات أخرى كثيرة")]),
    ("استعلم في ثوانٍ", [("c", "const db = await Vazi.connect(url)"),
                         ("c", "await db.query("),
                         ("c", "  'SELECT * FROM products')"),
                         ("b", "ثبّت إصدار المخطط لكل عميل")]),
    ("واجهات مدمجة", [("b", "واجهة رست وتغذية تغييرات حية"),
                      ("b", "واجهة رسومية من الكتالوج الحي"),
                      ("b", "توافق مع بروتوكول بوستجرس"),
                      ("b", "بروتوكول خاص مشفّر الاتصال")]),
    ("أطر العمل", [("b", "تكاملات جاهزة ومتختبرة"),
                   ("b", "للويب والخوادم والتطبيقات"),
                   ("b", "حاوية دوكر وتكامل مستمر"),
                   ("b", "إضافة محرر لأدوات المطور")]),
   ], cta="تقنياتك أنت، وفازي تحتها")),
 dict(slug="4-demo", theme=dict(bg=(26, 16, 40), ink=(243, 238, 255),
      sub=(190, 175, 220), accent=(255, 105, 180), accent2=(0, 210, 255),
      card=(40, 27, 62), line=(68, 48, 100), dark=True),
  en=dict(title="Try It Live", subtitle="A real game on Vazi DB",
   scenes=[
    ("Star Hunter demo", [("b", "A playable Arabic web game"),
                          ("b", "Players, scores, leaderboard in Vazi"),
                          ("b", "Built like an outside developer"),
                          ("b", "Schema evolved while it ran")]),
    ("One command", [("c", "$ vazi demo"),
                     ("b", "Seeds data and starts the demo"),
                     ("b", "Studio and portal included"),
                     ("b", "No account, no cloud needed")]),
    ("Developer experience", [("b", "Errors that suggest the fix"),
                              ("b", "Arabic and English messages"),
                              ("b", "Arabic full-text search built in"),
                              ("b", "Plain-language EXPLAIN")]),
    ("Start now", [("c", "$ cargo build --release"),
                   ("c", "$ vazi sql ./data \"SELECT 1\""),
                   ("b", "244 engine tests, all green"),
                   ("b", "Apache-2.0, build from source")]),
   ], cta="github.com/Ibrahim35pe/vazi"),
  ar=dict(title="جرّبها بنفسك", subtitle="لعبة حقيقية على قاعدة فازي",
   scenes=[
    ("لعبة صيّاد النجوم", [("b", "لعبة ويب عربية قابلة للعب"),
                           ("b", "اللاعبون والنقاط والترتيب في فازي"),
                           ("b", "مبنية كمطور خارجي تمامًا"),
                           ("b", "تطوّر المخطط وهي تعمل")]),
    ("أمر واحد", [("c", "$ vazi demo"),
                  ("b", "يجهّز البيانات ويشغّل العرض"),
                  ("b", "الاستوديو والبوابة مشمولان"),
                  ("b", "بدون حساب وبدون سحابة")]),
    ("تجربة المطور", [("b", "أخطاء تقترح الإصلاح"),
                      ("b", "رسائل بالعربية والإنجليزية"),
                      ("b", "بحث نصي عربي مدمج"),
                      ("b", "شرح استعلام بلغة بسيطة")]),
    ("ابدأ الآن", [("c", "$ cargo build --release"),
                   ("c", "$ vazi sql ./data \"SELECT 1\""),
                   ("b", "اختبارات المحرك كلها خضراء"),
                   ("b", "مفتوحة المصدر، ابنها من المصدر")]),
   ], cta="github.com/Ibrahim35pe/vazi")),
]

SCENE_T = [0, 6, 12, 18, 24]  # title, 4 scenes... title+3? -> title,4,cta = 6 slots
# layout: 0-5 title, 5-11 s1, 11-17 s2, 17-23 s3, 23-27 s4, 27-30 cta

def txt(d, xy, s, fnt, fill, rtl, anchor="mm"):
    if rtl:
        d.text(xy, s, font=fnt, fill=fill, anchor=anchor,
               direction="rtl", language="ar")
    else:
        d.text(xy, s, font=fnt, fill=fill, anchor=anchor)

def bg_frame(t, th):
    img = Image.new("RGB", (W, H), th["bg"])
    d = ImageDraw.Draw(img, "RGBA")
    for i, (cx, cy, r, col) in enumerate([
            (1150, 80, 210, th["accent"]), (90, 650, 180, th["accent2"]),
            (1220, 620, 120, th["accent2"]), (60, 90, 100, th["accent"])]):
        dx = math.sin(t * 0.35 + i * 1.7) * 18
        dy = math.cos(t * 0.28 + i * 2.1) * 14
        d.ellipse([cx + dx - r, cy + dy - r, cx + dx + r, cy + dy + r],
                  fill=col + (30 if th["dark"] else 26,))
    d.rectangle([0, 0, W, 10], fill=th["accent"])
    d.rectangle([0, 10, W, 15], fill=th["accent2"])
    return img, d

def card(d, box, th, a=1.0, radius=24):
    x0, y0, x1, y1 = box
    d.rounded_rectangle(box, radius, fill=th["card"] + (int(255 * a),),
                        outline=th["line"] + (int(255 * a),), width=2)

def render(t, topic, lang):
    th, c = topic["theme"], topic[lang]
    rtl = lang == "ar"
    img, d = bg_frame(t, th)
    head_f = font(KUFI_XB if rtl else DEJA_B, 54)
    # title scene 0-5
    a = fade(t, 0, 5.4)
    if a > 0:
        rise = (1 - ease(t / 0.7)) * 40
        latin = c["title"].isascii()
        txt(d, (W/2, 270 - rise), c["title"],
            font(DEJA_B if latin else KUFI_XB, 92), mix(th["accent"], th["bg"], a),
            rtl and not latin)
        txt(d, (W/2, 380 - rise), c["subtitle"],
            font(KUFI_B if rtl else DEJA_R, 40), mix(th["ink"], th["bg"], a), rtl)
        txt(d, (W/2, 500), "Vazi DB" if rtl else "فازي",
            font(DEJA_B if rtl else KUFI_B, 34), mix(th["sub"], th["bg"], a), not rtl)
    # content scenes
    bounds = [(5, 11), (11, 17), (17, 23), (23, 27.4)]
    for si, (t0, t1) in enumerate(bounds):
        a = fade(t, t0, t1 + 0.4)
        if a <= 0:
            continue
        heading, rows = c["scenes"][si]
        lt = t - t0
        txt(d, (W/2, 105), heading, head_f, mix(th["ink"], th["bg"], a), rtl)
        d.rectangle([W/2 - 70, 150, W/2 + 70, 157], fill=th["accent"] + (int(255*a),))
        y = 235
        for ri, (kind, s) in enumerate(rows):
            aa = a * ease((lt - 0.35 - ri * 0.55) / 0.5)
            if aa <= 0:
                y += 104
                continue
            slide = (1 - ease((lt - 0.35 - ri * 0.55) / 0.5)) * (50 if rtl else -50)
            if kind == "big":
                txt(d, (W/2, y + 30), s, font(KUFI_XB if rtl else DEJA_B, 52),
                    mix(th["accent"], th["bg"], aa), rtl)
            elif kind == "c":
                card(d, [240 + slide, y - 8, 1040 + slide, y + 72], th, aa, 16)
                d.text((275 + slide, y + 32), s, font=font(MONO_B, 31),
                       fill=mix(th["accent2"] if th["dark"] else th["accent"],
                                th["card"], aa), anchor="lm")
            else:
                card(d, [190 + slide, y - 8, 1090 + slide, y + 72], th, aa, 18)
                dotx = 1025 + slide if rtl else 255 + slide
                d.ellipse([dotx - 13, y + 19, dotx + 13, y + 45],
                          fill=th["accent"] + (int(255 * aa),))
                if rtl:
                    txt(d, (975 + slide, y + 30), s, font(SANS_B, 35),
                        mix(th["ink"], th["card"], aa), True, anchor="rm")
                else:
                    txt(d, (305 + slide, y + 30), s, font(DEJA_R, 34),
                        mix(th["ink"], th["card"], aa), False, anchor="lm")
            y += 104
    # cta 27.4-30
    a = fade(t, 27.2, 30.5, dur=0.6)
    if a > 0:
        txt(d, (W/2, 280), "Vazi DB", font(DEJA_B, 104),
            mix(th["accent"], th["bg"], a), False)
        is_url = c["cta"].startswith("github")
        txt(d, (W/2, 410), c["cta"],
            font(DEJA_B if is_url else (KUFI_B if rtl else DEJA_B), 42),
            mix(th["ink"], th["bg"], a), rtl and not is_url)
        if not is_url:
            txt(d, (W/2, 505), "github.com/Ibrahim35pe/vazi", font(DEJA_R, 34),
                mix(th["sub"], th["bg"], a), False)
    d.rectangle([0, H - 8, W * t / DUR, H], fill=th["accent"] + (255,))
    return img

def poster(topic, lang):
    th, c = topic["theme"], topic[lang]
    rtl = lang == "ar"
    img, d = bg_frame(2.0, th)
    latin = c["title"].isascii()
    txt(d, (W/2, 250), c["title"], font(DEJA_B if latin else KUFI_XB, 96),
        th["accent"], rtl and not latin)
    txt(d, (W/2, 365), c["subtitle"], font(KUFI_B if rtl else DEJA_R, 42),
        th["ink"], rtl)
    # play badge
    cx, cy, r = W/2, 520, 62
    d.ellipse([cx - r, cy - r, cx + r, cy + r], fill=th["accent2"] + (255,))
    d.polygon([(cx - 20, cy - 32), (cx - 20, cy + 32), (cx + 38, cy)],
              fill=(255, 255, 255, 255))
    txt(d, (W/2, 645), "Vazi DB · 0:30", font(DEJA_B, 30), th["sub"], False)
    return img

def make_video(topic, lang):
    out = os.path.join(HERE, f"vazi-{topic['slug']}-{lang}.mp4")
    audio = ("aevalsrc=exprs='0.09*sin(2*PI*261.63*t)+0.07*sin(2*PI*329.63*t)"
             "+0.07*sin(2*PI*392.00*t)':s=44100:d=30")
    cmd = ["ffmpeg", "-y", "-f", "rawvideo", "-pix_fmt", "rgb24",
           "-s", f"{W}x{H}", "-r", str(FPS), "-i", "-",
           "-f", "lavfi", "-i", audio,
           "-af", "afade=t=in:st=0:d=1.2,afade=t=out:st=28.4:d=1.6,volume=0.7",
           "-c:v", "libx264", "-pix_fmt", "yuv420p", "-crf", "27",
           "-preset", "slow", "-c:a", "aac", "-b:a", "64k",
           "-t", "30", "-movflags", "+faststart", out]
    p = subprocess.Popen(cmd, stdin=subprocess.PIPE,
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for i in range(int(DUR * FPS)):
        p.stdin.write(render(i / FPS, topic, lang).tobytes())
    p.stdin.close(); p.wait()
    print(out, os.path.getsize(out), "bytes", flush=True)
    return out

def main():
    only = sys.argv[1] if len(sys.argv) > 1 else None
    for topic in TOPICS:
        for lang in ("en", "ar"):
            name = f"vazi-{topic['slug']}-{lang}"
            if only and only not in name:
                continue
            poster(topic, lang).save(
                os.path.join(HERE, name + "-poster.jpg"), quality=82)
            print(name + "-poster.jpg", flush=True)
            if "--poster" not in sys.argv:
                make_video(topic, lang)

if __name__ == "__main__":
    main()
