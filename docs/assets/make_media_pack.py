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
# Varied examples per topic (2026-12-20): intro = game leaderboard
# score->points+league, features = shop/mobile/web + name split + synthetic
# customers, connect = orders GraphQL/REST/Prisma/Docker, demo = Arabic
# search, time travel, semantic units, change feed/replication.
TOPICS = [
 dict(slug="1-intro", theme=dict(bg=(13, 22, 38), ink=(235, 242, 248),
      sub=(160, 178, 198), accent=(0, 200, 180), accent2=(255, 160, 60),
      card=(22, 34, 54), line=(40, 58, 84), dark=True),
  en=dict(title="Vazi DB", subtitle="The database that evolves with your app",
   scenes=[
    ("The problem", [("b", "Your game stores score = 8450"),
                     ("b", "V2 wants points + league instead"),
                     ("b", "Old phones still run the V1 app"),
                     ("b", "Flag-day migration? Players quit")]),
    ("The idea", [("big", "One database. Every generation."),
                  ("b", "Stable field identity, never reused"),
                  ("b", "Immutable schema revisions"),
                  ("b", "Verified semantic transforms")]),
    ("See it live", [("c", "V1 writes  score = 8450"),
                     ("c", "V2 reads   84.50 + league 'gold'"),
                     ("c", "V2 writes  points = 91.25"),
                     ("c", "V1 reads   score = 9125")]),
    ("Built from scratch", [("b", "Native Rust engine, own storage + WAL"),
                            ("b", "MVCC transactions, full SQL"),
                            ("b", "Arabic search, bilingual errors"),
                            ("b", "Open source, Apache-2.0")]),
   ], cta="Evolve your schema. Keep every app running."),
  ar=dict(title="Vazi DB", subtitle="قاعدة بيانات تتطوّر مع تطبيقك",
   scenes=[
    ("المشكلة", [("b", "لعبتك تحفظ النقاط رقمًا صحيحًا"),
                 ("b", "الجديد يريد كسورًا ودوريًا للاعبين"),
                 ("b", "هواتف قديمة ما زالت على الأول"),
                 ("b", "ترحيل إجباري؟ سيترك اللاعبون اللعبة")]),
    ("الفكرة", [("big", "قاعدة واحدة، وكل الأجيال تعمل"),
                ("b", "هوية حقول ثابتة لا تُعاد أبدًا"),
                ("b", "إصدارات مخطط لا تتغيّر"),
                ("b", "تحويلات دلالية موثّقة")]),
    ("شاهدها تعمل", [("c", "V1 writes  score = 8450"),
                     ("c", "V2 reads   84.50 + league 'gold'"),
                     ("c", "V2 writes  points = 91.25"),
                     ("c", "V1 reads   score = 9125")]),
    ("مبنية من الصفر", [("b", "محرك أصلي بلغة راست وتخزين خاص"),
                        ("b", "معاملات ولغة استعلام كاملة"),
                        ("b", "بحث عربي ورسائل خطأ بلغتين"),
                        ("b", "مفتوحة المصدر برخصة أباتشي")]),
   ], cta="طوّر مخططك، ودَع كل تطبيقاتك تعمل")),
 dict(slug="2-features", theme=dict(bg=(250, 247, 240), ink=(24, 38, 52),
      sub=(96, 110, 124), accent=(124, 58, 237), accent2=(245, 124, 0),
      card=(255, 255, 255), line=(224, 216, 200), dark=False),
  en=dict(title="Top Features", subtitle="What makes Vazi different",
   scenes=[
    ("Compatibility Fabric", [("b", "Shop V1, mobile V2, web V3 together"),
                              ("b", "Dependency graph per application"),
                              ("b", "Drop email? V1 still reads it: blocked"),
                              ("b", "Verdict first: safe, caution, breaking")]),
    ("Verified Evolution Gate", [("b", "Split full_name into first + last"),
                                 ("b", "Tested on an isolated branch first"),
                                 ("b", "Recorded real queries replayed"),
                                 ("b", "Results differ? Change is blocked")]),
    ("Privacy Data Twin", [("b", "Synthetic customers for testing"),
                           ("b", "Real names and phones never copied"),
                           ("b", "Orders still point to customers"),
                           ("b", "Privacy budget + leakage report")]),
    ("Coordinator and scale", [("b", "Approvals serialized, fully tracked"),
                               ("b", "Parallel queries, measured 1.4-2.8x"),
                               ("b", "Raft consensus, leader election"),
                               ("b", "Time travel, branches, flashback")]),
   ], cta="Schema evolution, enforced by the database."),
  ar=dict(title="أهم المميزات", subtitle="ما الذي يميّز فازي؟",
   scenes=[
    ("نسيج التوافق", [("b", "متجر وموبايل وويب بثلاثة أجيال"),
                      ("b", "رسم اعتماد لكل تطبيق"),
                      ("b", "حذف البريد؟ القديم يحتاجه: يُمنع"),
                      ("b", "حكم مسبق: آمن أو حذر أو كاسر")]),
    ("بوابة التطور الموثّقة", [("b", "تقسيم الاسم الكامل إلى جزأين"),
                               ("b", "يُختبر على فرع معزول أولًا"),
                               ("b", "إعادة تشغيل استعلامات حقيقية"),
                               ("b", "اختلفت النتائج؟ يُمنع التغيير")]),
    ("التوأم الحافظ للخصوصية", [("b", "عملاء اصطناعيون للاختبار"),
                                ("b", "الأسماء والهواتف لا تُنسخ أبدًا"),
                                ("b", "الطلبات تبقى مرتبطة بعملائها"),
                                ("b", "تقرير ميزانية خصوصية وتسريب")]),
    ("المنسق والتوسع", [("b", "اعتمادات مرتبة ومتتبعة بالكامل"),
                        ("b", "استعلامات متوازية أسرع فعليًا"),
                        ("b", "توافق رافت وانتخاب قائد"),
                        ("b", "سفر زمني وفروع واسترجاع")]),
   ], cta="تطوّر المخطط، تفرضه القاعدة نفسها")),
 dict(slug="3-connect", theme=dict(bg=(10, 26, 24), ink=(232, 245, 240),
      sub=(150, 185, 175), accent=(45, 212, 160), accent2=(251, 191, 36),
      card=(16, 40, 36), line=(30, 66, 58), dark=True),
  en=dict(title="Connect Anything", subtitle="SDKs, APIs and frameworks",
   scenes=[
    ("Official SDKs", [("c", "Rust        vazi"),
                       ("c", "TypeScript  @vazi/database"),
                       ("c", "Python      vazi"),
                       ("b", "Plus 7 more, source-complete")]),
    ("GraphQL and REST", [("c", "{ orders { id total status } }"),
                          ("b", "GraphQL from the live catalog"),
                          ("c", "POST /v1/query"),
                          ("b", "REST pins your schema revision")]),
    ("Prisma and frameworks", [("b", "Prisma schema generator included"),
                               ("b", "Runtime adapter vs a live server"),
                               ("b", "Django, FastAPI, Express, Drizzle"),
                               ("b", "SQLAlchemy, Flask, Fastify too")]),
    ("Run it anywhere", [("c", "$ docker compose up"),
                         ("b", "Dockerfile + compose in the repo"),
                         ("c", "$ vazi demo"),
                         ("b", "Studio + portal, Arabic RTL")]),
   ], cta="Your stack. Vazi underneath."),
  ar=dict(title="اربط أي شيء", subtitle="مكتبات وواجهات وأطر عمل",
   scenes=[
    ("مكتبات رسمية", [("c", "Rust        vazi"),
                      ("c", "TypeScript  @vazi/database"),
                      ("c", "Python      vazi"),
                      ("b", "وسبع لغات أخرى جاهزة المصدر")]),
    ("واجهات جاهزة", [("c", "{ orders { id total status } }"),
                      ("b", "واجهة رسومية من الكتالوج الحي"),
                      ("c", "POST /v1/query"),
                      ("b", "واجهة رست تثبّت إصدار المخطط")]),
    ("أطر العمل", [("b", "مولّد مخطط بريزما مشمول"),
                   ("b", "محوّل تشغيل ضد خادم حي"),
                   ("b", "تكاملات ويب متختبرة فعليًا"),
                   ("b", "للخوادم والتطبيقات والويب")]),
    ("شغّلها في أي مكان", [("c", "$ docker compose up"),
                           ("b", "حاوية وتكوين جاهزان في المشروع"),
                           ("c", "$ vazi demo"),
                           ("b", "استوديو وبوابة بالعربية")]),
   ], cta="تقنياتك أنت، وفازي تحتها")),
 dict(slug="4-demo", theme=dict(bg=(26, 16, 40), ink=(243, 238, 255),
      sub=(190, 175, 220), accent=(255, 105, 180), accent2=(0, 210, 255),
      card=(40, 27, 62), line=(68, 48, 100), dark=True),
  en=dict(title="Try It Live", subtitle="Arabic search, time travel, branches",
   scenes=[
    ("Arabic full-text search", [("b", "Search مدرسه, find المدرسة"),
                                 ("b", "Hamza and ta-marbuta folded away"),
                                 ("b", "Diacritics and tatweel stripped"),
                                 ("b", "Persistent index inside the engine")]),
    ("Time travel and branches", [("c", "SELECT points FROM players"),
                                  ("c", "  AS OF REVISION 3"),
                                  ("b", "Fork a branch, test a migration"),
                                  ("b", "Promote it, or discard it safely")]),
    ("Semantic types", [("c", "25 °C  =  77 °F"),
                        ("c", "5 km  =  5000 m"),
                        ("c", "2.5 kg  =  2500 g"),
                        ("b", "Exact unit conversions built in")]),
    ("Live and resilient", [("b", "Change feed in each client's shape"),
                            ("b", "WAL replica + manual failover"),
                            ("b", "Raft leader election, 3 processes"),
                            ("c", "$ vazi demo  # Star Hunter game")]),
   ], cta="github.com/Ibrahim35pe/vazi"),
  ar=dict(title="جرّبها بنفسك", subtitle="بحث عربي وسفر زمني وفروع",
   scenes=[
    ("بحث نصي عربي", [("b", "ابحث «مدرسه» تجد «المدرسة»"),
                      ("b", "تُطوى ة إلى ه وهمزات الألف"),
                      ("b", "التشكيل والتطويل يُحذفان"),
                      ("b", "فهرس دائم داخل المحرك نفسه")]),
    ("سفر زمني وفروع", [("c", "SELECT points FROM players"),
                        ("c", "  AS OF REVISION 3"),
                        ("b", "انسخ فرعًا وجرّب الترحيل عليه"),
                        ("b", "اعتمده أو تجاهله بأمان تام")]),
    ("أنواع دلالية", [("c", "25 °C  =  77 °F"),
                      ("c", "5 km  =  5000 m"),
                      ("c", "2.5 kg  =  2500 g"),
                      ("b", "تحويلات وحدات دقيقة مدمجة")]),
    ("حيّ وصامد", [("b", "تغذية تغييرات بصيغة كل عميل"),
                   ("b", "نسخة بسجل الكتابة وتحويل يدوي"),
                   ("b", "انتخاب قائد بتوافق رافت"),
                   ("c", "$ vazi demo  # Star Hunter")]),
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

# ---------------------------------------------------------------- hype connect
# 2026-12-20: ONLY the 3-connect pair is a high-energy hype cut: 11 fast
# scenes (2-3s each), bold type, slide/zoom/pulse motion, device mocks
# (game leaderboard / website store / app) plugging into a Vazi core, then
# the real connection methods on screen. Other topics keep render() above.
import array, random, tempfile, wave

HYPE_BOUNDS = [(0, 2.5), (2.5, 5.5), (5.5, 8.5), (8.5, 11.5), (11.5, 14.0),
               (14.0, 16.5), (16.5, 19.0), (19.0, 21.5), (21.5, 24.0),
               (24.0, 27.0), (27.0, 30.0)]
HYPE_PAL = [  # (top, bottom, accent, accent2) per scene
    ((8, 20, 44), (30, 8, 60), (0, 220, 190), (255, 190, 40)),
    ((40, 8, 70), (90, 10, 50), (255, 105, 180), (0, 220, 255)),
    ((6, 40, 60), (8, 70, 50), (45, 230, 170), (255, 170, 40)),
    ((50, 20, 6), (80, 30, 70), (255, 160, 50), (0, 210, 255)),
    ((8, 26, 24), (6, 50, 60), (45, 230, 170), (255, 210, 60)),
    ((10, 30, 70), (40, 10, 80), (90, 180, 255), (255, 190, 40)),
    ((60, 10, 80), (20, 10, 60), (230, 90, 255), (0, 230, 200)),
    ((6, 50, 44), (10, 30, 80), (60, 240, 190), (255, 170, 60)),
    ((20, 40, 90), (6, 60, 80), (90, 200, 255), (255, 210, 60)),
    ((70, 30, 6), (60, 8, 50), (255, 180, 50), (0, 230, 200)),
    ((8, 20, 44), (30, 8, 60), (0, 220, 190), (255, 190, 40)),
]
HYPE_TXT = {
 "en": dict(
  hook=("CONNECT", "ANYTHING!"), hook_chips=["Games", "Websites", "Apps", "APIs"],
  game_h="PLUG INTO YOUR GAME", game_s="Live leaderboard, players and scores",
  board="LEADERBOARD", players=[("Lina", 9850), ("Omar", 9125), ("Sara", 8740), ("Youssef", 8305)],
  game_code="client.query('SELECT name, points FROM players')",
  web_h="POWER YOUR WEBSITE", web_s="Store, orders and checkout — live",
  products=[("Shoes", "$49"), ("Watch", "$89"), ("Bag", "$35")], toast="New order!",
  web_code="POST /v1/query  { sql: 'SELECT ... FROM orders' }",
  app_h="SHIP YOUR APP", app_s="Mobile and desktop, one database",
  app_rows=["Order #128", "New message", "Sync done"],
  app_code="client = VaziClient.connect(ConnectOptions(port=7654))",
  sdk_h="ONE LINE. CONNECTED.", sdk_s="Official SDKs for every stack",
  sdk_code=["const { VaziClient } = require('@vazi/database');",
            "const client = await VaziClient.connect({ port: 7654 });"],
  rest_h="REST API", rest_s="Query over HTTP, pin your schema revision",
  rest_code=["POST /v1/query", '{ "sql": "SELECT id, total FROM orders" }'],
  gql_h="GRAPHQL", gql_s="Generated from the live catalog",
  gql_code=["{ orders { id total status } }"],
  prisma_h="PRISMA", prisma_s="Schema generator + runtime adapter",
  prisma_code=["const adapter = new PrismaVazi({ port: 7655 });",
               "const prisma = new PrismaClient({ adapter });"],
  docker_h="RUN IT ANYWHERE", docker_s="Server and Studio in seconds",
  docker_code=["$ docker compose up", "$ vazi demo"],
  docker_chips=["Docker", "Studio", "Arabic RTL"],
  lang_h="10 SDKs. YOUR STACK.", lang_s="Plus Django, FastAPI, Express and more",
  cta="PLUG IN. SHIP IT."),
 "ar": dict(
  hook=("اربط", "أي شيء"), hook_chips=["ألعاب", "مواقع", "تطبيقات", "واجهات"],
  game_h="وصّلها بلعبتك", game_s="لوحة صدارة ولاعبون ونقاط حية",
  board="لوحة الصدارة", players=[("لينا", 9850), ("عمر", 9125), ("سارة", 8740), ("يوسف", 8305)],
  game_code="client.query('SELECT name, points FROM players')",
  web_h="شغّل موقعك", web_s="متجر وطلبات ودفع مباشرة",
  products=[("حذاء", "٤٩ جنيه"), ("ساعة", "٨٩ جنيه"), ("حقيبة", "٣٥ جنيه")], toast="طلب جديد",
  web_code="POST /v1/query  { sql: 'SELECT ... FROM orders' }",
  app_h="أطلق تطبيقك", app_s="موبايل وسطح مكتب بقاعدة واحدة",
  app_rows=["طلب جديد", "وصلتك رسالة", "اكتملت المزامنة"],
  app_code="client = VaziClient.connect(ConnectOptions(port=7654))",
  sdk_h="سطر واحد وتتصل", sdk_s="مكتبات رسمية لكل تقنياتك",
  sdk_code=["const { VaziClient } = require('@vazi/database');",
            "const client = await VaziClient.connect({ port: 7654 });"],
  rest_h="REST API", rest_s="استعلم عبر الويب وثبّت إصدار المخطط",
  rest_code=["POST /v1/query", '{ "sql": "SELECT id, total FROM orders" }'],
  gql_h="GRAPHQL", gql_s="تُولّد من الكتالوج الحي مباشرة",
  gql_code=["{ orders { id total status } }"],
  prisma_h="PRISMA", prisma_s="مولّد مخطط ومحوّل تشغيل",
  prisma_code=["const adapter = new PrismaVazi({ port: 7655 });",
               "const prisma = new PrismaClient({ adapter });"],
  docker_h="شغّلها في أي مكان", docker_s="خادم واستوديو في ثوانٍ",
  docker_code=["$ docker compose up", "$ vazi demo"],
  docker_chips=["حاوية جاهزة", "استوديو", "واجهة عربية"],
  lang_h="عشر مكتبات بلغتك", lang_s="وأطر عمل للويب والخوادم",
  cta="وصّل وانطلق"),
}
SDK_CHIPS = ["Rust", "TypeScript", "Python", "Go", "Java",
             "Kotlin", "Dart", "Swift", "PHP", ".NET"]
_grad_cache = {}

def _grad(top, bot):
    k = (top, bot)
    if k not in _grad_cache:
        g = Image.new("RGB", (1, H))
        for y in range(H):
            g.putpixel((0, y), mix(bot, top, y / H))
        _grad_cache[k] = g.resize((W, H))
    return _grad_cache[k].copy()

def _fit(d, s, path, size, maxw, rtl=False):
    while size > 18:
        f = font(path, size)
        w = d.textlength(s, font=f, direction="rtl" if rtl else None,
                         language="ar" if rtl else None)
        if w <= maxw:
            return f
        size -= 4
    return font(path, size)

def _head(d, s, rtl, y, size, fill, maxw=1180):
    if s.isascii():  # Latin proper names (REST/GraphQL/PRISMA) in DejaVu
        rtl = False
    f = _fit(d, s, KUFI_XB if rtl else DEJA_B, size, maxw, rtl)
    txt(d, (W / 2, y), s, f, fill, rtl)

def _sub(d, s, rtl, y, fill=(235, 242, 248), size=36):
    f = _fit(d, s, KUFI_B if rtl else DEJA_R, size, 1150, rtl)
    txt(d, (W / 2, y), s, f, fill, rtl)

def _chip(d, cx, cy, s, fill, ink, rtl, size=34):
    f = font(KUFI_B if rtl else DEJA_B, size)
    w = d.textlength(s, font=f, direction="rtl" if rtl else None,
                     language="ar" if rtl else None) + 56
    d.rounded_rectangle([cx - w / 2, cy - 34, cx + w / 2, cy + 34], 34,
                        fill=fill + (255,))
    txt(d, (cx, cy), s, f, ink, rtl)
    return w

def _chips_row(d, items, cy, accent, accent2, rtl, lt, size=34):
    widths = []
    for s in items:
        f = font(KUFI_B if rtl else DEJA_B, size)
        widths.append(d.textlength(s, font=f, direction="rtl" if rtl else None,
                                   language="ar" if rtl else None) + 56)
    total = sum(widths) + 22 * (len(items) - 1)
    x = (W - total) / 2
    order = list(range(len(items)))[::-1] if rtl else list(range(len(items)))
    for pos, i in enumerate(order):
        pop = ease((lt - 0.25 - pos * 0.12) / 0.3)
        if pop <= 0:
            x += widths[i] + 22
            continue
        cy2 = cy + (1 - pop) * 46
        _chip(d, x + widths[i] / 2, cy2, items[i],
              accent if pos % 2 == 0 else accent2, (10, 18, 30), rtl, size)
        x += widths[i] + 22

def _core(d, cx, cy, r, t, accent, accent2):
    pulse = 1 + 0.07 * math.sin(t * 6.0)
    for i in range(3):
        rr = r * pulse + 16 + i * 20 + 6 * math.sin(t * 6.0 - i)
        d.ellipse([cx - rr, cy - rr, cx + rr, cy + rr],
                  outline=accent + (120 - i * 36,), width=5)
    d.ellipse([cx - r * pulse, cy - r * pulse, cx + r * pulse, cy + r * pulse],
              fill=accent + (255,))
    d.ellipse([cx - r * pulse, cy - r * pulse, cx + r * pulse, cy + r * pulse],
              outline=(255, 255, 255, 255), width=5)
    d.text((cx, cy - 4), "V", font=font(DEJA_B, int(r * 1.15)),
           fill=(8, 20, 34, 255), anchor="mm")

def _cable(d, p1, p2, t, accent):
    pts = []
    for i in range(41):
        u = i / 40
        x = p1[0] + (p2[0] - p1[0]) * u
        y = p1[1] + (p2[1] - p1[1]) * u + math.sin(u * math.pi) * 46
        pts.append((x, y))
    d.line(pts, fill=(255, 255, 255, 200), width=9)
    d.line(pts, fill=accent + (255,), width=4)
    for k in range(3):
        u = (t * 0.55 + k / 3) % 1.0
        x = p1[0] + (p2[0] - p1[0]) * u
        y = p1[1] + (p2[1] - p1[1]) * u + math.sin(u * math.pi) * 46
        d.ellipse([x - 11, y - 11, x + 11, y + 11], fill=(255, 255, 255, 255))

def _star(d, cx, cy, r, fill):
    pts = []
    for i in range(10):
        ang = -math.pi / 2 + i * math.pi / 5
        rr = r if i % 2 == 0 else r * 0.45
        pts.append((cx + rr * math.cos(ang), cy + rr * math.sin(ang)))
    d.polygon(pts, fill=fill)

def _code_card(d, box, lines, accent, lt, size=34):
    x0, y0, x1, y1 = box
    d.rounded_rectangle([x0 + 10, y0 + 12, x1 + 10, y1 + 12], 22,
                        fill=(0, 0, 0, 110))
    d.rounded_rectangle(box, 22, fill=(9, 15, 28, 248),
                        outline=accent + (255,), width=3)
    for i, c in enumerate([(255, 95, 86), (255, 189, 46), (39, 201, 63)]):
        cx = x0 + 36 + i * 34
        d.ellipse([cx - 10, y0 + 24, cx + 10, y0 + 44], fill=c + (255,))
    n = len(lines)
    lh = min(58, (y1 - y0 - 80) / max(n, 1))
    y = y0 + 62 + lh / 2 + max(0, (y1 - y0 - 80 - lh * n) / 2)
    for i, s in enumerate(lines):
        a = ease((lt - 0.3 - i * 0.35) / 0.35)
        if a <= 0:
            y += lh
            continue
        f = _fit(d, s, MONO_B, size, x1 - x0 - 64)
        d.text((x0 + 32 + (1 - a) * -40, y), s, font=f,
               fill=mix((140, 255, 215), (9, 15, 28), a) + (255,), anchor="lm")
        y += lh

def _panel(d, box, accent):
    x0, y0, x1, y1 = box
    d.rounded_rectangle([x0 + 10, y0 + 12, x1 + 10, y1 + 12], 26,
                        fill=(0, 0, 0, 110))
    d.rounded_rectangle(box, 26, fill=(248, 250, 252, 255),
                        outline=accent + (255,), width=4)

def render_hype(t, lang):
    rtl = lang == "ar"
    c = HYPE_TXT[lang]
    si = next(i for i, (a, b) in enumerate(HYPE_BOUNDS) if a <= t < b)
    t0, t1 = HYPE_BOUNDS[si]
    lt, dur = t - t0, t1 - t0
    top, bot, accent, accent2 = HYPE_PAL[si]
    img = _grad(top, bot)
    d = ImageDraw.Draw(img, "RGBA")
    off = (t * 95) % 110
    for x in range(-H, W + 110, 110):
        d.line([(x + off, H), (x + off + 360, 0)], fill=(255, 255, 255, 11),
               width=34)
    for i, (cx, cy, r) in enumerate([(1160, 90, 170), (80, 640, 150)]):
        rr = r + 14 * math.sin(t * 4 + i * 2)
        d.ellipse([cx - rr, cy - rr, cx + rr, cy + rr],
                  fill=(accent if i == 0 else accent2) + (34,))
    ov = Image.new("RGBA", (W, H), (0, 0, 0, 0))
    d = ImageDraw.Draw(ov, "RGBA")
    ink = (240, 248, 252)
    if si == 0:  # hook
        _head(d, c["hook"][0], rtl, 150, 118, ink)
        _head(d, c["hook"][1], rtl, 272, 118, accent2)
        _cable(d, (300, 470), (548, 470), t, accent)
        _cable(d, (980, 470), (732, 470), t + 0.4, accent2)
        _panel(d, [150, 405, 310, 535], accent)      # gamepad-ish / phone
        d.rounded_rectangle([185, 440, 275, 500], 16, fill=accent2 + (255,))
        d.ellipse([205, 458, 225, 478], fill=(10, 18, 30, 255))
        d.ellipse([238, 458, 258, 478], fill=(10, 18, 30, 255))
        _panel(d, [970, 390, 1130, 550], accent2)    # browser
        d.rectangle([970, 390, 1130, 428], fill=accent + (255,))
        for i in range(3):
            d.ellipse([988 + i * 26, 400, 1004 + i * 26, 416],
                      fill=(255, 255, 255, 255))
        d.rounded_rectangle([992, 448, 1108, 478], 8, fill=(200, 220, 235, 255))
        d.rounded_rectangle([992, 492, 1060, 522], 8, fill=(200, 220, 235, 255))
        _core(d, 640, 470, 88, t, accent, accent2)
        _chips_row(d, c["hook_chips"], 640, accent, accent2, rtl, lt)
    elif si in (1, 2, 3):  # game / website / app mocks
        key = {1: "game", 2: "web", 3: "app"}[si]
        _head(d, c[key + "_h"], rtl, 82, 66, ink)
        _sub(d, c[key + "_s"], rtl, 148, accent2, 36)
        if si == 1:
            _panel(d, [170, 195, 880, 525], accent)
            d.rounded_rectangle([170, 195, 880, 262], 26, fill=accent + (255,))
            d.rectangle([170, 240, 880, 262], fill=accent + (255,))
            _star(d, 235, 228, 24, (255, 255, 255, 255))
            if rtl:
                txt(d, (815, 228), c["board"], font(KUFI_XB, 36),
                    (12, 20, 34), True, anchor="rm")
            else:
                txt(d, (280, 228), c["board"], font(DEJA_B, 36),
                    (12, 20, 34), False, anchor="lm")
            for i, (name, score) in enumerate(c["players"]):
                a = ease((lt - 0.25 - i * 0.22) / 0.4)
                if a <= 0:
                    continue
                y = 305 + i * 58
                dx = (1 - a) * (140 if rtl else -140)
                d.ellipse([215 + dx, y - 24, 263 + dx, y + 24],
                          fill=(accent2 if i == 0 else accent) + (255,))
                d.text((239 + dx, y), str(i + 1), font=font(DEJA_B, 28),
                       fill=(10, 18, 30, 255), anchor="mm")
                shown = int(score * ease(lt / 1.4))
                if rtl:
                    txt(d, (800 + dx, y), name, font(SANS_B, 36),
                        (20, 32, 48), True, anchor="rm")
                    d.text((300 + dx, y), f"{shown:,}", font=font(DEJA_B, 36),
                           fill=(20, 32, 48, 255), anchor="lm")
                else:
                    txt(d, (290 + dx, y), name, font(DEJA_B, 36),
                        (20, 32, 48), False, anchor="lm")
                    d.text((835 + dx, y), f"{shown:,}", font=font(DEJA_B, 36),
                           fill=(20, 32, 48, 255), anchor="rm")
            _cable(d, (880, 360), (1010, 360), t, accent)
            _core(d, 1085, 360, 66, t, accent, accent2)
        elif si == 2:
            _panel(d, [170, 195, 880, 525], accent)
            d.rounded_rectangle([170, 195, 880, 262], 26, fill=(22, 34, 52, 255))
            d.rectangle([170, 240, 880, 262], fill=(22, 34, 52, 255))
            for i, col in enumerate([(255, 95, 86), (255, 189, 46), (39, 201, 63)]):
                d.ellipse([200 + i * 36, 218, 222 + i * 36, 240], fill=col + (255,))
            d.rounded_rectangle([330, 210, 720, 248], 19, fill=(255, 255, 255, 255))
            d.text((525, 229), "mystore.shop", font=font(MONO_B, 26),
                   fill=(40, 60, 84, 255), anchor="mm")
            cols = [accent, accent2, (255, 105, 180)]
            for i, (name, price) in enumerate(c["products"]):
                a = ease((lt - 0.25 - i * 0.22) / 0.4)
                if a <= 0:
                    continue
                x = 205 + i * 232
                dy = (1 - a) * 60
                d.rounded_rectangle([x, 292 + dy, x + 200, 470 + dy], 18,
                                    fill=(238, 244, 248, 255),
                                    outline=(205, 218, 230, 255), width=2)
                d.rounded_rectangle([x + 24, 312 + dy, x + 176, 392 + dy], 14,
                                    fill=cols[i] + (255,))
                _star(d, x + 100, 352 + dy, 30, (255, 255, 255, 255))
                txt(d, (x + 100, 418 + dy), name,
                    font(KUFI_B if rtl else DEJA_B, 30), (20, 32, 48), rtl)
                txt(d, (x + 100, 452 + dy), price,
                    font(KUFI_B if rtl else DEJA_B, 27), (10, 120, 90), rtl)
            pop = ease((lt - 1.15) / 0.35)
            if pop > 0:
                bw = 240 * pop
                d.rounded_rectangle([880 - bw, 468, 880 - 18, 540], 18,
                                    fill=accent2 + (255,))
                if pop > 0.7:
                    txt(d, (880 - bw / 2 - 9, 504), c["toast"],
                        font(KUFI_XB if rtl else DEJA_B, 32), (12, 20, 34), rtl)
            _cable(d, (880, 330), (1010, 330), t, accent)
            _core(d, 1085, 330, 66, t, accent, accent2)
        else:
            _panel(d, [140, 230, 660, 525], accent)  # desktop window
            d.rounded_rectangle([140, 230, 660, 292], 26, fill=(22, 34, 52, 255))
            d.rectangle([140, 268, 660, 292], fill=(22, 34, 52, 255))
            for i, col in enumerate([(255, 95, 86), (255, 189, 46), (39, 201, 63)]):
                d.ellipse([168 + i * 36, 251, 190 + i * 36, 273], fill=col + (255,))
            for i in range(3):
                a = ease((lt - 0.3 - i * 0.25) / 0.4)
                if a <= 0:
                    continue
                y = 345 + i * 62
                d.rounded_rectangle([180, y - 24, 620, y + 24], 14,
                                    fill=(238, 244, 248, 255))
                d.ellipse([202, y - 15, 232, y + 15],
                          fill=(accent if i % 2 == 0 else accent2) + (255,))
                d.rounded_rectangle([252, y - 9, 252 + 300 * a, y + 9], 9,
                                    fill=(170, 190, 208, 255))
            # phone
            d.rounded_rectangle([700, 195, 975, 545], 38, fill=(12, 20, 34, 255),
                                outline=accent2 + (255,), width=5)
            d.rounded_rectangle([718, 230, 957, 525], 26, fill=(248, 250, 252, 255))
            d.rounded_rectangle([802, 207, 872, 223], 8, fill=(60, 80, 104, 255))
            for i, row in enumerate(c["app_rows"]):
                a = ease((lt - 0.45 - i * 0.28) / 0.4)
                if a <= 0:
                    continue
                y = 300 + i * 82
                dx = (1 - a) * (90 if rtl else -90)
                d.rounded_rectangle([736 + dx, y - 32, 939 + dx, y + 32], 16,
                                    fill=(232, 242, 248, 255))
                d.ellipse([752 + dx, y - 16, 784 + dx, y + 16],
                          fill=(accent if i % 2 == 0 else accent2) + (255,))
                if rtl:
                    txt(d, (925 + dx, y), row, _fit(d, row, SANS_B, 28, 128, True),
                        (20, 32, 48), True, anchor="rm")
                else:
                    txt(d, (796 + dx, y), row, _fit(d, row, DEJA_B, 26, 132),
                        (20, 32, 48), False, anchor="lm")
            br = 30 + 5 * math.sin(t * 7)
            d.ellipse([975 - br, 195 - br, 975 + br, 195 + br],
                      fill=(255, 70, 80, 255), outline=(255, 255, 255, 255), width=4)
            d.text((975, 195), "3", font=font(DEJA_B, 34),
                   fill=(255, 255, 255, 255), anchor="mm")
            _cable(d, (975, 430), (1045, 430), t, accent)
            _core(d, 1115, 430, 58, t, accent, accent2)
        _code_card(d, [240, 552, 1040, 648], [c[key + "_code"]], accent, lt, 30)
    elif si in (4, 5, 6, 7, 8):  # SDK / REST / GraphQL / Prisma / Docker
        key = {4: "sdk", 5: "rest", 6: "gql", 7: "prisma", 8: "docker"}[si]
        _head(d, c[key + "_h"], rtl, 128, 80, ink)
        _sub(d, c[key + "_s"], rtl, 202, accent2, 37)
        _code_card(d, [140, 262, 940, 500], c[key + "_code"], accent, lt, 36)
        _cable(d, (940, 380), (1035, 380), t, accent)
        _core(d, 1105, 380, 62, t, accent, accent2)
        if si == 8:
            _chips_row(d, c["docker_chips"], 600, accent, accent2, rtl, lt)
        elif si == 4:
            _chips_row(d, ["Rust", "TypeScript", "Python", "+7"],
                       600, accent, accent2, False, lt)
        elif si == 5:
            _chips_row(d, ["HTTP", "JSON", "OpenAPI"], 600, accent, accent2,
                       False, lt)
        elif si == 6:
            _chips_row(d, ["orders", "players", "products"], 600, accent,
                       accent2, False, lt)
        else:
            _chips_row(d, ["Prisma", "Django", "FastAPI", "Express"], 600,
                       accent, accent2, False, lt)
    elif si == 9:  # SDK chips grid
        _head(d, c["lang_h"], rtl, 110, 74, ink)
        _sub(d, c["lang_s"], rtl, 182, accent2, 37)
        for i, s in enumerate(SDK_CHIPS):
            a = ease((lt - 0.2 - i * 0.14) / 0.32)
            if a <= 0:
                continue
            cx = 205 + (i % 5) * 218
            cy = 300 + (i // 5) * 128 + (1 - a) * 56
            _chip(d, cx, cy, s, accent if i % 2 == 0 else accent2,
                  (10, 18, 30), False, 36)
        _core(d, 640, 590, 56, t, accent, accent2)
    else:  # CTA
        _core(d, 640, 215, 82, t, accent, accent2)
        _head(d, "VAZI DB", False, 400, 108, ink)
        _head(d, c["cta"], rtl, 512, 62, accent2)
        d.text((640, 600), "github.com/Ibrahim35pe/vazi",
               font=font(DEJA_B, 36), fill=ink + (255,), anchor="mm")
    # transitions: fast slide-in (alternating), quick slide/fade out;
    # hook + CTA zoom in with overshoot.
    dx = 0
    scale = 1.0
    alpha = 1.0
    entry = ease(lt / 0.34)
    if si in (0, 10):
        back = 1 + 2.2 * (entry - 1) ** 3 + 1.2 * (entry - 1) ** 2  # easeOutBack-ish
        scale = 0.72 + 0.28 * max(0.0, min(1.06, back))
    else:
        direction = 1 if si % 2 else -1
        dx = int(direction * (1 - entry) * 980)
    remain = dur - lt
    if remain < 0.2 and si != 10:
        out = ease((0.2 - remain) / 0.2)
        dx += int((1 if si % 2 else -1) * out * 700)
        alpha = 1 - 0.55 * out
    if alpha < 1.0:
        a_ch = ov.getchannel("A").point(lambda v: int(v * alpha))
        ov.putalpha(a_ch)
    if scale != 1.0:
        nw, nh = int(W * scale), int(H * scale)
        ov = ov.resize((nw, nh), Image.LANCZOS)
        img.paste(ov, ((W - nw) // 2 + dx, (H - nh) // 2), ov)
    else:
        img.paste(ov, (dx, 0), ov)
    d = ImageDraw.Draw(img, "RGBA")
    d.rectangle([0, H - 9, W * t / DUR, H], fill=accent2 + (255,))
    return img

def _hype_audio(path):
    """Soft energetic synth: 132bpm kick/hat/bass + chord arpeggio."""
    sr, dur = 44100, 30.0
    n = int(sr * dur)
    beat = 60.0 / 132.0
    chords = [(110.0, [220.0, 261.63, 329.63, 440.0]),   # Am
              (87.31, [174.61, 220.0, 261.63, 349.23]),  # F
              (130.81, [261.63, 329.63, 392.0, 523.25]), # C
              (98.0, [196.0, 246.94, 293.66, 392.0])]     # G
    rng = random.Random(7)
    out = array.array("h", bytes(2 * n))
    prev_noise = 0.0
    for i in range(n):
        tt = i / sr
        bar = int(tt / (beat * 4)) % 4
        root, tones = chords[bar]
        eighth = int(tt / (beat / 2))
        et = tt - eighth * beat / 2
        note = tones[eighth % 4] * (2.0 if eighth % 8 >= 6 else 1.0)
        env = math.exp(-et * 7.0)
        v = 0.16 * env * (math.sin(2 * math.pi * note * tt)
                          + 0.35 * math.sin(4 * math.pi * note * tt))
        v += 0.20 * math.exp(-et * 9.0) * math.sin(2 * math.pi * root * tt)
        bt = tt % beat
        v += 0.34 * math.exp(-bt * 16.0) * math.sin(
            2 * math.pi * (52 + 68 * math.exp(-bt * 30.0)) * bt)
        ht = (tt + beat / 2) % beat
        noise = rng.uniform(-1, 1)
        hp = noise - prev_noise
        prev_noise = noise
        v += 0.045 * math.exp(-ht * 55.0) * hp
        fade = min(1.0, tt / 0.8, (dur - tt) / 1.6)
        out[i] = int(max(-1.0, min(1.0, v * 0.82 * fade)) * 32767)
    with wave.open(path, "wb") as wf:
        wf.setnchannels(1)
        wf.setsampwidth(2)
        wf.setframerate(sr)
        wf.writeframes(out.tobytes())

def poster_hype(lang):
    img = render_hype(1.5, lang)
    d = ImageDraw.Draw(img, "RGBA")
    cx, cy, r = 1150, 590, 56
    d.ellipse([cx - r, cy - r, cx + r, cy + r], fill=(255, 190, 40, 255),
              outline=(255, 255, 255, 255), width=5)
    d.polygon([(cx - 17, cy - 27), (cx - 17, cy + 27), (cx + 32, cy)],
              fill=(10, 18, 30, 255))
    d.rounded_rectangle([1062, 656, 1238, 706], 25, fill=(9, 15, 28, 220))
    d.text((1150, 681), "0:30", font=font(DEJA_B, 30),
           fill=(255, 255, 255, 255), anchor="mm")
    return img

def make_video_hype(lang):
    out = os.path.join(HERE, f"vazi-3-connect-{lang}.mp4")
    with tempfile.NamedTemporaryFile(suffix=".wav", delete=False) as tf:
        wav = tf.name
    try:
        _hype_audio(wav)
        cmd = ["ffmpeg", "-y", "-f", "rawvideo", "-pix_fmt", "rgb24",
               "-s", f"{W}x{H}", "-r", str(FPS), "-i", "-",
               "-i", wav,
               "-c:v", "libx264", "-pix_fmt", "yuv420p", "-crf", "30",
               "-maxrate", "260k", "-bufsize", "520k",
               "-preset", "slow", "-c:a", "aac", "-b:a", "48k",
               "-t", "30", "-movflags", "+faststart", out]
        p = subprocess.Popen(cmd, stdin=subprocess.PIPE,
                             stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        for i in range(int(DUR * FPS)):
            p.stdin.write(render_hype(i / FPS, lang).tobytes())
        p.stdin.close(); p.wait()
    finally:
        os.unlink(wav)
    print(out, os.path.getsize(out), "bytes", flush=True)
    return out


def main():
    only = sys.argv[1] if len(sys.argv) > 1 else None
    for topic in TOPICS:
        for lang in ("en", "ar"):
            name = f"vazi-{topic['slug']}-{lang}"
            if only and only not in name:
                continue
            if topic["slug"] == "3-connect":
                poster_hype(lang).save(
                    os.path.join(HERE, name + "-poster.jpg"), quality=85)
                print(name + "-poster.jpg (hype)", flush=True)
                if "--poster" not in sys.argv:
                    make_video_hype(lang)
                continue
            poster(topic, lang).save(
                os.path.join(HERE, name + "-poster.jpg"), quality=82)
            print(name + "-poster.jpg", flush=True)
            if "--poster" not in sys.argv:
                make_video(topic, lang)

if __name__ == "__main__":
    main()
