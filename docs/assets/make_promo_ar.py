#!/usr/bin/env python3
"""Vazi DB Arabic promo video — light theme, Arabic RTL, PIL + ffmpeg.

Different style from the English dark promo: bright cream background,
teal/orange accents, card-based layout, Arabic copy throughout.
Output: vazi-promo-ar.mp4 (1920x1080, 30fps, ~26s) + vazi-poster-ar.png
"""
import math, os, subprocess, sys
from PIL import Image, ImageDraw, ImageFont

W, H, FPS, DUR = 1920, 1080, 30, 26.0
HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "vazi-promo-ar.mp4")
POSTER = os.path.join(HERE, "vazi-poster-ar.png")

FD = "/usr/share/fonts/truetype/noto/"
KUFI_XB = FD + "NotoKufiArabic-ExtraBold.ttf"
KUFI_B = FD + "NotoKufiArabic-Bold.ttf"
SANS_B = FD + "NotoSansArabic-Bold.ttf"
SANS_R = FD + "NotoSansArabic-Regular.ttf"
SANS_SB = FD + "NotoSansArabic-SemiBold.ttf"
DEJA_B = "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf"
DEJA_R = "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf"

BG = (250, 247, 240)        # warm cream
INK = (24, 38, 52)          # deep navy ink
TEAL = (0, 150, 136)
TEAL_D = (0, 105, 95)
ORANGE = (245, 124, 0)
RED = (211, 47, 47)
CARD = (255, 255, 255)
GREY = (96, 110, 124)
LINE = (224, 216, 200)

_fonts = {}
def font(path, size):
    k = (path, size)
    if k not in _fonts:
        _fonts[k] = ImageFont.truetype(path, size)
    return _fonts[k]

def ar(d, xy, text, fnt, fill, anchor="mm"):
    d.text(xy, text, font=fnt, fill=fill, anchor=anchor,
           direction="rtl", language="ar")

def en(d, xy, text, fnt, fill, anchor="mm"):
    d.text(xy, text, font=fnt, fill=fill, anchor=anchor)

def tw(d, text, fnt, rtl=True):
    if rtl:
        return d.textlength(text, font=fnt, direction="rtl", language="ar")
    return d.textlength(text, font=fnt)

def ease(x):
    x = max(0.0, min(1.0, x))
    return 1 - (1 - x) ** 3

def fade(t, t0, t1, dur=0.45):
    return ease((t - t0) / dur) * (1 - ease((t - (t1 - dur)) / dur))

def mix(c, bg, a):
    return tuple(int(bg[i] + (c[i] - bg[i]) * a) for i in range(3))

def bg_frame(t):
    img = Image.new("RGB", (W, H), BG)
    d = ImageDraw.Draw(img, "RGBA")
    # soft decorative circles, drifting slowly
    for i, (cx, cy, r, col) in enumerate([
            (1720, 120, 300, TEAL), (140, 960, 260, ORANGE),
            (1830, 900, 170, ORANGE), (90, 130, 150, TEAL)]):
        dx = math.sin(t * 0.35 + i * 1.7) * 26
        dy = math.cos(t * 0.28 + i * 2.1) * 20
        d.ellipse([cx + dx - r, cy + dy - r, cx + dx + r, cy + dy + r],
                  fill=col + (26,))
    # top accent bar
    d.rectangle([0, 0, W, 14], fill=TEAL)
    d.rectangle([0, 14, W, 20], fill=ORANGE)
    return img, d

def card(d, box, a=1.0, radius=36, fill=CARD, outline=LINE, width=3):
    x0, y0, x1, y1 = box
    d.rounded_rectangle([x0 + 6, y0 + 10, x1 + 6, y1 + 10], radius,
                        fill=(24, 38, 52, int(28 * a)))
    d.rounded_rectangle(box, radius, fill=fill + (int(255 * a),),
                        outline=outline + (int(255 * a),), width=width)

def pill(d, cx, cy, text, fnt, bgc, fg=(255, 255, 255), a=1.0, pad=44, h=92):
    w = tw(d, text, fnt) + pad * 2
    d.rounded_rectangle([cx - w / 2, cy - h / 2, cx + w / 2, cy + h / 2],
                        h // 2, fill=bgc + (int(255 * a),))
    ar(d, (cx, cy - 4), text, fnt, fg + (int(255 * a),))
    return w

# ---------------------------------------------------------------- scenes
def scene_hook(d, t):
    a = fade(t, 0.0, 4.6)
    if a <= 0: return
    rise = (1 - ease(t / 0.7)) * 60
    ar(d, (W/2, 300 - rise), "غيّرت قاعدة البيانات", font(KUFI_XB, 104),
       mix(INK, BG, a))
    ar(d, (W/2, 450 - rise), "فانكسر التطبيق؟", font(KUFI_XB, 104),
       mix(RED, BG, a))
    # cracked app card
    cx, cy = W/2, 740
    card(d, [cx - 520, cy - 130, cx + 520, cy + 130], a)
    en(d, (cx, cy - 52), "price_cents  →  price", font(DEJA_B, 46),
       mix(GREY, CARD, a))
    ar(d, (cx, cy + 42), "كل تغيير في المخطط يعني ترحيلًا مؤلمًا وتطبيقات متوقفة",
       font(SANS_SB, 40), mix(INK, CARD, a))
    # crack lines
    for pts in [[(cx - 520, cy - 130), (cx - 160, cy - 20), (cx - 260, cy + 130)],
                [(cx + 520, cy - 90), (cx + 140, cy + 10), (cx + 300, cy + 130)]]:
        d.line(pts, fill=RED + (int(200 * a),), width=5)

def scene_idea(d, t):
    a = fade(t, 4.6, 9.4)
    if a <= 0: return
    lt = t - 4.6
    rise = (1 - ease(lt / 0.7)) * 50
    en(d, (W/2, 215 - rise), "Vazi DB", font(DEJA_B, 128), mix(TEAL_D, BG, a))
    ar(d, (W/2, 345 - rise), "قاعدة بيانات تتطوّر مع تطبيقك، لا ضدّه",
       font(KUFI_B, 58), mix(INK, BG, a))
    # two version cards over one database
    for i, (lab, sub, col) in enumerate([
            ("الإصدار الأول", "التطبيق القديم يعمل كما هو", TEAL),
            ("الإصدار الثاني", "التطبيق الجديد يعمل في الوقت نفسه", ORANGE)]):
        cx = W/2 + (430 if i == 0 else -430)   # RTL: first on the right
        cy = 590
        aa = a * ease((lt - 0.5 - i * 0.35) / 0.5)
        if aa <= 0: continue
        card(d, [cx - 380, cy - 120, cx + 380, cy + 120], aa)
        d.rounded_rectangle([cx - 380, cy - 120, cx + 380, cy - 44], 36,
                            fill=col + (int(255 * aa),))
        d.rectangle([cx - 380, cy - 80, cx + 380, cy - 44],
                    fill=col + (int(255 * aa),))
        ar(d, (cx, cy - 86), lab, font(KUFI_B, 46), (255, 255, 255, int(255 * aa)))
        ar(d, (cx, cy + 42), sub, font(SANS_SB, 42), mix(INK, CARD, aa))
    aa = a * ease((lt - 1.4) / 0.5)
    if aa > 0:
        pill(d, W/2, 850, "قاعدة بيانات واحدة، وإصداران يعملان معًا",
             font(KUFI_B, 48), INK, a=aa)

def scene_demo(d, t):
    a = fade(t, 9.4, 16.2)
    if a <= 0: return
    lt = t - 9.4
    ar(d, (W/2, 190), "نفس البيانات، بصيغتين مختلفتين", font(KUFI_XB, 72),
       mix(INK, BG, a))
    # left card V2 (new), right card V1 (old) — RTL reading order
    cards = [
        (W/2 + 470, "الإصدار الأول", "price_cents", "1050", "سنت", TEAL, 0.4),
        (W/2 - 470, "الإصدار الثاني", "price", "10.50", "دولار", ORANGE, 1.3),
    ]
    for cx, lab, field, val, unit, col, delay in cards:
        aa = a * ease((lt - delay) / 0.5)
        if aa <= 0: continue
        cy = 500
        card(d, [cx - 400, cy - 190, cx + 400, cy + 190], aa)
        ar(d, (cx, cy - 128), lab, font(KUFI_B, 44), mix(col, CARD, aa))
        en(d, (cx, cy - 52), field, font(DEJA_R, 44), mix(GREY, CARD, aa))
        en(d, (cx - 60, cy + 62), val, font(DEJA_B, 118), mix(INK, CARD, aa))
        ar(d, (cx + 215, cy + 78), unit, font(SANS_B, 52), mix(col, CARD, aa))
    # bidirectional arrow
    aa = a * ease((lt - 2.0) / 0.5)
    if aa > 0:
        cy = 500
        bob = math.sin(lt * 2.4) * 10
        d.line([(W/2 - 70 + bob, cy), (W/2 + 70 + bob, cy)],
               fill=TEAL_D + (int(255 * aa),), width=12)
        for sx, sgn in [(W/2 + 70 + bob, 1), (W/2 - 70 + bob, -1)]:
            d.polygon([(sx + 34 * sgn, cy), (sx - 6 * sgn, cy - 26),
                       (sx - 6 * sgn, cy + 26)], fill=TEAL_D + (int(255 * aa),))
        ar(d, (W/2, cy - 92), "تحويل موثّق", font(SANS_B, 40), mix(TEAL_D, BG, aa))
        ar(d, (W/2, cy + 92), "قابل للعكس تمامًا", font(SANS_B, 40),
           mix(TEAL_D, BG, aa))
    # write-back line
    aa = a * ease((lt - 3.4) / 0.6)
    if aa > 0:
        pill(d, W/2, 860, "اكتب 12 دولارًا و75 سنتًا من الجديد، يقرأها القديم 1275 سنت",
             font(KUFI_B, 50), TEAL_D, a=aa, h=104)

def scene_features(d, t):
    a = fade(t, 16.2, 21.6)
    if a <= 0: return
    lt = t - 16.2
    ar(d, (W/2, 215), "لماذا فازي؟", font(KUFI_XB, 84), mix(INK, BG, a))
    feats = [
        ("هوية حقول ثابتة", "إعادة التسمية لا تكسر شيئًا", TEAL),
        ("إصدارات مخطط لا تتغيّر", "كل إصدار محفوظ ببصمته", ORANGE),
        ("تحويلات دلالية موثّقة", "لا فقدان صامت للبيانات أبدًا", TEAL),
        ("محرك أصلي بلغة راست", "تخزين ومعاملات وبروتوكول خاص", ORANGE),
    ]
    for i, (title, sub, col) in enumerate(feats):
        aa = a * ease((lt - 0.4 - i * 0.45) / 0.5)
        if aa <= 0: continue
        cx = W/2 + (470 if i % 2 == 0 else -470)
        cy = 440 + (i // 2) * 270
        slide = (1 - ease((lt - 0.4 - i * 0.45) / 0.5)) * (70 if i % 2 == 0 else -70)
        card(d, [cx - 420 + slide, cy - 105, cx + 420 + slide, cy + 105], aa)
        d.ellipse([cx + 300 + slide, cy - 34, cx + 368 + slide, cy + 34],
                  fill=col + (int(255 * aa),))
        en(d, (cx + 334 + slide, cy - 2), "✓", font(DEJA_B, 44),
           (255, 255, 255, int(255 * aa)))
        ar(d, (cx + 270 + slide, cy - 38), title, font(KUFI_B, 46),
           mix(INK, CARD, aa), anchor="rm")
        ar(d, (cx + 270 + slide, cy + 40), sub, font(SANS_R, 37),
           mix(GREY, CARD, aa), anchor="rm")

def scene_cta(d, t):
    a = fade(t, 21.6, 26.0, dur=0.6)
    if a <= 0: return
    lt = t - 21.6
    rise = (1 - ease(lt / 0.7)) * 50
    en(d, (W/2, 330 - rise), "Vazi DB", font(DEJA_B, 150), mix(TEAL_D, BG, a))
    ar(d, (W/2, 480 - rise), "طوّر مخططك بحرية، ودَع تطبيقاتك تعمل",
       font(KUFI_B, 60), mix(INK, BG, a))
    aa = a * ease((lt - 0.7) / 0.5)
    if aa > 0:
        pill(d, W/2, 660, "مفتوح المصدر برخصة أباتشي", font(KUFI_B, 48),
             ORANGE, a=aa)
    aa = a * ease((lt - 1.2) / 0.5)
    if aa > 0:
        en(d, (W/2, 800), "github.com/Ibrahim35pe/vazi", font(DEJA_B, 62),
           mix(INK, BG, aa))

def frame(t):
    img, d = bg_frame(t)
    scene_hook(d, t)
    scene_idea(d, t)
    scene_demo(d, t)
    scene_features(d, t)
    scene_cta(d, t)
    # progress bar
    d.rectangle([0, H - 10, W * t / DUR, H], fill=TEAL + (255,))
    return img

def main():
    poster_only = "--poster" in sys.argv
    frame(13.5).save(POSTER)
    print("poster:", POSTER)
    if poster_only:
        return
    # soft pad audio: gentle chord arpeggio via ffmpeg aevalsrc
    audio = ("aevalsrc=exprs='0.10*sin(2*PI*261.63*t)+0.08*sin(2*PI*329.63*t)"
             "+0.08*sin(2*PI*392.00*t)+0.05*sin(2*PI*523.25*t)':"
             f"s=44100:d={DUR}")
    cmd = ["ffmpeg", "-y",
           "-f", "rawvideo", "-pix_fmt", "rgb24", "-s", f"{W}x{H}",
           "-r", str(FPS), "-i", "-",
           "-f", "lavfi", "-i", audio,
           "-af", f"afade=t=in:st=0:d=1.2,afade=t=out:st={DUR-1.6}:d=1.6,volume=0.7",
           "-c:v", "libx264", "-pix_fmt", "yuv420p", "-crf", "19",
           "-preset", "medium", "-c:a", "aac", "-b:a", "128k",
           "-t", str(DUR), "-movflags", "+faststart", OUT]
    p = subprocess.Popen(cmd, stdin=subprocess.PIPE,
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    n = int(DUR * FPS)
    for i in range(n):
        p.stdin.write(frame(i / FPS).tobytes())
    p.stdin.close()
    p.wait()
    print("video:", OUT, os.path.getsize(OUT), "bytes")

if __name__ == "__main__":
    main()
