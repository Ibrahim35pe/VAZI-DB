#!/usr/bin/env python3
"""
Vazi DB promotional video — PIL motion graphics + ffmpeg.
Outputs (next to this script):
  vazi-promo.mp4   1920x1080, 30fps, H.264, ~26s, subtle synthesized pad audio
  vazi-poster.png  1920x1080 poster frame
No AI video generation. All claims are the factual ones supplied for v0.1.0.
"""
import math, os, subprocess, sys, wave, struct
from PIL import Image, ImageDraw, ImageFont, ImageFilter

HERE = os.path.dirname(os.path.abspath(__file__))
W, H, FPS, DUR = 1920, 1080, 30, 26.0

# ---------- palette ----------
BG_TOP   = (5, 10, 20)
BG_BOT   = (10, 22, 40)
WHITE    = (242, 247, 255)
MUTED    = (159, 179, 200)
TEAL     = (45, 212, 191)
VIOLET   = (167, 139, 250)
ROSE     = (251, 113, 133)
CARD     = (13, 27, 46)
CARD_BD  = (38, 68, 99)
DARK     = (7, 14, 26)      # approx bg, for fade-to-bg colour lerps

FONT_DIR = "/usr/share/fonts/truetype/noto"
_fonts = {}
def font(name, size):
    key = (name, size)
    if key not in _fonts:
        _fonts[key] = ImageFont.truetype(os.path.join(FONT_DIR, name), size)
    return _fonts[key]
def fb(s):  return font("NotoSans-Bold.ttf", s)
def fx(s):  return font("NotoSans-ExtraBold.ttf", s)
def fr(s):  return font("NotoSans-Regular.ttf", s)
def fm(s):  return font("NotoSans-Medium.ttf", s)
def fmono(s): return font("NotoSansMono-Bold.ttf", s)
def fmono_r(s): return font("NotoSansMono-Regular.ttf", s)

# ---------- helpers ----------
def clamp01(x): return 0.0 if x < 0 else 1.0 if x > 1 else x
def seg(t, a, b):  # progress of t through [a,b]
    return clamp01((t - a) / (b - a)) if b > a else float(t >= a)
def ease(x):  # ease-out cubic
    x = clamp01(x); return 1 - (1 - x) ** 3
def ease_io(x):
    x = clamp01(x); return x * x * (3 - 2 * x)
def fade(t, a, b, c, d):
    """0->1 over [a,b], hold, 1->0 over [c,d]."""
    return ease(seg(t, a, b)) * (1 - ease(seg(t, c, d)))
def lerp(a, b, t): return a + (b - a) * t
def lc(c1, c2, t):  # colour lerp c1->c2
    return tuple(int(round(lerp(c1[i], c2[i], t))) for i in range(3))
def fade_c(colour, alpha, bg=DARK):
    return lc(bg, colour, clamp01(alpha))

def text_w(draw, s, f, tracking=0):
    if tracking == 0:
        return draw.textlength(s, font=f)
    return sum(draw.textlength(ch, font=f) + tracking for ch in s) - tracking

def draw_text(draw, cx, y, s, f, colour, tracking=0, anchor_top=True):
    """Centred horizontally at cx; y is top of text (approx via bbox)."""
    w = text_w(draw, s, f, tracking)
    x = cx - w / 2
    bbox = draw.textbbox((0, 0), s, font=f)
    yy = y - bbox[1]
    if tracking == 0:
        draw.text((x, yy), s, font=f, fill=colour)
    else:
        for ch in s:
            draw.text((x, yy), ch, font=f, fill=colour)
            x += draw.textlength(ch, font=f) + tracking
    return w

def text_h(draw, s, f):
    b = draw.textbbox((0, 0), s, font=f)
    return b[3] - b[1]

def rrect(draw, box, radius, fill=None, outline=None, width=1):
    draw.rounded_rectangle(box, radius=radius, fill=fill, outline=outline, width=width)

# ---------- background (pre-rendered once) ----------
def make_background():
    from PIL import ImageChops
    # vertical gradient via a 1px-wide strip stretched horizontally
    strip = Image.new("RGB", (1, H))
    sp = strip.load()
    for y in range(H):
        sp[0, y] = lc(BG_TOP, BG_BOT, y / H)
    base = strip.resize((W, H))
    # soft colour glows
    glow = Image.new("RGB", (W, H), (0, 0, 0))
    gd = ImageDraw.Draw(glow)
    gd.ellipse([-350, -420, 750, 480], fill=(10, 52, 48))     # teal, top-left
    gd.ellipse([1250, 620, 2350, 1520], fill=(34, 22, 72))   # violet, bottom-right
    gd.ellipse([700, 300, 1250, 800], fill=(8, 26, 44))      # centre lift
    glow = glow.filter(ImageFilter.GaussianBlur(180))
    img = ImageChops.add(base, glow)
    d = ImageDraw.Draw(img)
    # faint dot grid
    for gx in range(80, W, 80):
        for gy in range(70, H, 80):
            d.ellipse([gx - 2, gy - 2, gx + 2, gy + 2], fill=(22, 40, 62))
    # thin frame line
    d.rounded_rectangle([36, 36, W - 36, H - 36], radius=28, outline=(24, 44, 68), width=2)
    return img

BG = None  # built in main / lazily

# ---------- shared elements ----------
def eyebrow(d, cx, y, s, alpha, colour=TEAL):
    draw_text(d, cx, y, s.upper(), fb(30), fade_c(colour, alpha), tracking=10)

def accent_rule(d, cx, y, half_w, alpha):
    if alpha <= 0 or half_w <= 0:
        return
    # gradient-ish: violet -> teal segments
    n = 48
    for i in range(n):
        x0 = cx - half_w + (2 * half_w) * i / n
        x1 = cx - half_w + (2 * half_w) * (i + 1) / n
        c = fade_c(lc(VIOLET, TEAL, i / (n - 1)), alpha)
        d.rectangle([x0, y, x1 + 1, y + 6], fill=c)

def logo_mark(d, cx, cy, r, alpha):
    """Simple evolving-rings mark: three offset arcs / rings."""
    if alpha <= 0:
        return
    for i, (rr, col) in enumerate([(r, TEAL), (r * 0.68, VIOLET), (r * 0.38, WHITE)]):
        off = (i - 1) * r * 0.14
        d.ellipse([cx - rr + off, cy - rr, cx + rr + off, cy + rr],
                  outline=fade_c(col, alpha), width=max(3, int(r * 0.10)))
    d.ellipse([cx - 6, cy - 6, cx + 6, cy + 6], fill=fade_c(TEAL, alpha))

def db_cylinder(d, cx, cy, w, h, alpha, glow=0.0):
    """Database cylinder centred at (cx, cy)."""
    if alpha <= 0:
        return
    x0, x1 = cx - w / 2, cx + w / 2
    top, bot = cy - h / 2, cy + h / 2
    ry = w * 0.16
    body = fade_c(lc(CARD, (18, 44, 66), 0.6), alpha)
    bd = fade_c(TEAL, alpha)
    d.rectangle([x0, top + ry, x1, bot - ry], fill=body)
    d.ellipse([x0, bot - 2 * ry, x1, bot], fill=body, outline=bd, width=3)
    d.line([x0, top + ry, x0, bot - ry], fill=bd, width=3)
    d.line([x1, top + ry, x1, bot - ry], fill=bd, width=3)
    # middle band
    my = cy
    d.arc([x0, my - ry, x1, my + ry], start=0, end=180, fill=fade_c(TEAL, 0.55 * alpha), width=3)
    d.ellipse([x0, top, x1, top + 2 * ry], fill=fade_c((22, 54, 78), alpha), outline=bd, width=3)

def flow_dots(d, x0, x1, y, t, alpha, colour=TEAL, direction=1, speed=0.55, n=3):
    """Dots travelling along a horizontal line."""
    if alpha <= 0:
        return
    d.line([x0, y, x1, y], fill=fade_c((46, 80, 110), alpha), width=3)
    for i in range(n):
        p = (t * speed + i / n) % 1.0
        if direction < 0:
            p = 1 - p
        x = lerp(x0, x1, p)
        r = 7
        d.ellipse([x - r, y - r, x + r, y + r], fill=fade_c(colour, alpha))
        d.ellipse([x - 3, y - 3, x + 3, y + 3], fill=fade_c(WHITE, alpha))

def app_card(d, cx, cy, w, h, alpha, badge, badge_col, title, field, value, unit, highlight=0.0):
    if alpha <= 0:
        return
    x0, y0, x1, y1 = cx - w / 2, cy - h / 2, cx + w / 2, cy + h / 2
    bd = lc(CARD_BD, badge_col, highlight)
    rrect(d, [x0, y0, x1, y1], 26, fill=fade_c(CARD, alpha),
          outline=fade_c(bd, alpha), width=3 if highlight > 0.3 else 2)
    # top accent bar
    d.rounded_rectangle([x0 + 28, y0 + 26, x0 + 28 + 64, y0 + 34], radius=4,
                        fill=fade_c(badge_col, alpha))
    # badge pill (top-right)
    bf = fb(30)
    bw = text_w(d, badge, bf) + 44
    rrect(d, [x1 - 28 - bw, y0 + 22, x1 - 28, y0 + 72], 25,
          fill=fade_c(lc(CARD, badge_col, 0.22), alpha),
          outline=fade_c(badge_col, alpha), width=2)
    draw_text(d, x1 - 28 - bw / 2, y0 + 31, badge, bf, fade_c(badge_col, alpha, bg=CARD))
    draw_text(d, cx, y0 + 96, title, fb(44), fade_c(WHITE, alpha, bg=CARD))
    draw_text(d, cx, y0 + 168, field, fmono_r(38), fade_c(MUTED, alpha, bg=CARD))
    # value
    vf = fx(92)
    vw = text_w(d, value, vf)
    uf = fb(40)
    uw = text_w(d, unit, uf)
    total = vw + 18 + uw
    vx = cx - total / 2
    bbox = d.textbbox((0, 0), value, font=vf)
    d.text((vx, y0 + 238 - bbox[1]), value, font=vf, fill=fade_c(WHITE, alpha, bg=CARD))
    bbox2 = d.textbbox((0, 0), unit, font=uf)
    d.text((vx + vw + 18, y0 + 290 - bbox2[1]), unit, font=uf,
           fill=fade_c(badge_col, alpha, bg=CARD))

# ---------- scenes ----------
def scene_hook(d, t):
    a = fade(t, 0.25, 0.95, 2.75, 3.25)
    if a <= 0: return
    dy = (1 - ease(seg(t, 0.25, 1.0))) * 36
    eyebrow(d, W/2, 300 - dy, "Schema migration", a, VIOLET)
    draw_text(d, W/2, 372 - dy, "Your schema changed.", fx(96), fade_c(WHITE, a))
    a2 = fade(t, 1.05, 1.65, 2.75, 3.25)
    dy2 = (1 - ease(seg(t, 1.05, 1.8))) * 36
    # two-colour line, centred as one: white + rose "broke."
    f = fx(96)
    s1, s2 = "Your old app just ", "broke."
    total = text_w(d, s1, f) + text_w(d, s2, f)
    x = W/2 - total/2
    bbox = d.textbbox((0, 0), s1, font=f)
    d.text((x, 505 - dy2 - bbox[1]), s1, font=f, fill=fade_c(WHITE, a2))
    d.text((x + text_w(d, s1, f), 505 - dy2 - bbox[1]), s2, font=f, fill=fade_c(ROSE, a2))
    accent_rule(d, W/2, 680, 170 * ease(seg(t, 1.5, 2.2)), a2)

def scene_question(d, t):
    a = fade(t, 3.45, 4.15, 5.75, 6.25)
    if a <= 0: return
    dy = (1 - ease(seg(t, 3.45, 4.2))) * 36
    draw_text(d, W/2, 360 - dy, "What if both versions ran", fx(88), fade_c(WHITE, a))
    a2 = fade(t, 4.05, 4.7, 5.75, 6.25)
    dy2 = (1 - ease(seg(t, 4.05, 4.8))) * 36
    f = fx(88)
    s1, s2 = "on the ", "same database?"
    total = text_w(d, s1, f) + text_w(d, s2, f)
    x = W/2 - total/2
    bbox = d.textbbox((0, 0), s1, font=f)
    d.text((x, 485 - dy2 - bbox[1]), s1, font=f, fill=fade_c(WHITE, a2))
    d.text((x + text_w(d, s1, f), 485 - dy2 - bbox[1]), s2, font=f, fill=fade_c(TEAL, a2))
    # two version pills converging
    pa = fade(t, 4.5, 5.1, 5.75, 6.25)
    for i, (label, col, off) in enumerate([("APP  V1", VIOLET, -260), ("APP  V2", TEAL, 260)]):
        cx = W/2 + off * (1 - 0.25 * ease(seg(t, 4.5, 5.6)))
        cy = 700
        rrect(d, [cx - 150, cy - 42, cx + 150, cy + 42], 42,
              fill=fade_c(CARD, pa), outline=fade_c(col, pa), width=2)
        draw_text(d, cx, cy - 24, label, fb(38), fade_c(col, pa, bg=CARD))
    flow_dots(d, W/2 - 38, W/2 + 38, 700, t, pa * 0.9, TEAL, direction=1, n=2)

def scene_title(d, t):
    a = fade(t, 6.45, 7.2, 9.05, 9.55)
    if a <= 0: return
    scale = 0.92 + 0.08 * ease(seg(t, 6.45, 7.6))
    logo_mark(d, W/2, 300, 74 * scale, a)
    dy = (1 - ease(seg(t, 6.6, 7.4))) * 30
    draw_text(d, W/2, 425 - dy, "Vazi DB", fx(168), fade_c(WHITE, a), tracking=6)
    accent_rule(d, W/2, 645, 320 * ease(seg(t, 7.0, 7.9)), a)
    a2 = fade(t, 7.35, 8.0, 9.05, 9.55)
    draw_text(d, W/2, 692, "The self-evolving database", fm(58), fade_c(TEAL, a2))
    a3 = fade(t, 7.8, 8.4, 9.05, 9.55)
    draw_text(d, W/2, 790, "Independent native Rust database  ·  v0.1.0", fr(38), fade_c(MUTED, a3))

def demo_values(t):
    """Returns (v1_str, v2_str, write_phase 0..1)."""
    p = ease_io(seg(t, 14.1, 15.3))          # the write: 84.50 -> 91.25 points
    score = int(round(lerp(8450, 9125, p)))
    points = lerp(84.50, 91.25, p)
    return f"{score}", f"{points:.2f}", p

def scene_demo(d, t):
    a = fade(t, 9.75, 10.45, 17.05, 17.55)
    if a <= 0: return
    draw_text(d, W/2, 128, "One database. Two app versions.", fx(66), fade_c(WHITE, a))
    eyebrow(d, W/2, 82, "Live demo — same record", a * 0.95)

    slide = (1 - ease(seg(t, 9.8, 10.7))) * 90
    card_y, card_w, card_h = 545, 500, 400
    v1x, v2x = 405 - slide, W - 405 + slide
    v1_val, v2_val, wp = demo_values(t)
    writing = ease(seg(t, 13.7, 14.1)) * (1 - ease(seg(t, 15.6, 16.2)))

    app_card(d, v1x, card_y, card_w, card_h, a, "V1", VIOLET,
             "Old app", "score", v1_val, "points",
             highlight=writing * 0.0 + ease(seg(t, 15.0, 15.6)) * (1 - ease(seg(t, 16.4, 17.0))))
    app_card(d, v2x, card_y, card_w, card_h, a, "V2", TEAL,
             "New app", "points + league", v2_val, "gold", highlight=writing)

    # centre database
    db_cylinder(d, W/2, card_y, 230, 300, a, glow=0.5 + 0.5 * math.sin(t * 2.2))
    draw_text(d, W/2, card_y + 185, "Vazi DB", fb(34), fade_c(TEAL, a), tracking=4)

    # flows: read both ways first, then write V2 -> DB -> V1
    read_a = a * (1 - ease(seg(t, 13.55, 14.0)))
    write_a = a * ease(seg(t, 13.85, 14.3))
    lx0, lx1 = v1x + card_w/2 + 26, W/2 - 150
    rx0, rx1 = W/2 + 150, v2x - card_w/2 - 26
    if read_a > 0.02:
        flow_dots(d, lx0, lx1, card_y - 62, t, read_a, VIOLET, direction=1)
        flow_dots(d, lx0, lx1, card_y + 62, t, read_a, VIOLET, direction=-1)
        flow_dots(d, rx0, rx1, card_y - 62, t, read_a, TEAL, direction=1)
        flow_dots(d, rx0, rx1, card_y + 62, t, read_a, TEAL, direction=-1)
    if write_a > 0.02:
        flow_dots(d, rx0, rx1, card_y, t, write_a, TEAL, direction=-1, speed=0.8)
        flow_dots(d, lx0, lx1, card_y, t, write_a, VIOLET, direction=-1, speed=0.8)

    # equivalence / caption
    cap1 = fade(t, 10.7, 11.3, 13.45, 13.95)
    if cap1 > 0:
        draw_text(d, W/2, 852, "score 8450  =  84.50 points, gold league", fmono(52), fade_c(WHITE, cap1))
        draw_text(d, W/2, 932, "Same data. Same database. No migration break.",
                  fr(40), fade_c(MUTED, cap1))
    cap2 = fade(t, 14.0, 14.6, 17.05, 17.55)
    if cap2 > 0:
        draw_text(d, W/2, 852, "New app writes 91.25 points", fb(54), fade_c(TEAL, cap2))
        draw_text(d, W/2, 932, "Old app reads it back as score 9125.",
                  fr(40), fade_c(MUTED, cap2))

def scene_arch(d, t):
    a = fade(t, 17.75, 18.45, 21.05, 21.55)
    if a <= 0: return
    eyebrow(d, W/2, 205, "Architecture", a)
    dy = (1 - ease(seg(t, 17.75, 18.5))) * 32
    draw_text(d, W/2, 272 - dy, "Built from scratch.", fx(92), fade_c(WHITE, a))
    a2 = fade(t, 18.35, 19.0, 21.05, 21.55)
    draw_text(d, W/2, 400, "No SQLite. No Postgres underneath.", fm(52), fade_c(MUTED, a2))

    chips = ["Own storage", "WAL", "MVCC", "SQL", "GraphQL", "Arabic search"]
    cf = fb(40)
    widths = [text_w(d, c, cf) + 72 for c in chips]
    gap = 26
    total = sum(widths) + gap * (len(chips) - 1)
    # wrap into two rows of three for breathing room
    rows = [chips[:3], chips[3:]]
    y = 560
    idx = 0
    for row in rows:
        rw = [text_w(d, c, cf) + 72 for c in row]
        x = W/2 - (sum(rw) + gap * (len(row) - 1)) / 2
        for c, wch in zip(row, rw):
            ca = a * ease(seg(t, 18.6 + idx * 0.16, 19.2 + idx * 0.16))
            dy_c = (1 - ease(seg(t, 18.6 + idx * 0.16, 19.3 + idx * 0.16))) * 26
            col = TEAL if idx % 2 == 0 else VIOLET
            rrect(d, [x, y - dy_c, x + wch, y + 92 - dy_c], 46,
                  fill=fade_c(CARD, ca), outline=fade_c(col, ca), width=2)
            draw_text(d, x + wch/2, y + 30 - dy_c, c, cf, fade_c(WHITE, ca, bg=CARD))
            x += wch + gap
            idx += 1
        y += 128
    a3 = fade(t, 19.7, 20.3, 21.05, 21.55)
    draw_text(d, W/2, 862,
              "Versioned schema  ·  Stable field identity  ·  Semantic transformations",
              fr(40), fade_c(MUTED, a3))

def scene_cta(d, t):
    a = fade(t, 21.75, 22.5, 99, 100)
    if a <= 0: return
    logo_mark(d, W/2, 268, 62, a)
    dy = (1 - ease(seg(t, 21.85, 22.6))) * 28
    draw_text(d, W/2, 375 - dy, "Vazi DB", fx(128), fade_c(WHITE, a), tracking=5)
    a2 = ease(seg(t, 22.4, 23.1))
    draw_text(d, W/2, 545, "The self-evolving database", fm(52), fade_c(TEAL, a2))
    # repo pill
    a3 = ease(seg(t, 22.9, 23.6))
    repo = "github.com/Ibrahim35pe/vazi"
    rf = fmono(48)
    rw = text_w(d, repo, rf) + 110
    ry = 665
    rrect(d, [W/2 - rw/2, ry, W/2 + rw/2, ry + 104], 52,
          fill=fade_c(CARD, a3), outline=fade_c(TEAL, a3), width=3)
    draw_text(d, W/2, ry + 24, repo, rf, fade_c(WHITE, a3, bg=CARD))
    a4 = ease(seg(t, 23.5, 24.2))
    draw_text(d, W/2, 830, "Open source  ·  Apache-2.0  ·  v0.1.0", fr(42), fade_c(MUTED, a4))

def render_frame(t):
    img = BG.copy()
    d = ImageDraw.Draw(img)
    scene_hook(d, t)
    scene_question(d, t)
    scene_title(d, t)
    scene_demo(d, t)
    scene_arch(d, t)
    scene_cta(d, t)
    # global fade in / out
    g = ease(seg(t, 0.0, 0.5)) * (1 - ease(seg(t, DUR - 0.7, DUR)))
    if g < 1.0:
        img = Image.blend(Image.new("RGB", (W, H), (0, 0, 0)), img, g)
    return img

def render_poster():
    img = BG.copy()
    d = ImageDraw.Draw(img)
    logo_mark(d, W/2, 178, 56, 1.0)
    draw_text(d, W/2, 268, "Vazi DB", fx(132), WHITE, tracking=5)
    accent_rule(d, W/2, 442, 300, 1.0)
    draw_text(d, W/2, 478, "The self-evolving database", fm(54), TEAL)
    card_y, card_w, card_h = 745, 500, 340
    # scale card internals are fixed offsets; card_h 340 still fits (value at +238)
    app_card(d, 430, card_y, card_w, card_h, 1.0, "V1", VIOLET,
             "Old app", "score", "8450", "points")
    app_card(d, W - 430, card_y, card_w, card_h, 1.0, "V2", TEAL,
             "New app", "points + league", "84.50", "gold")
    db_cylinder(d, W/2, card_y, 210, 270, 1.0, glow=0.6)
    flow_dots(d, 430 + card_w/2 + 24, W/2 - 140, card_y - 55, 0.35, 1.0, VIOLET, direction=1)
    flow_dots(d, 430 + card_w/2 + 24, W/2 - 140, card_y + 55, 0.7, 1.0, VIOLET, direction=-1)
    flow_dots(d, W/2 + 140, W - 430 - card_w/2 - 24, card_y - 55, 0.55, 1.0, TEAL, direction=1)
    flow_dots(d, W/2 + 140, W - 430 - card_w/2 - 24, card_y + 55, 0.15, 1.0, TEAL, direction=-1)
    draw_text(d, W/2, 958, "github.com/Ibrahim35pe/vazi  ·  Apache-2.0",
              fmono(40), MUTED)
    return img

# ---------- audio: soft synthesized pad ----------
def make_audio(path, dur=DUR, sr=44100):
    # Gentle chord pad: Am – F – C – G, sine partials, slow crossfades, low level.
    chords = [
        [110.00, 164.81, 220.00, 261.63],   # Am
        [87.31, 130.81, 174.61, 220.00],    # F
        [98.00, 146.83, 196.00, 261.63],    # C-ish (G bass)
        [98.00, 146.83, 196.00, 246.94],    # G
        [110.00, 164.81, 220.00, 329.63],   # Am add
    ]
    seg_len = dur / len(chords)
    frames = int(dur * sr)
    with wave.open(path, "wb") as wf:
        wf.setnchannels(2); wf.setsampwidth(2); wf.setframerate(sr)
        buf = bytearray()
        for i in range(frames):
            t = i / sr
            idx = min(int(t / seg_len), len(chords) - 1)
            local = (t - idx * seg_len) / seg_len
            # crossfade window at chord boundaries
            fade_in = clamp01(local / 0.25)
            fade_out = clamp01((1 - local) / 0.25)
            env = min(fade_in, fade_out)
            env = env * env * (3 - 2 * env)
            global_env = clamp01(t / 1.5) * clamp01((dur - t) / 2.0)
            s = 0.0
            for j, f in enumerate(chords[idx]):
                amp = 0.16 / (j + 1.6)
                s += amp * math.sin(2 * math.pi * f * t + j * 0.7)
                s += amp * 0.35 * math.sin(2 * math.pi * f * 2 * t + j)
            # very soft high shimmer, slow swell
            s += 0.012 * math.sin(2 * math.pi * 880 * t) * (0.5 + 0.5 * math.sin(2 * math.pi * 0.07 * t))
            v = s * env * global_env * 0.55
            v = max(-0.85, min(0.85, v))
            iv = int(v * 32767)
            buf += struct.pack("<hh", iv, iv)
            if len(buf) > 1 << 20:
                wf.writeframes(bytes(buf)); buf.clear()
        if buf:
            wf.writeframes(bytes(buf))

def main():
    global BG
    BG = make_background()
    poster_path = os.path.join(HERE, "vazi-poster.png")
    render_poster().save(poster_path)
    print("poster:", poster_path, flush=True)

    audio_path = os.path.join(HERE, "_promo_audio.wav")
    make_audio(audio_path)
    print("audio synthesized", flush=True)

    out = os.path.join(HERE, "vazi-promo.mp4")
    cmd = [
        "ffmpeg", "-y",
        "-f", "rawvideo", "-pix_fmt", "rgb24", "-s", f"{W}x{H}", "-r", str(FPS),
        "-i", "-",
        "-i", audio_path,
        "-c:v", "libx264", "-pix_fmt", "yuv420p", "-profile:v", "high",
        "-crf", "22", "-preset", "medium",
        "-c:a", "aac", "-b:a", "128k",
        "-t", str(DUR), "-movflags", "+faststart",
        "-metadata", "title=Vazi DB — The self-evolving database",
        out,
    ]
    proc = subprocess.Popen(cmd, stdin=subprocess.PIPE,
                            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    n = int(DUR * FPS)
    for i in range(n):
        frame = render_frame(i / FPS)
        proc.stdin.write(frame.tobytes())
        if i % 90 == 0:
            print(f"frame {i}/{n}", flush=True)
    proc.stdin.close()
    err = proc.stderr.read().decode(errors="replace")
    proc.wait()
    if proc.returncode != 0:
        print(err[-4000:], file=sys.stderr)
        sys.exit(1)
    os.remove(audio_path)
    print("video:", out, os.path.getsize(out), "bytes")

if __name__ == "__main__":
    main()
