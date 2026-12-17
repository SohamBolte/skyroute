"""Shared look for the final PDFs: same fonts, colours, tables and figure captions as the HW9 report."""
import gzip, json, os
from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER
from reportlab.lib.pagesizes import letter
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.lib.units import inch
from reportlab.lib.utils import ImageReader
from reportlab.platypus import (Image, KeepTogether, ListFlowable, ListItem, Paragraph, SimpleDocTemplate,
                                Spacer, Table, TableStyle)

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
OUTDIR = os.path.join(ROOT, "report", "final")


def load(*parts):
    p = os.path.join(ROOT, *parts)
    if not os.path.exists(p) and os.path.exists(p + ".gz"):
        with gzip.open(p + ".gz", "rt") as f:
            return json.load(f)
    with open(p) as f:
        return json.load(f)


ss = getSampleStyleSheet()
INK = colors.HexColor("#0b0b0b"); INK2 = colors.HexColor("#52514e"); ACC = colors.HexColor("#2a78d6")
RULE = colors.HexColor("#d9d8d3"); TINT = colors.HexColor("#f3f2ee")


def styles(base=9.6):
    s = {}
    s["body"] = ParagraphStyle("body", parent=ss["Normal"], fontName="Helvetica", fontSize=base, leading=base * 1.375, textColor=INK, spaceAfter=4)
    s["small"] = ParagraphStyle("small", parent=s["body"], fontSize=base - 1.3, leading=(base - 1.3) * 1.3, textColor=INK2)
    s["cell"] = ParagraphStyle("cell", parent=s["body"], fontSize=base - 1.3, leading=(base - 1.3) * 1.25, spaceAfter=0)
    s["cellb"] = ParagraphStyle("cellb", parent=s["cell"], fontName="Helvetica-Bold")
    s["h1"] = ParagraphStyle("h1", parent=s["body"], fontName="Helvetica-Bold", fontSize=base + 3.6, leading=base + 7, spaceBefore=8, spaceAfter=4, keepWithNext=1)
    s["h2"] = ParagraphStyle("h2", parent=s["body"], fontName="Helvetica-Bold", fontSize=base + 1, leading=base + 4.4, spaceBefore=5, spaceAfter=2, textColor=ACC, keepWithNext=1)
    s["title"] = ParagraphStyle("title", parent=s["body"], fontName="Helvetica-Bold", fontSize=20, leading=24, alignment=TA_CENTER, spaceAfter=3)
    s["sub"] = ParagraphStyle("sub", parent=s["body"], fontSize=10.2, leading=13.5, alignment=TA_CENTER, textColor=INK2)
    s["cap"] = ParagraphStyle("cap", parent=s["small"], alignment=TA_CENTER, spaceBefore=1, spaceAfter=6)
    return s


class Doc:
    def __init__(self, out, title, footer, base=9.6, author="Ankit Baral, Soham Santra"):
        self.s = styles(base)
        self.story = []
        self.out, self.title, self.footer, self.author = out, title, footer, author

    def P(self, t, st="body"):
        self.story.append(Paragraph(t, self.s[st]))

    def H1(self, t):
        self.P(t, "h1")

    def H2(self, t):
        self.P(t, "h2")

    def space(self, h=4):
        self.story.append(Spacer(1, h))

    def bullets(self, items, st="body"):
        self.story.append(ListFlowable([ListItem(Paragraph(i, self.s[st]), leftIndent=11, value="•") for i in items],
                                       bulletType="bullet", start="•", leftIndent=11, bulletFontSize=7.5, spaceAfter=3))

    def table(self, rows, widths, header=True, zebra=True, keep=True):
        s = self.s
        data = [[Paragraph(str(c), s["cellb"] if (header and i == 0) else s["cell"]) for c in r] for i, r in enumerate(rows)]
        t = Table(data, colWidths=[w * inch for w in widths], repeatRows=1 if header else 0)
        style = [("VALIGN", (0, 0), (-1, -1), "TOP"), ("LINEBELOW", (0, 0), (-1, 0), 0.8, INK2),
                 ("LINEBELOW", (0, -1), (-1, -1), 0.5, RULE), ("TOPPADDING", (0, 0), (-1, -1), 2.2),
                 ("BOTTOMPADDING", (0, 0), (-1, -1), 2.2), ("LEFTPADDING", (0, 0), (-1, -1), 3.5), ("RIGHTPADDING", (0, 0), (-1, -1), 3.5)]
        if zebra:
            for i in range(2, len(rows), 2):
                style.append(("BACKGROUND", (0, i), (-1, i), TINT))
        t.setStyle(TableStyle(style))
        self.story.append(t)
        self.space(5)

    def image(self, path, width):
        p = os.path.join(ROOT, path)
        iw, ih = ImageReader(p).getSize()
        return Image(p, width=width * inch, height=width * inch * ih / iw)

    def fig(self, path, width, caption):
        self.story.append(KeepTogether([self.image(path, width), Paragraph(caption, self.s["cap"])]))

    def figs(self, items, caption):
        """Side-by-side figures: items = [(path, width), ...]."""
        row = [self.image(p, w) for p, w in items]
        t = Table([row], colWidths=[(w + 0.05) * inch for _, w in items])
        t.setStyle(TableStyle([("VALIGN", (0, 0), (-1, -1), "MIDDLE"), ("LEFTPADDING", (0, 0), (-1, -1), 0), ("RIGHTPADDING", (0, 0), (-1, -1), 0)]))
        self.story.append(KeepTogether([t, Paragraph(caption, self.s["cap"])]))

    def build(self, margins=0.7):
        def on_page(c, d):
            c.saveState()
            c.setFont("Helvetica", 7.5)
            c.setFillColor(INK2)
            c.drawString(margins * inch, 0.45 * inch, self.footer)
            c.drawRightString(letter[0] - margins * inch, 0.45 * inch, f"{d.page}")
            c.restoreState()
        doc = SimpleDocTemplate(self.out, pagesize=letter, leftMargin=margins * inch, rightMargin=margins * inch,
                                topMargin=0.6 * inch, bottomMargin=0.7 * inch, title=self.title, author=self.author)
        doc.build(self.story, onFirstPage=on_page, onLaterPages=on_page)
        return doc


def f0(x): return f"{x:,.0f}"
def f1(x): return f"{x:,.1f}"


def rng(xs, fmt=f0, unit=""):
    lo, hi = min(xs), max(xs)
    return (fmt(lo) if fmt(lo) == fmt(hi) else f"{fmt(lo)}–{fmt(hi)}") + unit
