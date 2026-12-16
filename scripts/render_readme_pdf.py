"""Render README.md as a polished local PDF without a network or browser dependency.

Development helper:
    uv run --with reportlab python scripts/render_readme_pdf.py
"""

from __future__ import annotations

import html
import re
import tomllib
from pathlib import Path

from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER, TA_LEFT
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.units import mm
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.pdfgen import canvas as pdfcanvas
from reportlab.platypus import (
    BaseDocTemplate,
    Frame,
    HRFlowable,
    NextPageTemplate,
    PageBreak,
    PageTemplate,
    Paragraph,
    Spacer,
    Table,
    TableStyle,
    XPreformatted,
)

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "README.md"
TARGET = ROOT / "output" / "pdf" / "group-pulse-readme.pdf"
FONT_PATH = Path("/Library/Fonts/Arial Unicode.ttf")
VERSION = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))[
    "project"
]["version"]

INK = colors.HexColor("#101828")
MUTED = colors.HexColor("#667085")
LINE = colors.HexColor("#D0D5DD")
GREEN = colors.HexColor("#087443")
GREEN_SOFT = colors.HexColor("#ECFDF3")
BLUE = colors.HexColor("#175CD3")
BLUE_SOFT = colors.HexColor("#EFF6FF")
AMBER_SOFT = colors.HexColor("#FFFAEB")
AMBER = colors.HexColor("#B54708")


class NumberedCanvas(pdfcanvas.Canvas):
    """Page footer with the document title and a stable page count."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._saved_pages = []

    def showPage(self):
        self._saved_pages.append(dict(self.__dict__))
        self._startPage()

    def save(self):
        total = len(self._saved_pages)
        for state in self._saved_pages:
            self.__dict__.update(state)
            self._footer(total)
            super().showPage()
        super().save()

    def _footer(self, total: int) -> None:
        width, _height = A4
        page = self.getPageNumber()
        if page == 1:
            return
        self.saveState()
        self.setStrokeColor(LINE)
        self.setLineWidth(0.4)
        self.line(22 * mm, 15 * mm, width - 22 * mm, 15 * mm)
        self.setFillColor(MUTED)
        self.setFont("Body", 8)
        self.drawString(22 * mm, 10 * mm, f"群脉 · GroupPulse {VERSION}")
        self.drawRightString(width - 22 * mm, 10 * mm, f"{page} / {total}")
        self.restoreState()


def register_fonts() -> None:
    if not FONT_PATH.is_file():
        raise SystemExit(f"缺少中文字体：{FONT_PATH}")
    pdfmetrics.registerFont(TTFont("Body", str(FONT_PATH)))
    pdfmetrics.registerFont(TTFont("Mono", str(FONT_PATH)))


def inline_markup(text: str) -> str:
    """Convert the small Markdown subset used by README into ReportLab markup."""
    placeholders: list[str] = []

    for symbol, replacement in {
        "⏱": "",
        "⚡": "异动 ",
        "📣": "提及 ",
        "⧉": "",
        "𝕏": "X",
    }.items():
        text = text.replace(symbol, replacement)

    def hold(value: str) -> str:
        placeholders.append(value)
        return f"\x00{len(placeholders) - 1}\x00"

    text = re.sub(
        r"`([^`]+)`",
        lambda match: hold(
            f'<font name="Mono" color="#344054">{html.escape(match.group(1))}</font>'
        ),
        text,
    )
    text = re.sub(
        r"\[([^\]]+)\]\(([^)]+)\)",
        lambda match: hold(
            f'<link href="{html.escape(match.group(2), quote=True)}" color="#175CD3">'
            f"{html.escape(match.group(1))}</link>"
        ),
        text,
    )
    text = html.escape(text)
    text = re.sub(r"\*\*([^*]+)\*\*", r"<b>\1</b>", text)
    text = re.sub(r"(?<!\*)\*([^*]+)\*(?!\*)", r"<i>\1</i>", text)
    for index, value in enumerate(placeholders):
        text = text.replace(f"\x00{index}\x00", value)
    return text.replace("—", "-").replace("–", "-")


def styles():
    return {
        "cover_title": ParagraphStyle(
            "CoverTitle",
            fontName="Body",
            fontSize=31,
            leading=40,
            textColor=INK,
            spaceAfter=10,
        ),
        "cover_sub": ParagraphStyle(
            "CoverSub",
            fontName="Body",
            fontSize=13,
            leading=22,
            textColor=MUTED,
            spaceAfter=8,
        ),
        "cover_tag": ParagraphStyle(
            "CoverTag",
            fontName="Body",
            fontSize=9,
            leading=14,
            textColor=GREEN,
            alignment=TA_CENTER,
        ),
        "h2": ParagraphStyle(
            "H2",
            fontName="Body",
            fontSize=20,
            leading=28,
            textColor=INK,
            spaceBefore=10,
            spaceAfter=8,
            keepWithNext=True,
        ),
        "h3": ParagraphStyle(
            "H3",
            fontName="Body",
            fontSize=14,
            leading=20,
            textColor=BLUE,
            spaceBefore=10,
            spaceAfter=4,
            keepWithNext=True,
        ),
        "body": ParagraphStyle(
            "BodyText",
            fontName="Body",
            fontSize=9.4,
            leading=16,
            textColor=INK,
            alignment=TA_LEFT,
            spaceAfter=6,
        ),
        "bullet": ParagraphStyle(
            "BulletBody",
            fontName="Body",
            fontSize=9.2,
            leading=15.5,
            leftIndent=14,
            firstLineIndent=-9,
            bulletIndent=4,
            textColor=INK,
            spaceAfter=4,
        ),
        "quote": ParagraphStyle(
            "Quote",
            fontName="Body",
            fontSize=9.2,
            leading=15.5,
            leftIndent=10,
            rightIndent=10,
            borderColor=colors.HexColor("#A6F4C5"),
            borderWidth=0.7,
            borderPadding=8,
            backColor=GREEN_SOFT,
            textColor=colors.HexColor("#344054"),
            spaceBefore=4,
            spaceAfter=9,
        ),
        "code": ParagraphStyle(
            "Code",
            fontName="Mono",
            fontSize=8,
            leading=12,
            leftIndent=8,
            rightIndent=8,
            borderColor=colors.HexColor("#D0D5DD"),
            borderWidth=0.5,
            borderPadding=7,
            backColor=colors.HexColor("#F8FAFC"),
            textColor=colors.HexColor("#1D2939"),
            spaceBefore=3,
            spaceAfter=9,
        ),
        "table": ParagraphStyle(
            "Table",
            fontName="Body",
            fontSize=7.8,
            leading=11.5,
            textColor=INK,
        ),
        "table_head": ParagraphStyle(
            "TableHead",
            fontName="Body",
            fontSize=7.8,
            leading=11.5,
            textColor=colors.white,
        ),
    }


def page_decor(canvas, doc) -> None:
    width, height = A4
    canvas.saveState()
    canvas.setFillColor(colors.HexColor("#E8F8F1"))
    canvas.circle(width - 18 * mm, height - 12 * mm, 34 * mm, fill=1, stroke=0)
    canvas.setFillColor(colors.HexColor("#EFF6FF"))
    canvas.circle(12 * mm, 20 * mm, 25 * mm, fill=1, stroke=0)
    canvas.restoreState()


def cover_flowables(styles: dict[str, ParagraphStyle]) -> list:
    badge = Table(
        [[Paragraph(f"本地只读 · 微信 4.x + Telegram · {VERSION}", styles["cover_tag"])]],
        colWidths=[92 * mm],
        rowHeights=[10 * mm],
    )
    badge.setStyle(
        TableStyle(
            [
                ("BACKGROUND", (0, 0), (-1, -1), GREEN_SOFT),
                ("BOX", (0, 0), (-1, -1), 0.8, colors.HexColor("#A6F4C5")),
                ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
            ]
        )
    )
    features = Table(
        [
            [
                Paragraph("<b>四个信息流</b><br/>消息 / CA / 星标 / 星标 CA", styles["body"]),
                Paragraph("<b>行情与异动</b><br/>补峰 / 安全过滤 / 10 分钟提醒", styles["body"]),
            ],
            [
                Paragraph(
                    "<b>五个排行榜</b><br/>峰值 / 实时 / 金狗 / 讨论 / 小市值",
                    styles["body"],
                ),
                Paragraph("<b>本机边界</b><br/>127.0.0.1 / 访问令牌 / 不上传正文", styles["body"]),
            ],
        ],
        colWidths=[72 * mm, 72 * mm],
        rowHeights=[25 * mm, 25 * mm],
    )
    features.setStyle(
        TableStyle(
            [
                ("BACKGROUND", (0, 0), (-1, -1), colors.white),
                ("BOX", (0, 0), (-1, -1), 0.7, LINE),
                ("INNERGRID", (0, 0), (-1, -1), 0.5, colors.HexColor("#EAECF0")),
                ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
                ("LEFTPADDING", (0, 0), (-1, -1), 12),
                ("RIGHTPADDING", (0, 0), (-1, -1), 12),
            ]
        )
    )
    return [
        Spacer(1, 38 * mm),
        badge,
        Spacer(1, 15 * mm),
        Paragraph(inline_markup("群脉 · GroupPulse"), styles["cover_title"]),
        Paragraph(
            inline_markup(
                "把本机微信与 Telegram 群里你本来就能收到的消息，汇成一条本地信息流。"
            ),
            styles["cover_sub"],
        ),
        Spacer(1, 12 * mm),
        features,
        Spacer(1, 16 * mm),
        HRFlowable(width="100%", thickness=0.8, color=LINE),
        Spacer(1, 6 * mm),
        Paragraph(
            inline_markup(
                "由 GroupPulse 贡献者维护 · MIT License · 文档更新 2026-12-17"
            ),
            styles["cover_sub"],
        ),
        NextPageTemplate("body"),
        PageBreak(),
    ]


def parse_table(lines: list[str], styles: dict[str, ParagraphStyle]) -> Table:
    rows = []
    for line in lines:
        cells = [cell.strip() for cell in line.strip().strip("|").split("|")]
        if all(re.fullmatch(r":?-{3,}:?", cell) for cell in cells):
            continue
        rows.append(cells)
    width = 166 * mm / max(1, len(rows[0]))
    body = []
    for row_index, row in enumerate(rows):
        style = styles["table_head"] if row_index == 0 else styles["table"]
        body.append([Paragraph(inline_markup(cell), style) for cell in row])
    table = Table(body, colWidths=[width] * len(rows[0]), repeatRows=1, hAlign="LEFT")
    table.setStyle(
        TableStyle(
            [
                ("BACKGROUND", (0, 0), (-1, 0), INK),
                ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
                ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, colors.HexColor("#F8FAFC")]),
                ("GRID", (0, 0), (-1, -1), 0.4, LINE),
                ("VALIGN", (0, 0), (-1, -1), "TOP"),
                ("LEFTPADDING", (0, 0), (-1, -1), 6),
                ("RIGHTPADDING", (0, 0), (-1, -1), 6),
                ("TOPPADDING", (0, 0), (-1, -1), 5),
                ("BOTTOMPADDING", (0, 0), (-1, -1), 5),
            ]
        )
    )
    return table


def markdown_flowables(text: str) -> list:
    styles_map = styles()
    lines = text.splitlines()
    flowables = cover_flowables(styles_map)
    index = 0
    in_code = False
    code_lines: list[str] = []

    while index < len(lines):
        raw = lines[index]
        stripped = raw.strip()
        if stripped.startswith("```"):
            if in_code:
                flowables.append(XPreformatted("\n".join(code_lines), styles_map["code"]))
                code_lines = []
                in_code = False
            else:
                in_code = True
            index += 1
            continue
        if in_code:
            code_lines.append(raw)
            index += 1
            continue
        if not stripped:
            index += 1
            continue
        if stripped == "---":
            flowables.append(Spacer(1, 4 * mm))
            flowables.append(HRFlowable(width="100%", thickness=0.5, color=LINE))
            flowables.append(Spacer(1, 3 * mm))
            index += 1
            continue
        if stripped.startswith("|"):
            table_lines = []
            while index < len(lines) and lines[index].strip().startswith("|"):
                table_lines.append(lines[index])
                index += 1
            flowables.extend([parse_table(table_lines, styles_map), Spacer(1, 4 * mm)])
            continue
        if stripped.startswith("# "):
            index += 1
            continue
        if stripped.startswith("## "):
            flowables.append(Paragraph(inline_markup(stripped[3:]), styles_map["h2"]))
            flowables.append(
                HRFlowable(width="100%", thickness=1.1, color=colors.HexColor("#A6F4C5"))
            )
            flowables.append(Spacer(1, 2 * mm))
            index += 1
            continue
        if stripped.startswith("### "):
            flowables.append(Paragraph(inline_markup(stripped[4:]), styles_map["h3"]))
            index += 1
            continue
        if stripped.startswith(">"):
            quote_lines = []
            while index < len(lines) and lines[index].strip().startswith(">"):
                quote_lines.append(lines[index].strip()[1:].strip())
                index += 1
            flowables.append(Paragraph(inline_markup(" ".join(quote_lines)), styles_map["quote"]))
            continue
        bullet_match = re.match(r"^[-*]\s+(.*)$", stripped)
        if bullet_match:
            flowables.append(
                Paragraph(
                    inline_markup(bullet_match.group(1)),
                    styles_map["bullet"],
                    bulletText="•",
                )
            )
            index += 1
            continue
        number_match = re.match(r"^\d+\.\s+(.*)$", stripped)
        if number_match:
            flowables.append(
                Paragraph(
                    inline_markup(number_match.group(1)),
                    styles_map["bullet"],
                    bulletText="›",
                )
            )
            index += 1
            continue
        paragraph = [stripped]
        index += 1
        while index < len(lines):
            candidate = lines[index].strip()
            if (
                not candidate
                or candidate.startswith(("#", "|", ">", "```"))
                or candidate == "---"
                or re.match(r"^[-*]\s+", candidate)
                or re.match(r"^\d+\.\s+", candidate)
            ):
                break
            paragraph.append(candidate)
            index += 1
        flowables.append(Paragraph(inline_markup(" ".join(paragraph)), styles_map["body"]))

    if in_code and code_lines:
        flowables.append(XPreformatted("\n".join(code_lines), styles_map["code"]))
    return flowables


def main() -> int:
    register_fonts()
    TARGET.parent.mkdir(parents=True, exist_ok=True)
    doc = BaseDocTemplate(
        str(TARGET),
        pagesize=A4,
        leftMargin=22 * mm,
        rightMargin=22 * mm,
        topMargin=20 * mm,
        bottomMargin=21 * mm,
        title="群脉 · GroupPulse 使用说明",
        author="GroupPulse contributors",
        subject=f"GroupPulse {VERSION} README",
    )
    frame = Frame(
        doc.leftMargin,
        doc.bottomMargin,
        doc.width,
        doc.height,
        id="normal",
        leftPadding=0,
        rightPadding=0,
        topPadding=0,
        bottomPadding=0,
    )
    doc.addPageTemplates(
        [
            PageTemplate(id="cover", frames=[frame], onPage=page_decor),
            PageTemplate(id="body", frames=[frame], onPage=page_decor),
        ]
    )
    doc.build(markdown_flowables(SOURCE.read_text(encoding="utf-8")), canvasmaker=NumberedCanvas)
    print(TARGET)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
