"""Export verified PhD leads and cold outreach drafts to a formatted Excel workbook."""

from __future__ import annotations

from io import BytesIO
from typing import Any

import openpyxl
from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
from openpyxl.utils import get_column_letter


def build_leads_workbook(leads: list[dict[str, Any]]) -> bytes:
    """Build Funded_Clinical_AI_PhD_Leads.xlsx in memory and return its bytes."""
    wb = openpyxl.Workbook()

    header_fill = PatternFill(
        start_color="1F4E78", end_color="1F4E78", fill_type="solid"
    )
    header_font = Font(name="Calibri", size=11, bold=True, color="FFFFFF")
    body_font = Font(name="Calibri", size=10)
    link_font = Font(name="Calibri", size=10, color="0563C1", underline="single")
    thin_border = Border(
        left=Side(style="thin", color="D9D9D9"),
        right=Side(style="thin", color="D9D9D9"),
        top=Side(style="thin", color="D9D9D9"),
        bottom=Side(style="thin", color="D9D9D9"),
    )

    # Sheet 1: Funded_PhD_Leads_Tracker
    ws1 = wb.active
    assert ws1 is not None
    ws1.title = "Funded_PhD_Leads_Tracker"
    headers1 = [
        "Professor Name",
        "University & Lab",
        "Research Focus",
        "Funding Type",
        "Recent Publication / Post Title",
        "LinkedIn Post Date",
        "Official Email",
        "LinkedIn / Post Link",
        "Outreach Status",
    ]
    ws1.append(headers1)
    ws1.freeze_panes = "A2"

    for col_idx in range(1, len(headers1) + 1):
        cell = ws1.cell(row=1, column=col_idx)
        cell.fill = header_fill
        cell.font = header_font
        cell.alignment = Alignment(
            horizontal="center", vertical="center", wrap_text=True
        )
        cell.border = thin_border
    ws1.row_dimensions[1].height = 28

    for row_idx, lead in enumerate(leads, start=2):
        vals = [
            lead.get("professor_name", ""),
            lead.get("university_lab", ""),
            lead.get("research_focus", ""),
            lead.get("funding_type", ""),
            lead.get("post_title", ""),
            lead.get("post_date", ""),
            lead.get("official_email", ""),
            lead.get("post_link", ""),
            lead.get("outreach_status", "Not Contacted"),
        ]
        for col_idx, val in enumerate(vals, start=1):
            cell = ws1.cell(row=row_idx, column=col_idx, value=val)
            cell.border = thin_border
            cell.alignment = Alignment(vertical="top", wrap_text=True)
            if col_idx == 7 and isinstance(val, str) and "@" in val:
                cell.hyperlink = f"mailto:{val}"
                cell.font = link_font
            elif col_idx == 8 and isinstance(val, str) and val.startswith("http"):
                cell.hyperlink = val
                cell.font = link_font
            else:
                cell.font = body_font
        ws1.row_dimensions[row_idx].height = 42

    widths1 = [24, 38, 36, 36, 44, 24, 30, 42, 16]
    for i, w in enumerate(widths1, start=1):
        ws1.column_dimensions[get_column_letter(i)].width = w

    # Sheet 2: Cold_Email_Drafts
    ws2 = wb.create_sheet(title="Cold_Email_Drafts")
    headers2 = [
        "Professor Name",
        "Official Email",
        "Suggested Subject Line",
        "Personalized Email Body",
    ]
    ws2.append(headers2)
    ws2.freeze_panes = "A2"

    for col_idx in range(1, len(headers2) + 1):
        cell = ws2.cell(row=1, column=col_idx)
        cell.fill = header_fill
        cell.font = header_font
        cell.alignment = Alignment(
            horizontal="center", vertical="center", wrap_text=True
        )
        cell.border = thin_border
    ws2.row_dimensions[1].height = 28

    for row_idx, lead in enumerate(leads, start=2):
        email = lead.get("official_email", "")
        vals = [
            lead.get("professor_name", ""),
            email,
            lead.get("subject_line", ""),
            lead.get("email_body", ""),
        ]
        for col_idx, val in enumerate(vals, start=1):
            cell = ws2.cell(row=row_idx, column=col_idx, value=val)
            cell.border = thin_border
            cell.alignment = Alignment(vertical="top", wrap_text=True)
            if col_idx == 2 and isinstance(val, str) and "@" in val:
                cell.hyperlink = f"mailto:{val}"
                cell.font = link_font
            else:
                cell.font = body_font
        ws2.row_dimensions[row_idx].height = 165

    widths2 = [24, 30, 48, 90]
    for i, w in enumerate(widths2, start=1):
        ws2.column_dimensions[get_column_letter(i)].width = w

    buf = BytesIO()
    wb.save(buf)
    return buf.getvalue()
