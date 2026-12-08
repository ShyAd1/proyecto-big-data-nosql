#!/usr/bin/env python3
"""Build INVESTIGACION_NOSQL_Y_ARQUITECTURA.docx from markdown sources and images."""
from docx import Document
from docx.shared import Inches, Pt, RGBColor
from docx.enum.style import WD_STYLE_TYPE
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml.ns import qn
import re
from pathlib import Path

ROOT = Path(__file__).parent.parent
MD_FILE = ROOT / "docs" / "INFORME_TECNICO.md"
IMG_DIR = ROOT / "docs" / "results"
OUT_FILE = ROOT / "docs" / "INVESTIGACION_NOSQL_Y_ARQUITECTURA.docx"

doc = Document()

# ---- Styles ----
style = doc.styles['Normal']
font = style.font
font.name = 'Calibri'
font.size = Pt(11)
style.paragraph_format.space_after = Pt(6)

for level in range(1, 4):
    hs = doc.styles[f'Heading {level}']
    hs.font.name = 'Calibri'
    hs.font.color.rgb = RGBColor(0x1F, 0x3A, 0x5F)
    hs.font.bold = True

def add_code_block(text):
    p = doc.add_paragraph()
    p.style = doc.styles['Normal']
    run = p.add_run(text)
    run.font.name = 'Consolas'
    run.font.size = Pt(9)
    run.font.color.rgb = RGBColor(0x2D, 0x2D, 0x2D)
    p.paragraph_format.left_indent = Inches(0.4)
    p.paragraph_format.space_before = Pt(4)
    p.paragraph_format.space_after = Pt(4)

def add_table_from_md(md_table):
    lines = [l.strip() for l in md_table.strip().split('\n') if l.strip()]
    if len(lines) < 3:
        return
    headers = [c.strip() for c in lines[0].split('|') if c.strip()]
    rows = []
    for l in lines[2:]:
        cells = [c.strip() for c in l.split('|') if c.strip()]
        if len(cells) == len(headers):
            rows.append(cells)
    if not rows:
        return
    table = doc.add_table(rows=1 + len(rows), cols=len(headers))
    table.style = 'Light Shading Accent 1'
    for i, h in enumerate(headers):
        cell = table.rows[0].cells[i]
        cell.text = h
        for p in cell.paragraphs:
            p.runs[0].bold = True
            p.alignment = WD_ALIGN_PARAGRAPH.CENTER
    for r_idx, row in enumerate(rows):
        for c_idx, val in enumerate(row):
            table.rows[r_idx + 1].cells[c_idx].text = val

# ---- Read markdown ----
content = MD_FILE.read_text(encoding='utf-8')

# ---- Build document ----
doc.add_heading('Investigación NoSQL y Arquitectura Big Data', 0)
doc.add_paragraph('Ecosistema de Analítica para Amazon Reviews 2023 — Categoría Appliances').alignment = WD_ALIGN_PARAGRAPH.CENTER
doc.add_paragraph('Universidad / Proyecto Big Data — 2024').alignment = WD_ALIGN_PARAGRAPH.CENTER
doc.add_page_break()

# Table of Contents placeholder
doc.add_heading('Índice Ejecutivo', 1)
doc.add_paragraph(
    'Este documento presenta la investigación completa y la arquitectura implementada para el '
    'procesamiento end-to-end del dataset Amazon Reviews 2023 (UCSD McAuley Lab), categoría Appliances. '
    'Cubre: comparativa NoSQL y Teorema CAP, arquitectura Lakehouse Medallion (Bronze/Silver/Gold) en MinIO '
    'con Apache Spark, gobierno de datos (linaje, calidad, anonimización SHA-256), analítica con PySpark MLlib '
    'y validación de tolerancia a fallos en MongoDB Replica Set rs0 (3 nodos).'
)
doc.add_page_break()

# Parse markdown sections
sections = re.split(r'\n(#{1,3})\s+(.+)', content)
# sections: ['', '##', 'Title', 'content', '##', 'Title2', 'content2', ...]

i = 0
while i < len(sections):
    if i + 2 < len(sections) and sections[i] in ('#', '##', '###'):
        level = len(sections[i])
        title = sections[i + 1].strip()
        body = sections[i + 2] if i + 2 < len(sections) else ''
        doc.add_heading(title, level)
        # Process body: tables, code blocks, paragraphs
        lines = body.strip().split('\n')
        j = 0
        while j < len(lines):
            line = lines[j].rstrip()
            # Table
            if line.startswith('|') and j + 2 < len(lines) and lines[j + 1].startswith('|'):
                tbl_lines = []
                while j < len(lines) and lines[j].startswith('|'):
                    tbl_lines.append(lines[j])
                    j += 1
                add_table_from_md('\n'.join(tbl_lines))
                continue
            # Code block
            if line.startswith('```'):
                j += 1
                code_lines = []
                while j < len(lines) and not lines[j].startswith('```'):
                    code_lines.append(lines[j])
                    j += 1
                add_code_block('\n'.join(code_lines))
                j += 1
                continue
            # Image reference
            if '.png' in line and ('![' in line or 'results/' in line):
                for img_name in ['rating_distribution.png', 'top_bottom_products.png', 'yearly_trends.png']:
                    if img_name in line:
                        img_path = IMG_DIR / img_name
                        if img_path.exists():
                            doc.add_picture(str(img_path), width=Inches(6.2))
                            cap = doc.add_paragraph()
                            cap.alignment = WD_ALIGN_PARAGRAPH.CENTER
                            run = cap.add_run(img_name.replace('.png', '').replace('_', ' ').title())
                            run.italic = True
                            run.font.size = Pt(10)
                j += 1
                continue
            # Regular paragraph
            if line.strip():
                p = doc.add_paragraph(line.strip())
                p.paragraph_format.space_after = Pt(4)
            j += 1
        i += 3
    else:
        i += 1

# Ensure images are embedded even if not referenced in markdown
for img_name in ['rating_distribution.png', 'top_bottom_products.png', 'yearly_trends.png']:
    img_path = IMG_DIR / img_name
    if img_path.exists():
        # Check if already added by scanning paragraphs for image references
        found = False
        for rel in doc.part.rels.values():
            if img_name in str(rel.target_ref):
                found = True
                break
        if not found:
            doc.add_heading(img_name.replace('.png', '').replace('_', ' ').title(), 2)
            doc.add_picture(str(img_path), width=Inches(6.2))
            cap = doc.add_paragraph()
            cap.alignment = WD_ALIGN_PARAGRAPH.CENTER
            run = cap.add_run(img_name.replace('.png', '').replace('_', ' ').title())
            run.italic = True
            run.font.size = Pt(10)

doc.save(OUT_FILE)
print(f"Documento generado: {OUT_FILE}")