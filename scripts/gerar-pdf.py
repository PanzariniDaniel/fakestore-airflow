#!/usr/bin/env python3
"""Gera o PDF de entrega: capa + RELATORIO.md + VALIDACAO.md + anexos de codigo.
Uso: python3 scripts/gerar-pdf.py --aluno "Nome" [--matricula "..."] [--repo "https://..."] [--disciplina "..."] [--professor "..."] [-o arquivo.pdf]
Requer: pip install markdown playwright (usa o Google Chrome instalado)."""
import argparse, html, pathlib
import markdown
from playwright.sync_api import sync_playwright

ap = argparse.ArgumentParser()
ap.add_argument("--aluno", default="")
ap.add_argument("--matricula", default="")
ap.add_argument("--repo", default="")
ap.add_argument("--disciplina", default="Orquestração de Workflows")
ap.add_argument("--professor", default="")
ap.add_argument("--data", default="")
ap.add_argument("--anexos", action="store_true", help="inclui matriz de conformidade e anexos de codigo")
ap.add_argument("-o", "--out", default="Relatorio-Atividade02.pdf")
a = ap.parse_args()
root = pathlib.Path(__file__).resolve().parent.parent
import re
_fig = [0]
def _figura(m):
    _fig[0] += 1
    return f'<figure><img src="{m.group(2)}" alt="{m.group(1)}"><figcaption>Figura {_fig[0]} – {m.group(1)}</figcaption></figure>'
def md(t):
    h = markdown.Markdown(extensions=["tables", "fenced_code"]).convert(t)
    return re.sub(r'<img alt="([^"]*)" src="([^"]*)" ?/?>', _figura, h)
linhas = [("Aluno", a.aluno), ("Matrícula", a.matricula), ("Disciplina", a.disciplina), ("Professor", a.professor), ("Data", a.data)]
meta = "".join(f"<p><b>{k}:</b> {html.escape(v)}</p>" for k, v in linhas if v)
if a.repo:
    meta += f'<p><b>Repositório:</b> <a href="{html.escape(a.repo)}">{html.escape(a.repo)}</a></p>'
capa = f"""<section class="capa"><div><p class="curso">Pós-graduação em Engenharia de IA e MLOps</p>
<h1>Atividade 02 – Airflow Distribuído</h1><h2>CeleryExecutor com workers dinâmicos e autoscaling</h2>
<p class="cli">Calango Investimentos – pipeline FakeStore API → Postgres</p><div class="meta">{meta}</div></div></section>"""
codigo = ""
for titulo, f in [("Anexo B – DAG (dags/fakestore_pipeline.py)", "dags/fakestore_pipeline.py"),
                  ("Anexo C – Autoscaler (autoscaler/autoscaler.py)", "autoscaler/autoscaler.py")]:
    codigo += f"<div class='pb'></div><h1>{titulo}</h1><pre class='cod'>{html.escape((root/f).read_text())}</pre>"
comp = (root / "docker-compose.yaml").read_text()
def bloco(ini, fim):
    i = comp.index(ini); return comp[i:comp.index(fim, i)].rstrip()
trechos = "\n\n".join([bloco("x-airflow-worker:", "services:"),
                        bloco("  # ---------------- workers FIXOS", "  # ---------------- Flower"),
                        bloco("  autoscaler:", "volumes:")])
codigo += f"<div class='pb'></div><h1>Anexo D – docker-compose.yaml (trechos)</h1><pre class='cod'>{html.escape(trechos)}</pre>"
css = """@page{size:A4;margin:14mm 12mm}body{font:11pt/1.45 -apple-system,Helvetica,Arial,sans-serif;color:#111}
.capa{height:250mm;display:flex;align-items:center;page-break-after:always}.capa h1{font-size:30pt;border:0;margin:6px 0}
.capa h2{font-size:15pt;font-weight:400;color:#444;margin:0 0 24px}.curso{color:#555;letter-spacing:.5px}.cli{font-size:13pt}.meta{margin-top:40px;font-size:12pt}
h1{font-size:19pt;border-bottom:2px solid #333;padding-bottom:4px;page-break-after:avoid}h2{font-size:14.5pt;margin-top:22px;border-bottom:1px solid #aaa;page-break-after:avoid}h3{font-size:12pt;page-break-after:avoid}
pre{background:#f3f3f3;padding:8px;font-size:8.3pt;white-space:pre-wrap;border-radius:4px}.cod{font-size:6.8pt;line-height:1.25}code{font-size:9pt}
img{max-width:100%;max-height:150mm;width:auto;height:auto;border:1px solid #bbb;margin:0 auto;display:block}
table{border-collapse:collapse;width:100%;font-size:8.5pt;margin:8px 0}td,th{border:1px solid #999;padding:3px 5px;vertical-align:top}th{background:#eee}
figure{margin:6px 0 10px;page-break-inside:avoid}figcaption{font-size:8.5pt;color:#333;text-align:center;margin-top:2px;font-style:italic}blockquote{border-left:3px solid #999;margin:8px 0;padding:2px 10px;color:#333;font-size:9.5pt;background:#fafafa}.pb{page-break-before:always}"""
body = capa + md((root/"RELATORIO.md").read_text())
if a.anexos:
    body += "<div class='pb'></div>" + md((root/"VALIDACAO.md").read_text()) + codigo
tmp = root / "_pdf.html"
tmp.write_text(f"<html><head><meta charset='utf-8'><style>{css}</style></head><body>{body}</body></html>")
with sync_playwright() as p:
    b = p.chromium.launch(channel="chrome", headless=True); pg = b.new_page()
    pg.goto(f"file://{tmp}"); pg.wait_for_load_state("networkidle")
    pg.pdf(path=str(root / a.out), format="A4", margin={"top": "14mm", "bottom": "14mm", "left": "12mm", "right": "12mm"},
           print_background=True, display_header_footer=True,
           header_template="<span></span>",
           footer_template="<div style='font-size:8px;width:100%;text-align:center;color:#666'>Atividade 02 – Airflow Distribuído · <span class='pageNumber'></span>/<span class='totalPages'></span></div>")
    b.close()
tmp.unlink()
print("gerado:", root / a.out)
