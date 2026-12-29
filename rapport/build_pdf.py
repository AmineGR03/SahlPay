"""Construit le PDF du rapport a partir du Markdown.

    python rapport/build_pdf.py

Chaine : Markdown -> HTML mis en page (A4) -> PDF via Microsoft Edge en mode
headless (present par defaut sous Windows 11, aucune dependance a installer
hormis la bibliotheque Python markdown).

    pip install markdown
"""
from __future__ import annotations

import argparse
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import markdown

RACINE = Path(__file__).resolve().parent

# Emplacements habituels de Edge / Chrome sous Windows.
NAVIGATEURS = [
    r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
    r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
    r"C:\Program Files\Google\Chrome\Application\chrome.exe",
    r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
]

CSS = """
@page {
    size: A4;
    margin: 20mm 18mm 18mm 18mm;
}

:root {
    --encre: #16202b;
    --encre-douce: #51606f;
    --accent: #1f5fa9;
    --trait: #d3dbe3;
    --fond-code: #f5f7fa;
    --fond-note: #eef4fb;
    --fond-todo: #fff4e0;
    --bord-todo: #e0a33a;
}

* { box-sizing: border-box; }

body {
    margin: 0;
    font-family: "Segoe UI", "Helvetica Neue", Arial, sans-serif;
    font-size: 10.5pt;
    line-height: 1.55;
    color: var(--encre);
    -webkit-print-color-adjust: exact;
    print-color-adjust: exact;
}

/* ---------------- Page de garde ---------------- */
.couverture {
    height: 247mm;                 /* hauteur utile d'une page A4 */
    display: flex;
    flex-direction: column;
    justify-content: center;
    page-break-after: always;
}

.couverture .etablissement {
    font-size: 11pt;
    letter-spacing: 0.14em;
    text-transform: uppercase;
    color: var(--encre-douce);
    border-bottom: 1px solid var(--trait);
    padding-bottom: 10mm;
    margin-bottom: 18mm;
}

.couverture .jalon {
    font-size: 11pt;
    letter-spacing: 0.18em;
    text-transform: uppercase;
    color: var(--accent);
    font-weight: 600;
    margin-bottom: 6mm;
}

.couverture h1 {
    font-size: 27pt;
    line-height: 1.18;
    margin: 0 0 6mm 0;
    border: 0;
    padding: 0;
    color: var(--encre);
}

.couverture .sous-titre {
    font-size: 12.5pt;
    color: var(--encre-douce);
    max-width: 130mm;
    margin-bottom: 16mm;
}

.couverture .chaine {
    font-family: "Cascadia Mono", Consolas, "Courier New", monospace;
    font-size: 8.6pt;
    color: var(--encre-douce);
    background: var(--fond-code);
    border-left: 3px solid var(--accent);
    padding: 4mm 5mm;
    margin-bottom: 18mm;
}

.couverture table.meta {
    border: 0;
    width: auto;
    font-size: 10.5pt;
    margin: 0;
}

.couverture table.meta td {
    border: 0;
    padding: 1.6mm 10mm 1.6mm 0;
    vertical-align: top;
}

.couverture table.meta td:first-child {
    color: var(--encre-douce);
    white-space: nowrap;
}

.couverture .pied {
    margin-top: auto;
    padding-top: 10mm;
    border-top: 1px solid var(--trait);
    font-size: 9.5pt;
    color: var(--encre-douce);
    display: flex;
    justify-content: space-between;
}

/* ---------------- Sommaire ---------------- */
.sommaire { page-break-after: always; }

.sommaire h2 { margin-top: 0; }

.sommaire .toc ul { list-style: none; padding-left: 0; margin: 0; }
.sommaire .toc > ul > li { margin-top: 4mm; font-weight: 600; }
.sommaire .toc ul ul {
    padding-left: 7mm;
    margin-top: 1.5mm;
    font-weight: 400;
}
.sommaire .toc ul ul li { margin-top: 1mm; color: var(--encre-douce); }
.sommaire .toc a { color: inherit; text-decoration: none; }

/* ---------------- Corps ---------------- */
h1, h2, h3, h4 { page-break-after: avoid; }

h2 {
    font-size: 16pt;
    margin: 0 0 6mm 0;
    padding-bottom: 2.5mm;
    border-bottom: 2px solid var(--accent);
    color: var(--accent);
}

h2.nouvelle-page { page-break-before: always; }

h3 {
    font-size: 12pt;
    margin: 8mm 0 3mm 0;
    color: var(--encre);
}

p { margin: 0 0 3.5mm 0; text-align: justify; }

ul, ol { margin: 0 0 3.5mm 0; padding-left: 6mm; }
li { margin-bottom: 1.2mm; }

strong { color: var(--encre); }

code {
    font-family: "Cascadia Mono", Consolas, "Courier New", monospace;
    font-size: 9pt;
    background: var(--fond-code);
    border: 1px solid var(--trait);
    border-radius: 2px;
    padding: 0 1.2mm;
}

pre {
    background: var(--fond-code);
    border: 1px solid var(--trait);
    border-left: 3px solid var(--accent);
    border-radius: 2px;
    padding: 3.5mm 4mm;
    margin: 0 0 4mm 0;
    overflow: hidden;
    page-break-inside: avoid;
}

pre code {
    background: none;
    border: 0;
    padding: 0;
    font-size: 8.4pt;
    line-height: 1.42;
    white-space: pre-wrap;
    word-break: break-word;
}

blockquote {
    margin: 0 0 4mm 0;
    padding: 3mm 4mm;
    background: var(--fond-note);
    border-left: 3px solid var(--accent);
    color: var(--encre-douce);
    font-size: 9.8pt;
}

blockquote p:last-child { margin-bottom: 0; }

table {
    width: 100%;
    /* layout fixe : les colonnes se partagent la largeur disponible au lieu
       de s'elargir sur le contenu le plus long, ce qui faisait deborder les
       tableaux hors de la marge. */
    table-layout: fixed;
    border-collapse: collapse;
    margin: 0 0 4mm 0;
    font-size: 9.6pt;
    page-break-inside: avoid;
}

th, td {
    border: 1px solid var(--trait);
    padding: 1.8mm 2.5mm;
    text-align: left;
    vertical-align: top;
    overflow-wrap: break-word;
    word-break: break-word;
}

/* Un extrait de code dans une cellule ne doit pas imposer sa largeur. */
td code, th code { white-space: normal; }

th {
    background: var(--fond-code);
    font-weight: 600;
    color: var(--encre);
}

tbody tr:nth-child(even) td { background: #fafbfc; }

hr { display: none; }

/* Marqueurs a completer par le binome */
img {
    display: block;
    max-width: 100%;
    /* Les captures de terminal sont hautes : sans plafond, chacune bascule
       sur la page suivante et laisse une demi-page blanche derriere elle. */
    max-height: 128mm;
    height: auto;
    margin: 3mm auto 4mm auto;
    border: 1px solid var(--trait);
    border-radius: 2px;
    page-break-inside: avoid;
}

.todo {
    display: inline-block;
    background: var(--fond-todo);
    border: 1px solid var(--bord-todo);
    border-radius: 2px;
    padding: 0 1.5mm;
    font-size: 8.4pt;
    font-weight: 700;
    letter-spacing: 0.06em;
    color: #8a5a00;
}
"""

GABARIT = """<!DOCTYPE html>
<html lang="fr">
<head>
<meta charset="utf-8">
<title>{titre}</title>
<style>{css}</style>
</head>
<body>

<section class="couverture">
  <div class="etablissement">EMSI &middot; 5<sup>e</sup> ann&eacute;e IIR &middot; &Eacute;cosyst&egrave;me Big Data 2 &middot; 2026-2027</div>
  <div class="jalon">{jalon}</div>
  <h1>SahlPay.ma<br>Plateforme Big Data pour un portefeuille mobile</h1>
  <div class="sous-titre">{sous_titre}</div>
  <div class="chaine">SahlPay (API / PostgreSQL) &rarr; Kafka &rarr; Spark &rarr; GraphX / GraphFrames &rarr; Parquet / Tableau de bord</div>
  <table class="meta">
    <tr><td>Bin&ocirc;me</td><td>{binome}</td></tr>
    <tr><td>Encadrant</td><td>{encadrant}</td></tr>
    <tr><td>P&eacute;rim&egrave;tre</td><td>{perimetre}</td></tr>
    <tr><td>&Eacute;ch&eacute;ance</td><td>{echeance}</td></tr>
    <tr><td>D&eacute;p&ocirc;t</td><td>github.com/AmineGR03/SahlPay</td></tr>
  </table>
  <div class="pied">
    <span>Apache Spark 3.5 &middot; Kafka 3.7 &middot; MinIO &middot; Docker Compose</span>
    <span>{date}</span>
  </div>
</section>

<section class="sommaire">
  <h2>Sommaire</h2>
  <div class="toc">{toc}</div>
</section>

{corps}

</body>
</html>
"""


# Variante compacte : utilisee quand le rapport doit tenir dans un nombre de
# pages impose (10 pages pour le rendu final). Elle resserre la typographie et
# supprime les sauts de page entre les parties.
CSS_COMPACT = """
@page { margin: 15mm 15mm 14mm 15mm; }
body { font-size: 9.4pt; line-height: 1.42; }
.couverture { height: 228mm; }
.couverture h1 { font-size: 23pt; }
.couverture .sous-titre { margin-bottom: 10mm; }
.couverture .chaine { margin-bottom: 10mm; font-size: 8pt; }
.couverture .etablissement { padding-bottom: 7mm; margin-bottom: 12mm; }
.sommaire { page-break-after: always; }
.sommaire .toc > ul > li { margin-top: 2.6mm; }
h2 { font-size: 13.5pt; margin: 7mm 0 3.5mm 0; padding-bottom: 1.8mm; }
h2:first-of-type { margin-top: 0; }
h3 { font-size: 10.6pt; margin: 5mm 0 2mm 0; }
p { margin: 0 0 2.4mm 0; }
ul, ol { margin: 0 0 2.4mm 0; }
li { margin-bottom: 0.6mm; }
pre { padding: 2.5mm 3mm; margin: 0 0 2.6mm 0; }
pre code { font-size: 7.8pt; line-height: 1.34; }
code { font-size: 8.3pt; }
blockquote { padding: 2.2mm 3mm; margin: 0 0 2.6mm 0; font-size: 8.8pt; }
table { font-size: 8.6pt; margin: 0 0 2.6mm 0; }
th, td { padding: 1.2mm 1.8mm; }
.todo { font-size: 7.6pt; }
"""


def charger_corps(chemin: Path) -> str:
    """Renvoie le Markdown prive de son titre et de son bloc d'en-tete."""
    texte = chemin.read_text(encoding="utf-8")
    # Le premier separateur horizontal clot l'en-tete du document Markdown.
    _, _, corps = texte.partition("\n---\n")
    return corps or texte


def convertir(corps_md: str, sauts_de_page: bool = True):
    md = markdown.Markdown(
        extensions=["extra", "toc", "sane_lists", "attr_list"],
        extension_configs={"toc": {"toc_depth": "2-3"}},
    )
    html = md.convert(corps_md)

    # Chaque partie commence sur une nouvelle page, sauf la premiere - sauf en
    # mode compact, ou le nombre de pages prime sur l'aeration.
    if sauts_de_page:
        titres = list(re.finditer(r"<h2\b", html))
        for correspondance in reversed(titres[1:]):
            debut = correspondance.start()
            html = html[:debut] + '<h2 class="nouvelle-page"' + html[debut + 3:]

    # Mise en evidence des marqueurs a completer.
    html = re.sub(
        r"\[(CAPTURE|MESURE)\]",
        lambda m: f'<span class="todo">{m.group(1)}</span>',
        html,
    )
    return html, md.toc


def ecrire_pdf(html: str, sortie: Path, navigateur: str,
               dossier_images: Path | None = None) -> None:
    """Imprime le HTML en PDF avec Edge/Chrome en mode headless.

    Le fichier HTML intermediaire est ecrit dans le dossier du document source
    et non dans un dossier temporaire : c'est la seule facon que les chemins
    d'images relatifs (``captures/01.png``) soient resolus par le navigateur.
    """
    with tempfile.TemporaryDirectory() as tmp:
        base = dossier_images or Path(tmp)
        source = base / "_rendu_temporaire.html"
        source.write_text(html, encoding="utf-8")
        profil = Path(tmp) / "profil"
        commande = [
            navigateur,
            "--headless=new",
            "--disable-gpu",
            "--no-first-run",
            "--no-pdf-header-footer",     # pas d'en-tete ni de pied imprime par le navigateur
            f"--user-data-dir={profil}",
            f"--print-to-pdf={sortie}",
            source.as_uri(),
        ]
        resultat = subprocess.run(commande, capture_output=True, text=True, timeout=180)
        if dossier_images:
            source.unlink(missing_ok=True)
        if not sortie.exists():
            sys.exit(
                "Echec de l'impression PDF.\n"
                f"commande : {' '.join(commande)}\n{resultat.stderr[-2000:]}"
            )


def trouver_navigateur(explicite: str | None) -> str:
    if explicite:
        return explicite
    for chemin in NAVIGATEURS:
        if os.path.exists(chemin):
            return chemin
    for nom in ("msedge", "chrome", "chromium", "google-chrome"):
        trouve = shutil.which(nom)
        if trouve:
            return trouve
    sys.exit(
        "Aucun navigateur Chromium trouve. Indiquez-le avec --navigateur "
        "(Edge ou Chrome), ou convertissez le Markdown avec pandoc."
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Genere le PDF du rapport")
    parser.add_argument("--source", default=str(RACINE / "rapport-final.md"))
    parser.add_argument("--sortie", default=str(RACINE / "rapport-final.pdf"))
    parser.add_argument("--binome", default="&Agrave; compl&eacute;ter")
    parser.add_argument("--encadrant", default="&Agrave; compl&eacute;ter")
    parser.add_argument("--date", default="D&eacute;cembre 2026")
    parser.add_argument("--jalon", default="Compte rendu final &mdash; Parties 1 &agrave; 6")
    parser.add_argument("--sous-titre", dest="sous_titre",
                        default="Cluster, traitement batch, Spark SQL, Structured Streaming, "
                                "pipeline de production et analyse de graphes.")
    parser.add_argument("--perimetre", default="Parties 1 &agrave; 6 &mdash; jalons 1 et 2")
    parser.add_argument("--echeance", default="20 / 12 / 2026")
    parser.add_argument("--compact", dest="compact", action="store_true", default=True,
                        help="typographie resserree, sans saut de page par partie (defaut)")
    parser.add_argument("--aere", dest="compact", action="store_false",
                        help="une partie par page, typographie aeree")
    parser.add_argument("--navigateur", default=None,
                        help="chemin de msedge.exe ou chrome.exe")
    parser.add_argument("--html", default=None,
                        help="conserver aussi le HTML intermediaire")
    args = parser.parse_args()

    source = Path(args.source)
    sortie = Path(args.sortie).resolve()
    corps_md = charger_corps(source)
    corps_html, toc = convertir(corps_md, sauts_de_page=not args.compact)

    page = GABARIT.format(
        titre="Rapport SahlPay",
        css=CSS + (CSS_COMPACT if args.compact else ""),
        toc=toc,
        corps=corps_html,
        binome=args.binome,
        encadrant=args.encadrant,
        date=args.date,
        jalon=args.jalon,
        sous_titre=args.sous_titre,
        perimetre=args.perimetre,
        echeance=args.echeance,
    )

    if args.html:
        Path(args.html).write_text(page, encoding="utf-8")

    ecrire_pdf(page, sortie, trouver_navigateur(args.navigateur),
               dossier_images=source.resolve().parent)
    print(f"PDF genere : {sortie} ({sortie.stat().st_size / 1024:.0f} Ko)")


if __name__ == "__main__":
    main()
