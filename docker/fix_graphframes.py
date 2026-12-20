"""Rend le paquet Python graphframes importable sous Python 3.8+.

La derniere version publiee sur PyPI (0.6, 2018) importe ``nose`` au
chargement de certains modules ; ce paquet de test n'existe plus. L'API
elle-meme est inchangee : on retire simplement ces imports.

Le paquet n'est jamais importe ici - il depend de pyspark, qui n'est pas un
paquet pip dans l'image officielle Apache Spark mais un repertoire de
``/opt/spark/python``. On travaille donc directement sur les fichiers.
"""
import sys
import sysconfig
from pathlib import Path

# Selon la distribution, pip installe dans site-packages (PyPA) ou dans
# dist-packages (Debian et Ubuntu, dont l'image officielle Apache Spark).
candidats = [Path(chemin) for cle in ("purelib", "platlib")
             for chemin in [sysconfig.get_paths().get(cle)] if chemin]
candidats += [Path(p) for p in sys.path if p]
for base in (Path("/usr/lib"), Path("/usr/local/lib"), Path("/opt")):
    if base.is_dir():
        candidats += list(base.glob("python3*/site-packages"))
        candidats += list(base.glob("python3*/dist-packages"))

racines = []
for base in candidats:
    paquet = base / "graphframes"
    if paquet.is_dir() and paquet not in racines:
        racines.append(paquet)

if not racines:
    sys.exit("Paquet graphframes introuvable dans site-packages.")

for racine in racines:
    for fichier in racine.rglob("*.py"):
        texte = fichier.read_text(encoding="utf-8", errors="ignore")
        if "import nose" in texte or "from nose" in texte:
            lignes = [
                ligne for ligne in texte.splitlines()
                if not ligne.strip().startswith(("import nose", "from nose"))
            ]
            fichier.write_text("\n".join(lignes) + "\n", encoding="utf-8")
            print("nettoye :", fichier)
    print("graphframes verifie :", racine)
