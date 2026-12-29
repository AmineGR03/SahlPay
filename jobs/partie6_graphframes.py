"""Partie 6 (points 2, 3, 6 et 7) - Analyse de graphes avec GraphFrames.

Charge les tables produites par ``partie6_graph_prepare.py``, construit un
GraphFrame, recherche les motifs demandes avec ``find()``, calcule les degres,
applique des seuils explicites pour dresser une liste motivee de cas
inhabituels, confronte cette liste aux scenarios reellement injectes par
``producer.py`` et exporte le tout en Parquet, avec une representation
visuelle d'un sous-graphe suspect.

    ./scripts/submit.sh partie6_graphframes.py \
        --verite /opt/sahlpay/data/scenarios_injectes.json \
        --viz /opt/sahlpay/data/graph/sous_graphe_suspect.html

Rappel : la centralite et les motifs sont des indicateurs de structure. Ils
designent des situations a examiner, pas des fraudes etablies.
"""
from __future__ import annotations

import argparse
import html
import json
import math
import os
import sys
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import functions as F  # noqa: E402

from common import GOLD_GRAPH, banner, build_session, chrono  # noqa: E402

# --------------------------------------------------------------------------
# Seuils explicites de la detection (point 6). Ils sont volontairement
# conservateurs : l'objectif est de produire une liste courte et examinable.
# --------------------------------------------------------------------------
# Le seuil 8 vient de la distribution observee : les appareils ordinaires
# plafonnent a 6 comptes (partage familial), les appareils fabriques en
# comptent 24 ou 25. Un seuil a 5 ferait remonter 18 faux positifs.
SEUIL_COMPTES_PAR_APPAREIL = 8     # un appareil utilise par 8 comptes ou plus
SEUIL_VIREMENTS_RECUS = 15         # un compte recevant de 15 payeurs distincts ou plus
SEUIL_MONTANT_CYCLE = 1000.0       # montant minimal d'un transfert dans un cycle


def charger_graphe(spark, racine: str):
    """2. Charge sommets et aretes, puis construit le GraphFrame."""
    try:
        from graphframes import GraphFrame
    except ImportError:
        sys.exit(
            "Le paquet Python graphframes est absent.\n"
            "Il est installe dans l'image sahlpay/spark ; hors conteneur :\n"
            "  pip install graphframes\n"
            "et le JAR graphframes-0.8.3-spark3.5-s_2.12.jar doit etre dans spark/jars."
        )

    sommets = spark.read.parquet(f"{racine}/vertices")
    aretes = spark.read.parquet(f"{racine}/edges")

    # GraphFrames impose les noms de colonnes id / src / dst.
    graphe = GraphFrame(sommets, aretes)
    return graphe, sommets, aretes


def controler(graphe, sommets, aretes) -> None:
    """2 (suite). Controle des effectifs et absence d'aretes orphelines."""
    banner("2. Controle du graphe")
    sommets.groupBy("type_sommet").count().orderBy("type_sommet").show(truncate=False)
    aretes.groupBy("relation").count().orderBy("relation").show(truncate=False)
    print(f"Sommets : {graphe.vertices.count()}")
    print(f"Aretes  : {graphe.edges.count()}")

    ids = sommets.select("id")
    orphelines = (
        aretes.join(ids.withColumnRenamed("id", "src"), on="src", how="left_anti")
        .union(aretes.join(ids.withColumnRenamed("id", "dst"), on="dst", how="left_anti"))
    )
    print(f"Aretes orphelines : {orphelines.count()} (attendu : 0)")


def motifs_appareils_partages(graphe):
    """3a. find() : deux comptes distincts relies au meme appareil."""
    return (
        graphe.find("(a)-[e1]->(d); (b)-[e2]->(d)")
        .filter("e1.relation = 'USES_DEVICE' AND e2.relation = 'USES_DEVICE'")
        .filter("d.type_sommet = 'device'")
        # a < b : chaque paire n'est comptee qu'une fois, et a != b.
        .filter("a.id < b.id")
        .select(
            F.col("d.id").alias("device_id"),
            F.col("a.id").alias("compte_a"),
            F.col("b.id").alias("compte_b"),
            (F.col("e1.nb_transactions") + F.col("e2.nb_transactions")).alias("nb_transactions"),
        )
    )


def motifs_transferts_circulaires(sous_graphe):
    """3b. find() : cycles de longueur 3, A -> B -> C -> A."""
    return (
        sous_graphe.find("(a)-[e1]->(b); (b)-[e2]->(c); (c)-[e3]->(a)")
        # Trois comptes reellement distincts.
        .filter("a.id <> b.id AND b.id <> c.id AND a.id <> c.id")
        # Un cycle est trouve trois fois (une par point de depart) :
        # on ne garde que la rotation ou a est le plus petit identifiant.
        .filter("a.id < b.id AND a.id < c.id")
        .select(
            F.col("a.id").alias("compte_a"),
            F.col("b.id").alias("compte_b"),
            F.col("c.id").alias("compte_c"),
            (F.col("e1.nb_transactions") + F.col("e2.nb_transactions")
             + F.col("e3.nb_transactions")).alias("nb_transactions"),
            F.round(
                F.col("e1.montant_total") + F.col("e2.montant_total")
                + F.col("e3.montant_total"), 2
            ).alias("montant_total"),
            F.least(F.col("e1.montant_total"), F.col("e2.montant_total"),
                    F.col("e3.montant_total")).alias("montant_min"),
        )
    )


def motifs_chaines_vers_commercant(graphe):
    """3c. find() : chaine compte -> compte -> commercant.

    Motif classique d'un virement recu puis immediatement depense chez un
    commercant, qui merite d'etre examine quand les montants se suivent.
    """
    return (
        graphe.find("(a)-[e1]->(b); (b)-[e2]->(m)")
        .filter("e1.relation = 'TRANSFERS_TO' AND e2.relation = 'PAYS'")
        .filter("m.type_sommet = 'merchant' AND a.id <> b.id")
        .select(
            F.col("a.id").alias("compte_source"),
            F.col("b.id").alias("compte_relais"),
            F.col("m.id").alias("merchant_id"),
            F.col("m.label").alias("merchant"),
            F.col("m.category").alias("category"),
            F.col("e1.montant_total").alias("montant_recu"),
            F.col("e2.montant_total").alias("montant_depense"),
        )
    )


def degres(graphe, aretes):
    """3d. Degres entrants et sortants, et comptes collecteurs."""
    entrants = graphe.inDegrees
    sortants = graphe.outDegrees

    # Un collecteur se repere sur les seuls transferts entre particuliers :
    # le degre entrant global melangerait les appareils et les commercants.
    collecteurs = (
        aretes.filter(F.col("relation") == "TRANSFERS_TO")
        .groupBy(F.col("dst").alias("id"))
        .agg(
            F.countDistinct("src").alias("nb_payeurs"),
            F.sum("nb_transactions").alias("nb_virements"),
            F.round(F.sum("montant_total"), 2).alias("montant_recu"),
        )
        .withColumn("montant_moyen", F.round(F.col("montant_recu") / F.col("nb_virements"), 2))
    )
    return entrants, sortants, collecteurs


def anomalies(spark, aretes, cycles, collecteurs):
    """6. Liste motivee des cas inhabituels, selon des seuils explicites."""
    appareils = (
        aretes.filter(F.col("relation") == "USES_DEVICE")
        .groupBy(F.col("dst").alias("entite"))
        .agg(
            F.countDistinct("src").alias("nb_comptes"),
            F.sum("nb_transactions").alias("nb_transactions"),
            F.round(F.sum("montant_total"), 2).alias("montant_total"),
        )
        .filter(F.col("nb_comptes") >= SEUIL_COMPTES_PAR_APPAREIL)
        .select(
            "entite",
            F.lit("appareil_partage").alias("type_anomalie"),
            F.col("nb_comptes").cast("double").alias("score"),
            F.concat(
                F.lit("appareil utilise par "),
                F.col("nb_comptes").cast("string"),
                F.lit(" comptes distincts (seuil "),
                F.lit(str(SEUIL_COMPTES_PAR_APPAREIL)), F.lit(")"),
            ).alias("motif"),
            "nb_transactions", "montant_total",
        )
    )

    collecteurs_suspects = (
        collecteurs.filter(F.col("nb_payeurs") >= SEUIL_VIREMENTS_RECUS)
        .select(
            F.col("id").alias("entite"),
            F.lit("compte_collecteur").alias("type_anomalie"),
            F.col("nb_payeurs").cast("double").alias("score"),
            F.concat(
                F.lit("compte recevant des virements de "),
                F.col("nb_payeurs").cast("string"),
                F.lit(" payeurs distincts, montant moyen "),
                F.col("montant_moyen").cast("string"), F.lit(" MAD"),
            ).alias("motif"),
            F.col("nb_virements").alias("nb_transactions"),
            F.col("montant_recu").alias("montant_total"),
        )
    )

    cycles_suspects = (
        cycles.filter(F.col("montant_min") >= SEUIL_MONTANT_CYCLE)
        .select(
            F.concat_ws(" -> ", "compte_a", "compte_b", "compte_c").alias("entite"),
            F.lit("transfert_circulaire").alias("type_anomalie"),
            F.col("montant_total").alias("score"),
            F.concat(
                F.lit("cycle de 3 comptes, montant cumule "),
                F.col("montant_total").cast("string"), F.lit(" MAD"),
            ).alias("motif"),
            "nb_transactions", "montant_total",
        )
    )

    return (
        appareils.unionByName(collecteurs_suspects)
        .unionByName(cycles_suspects)
        .orderBy("type_anomalie", F.desc("score"))
    )


def confronter_verite(spark, liste, chemin_verite: str) -> None:
    """6 (suite). Compare la liste obtenue aux scenarios reellement injectes."""
    banner("6b. Confrontation aux scenarios injectes par producer.py")
    fichier = Path(chemin_verite)
    if not fichier.exists():
        print(
            f"Fichier de verite terrain absent ({chemin_verite}).\n"
            "Le regenerer avec :\n"
            "  python producer/producer.py --mode file --n 50000 "
            "--verite data/scenarios_injectes.json"
        )
        return

    verite = json.loads(fichier.read_text(encoding="utf-8"))
    attendus = {
        "appareil_partage": set(verite.get("appareils_partages", [])),
        "compte_collecteur": set(verite.get("comptes_collecteurs", [])),
    }
    cycles_attendus = [set(ring) for ring in verite.get("anneaux", [])]

    detectes = liste.collect()
    par_type = {}
    for ligne in detectes:
        par_type.setdefault(ligne["type_anomalie"], []).append(ligne["entite"])

    print(f"{'Type':<22} {'Injectes':>9} {'Detectes':>9} {'Retrouves':>10} {'Faux positifs':>14}")
    print("-" * 68)
    for type_anomalie, cibles in attendus.items():
        trouves = set(par_type.get(type_anomalie, []))
        vrais = trouves & cibles
        print(f"{type_anomalie:<22} {len(cibles):>9} {len(trouves):>9} "
              f"{len(vrais):>10} {len(trouves - cibles):>14}")
        manquants = cibles - trouves
        if manquants:
            print(f"    non retrouves : {', '.join(sorted(manquants))}")

    # Un cycle est retrouve si les trois comptes correspondent a un anneau injecte.
    cycles_detectes = [
        set(entite.split(" -> ")) for entite in par_type.get("transfert_circulaire", [])
    ]
    vrais_cycles = sum(1 for c in cycles_detectes if c in cycles_attendus)
    print(f"{'transfert_circulaire':<22} {len(cycles_attendus):>9} "
          f"{len(cycles_detectes):>9} {vrais_cycles:>10} "
          f"{len(cycles_detectes) - vrais_cycles:>14}")

    print(
        "\nLecture : un faux positif n'est pas une erreur du calcul, c'est une\n"
        "structure reelle du graphe que les seuils retiennent sans qu'elle vienne\n"
        "d'un scenario injecte - par exemple trois comptes qui s'echangent de\n"
        "l'argent de proche en proche. C'est exactement pourquoi la liste doit\n"
        "etre examinee et non appliquee automatiquement."
    )


def exporter_visualisation(liste, aretes, sommets, chemin: str) -> None:
    """7. Representation visuelle d'un sous-graphe suspect (SVG autonome)."""
    appareils = [
        ligne for ligne in liste.collect()
        if ligne["type_anomalie"] == "appareil_partage"
    ]
    if not appareils:
        print("Aucun appareil partage retenu : pas de visualisation produite.")
        return

    cible = max(appareils, key=lambda ligne: ligne["score"])["entite"]
    voisins = (
        aretes.filter((F.col("relation") == "USES_DEVICE") & (F.col("dst") == cible))
        .select("src", "nb_transactions", "montant_total")
        .orderBy(F.desc("nb_transactions"))
        .limit(30)
        .collect()
    )

    largeur, hauteur = 900, 640
    cx, cy, rayon = largeur / 2, hauteur / 2, 240
    # Les traits sont traces en premier : dessines apres, ils passeraient
    # par-dessus le sommet central et rendraient son libelle illisible.
    pieces = []
    for index, voisin in enumerate(voisins):
        angle = 2 * math.pi * index / max(len(voisins), 1)
        x = cx + rayon * math.cos(angle)
        y = cy + rayon * math.sin(angle)
        epaisseur = 1 + min(voisin["nb_transactions"], 10) / 3
        pieces.append(
            f'<line x1="{cx}" y1="{cy}" x2="{x:.1f}" y2="{y:.1f}" '
            f'stroke="#95a5a6" stroke-width="{epaisseur:.1f}" />'
        )
        pieces.append(f'<circle cx="{x:.1f}" cy="{y:.1f}" r="16" fill="#2980b9" />')
        pieces.append(
            f'<text x="{x:.1f}" y="{y + 32:.1f}" text-anchor="middle" '
            f'font-size="9" fill="#2c3e50">{html.escape(voisin["src"])}</text>'
        )

    # Le sommet central est dessine en dernier, donc au-dessus des traits.
    pieces.append(f'<circle cx="{cx}" cy="{cy}" r="38" fill="#c0392b" '
                  f'stroke="#fff" stroke-width="3" />')
    pieces.append(
        f'<text x="{cx}" y="{cy + 5}" text-anchor="middle" fill="#fff" '
        f'font-size="13" font-weight="700">{html.escape(cible)}</text>')

    document = f"""<!DOCTYPE html>
<html lang="fr"><head><meta charset="utf-8">
<title>SahlPay - sous-graphe suspect</title>
<style>
 body {{ font-family: "Segoe UI", Arial, sans-serif; margin: 24px; color: #22303c; }}
 h1 {{ font-size: 18px; margin: 0 0 4px; }}
 p {{ color: #5b6b7a; margin: 0 0 16px; font-size: 13px; }}
 .legende span {{ margin-right: 18px; font-size: 12px; }}
 .pastille {{ display: inline-block; width: 10px; height: 10px; border-radius: 50%; }}
</style></head><body>
<h1>Appareil partage {html.escape(cible)}</h1>
<p>{len(voisins)} comptes distincts utilisent le meme appareil. L'epaisseur du trait
est proportionnelle au nombre de transactions. Structure a examiner, pas une fraude etablie.</p>
<div class="legende">
  <span><span class="pastille" style="background:#c0392b"></span> appareil</span>
  <span><span class="pastille" style="background:#2980b9"></span> compte (wallet)</span>
</div>
<svg width="{largeur}" height="{hauteur}" xmlns="http://www.w3.org/2000/svg">
{chr(10).join(pieces)}
</svg>
</body></html>
"""
    sortie = Path(chemin)
    sortie.parent.mkdir(parents=True, exist_ok=True)
    sortie.write_text(document, encoding="utf-8")
    print(f"Visualisation ecrite : {sortie} ({len(voisins)} comptes autour de {cible})")


def main() -> None:
    parser = argparse.ArgumentParser(description="Partie 6 - GraphFrames")
    parser.add_argument("--graphe", default=GOLD_GRAPH)
    parser.add_argument("--sortie", default=GOLD_GRAPH)
    parser.add_argument("--verite", default="/opt/sahlpay/data/scenarios_injectes.json")
    parser.add_argument("--viz", default="/opt/sahlpay/data/graph/sous_graphe_suspect.html")
    parser.add_argument("--master", default=None)
    args = parser.parse_args()

    spark = build_session("sahlpay-partie6-graphframes", args.master)
    spark.sparkContext.setCheckpointDir("/tmp/sahlpay-graphframes-checkpoints")
    durees = {}

    try:
        from graphframes import GraphFrame  # noqa: F401  (verifie la disponibilite)

        graphe, sommets, aretes = charger_graphe(spark, args.graphe)
        aretes.cache()
        controler(graphe, sommets, aretes)

        # ------------------------------------------------------------------
        banner("3a. Motif : appareils partages par plusieurs comptes")
        with chrono("motif appareils partages", durees):
            paires = motifs_appareils_partages(graphe)
            nb_paires = paires.count()
        print(f"Paires de comptes partageant un appareil : {nb_paires}")
        paires.orderBy(F.desc("nb_transactions")).show(10, truncate=False)

        # ------------------------------------------------------------------
        banner("3b. Motif : transferts circulaires A -> B -> C -> A")
        from graphframes import GraphFrame as GF
        transferts = GF(sommets, aretes.filter(F.col("relation") == "TRANSFERS_TO"))
        with chrono("motif transferts circulaires", durees):
            cycles = motifs_transferts_circulaires(transferts).cache()
            nb_cycles = cycles.count()
        print(f"Cycles de longueur 3 : {nb_cycles}")
        cycles.orderBy(F.desc("montant_total")).show(10, truncate=False)

        # ------------------------------------------------------------------
        banner("3c. Motif : chaine compte -> compte -> commercant")
        with chrono("motif chaines vers commercant", durees):
            chaines = motifs_chaines_vers_commercant(graphe)
            nb_chaines = chaines.count()
        print(f"Chaines trouvees : {nb_chaines}")
        chaines.orderBy(F.desc("montant_recu")).show(10, truncate=False)

        # ------------------------------------------------------------------
        banner("3d. Degres et comptes collecteurs")
        with chrono("degres", durees):
            entrants, sortants, collecteurs = degres(graphe, aretes)
            collecteurs.cache().count()
        print("Degres entrants les plus eleves (toutes relations) :")
        entrants.join(sommets, on="id").select("id", "type_sommet", "inDegree") \
            .orderBy(F.desc("inDegree")).show(10, truncate=False)
        print("Degres sortants les plus eleves :")
        sortants.join(sommets, on="id").select("id", "type_sommet", "outDegree") \
            .orderBy(F.desc("outDegree")).show(10, truncate=False)
        print("Comptes recevant le plus de virements distincts :")
        collecteurs.orderBy(F.desc("nb_payeurs")).show(10, truncate=False)

        # ------------------------------------------------------------------
        banner("6. Liste motivee des cas inhabituels")
        print(f"Seuils : appareil partage >= {SEUIL_COMPTES_PAR_APPAREIL} comptes ; "
              f"collecteur >= {SEUIL_VIREMENTS_RECUS} payeurs distincts ; "
              f"cycle avec transferts >= {SEUIL_MONTANT_CYCLE} MAD")
        with chrono("liste des anomalies", durees):
            liste = anomalies(spark, aretes, cycles, collecteurs).cache()
            nb_anomalies = liste.count()
        print(f"Cas retenus : {nb_anomalies}")
        liste.groupBy("type_anomalie").count().orderBy("type_anomalie").show(truncate=False)
        liste.show(25, truncate=False)

        confronter_verite(spark, liste, args.verite)

        # ------------------------------------------------------------------
        banner(f"7. Exports Parquet -> {args.sortie}")
        with chrono("exports", durees):
            (liste.write.mode("overwrite")
             .partitionBy("type_anomalie")
             .parquet(f"{args.sortie}/anomalies"))
            paires.write.mode("overwrite").parquet(f"{args.sortie}/motif_appareils_partages")
            cycles.write.mode("overwrite").parquet(f"{args.sortie}/motif_cycles")
            chaines.write.mode("overwrite").parquet(f"{args.sortie}/motif_chaines")
            (entrants.join(sortants, on="id", how="full_outer")
             .join(sommets.select("id", "type_sommet"), on="id", how="left")
             .na.fill(0)
             .write.mode("overwrite").parquet(f"{args.sortie}/degres_graphframes"))
        print("anomalies/ (partitionnees par type_anomalie), motif_*/ et degres_graphframes/")

        exporter_visualisation(liste, aretes, sommets, args.viz)

        banner("Metriques pour le tableau de bord conformite")
        print(f"  sommets                : {sommets.count()}")
        print(f"  aretes                 : {aretes.count()}")
        print(f"  appareils partages     : {liste.filter(F.col('type_anomalie') == 'appareil_partage').count()}")
        print(f"  comptes collecteurs    : {liste.filter(F.col('type_anomalie') == 'compte_collecteur').count()}")
        print(f"  transferts circulaires : {liste.filter(F.col('type_anomalie') == 'transfert_circulaire').count()}")

        banner("Durees (a comparer avec GraphX)")
        for label, duree in durees.items():
            print(f"  - {label:<40} {duree:>6.2f} s")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
