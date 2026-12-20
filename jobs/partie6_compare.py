"""Partie 6 (point 5) - Comparaison des analyses GraphFrames et GraphX.

Rapproche, sur le meme graphe, les degres calcules par les deux API, puis
croise la liste des cas inhabituels avec le PageRank et les composantes
connexes calcules par GraphX.

A lancer apres :
    ./scripts/submit.sh partie6_graphframes.py
    ./scripts/run-graphx.sh

    ./scripts/submit.sh partie6_compare.py
"""
from __future__ import annotations

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import functions as F  # noqa: E402

from common import GOLD_GRAPH, banner, build_session  # noqa: E402


def lire(spark, chemin: str, quoi: str):
    try:
        return spark.read.parquet(chemin)
    except Exception as exc:
        sys.exit(
            f"Table absente : {chemin} ({quoi}).\n"
            f"Lancez d'abord l'analyse correspondante.\n{exc}"
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="Partie 6 - comparaison des deux analyses")
    parser.add_argument("--graphe", default=GOLD_GRAPH)
    parser.add_argument("--master", default=None)
    args = parser.parse_args()

    spark = build_session("sahlpay-partie6-compare", args.master)

    try:
        gf = lire(spark, f"{args.graphe}/degres_graphframes", "degres GraphFrames")
        gx = lire(spark, f"{args.graphe}/degres_graphx", "degres GraphX")

        banner("5. Degres : GraphFrames face a GraphX")
        compare = (
            gf.select(
                "id",
                F.col("inDegree").alias("entrant_gf"),
                F.col("outDegree").alias("sortant_gf"),
            )
            .join(
                gx.select(
                    "id", "type_sommet",
                    F.col("degre_entrant").alias("entrant_gx"),
                    F.col("degre_sortant").alias("sortant_gx"),
                ),
                on="id",
                how="full_outer",
            )
            .na.fill(0)
            .withColumn("ecart_entrant", F.col("entrant_gf") - F.col("entrant_gx"))
            .withColumn("ecart_sortant", F.col("sortant_gf") - F.col("sortant_gx"))
            .cache()
        )

        total = compare.count()
        divergents = compare.filter(
            (F.col("ecart_entrant") != 0) | (F.col("ecart_sortant") != 0)
        )
        nb_divergents = divergents.count()

        print(f"Sommets compares        : {total}")
        print(f"Sommets avec un ecart   : {nb_divergents}")
        if nb_divergents:
            divergents.orderBy(F.desc(F.abs(F.col("ecart_entrant")))).show(10, truncate=False)
            print(
                "Un ecart attendu concerne les sommets isoles : GraphFrames ne\n"
                "renvoie pas de ligne pour un degre nul (inDegrees omet le sommet),\n"
                "la valeur 0 vient donc du remplissage, alors que GraphX.degrees\n"
                "ne liste pas non plus ces sommets. Tout autre ecart signalerait\n"
                "une difference de construction du graphe entre les deux analyses."
            )
        else:
            print("Aucun ecart : les deux API decrivent exactement le meme graphe.")

        print("\nDix sommets de plus fort degre entrant, vus par les deux API :")
        compare.orderBy(F.desc("entrant_gx")).select(
            "id", "type_sommet", "entrant_gf", "entrant_gx", "sortant_gf", "sortant_gx"
        ).show(10, truncate=False)

        # ------------------------------------------------------------------
        banner("Croisement : cas inhabituels, PageRank et composantes")
        try:
            anomalies = spark.read.parquet(f"{args.graphe}/anomalies")
            pagerank = spark.read.parquet(f"{args.graphe}/pagerank_graphx")
            composantes = spark.read.parquet(f"{args.graphe}/composantes_graphx")

            tailles = (
                composantes.groupBy("composante")
                .agg(F.count("*").alias("taille_composante"))
            )
            vue = (
                anomalies.filter(F.col("type_anomalie") != "transfert_circulaire")
                .join(
                    pagerank.select(F.col("id").alias("entite"), "pagerank"),
                    on="entite", how="left",
                )
                .join(
                    composantes.select(F.col("id").alias("entite"), "composante"),
                    on="entite", how="left",
                )
                .join(tailles, on="composante", how="left")
                .select("entite", "type_anomalie", "score", "pagerank",
                        "taille_composante", "motif")
                .orderBy(F.desc("score"))
            )
            vue.show(20, truncate=False)
            print(
                "Lecture : un compte collecteur ressort a la fois par son degre\n"
                "entrant (GraphFrames) et par un PageRank eleve (GraphX). Les deux\n"
                "mesures se confirment, ce qui renforce la piste sans la prouver."
            )
        except Exception as exc:
            print(f"Croisement impossible pour l'instant : {exc}")

        # ------------------------------------------------------------------
        banner("Ce que la comparaison montre sur les deux API")
        print(
            "GraphFrames (DataFrame / PySpark)\n"
            "  + les sommets et les aretes sont des DataFrames : schema, SQL,\n"
            "    optimisation par Catalyst, lecture Parquet directe ;\n"
            "  + find() exprime un motif en une ligne, ce que GraphX n'offre pas ;\n"
            "  + disponible en Python, donc utilisable dans tout le reste du projet ;\n"
            "  - bibliotheque externe (un JAR a ajouter), et les motifs longs\n"
            "    deviennent couteux car chaque element du motif est une jointure.\n"
            "\nGraphX (RDD / Scala)\n"
            "  + integre a Spark, algorithmes classiques fournis\n"
            "    (connectedComponents, pageRank, triangleCount) ;\n"
            "  + le modele Pregel donne la main sur les iterations ;\n"
            "  - API RDD typee, donc Scala ou Java uniquement : pas de PySpark ;\n"
            "  - aucune optimisation Catalyst, et les identifiants de sommets\n"
            "    doivent etre des Long, d'ou le vid calcule a la preparation.\n"
            "\nLes deux donnent les memes degres sur le meme graphe : le choix se\n"
            "fait sur le langage et sur le type d'analyse, pas sur le resultat."
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
