"""Partie 6 (point 1) - Preparation du graphe comptes-appareils-beneficiaires.

A partir de la couche Silver, construit les deux tables que partageront les
deux analyses demandees : GraphFrames en PySpark et GraphX en Scala.

  * sommets : ``wallets`` (W-...), ``devices`` (D-...), ``merchants`` (M-...),
    avec un ``type``, un identifiant metier stable et un ``vid`` numerique
    (Long) exige par GraphX ;
  * aretes  : ``USES_DEVICE`` (compte -> appareil), ``PAYS`` (compte ->
    commercant) et ``TRANSFERS_TO`` (compte -> compte), agregees avec le
    nombre et le montant total des transactions.

Les aretes orphelines (extremite absente de la table des sommets) sont
retirees et comptees.

    ./scripts/submit.sh partie6_graph_prepare.py
"""
from __future__ import annotations

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common import (  # noqa: E402
    BRONZE_HISTORY,
    GOLD_GRAPH,
    SILVER_CLEAN,
    SILVER_HISTORY,
    banner,
    build_session,
    chrono,
)
from partie3_sql_dataframes import MERCHANT_SCHEMA  # noqa: E402


def charger_silver(spark, source: str, chemin_clean: str, chemin_history: str):
    """Lit la couche Silver : le flux nettoye si present, sinon l'historique."""
    def lire(chemin):
        return spark.read.parquet(chemin)

    if source == "clean":
        return lire(chemin_clean), chemin_clean
    if source == "history":
        return lire(chemin_history), chemin_history
    try:  # auto : on privilegie la Silver issue du streaming (Partie 5)
        df = lire(chemin_clean)
        if df.limit(1).count() > 0:
            return df, chemin_clean
    except Exception:
        pass
    return lire(chemin_history), chemin_history


def construire_sommets(transactions, merchants):
    """Sommets typés : comptes, appareils, commercants.

    L'identifiant metier (``id``) reste lisible (W-10233, D-0005f2, M-087) ;
    le ``vid`` numerique est derive d'un classement deterministe sur cet
    identifiant, de sorte que les deux analyses (GraphFrames et GraphX)
    designent exactement le meme sommet.
    """
    wallets = (
        transactions.select(F.col("payer_wallet").alias("id"))
        .union(
            transactions.filter(F.col("type") == "P2P")
            .select(F.col("payee_id").alias("id"))
        )
        .distinct()
        .withColumn("type_sommet", F.lit("wallet"))
        .withColumn("label", F.col("id"))
        .withColumn("city", F.lit(None).cast("string"))
        .withColumn("category", F.lit(None).cast("string"))
    )

    devices = (
        transactions.select(F.col("device_id").alias("id"))
        .distinct()
        .withColumn("type_sommet", F.lit("device"))
        .withColumn("label", F.col("id"))
        .withColumn("city", F.lit(None).cast("string"))
        .withColumn("category", F.lit(None).cast("string"))
    )

    # Les commercants viennent du referentiel : on y gagne la ville et la
    # categorie, utiles pour interpreter les composantes connexes.
    commercants = merchants.select(
        F.col("merchant_id").alias("id"),
        F.lit("merchant").alias("type_sommet"),
        F.col("name").alias("label"),
        F.col("city"),
        F.col("category"),
    )

    sommets = wallets.unionByName(devices).unionByName(commercants)
    # vid stable : rang dans l'ordre alphabetique des identifiants metier.
    fenetre = Window.orderBy("id")
    return sommets.withColumn("vid", F.row_number().over(fenetre).cast("long"))


def construire_aretes(transactions):
    """Les trois relations, agregees par couple (source, destination)."""
    def agreger(df, src, dst, relation):
        return (
            df.groupBy(F.col(src).alias("src"), F.col(dst).alias("dst"))
            .agg(
                F.count("*").alias("nb_transactions"),
                F.round(F.sum("amount_mad"), 2).alias("montant_total"),
                F.countDistinct("city").alias("nb_villes"),
            )
            .withColumn("relation", F.lit(relation))
        )

    uses_device = agreger(transactions, "payer_wallet", "device_id", "USES_DEVICE")
    pays = agreger(
        transactions.filter(F.col("type") == "P2M"),
        "payer_wallet", "payee_id", "PAYS",
    )
    transfers = agreger(
        # Une boucle (A -> A) n'a pas de sens metier : on l'ecarte.
        transactions.filter(
            (F.col("type") == "P2P") & (F.col("payer_wallet") != F.col("payee_id"))
        ),
        "payer_wallet", "payee_id", "TRANSFERS_TO",
    )
    return uses_device.unionByName(pays).unionByName(transfers)


def retirer_orphelines(aretes, sommets):
    """Ecarte les aretes dont une extremite n'est pas un sommet connu."""
    ids = sommets.select("id", "vid")
    jointes = (
        aretes.join(ids.withColumnRenamed("id", "src").withColumnRenamed("vid", "src_vid"),
                    on="src", how="left")
        .join(ids.withColumnRenamed("id", "dst").withColumnRenamed("vid", "dst_vid"),
              on="dst", how="left")
    )
    valides = jointes.filter(F.col("src_vid").isNotNull() & F.col("dst_vid").isNotNull())
    orphelines = jointes.filter(F.col("src_vid").isNull() | F.col("dst_vid").isNull())
    return (
        valides.select("src", "dst", "src_vid", "dst_vid", "relation",
                       "nb_transactions", "montant_total", "nb_villes"),
        orphelines,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Partie 6 - preparation du graphe")
    parser.add_argument("--source", choices=["auto", "clean", "history"], default="auto",
                        help="couche Silver a utiliser")
    parser.add_argument("--silver-clean", default=SILVER_CLEAN)
    parser.add_argument("--silver-history", default=SILVER_HISTORY)
    parser.add_argument("--merchants", default=f"{BRONZE_HISTORY}/merchants.json")
    parser.add_argument("--sortie", default=GOLD_GRAPH)
    parser.add_argument("--tous-statuts", action="store_true",
                        help="inclure toutes les transactions, pas seulement COMPLETED")
    parser.add_argument("--master", default=None)
    args = parser.parse_args()

    spark = build_session("sahlpay-partie6-graph-prepare", args.master)
    durees = {}

    try:
        banner("Chargement de la couche Silver")
        silver, chemin = charger_silver(
            spark, args.source, args.silver_clean, args.silver_history
        )
        print(f"Source : {chemin}")

        transactions = silver
        if not args.tous_statuts:
            # Par defaut on ne garde que les transactions effectivement
            # encaissees : une tentative rejetee ne cree pas de lien d'argent.
            transactions = transactions.filter(F.col("status") == "COMPLETED")
            print("Filtre : status = COMPLETED (utiliser --tous-statuts pour tout garder)")
        transactions = transactions.select(
            "tx_id", "type", "payer_wallet", "payee_id", "device_id",
            "city", "amount_mad",
        ).cache()
        print(f"Transactions retenues : {transactions.count()}")

        merchants = spark.read.schema(MERCHANT_SCHEMA).json(args.merchants)

        banner("Construction des sommets")
        with chrono("construction des sommets", durees):
            sommets = construire_sommets(transactions, merchants).cache()
            sommets.groupBy("type_sommet").count().orderBy("type_sommet").show(truncate=False)
        print(f"Total sommets : {sommets.count()}")

        banner("Construction des aretes")
        with chrono("construction des aretes", durees):
            brutes = construire_aretes(transactions)
            aretes, orphelines = retirer_orphelines(brutes, sommets)
            aretes = aretes.cache()
            aretes.groupBy("relation").agg(
                F.count("*").alias("nb_aretes"),
                F.sum("nb_transactions").alias("nb_transactions"),
                F.round(F.sum("montant_total"), 2).alias("montant_total"),
            ).orderBy("relation").show(truncate=False)
        nb_orphelines = orphelines.count()
        print(f"Total aretes      : {aretes.count()}")
        print(f"Aretes orphelines : {nb_orphelines} (retirees)")
        if nb_orphelines:
            orphelines.select("src", "dst", "relation").show(5, truncate=False)

        banner("Controles de coherence")
        print(f"vid distincts  : {sommets.select('vid').distinct().count()} "
              f"(doit egaler le nombre de sommets)")
        print(f"Boucles src = dst : {aretes.filter(F.col('src') == F.col('dst')).count()}")

        banner(f"Ecriture Parquet -> {args.sortie}")
        with chrono("ecriture des sommets et des aretes", durees):
            (sommets.select("id", "vid", "type_sommet", "label", "city", "category")
             .repartition(4)
             .write.mode("overwrite")
             .parquet(f"{args.sortie}/vertices"))
            (aretes.repartition(4)
             .write.mode("overwrite")
             .partitionBy("relation")
             .parquet(f"{args.sortie}/edges"))
        print("Sommets : " + f"{args.sortie}/vertices")
        print("Aretes  : " + f"{args.sortie}/edges (partitionnees par relation)")
        print("\nCes deux tables alimentent telles quelles :")
        print("  - partie6_graphframes.py  (PySpark, motifs et degres)")
        print("  - scala/partie6_graphx.scala (Scala, degrees / connectedComponents / pageRank)")

        banner("Durees")
        for label, duree in durees.items():
            print(f"  - {label:<40} {duree:>6.2f} s")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
