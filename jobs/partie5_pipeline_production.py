"""Partie 5 - Pipeline de production Spark-Kafka.

Produit des indicateurs fiables et durables (3.5.2) :

  1. nettoyage et dedoublonnage : ``dropDuplicates(["tx_id", "status"])``
     combine au watermark ;
  2. enrichissement : jointure stream-static avec le referentiel merchants et
     ajout de la colonne ``amount_band`` ;
  3. sink Silver : Parquet dans ``lake/silver/transactions_clean/``,
     partitionne par ``city`` et ``date`` ;
  4. fenetrage par ville : tumbling 10 min, sliding 10 min / 5 min (taux de
     rejet) et session_window de 5 minutes d'inactivite par ``device_id`` ;
  5. sink Gold : les KPI de la fenetre tumbling en Delta Lake dans
     ``lake/gold/kpi_city_10min/``, relus en batch avec ``DESCRIBE HISTORY`` ;
  6. offsets et consumer groups : preuve de reprise au bon offset ;
  7. elements de reponse sur l'exactly-once.

    # pipeline en continu
    ./scripts/submit.sh partie5_pipeline_production.py --duration 600

    # relecture batch de la couche Gold (point 5) et preuve de reprise (point 6)
    ./scripts/submit.sh partie5_pipeline_production.py --mode historique
"""
from __future__ import annotations

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import functions as F  # noqa: E402

from common import (  # noqa: E402
    BRONZE_HISTORY,
    CHECKPOINTS,
    GOLD_KPI,
    KAFKA_BOOTSTRAP,
    KAFKA_TOPIC,
    SILVER_CLEAN,
    banner,
    build_session,
)
from partie3_sql_dataframes import (  # noqa: E402
    MERCHANT_SCHEMA,
    SEUIL_ELEVE,
    SEUIL_MICRO,
)
from partie4_streaming_kafka import lire_flux  # noqa: E402

# Valeurs demandees par l'enonce. Elles restent les valeurs par defaut ; les
# options --fenetre, --glissement, --watermark et --session permettent de les
# raccourcir pour obtenir une couche Gold non vide en quelques minutes de
# demonstration, une fenetre en mode append n'etant ecrite qu'une fois fermee
# par le watermark (soit fenetre + watermark apres son debut).
WATERMARK = "10 minutes"
FENETRE = "10 minutes"
GLISSEMENT = "5 minutes"
SESSION = "5 minutes"


def bande_montant():
    """Colonne amount_band en expression native (pas d'UDF : cf. Partie 3)."""
    return (
        F.when(F.col("amount_mad") < SEUIL_MICRO, F.lit("micro"))
        .when(F.col("amount_mad") <= SEUIL_ELEVE, F.lit("standard"))
        .otherwise(F.lit("eleve"))
    )


def nettoyer(flux, watermark: str = WATERMARK):
    """1. Watermark puis dedoublonnage sur la cle metier (tx_id, status).

    Le watermark est indispensable ici : sans lui, Spark devrait memoriser
    toutes les cles vues depuis le demarrage pour reconnaitre un doublon,
    et l'etat grossirait sans fin. Avec un watermark de 10 minutes, l'etat
    ne retient que les cles des 10 dernieres minutes d'horodatage metier.
    """
    return (
        flux.withWatermark("event_ts", watermark)
        .dropDuplicates(["tx_id", "status"])
    )


def enrichir(flux_propre, merchants):
    """2. Jointure stream-static avec le referentiel et bande de montant.

    Le referentiel est un DataFrame statique : a chaque micro-batch Spark le
    rediffuse aux executors (broadcast) et joint le micro-batch courant. Aucun
    etat n'est conserve d'un batch a l'autre, contrairement a une jointure
    stream-stream. La jointure est un LEFT : un paiement dont le commercant
    est inconnu du referentiel ne doit pas disparaitre du pipeline.
    """
    merchants_prefixe = (
        merchants.withColumnRenamed("city", "merchant_city")
        .withColumnRenamed("name", "merchant_name")
    )
    return (
        flux_propre.join(
            F.broadcast(merchants_prefixe),
            flux_propre["payee_id"] == merchants_prefixe["merchant_id"],
            how="left",
        )
        .withColumn("amount_band", bande_montant())
        .withColumn("date", F.to_date("event_ts"))
        .drop("merchant_id")
    )


def sink_silver(flux_enrichi, chemin: str, checkpoint: str, trigger_ms: int):
    """3. Couche Silver : Parquet partitionne par city et date."""
    return (
        flux_enrichi.select(
            "tx_id", "type", "payer_wallet", "payee_id", "device_id",
            "channel", "status", "amount_mad", "amount_band",
            "merchant_name", "category", "merchant_city",
            "event_ts", "date", "city",
        )
        .writeStream.outputMode("append")
        .format("parquet")
        .option("path", chemin)
        .option("checkpointLocation", f"{checkpoint}/silver_clean")
        .partitionBy("city", "date")
        .queryName("sink_silver_clean")
        .trigger(processingTime=f"{trigger_ms} milliseconds")
        .start()
    )


def kpi_tumbling(flux_enrichi, fenetre: str = FENETRE):
    """4a. Fenetre tumbling de 10 minutes : nombre de transactions et montant.

    Les fenetres tumbling ne se recouvrent pas : chaque evenement appartient a
    une seule fenetre, ce qui en fait la bonne base pour un KPI cumulable.
    """
    return (
        flux_enrichi.groupBy(F.window("event_ts", fenetre), F.col("city"))
        .agg(
            F.count("*").alias("nb_transactions"),
            F.round(F.sum("amount_mad"), 2).alias("montant_total"),
            F.round(F.avg("amount_mad"), 2).alias("montant_moyen"),
            F.sum(F.when(F.col("status") == "COMPLETED", 1).otherwise(0)).alias("nb_completed"),
            F.sum(F.when(F.col("status") == "REJECTED", 1).otherwise(0)).alias("nb_rejected"),
        )
        .select(
            F.col("window.start").alias("fenetre_debut"),
            F.col("window.end").alias("fenetre_fin"),
            "city", "nb_transactions", "montant_total", "montant_moyen",
            "nb_completed", "nb_rejected",
        )
    )


def kpi_sliding(flux_enrichi, fenetre: str = FENETRE, glissement: str = GLISSEMENT):
    """4b. Fenetre glissante 10 min / 5 min : taux de rejet par ville.

    Une fenetre glissante se recouvre : chaque evenement tombe dans deux
    fenetres ici. Le taux de rejet est ainsi rafraichi toutes les 5 minutes
    tout en restant calcule sur 10 minutes, ce qui lisse les a-coups.
    """
    return (
        flux_enrichi.groupBy(
            F.window("event_ts", fenetre, glissement), F.col("city")
        )
        .agg(
            F.count("*").alias("nb_total"),
            F.sum(F.when(F.col("status") == "REJECTED", 1).otherwise(0)).alias("nb_rejected"),
        )
        .select(
            F.col("window.start").alias("fenetre_debut"),
            F.col("window.end").alias("fenetre_fin"),
            "city", "nb_total", "nb_rejected",
            F.round(100 * F.col("nb_rejected") / F.col("nb_total"), 2).alias("taux_rejet_pct"),
        )
    )


def kpi_session(flux_enrichi, session: str = SESSION):
    """4c. session_window de 5 minutes d'inactivite, par appareil.

    Une session se ferme apres 5 minutes sans evenement sur le meme
    device_id : la fenetre n'a donc pas de duree fixe, elle s'etire tant que
    l'appareil reste actif. C'est la vue la plus proche de l'usage reel d'un
    telephone, et elle alimente la detection d'appareils partages (Partie 6).
    """
    return (
        flux_enrichi.groupBy(
            F.session_window("event_ts", session), F.col("device_id")
        )
        .agg(
            F.count("*").alias("nb_transactions"),
            # countDistinct est interdit sur un flux : il demanderait de
            # memoriser toutes les valeurs vues. approx_count_distinct
            # utilise un HyperLogLog, dont l'etat est borne.
            F.approx_count_distinct("payer_wallet").alias("nb_comptes"),
            F.round(F.sum("amount_mad"), 2).alias("montant_total"),
        )
        .select(
            F.col("session_window.start").alias("session_debut"),
            F.col("session_window.end").alias("session_fin"),
            "device_id", "nb_transactions", "nb_comptes", "montant_total",
        )
        .withColumn(
            "duree_min",
            F.round(
                (F.unix_timestamp("session_fin") - F.unix_timestamp("session_debut")) / 60,
                1,
            ),
        )
    )


def sink_gold_delta(kpi, chemin: str, checkpoint: str, trigger_ms: int):
    """5. Couche Gold : KPI de la fenetre tumbling en Delta Lake.

    Le mode append avec watermark n'ecrit une fenetre qu'une fois fermee :
    la ligne posee en Gold est donc definitive, jamais corrigee ensuite.
    """
    return (
        kpi.writeStream.outputMode("append")
        .format("delta")
        .option("path", chemin)
        .option("checkpointLocation", f"{checkpoint}/gold_kpi_city_10min")
        .queryName("sink_gold_kpi")
        .trigger(processingTime=f"{trigger_ms} milliseconds")
        .start()
    )


def sink_console(df, nom: str, mode: str, trigger_ms: int, lignes: int = 15):
    return (
        df.writeStream.outputMode(mode)
        .format("console")
        .option("truncate", "false")
        .option("numRows", lignes)
        .queryName(nom)
        .trigger(processingTime=f"{trigger_ms} milliseconds")
        .start()
    )


# --------------------------------------------------------------------------
# Mode historique : relecture batch de la couche Gold (point 5) et preuve de
# reprise apres arret (point 6).
# --------------------------------------------------------------------------
def mode_historique(spark, args) -> None:
    banner("5. Relecture batch de la table Delta Gold")
    gold = spark.read.format("delta").load(args.gold)
    gold.orderBy(F.desc("fenetre_debut"), F.desc("nb_transactions")).show(20, truncate=False)
    print(f"Lignes dans la table Gold : {gold.count()}")

    banner("Historique de la table Delta (DESCRIBE HISTORY)")
    histoire = spark.sql(f"DESCRIBE HISTORY delta.`{args.gold}`")
    histoire.select(
        "version", "timestamp", "operation",
        F.col("operationMetrics.numOutputRows").alias("lignes_ecrites"),
    ).show(20, truncate=False)
    print(
        "Chaque micro-batch produit une version : la table Gold est donc\n"
        "auditable, et une version anterieure reste lisible avec\n"
        f"  spark.read.format('delta').option('versionAsOf', 0).load('{args.gold}')"
    )

    banner("6. Offsets : contenu du checkpoint de la requete Gold")
    print(
        f"Dossier des offsets : {args.checkpoints}/gold_kpi_city_10min/offsets/\n"
        "Chaque fichier y porte le numero du micro-batch et contient, pour\n"
        "chaque partition du topic, l'offset de fin du batch. Au redemarrage,\n"
        "Spark lit le dernier fichier valide et reprend exactement la ou il\n"
        "s'etait arrete : aucun evenement n'est relu ni saute.\n\n"
        "A verifier dans un terminal :\n"
        "  mc ls --recursive local/lake/checkpoints/gold_kpi_city_10min/offsets/\n"
        "  mc cat local/lake/checkpoints/gold_kpi_city_10min/offsets/0\n"
        "  ./scripts/kafka-consumer-groups.sh --describe\n\n"
        "Important : la source Kafka de Structured Streaming ne valide PAS ses\n"
        "offsets dans un consumer group Kafka. Elle cree bien un groupe nomme\n"
        "spark-kafka-source-<uuid>, visible avec --list, mais la position de\n"
        "lecture qui fait foi est celle du checkpoint. C'est voulu : si Spark\n"
        "s'appuyait sur les offsets valides cote Kafka, il ne pourrait plus\n"
        "garantir que la position de lecture et le contenu du sink sont\n"
        "coherents apres une panne."
    )

    if args.silver_check:
        banner("Couche Silver : controle de coherence")
        silver = spark.read.parquet(args.silver)
        total = silver.count()
        distinct = silver.select("tx_id", "status").distinct().count()
        print(f"Lignes en Silver        : {total}")
        print(f"Couples (tx_id, status) : {distinct}")
        print(f"Doublons restants       : {total - distinct} (attendu : 0)")
        silver.groupBy("city").count().orderBy(F.desc("count")).show(10, truncate=False)


# --------------------------------------------------------------------------
def mode_pipeline(spark, args) -> None:
    flux = lire_flux(spark, args.bootstrap, args.topic, args.depuis)
    propre = nettoyer(flux, args.watermark)

    merchants = spark.read.schema(MERCHANT_SCHEMA).json(args.merchants)
    print(f"Referentiel merchants : {merchants.count()} commercants "
          "(DataFrame statique, rediffuse a chaque micro-batch)")

    enrichi = enrichir(propre, merchants)

    banner("Schema de la couche Silver")
    enrichi.printSchema()

    requetes = [
        sink_silver(enrichi, args.silver, args.checkpoints, args.trigger_ms),
        sink_gold_delta(kpi_tumbling(enrichi, args.fenetre),
                        args.gold, args.checkpoints, args.trigger_ms),
        sink_console(kpi_tumbling(enrichi, args.fenetre),
                     "kpi_tumbling", "update", args.trigger_ms),
        sink_console(kpi_sliding(enrichi, args.fenetre, args.glissement),
                     "taux_rejet_sliding", "update", args.trigger_ms),
        sink_console(kpi_session(enrichi, args.session),
                     "sessions_par_appareil", "append", args.trigger_ms),
    ]

    banner("Requetes demarrees")
    for requete in requetes:
        print(f"  - {requete.name} (id {requete.id})")

    print(
        "\n7. Comment le pipeline garantit l'exactly-once :\n"
        "  - source rejouable : Kafka conserve les evenements et permet de\n"
        "    relire une plage d'offsets a l'identique ;\n"
        "  - checkpoint : Spark note les offsets du batch AVANT de l'executer,\n"
        "    puis l'etat des agregations une fois le batch termine ;\n"
        "  - sink idempotent ou transactionnel : le sink fichier tient un\n"
        "    journal (_spark_metadata) des fichiers valides, et Delta Lake\n"
        "    valide chaque batch dans son journal de transactions avec le\n"
        "    numero du batch. Rejouer un batch deja commite ne l'ecrit pas\n"
        "    deux fois.\n"
        "  Les trois ensemble donnent l'exactly-once de bout en bout. Un sink\n"
        "  console ne l'offre pas : il n'a ni journal ni transaction, rien ne\n"
        "  permet de savoir ce qui a deja ete affiche, donc un batch rejoue\n"
        "  est simplement reaffiche (at-least-once)."
    )

    if args.duration:
        print(f"\nArret automatique dans {args.duration} s.")
        spark.streams.awaitAnyTermination(args.duration)
        for requete in requetes:
            requete.stop()
        banner("Derniere progression de chaque requete")
        for requete in requetes:
            progres = requete.lastProgress
            if progres:
                print(f"  - {requete.name}: {progres.get('numInputRows')} lignes "
                      f"en entree, batch {progres.get('batchId')}")
        print(
            "\nPreuve de reprise (point 6) :\n"
            "  1. laisser le producteur tourner 2 minutes de plus ;\n"
            "  2. relancer ce job avec les memes checkpoints ;\n"
            "  3. comparer le nombre de lignes en Gold avant et apres :\n"
            "     ./scripts/submit.sh partie5_pipeline_production.py --mode historique"
        )
        spark.stop()
    else:
        print("\nCtrl+C pour arreter.")
        spark.streams.awaitAnyTermination()


def main() -> None:
    parser = argparse.ArgumentParser(description="Partie 5 - pipeline de production")
    parser.add_argument("--mode", choices=["pipeline", "historique"], default="pipeline")
    parser.add_argument("--bootstrap", default=KAFKA_BOOTSTRAP)
    parser.add_argument("--topic", default=KAFKA_TOPIC)
    parser.add_argument("--depuis", default="earliest", choices=["earliest", "latest"])
    parser.add_argument("--merchants", default=f"{BRONZE_HISTORY}/merchants.json")
    parser.add_argument("--silver", default=SILVER_CLEAN)
    parser.add_argument("--gold", default=GOLD_KPI)
    parser.add_argument("--checkpoints", default=CHECKPOINTS)
    parser.add_argument("--trigger-ms", type=int, default=15000)
    parser.add_argument("--fenetre", default=FENETRE,
                        help="taille de la fenetre tumbling (defaut : 10 minutes)")
    parser.add_argument("--glissement", default=GLISSEMENT,
                        help="pas de la fenetre glissante (defaut : 5 minutes)")
    parser.add_argument("--watermark", default=WATERMARK,
                        help="tolerance aux evenements en retard (defaut : 10 minutes)")
    parser.add_argument("--session", default=SESSION,
                        help="inactivite fermant une session (defaut : 5 minutes)")
    parser.add_argument("--duration", type=int, default=0)
    parser.add_argument("--silver-check", action="store_true",
                        help="mode historique : controler les doublons en Silver")
    parser.add_argument("--master", default=None)
    args = parser.parse_args()

    spark = build_session("sahlpay-partie5-pipeline", args.master)
    try:
        if args.mode == "historique":
            mode_historique(spark, args)
            spark.stop()
        else:
            mode_pipeline(spark, args)
    except KeyboardInterrupt:
        print("\nInterruption demandee, arret des requetes.")
        for requete in spark.streams.active:
            requete.stop()
        spark.stop()


if __name__ == "__main__":
    main()
