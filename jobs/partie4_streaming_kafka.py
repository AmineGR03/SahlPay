"""Partie 4 - Structured Streaming depuis Kafka.

Passe du batch au temps reel (3.4.2). Le producteur doit tourner en parallele :

    python producer/producer.py --mode kafka --rate 20

Les sept points de l'enonce :

  1. lecture du topic ``transactions`` avec ``spark.readStream.format("kafka")`` ;
  2. conversion de la colonne ``value`` en colonnes typees avec ``from_json``
     et le schema explicite de la Partie 3 ;
  3. affichage du flux brut dans un sink console (``outputMode("append")``) ;
  4. ecriture en parallele du flux brut (JSON) dans
     ``lake/bronze/transactions_raw/`` avec un checkpoint dedie ;
  5. nombre de transactions par ville et par statut, console en
     ``outputMode("complete")`` ;
  6. watermark de 10 minutes sur ``event_time``, avec une requete qui expose
     les evenements arrives trop tard pour etre comptes ;
  7. elements de reponse pour le rapport (source / transformation / sink).

    ./scripts/submit.sh partie4_streaming_kafka.py --duration 300
"""
from __future__ import annotations

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import functions as F  # noqa: E402

from common import (  # noqa: E402
    BRONZE_RAW,
    CHECKPOINTS,
    KAFKA_BOOTSTRAP,
    KAFKA_TOPIC,
    banner,
    build_session,
)
from partie3_sql_dataframes import TRANSACTION_SCHEMA  # noqa: E402

# Motif d'horodatage du producteur : 2026-11-15T12:34:56Z
FORMAT_HORODATAGE = "yyyy-MM-dd'T'HH:mm:ss'Z'"


def lire_flux(spark, bootstrap: str, topic: str, depuis: str):
    """1 et 2. Lit le topic Kafka et type les colonnes avec from_json."""
    brut = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        # earliest : rejoue tout le topic ; latest : seulement les nouveaux
        .option("startingOffsets", depuis)
        # Garde-fou : au plus N enregistrements par micro-batch, pour que le
        # premier batch ne tente pas d'avaler tout le topic d'un coup.
        .option("maxOffsetsPerTrigger", 2000)
        .load()
    )

    # Kafka renvoie toujours key/value/topic/partition/offset/timestamp en
    # binaire : la valeur est un tableau d'octets qu'il faut decoder puis
    # parser avec le schema explicite de la Partie 3.
    return (
        brut.select(
            F.col("key").cast("string").alias("kafka_key"),
            F.col("value").cast("string").alias("json"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),  # heure d'ingestion
        )
        .withColumn("evt", F.from_json("json", TRANSACTION_SCHEMA))
        .select("kafka_key", "kafka_partition", "kafka_offset",
                "kafka_timestamp", "json", "evt.*")
        .withColumn("event_ts", F.to_timestamp("event_time", FORMAT_HORODATAGE))
        # Retard observe : ecart entre l'horodatage metier et l'arrivee reelle.
        .withColumn(
            "retard_s",
            F.unix_timestamp("kafka_timestamp") - F.unix_timestamp("event_ts"),
        )
    )


def sink_console_brut(flux, trigger_ms: int):
    """3. Affiche le flux brut, mode append (aucune agregation)."""
    return (
        flux.select("kafka_partition", "kafka_offset", "tx_id", "type", "city",
                    "channel", "status", "amount_mad", "event_time", "retard_s")
        .writeStream.outputMode("append")
        .format("console")
        .option("truncate", "false")
        .option("numRows", 10)
        .queryName("console_flux_brut")
        .trigger(processingTime=f"{trigger_ms} milliseconds")
        .start()
    )


def sink_bronze(flux, chemin: str, checkpoint: str, trigger_ms: int):
    """4. Ecrit le flux brut en JSON dans la couche Bronze, avec checkpoint.

    On conserve le JSON d'origine tel qu'il a ete lu dans Kafka : la couche
    Bronze ne doit rien perdre, le nettoyage arrive en Silver (Partie 5).
    """
    return (
        flux.select(
            "json", "kafka_partition", "kafka_offset",
            F.col("kafka_timestamp").alias("ingestion_time"),
            F.to_date("event_ts").alias("event_date"),
        )
        .writeStream.outputMode("append")
        .format("json")
        .option("path", chemin)
        .option("checkpointLocation", f"{checkpoint}/bronze_raw")
        .partitionBy("event_date")
        .queryName("sink_bronze_raw")
        .trigger(processingTime=f"{trigger_ms} milliseconds")
        .start()
    )


def sink_comptage(flux, trigger_ms: int):
    """5. Nombre de transactions par ville et par statut, mode complete.

    Sans watermark, Spark garde tout l'etat depuis le debut de la requete :
    le mode complete peut donc reafficher le tableau entier a chaque batch.
    """
    return (
        flux.groupBy("city", "status")
        .agg(
            F.count("*").alias("nb"),
            F.round(F.sum("amount_mad"), 2).alias("montant_total"),
        )
        .orderBy(F.desc("nb"))
        .writeStream.outputMode("complete")
        .format("console")
        .option("truncate", "false")
        .option("numRows", 20)
        .queryName("comptage_ville_statut")
        .trigger(processingTime=f"{trigger_ms} milliseconds")
        .start()
    )


def sink_fenetre_watermark(flux, trigger_ms: int):
    """6. Agregation par fenetre de 10 minutes avec watermark de 10 minutes.

    Le watermark fixe la limite au-dela de laquelle Spark cesse d'attendre les
    retardataires : une fenetre dont la fin est anterieure a
    (plus grand event_time vu - 10 minutes) est fermee, son etat libere, et un
    evenement qui arrive apres est ignore par cette agregation.
    """
    return (
        flux.withWatermark("event_ts", "10 minutes")
        .groupBy(F.window("event_ts", "10 minutes"), F.col("city"))
        .agg(
            F.count("*").alias("nb"),
            F.round(F.sum("amount_mad"), 2).alias("montant_total"),
            F.max("retard_s").alias("retard_max_s"),
        )
        .select(
            F.col("window.start").alias("debut"),
            F.col("window.end").alias("fin"),
            "city", "nb", "montant_total", "retard_max_s",
        )
        .writeStream.outputMode("update")
        .format("console")
        .option("truncate", "false")
        .option("numRows", 20)
        .queryName("fenetre_10min_watermark")
        .trigger(processingTime=f"{trigger_ms} milliseconds")
        .start()
    )


def sink_retardataires(flux, seuil_s: int, trigger_ms: int):
    """6 bis. Isole les evenements en retard, pour l'exemple demande au rapport.

    Ces lignes sont bien ecrites par le sink append (aucun watermark ici) :
    c'est l'agregation fenetree ci-dessus qui, elle, les ignore une fois la
    fenetre fermee. La comparaison des deux sorties est l'illustration
    demandee au point 6.
    """
    return (
        flux.filter(F.col("retard_s") > seuil_s)
        .select("tx_id", "status", "city", "event_time",
                F.col("kafka_timestamp").alias("arrive_a"),
                F.round(F.col("retard_s") / 60, 1).alias("retard_min"))
        .writeStream.outputMode("append")
        .format("console")
        .option("truncate", "false")
        .option("numRows", 10)
        .queryName("evenements_en_retard")
        .trigger(processingTime=f"{trigger_ms} milliseconds")
        .start()
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Partie 4 - Structured Streaming")
    parser.add_argument("--bootstrap", default=KAFKA_BOOTSTRAP)
    parser.add_argument("--topic", default=KAFKA_TOPIC)
    parser.add_argument("--depuis", default="earliest",
                        choices=["earliest", "latest"],
                        help="startingOffsets au premier demarrage")
    parser.add_argument("--bronze", default=BRONZE_RAW)
    parser.add_argument("--checkpoints", default=CHECKPOINTS)
    parser.add_argument("--trigger-ms", type=int, default=10000,
                        help="intervalle des micro-batchs (processingTime)")
    parser.add_argument("--retard-seuil", type=int, default=120,
                        help="secondes au-dela desquelles un evenement est dit en retard")
    parser.add_argument("--duration", type=int, default=0,
                        help="arret automatique apres N secondes (0 = sans limite)")
    parser.add_argument("--master", default=None)
    args = parser.parse_args()

    spark = build_session("sahlpay-partie4-streaming", args.master)

    banner("Partie 4 - lecture du topic Kafka en Structured Streaming")
    print(f"Brokers        : {args.bootstrap}")
    print(f"Topic          : {args.topic} (startingOffsets = {args.depuis})")
    print(f"Sink Bronze    : {args.bronze}")
    print(f"Checkpoints    : {args.checkpoints}")
    print(f"Micro-batch    : toutes les {args.trigger_ms} ms")

    flux = lire_flux(spark, args.bootstrap, args.topic, args.depuis)

    banner("Schema du flux apres from_json")
    flux.printSchema()
    print(f"Le DataFrame est-il en streaming ? {flux.isStreaming}")

    requetes = [
        sink_console_brut(flux, args.trigger_ms),
        sink_bronze(flux, args.bronze, args.checkpoints, args.trigger_ms),
        sink_comptage(flux, args.trigger_ms),
        sink_fenetre_watermark(flux, args.trigger_ms),
        sink_retardataires(flux, args.retard_seuil, args.trigger_ms),
    ]

    banner("Requetes demarrees")
    for requete in requetes:
        print(f"  - {requete.name} (id {requete.id})")
    print(
        "\nModele source -> transformation -> sink :\n"
        "  source         : le topic Kafka, vu comme une table qui ne se termine\n"
        "                   jamais ; chaque nouvelle ligne est un evenement ;\n"
        "  transformation : from_json, filtres, agregations - ecrites exactement\n"
        "                   comme en batch, Catalyst les optimise de la meme facon ;\n"
        "  sink           : la destination (console, JSON, Parquet, Delta, Kafka),\n"
        "                   avec le mode de sortie et le checkpoint.\n"
        "\nModes de sortie :\n"
        "  append   : seules les nouvelles lignes definitives sont ecrites\n"
        "             (obligatoire pour un sink fichier) ;\n"
        "  update   : les lignes dont le resultat a change depuis le batch precedent ;\n"
        "  complete : tout le resultat est reecrit a chaque batch (agregations\n"
        "             seulement, et etat conserve integralement).\n"
        "\nMicro-batch (trigger(processingTime=...)) : Spark declenche un petit job\n"
        "batch a intervalle regulier ; la latence est de l'ordre du trigger mais le\n"
        "debit est eleve. Le mode continu (trigger(continuous=...)) vise une latence\n"
        "de l'ordre de la milliseconde, au prix de fortes restrictions (pas\n"
        "d'agregation, garantie at-least-once) : il reste experimental."
    )

    if args.duration:
        print(f"\nArret automatique dans {args.duration} s.")
        termine = spark.streams.awaitAnyTermination(args.duration * 1000)
        for requete in requetes:
            requete.stop()
        banner("Progression du dernier micro-batch de chaque requete")
        for requete in requetes:
            progres = requete.lastProgress
            if progres:
                print(f"  - {requete.name}: "
                      f"{progres.get('numInputRows')} lignes, "
                      f"{progres.get('inputRowsPerSecond')} lignes/s en entree, "
                      f"{progres.get('processedRowsPerSecond')} lignes/s traitees")
        print(f"\nUne requete s'est-elle terminee d'elle-meme ? {termine}")
        spark.stop()
    else:
        print("\nCtrl+C pour arreter.")
        spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
