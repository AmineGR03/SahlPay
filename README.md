# SahlPay.ma — Plateforme Big Data pour un portefeuille mobile

Projet **Écosystème Big Data 2** — 5ème année EMSI — Année universitaire 2026–2027.

Suivi des paiements en temps réel et détection de structures inhabituelles avec
**Apache Spark, Kafka, GraphX et GraphFrames**.

> **État : projet complet — Parties 1 à 6.**
> Jalon 1 : Parties 1, 2 et 3 (cluster, batch RDD, Spark SQL).
> Jalon 2 : Parties 4, 5 et 6 (Structured Streaming, pipeline de production,
> analyse de graphes).

---

## 1. Architecture

```
producer.py  ──►  Kafka (topic transactions, 3 partitions)  ──►  Spark Structured Streaming
                                                                        │
                                              ┌─────────────────────────┘
                                              ▼
                              MinIO : Bronze ─► Silver ─► Gold
                                                            │
                                      GraphFrames (PySpark) ┤ GraphX (Scala)
```

| Composant | Rôle | Version |
|---|---|---|
| `producer.py` | générateur d'événements (fichier ou Kafka) | Python 3.11 |
| Apache Kafka | bus de messages, mode KRaft, 3 partitions | 3.7 |
| Apache Spark | 1 Master + 2 Workers, standalone | 3.5 |
| Delta Lake | couche Gold transactionnelle | 3.2.0 |
| GraphFrames | motifs et degrés, en PySpark | 0.8.3-spark3.5-s_2.12 |
| MinIO | stockage objet S3 (Bronze / Silver / Gold) | RELEASE.2024-09-22 |
| Jupyter | notebooks PySpark | spark-3.5.0 |

Organisation du bucket `lake` :

```
lake/
  bronze/transactions_raw/      JSON bruts lus dans Kafka             (Partie 4)
  bronze/history/               historique batch + référentiel        (Parties 2-3)
  silver/transactions_history/  Parquet enrichi, partitionné par city (Partie 3)
  silver/transactions_clean/    Parquet du flux, par city et date     (Partie 5)
  gold/kpi_city_10min/          Delta Lake, KPI par fenêtre de 10 min (Partie 5)
  gold/graph_analysis/          sommets, arêtes, motifs, anomalies    (Partie 6)
  checkpoints/                  checkpoints Structured Streaming      (Parties 4-5)
```

---

## 2. Arborescence du dépôt

```
.
├── docker-compose.yml              # Kafka + Spark (1 master, 2 workers) + MinIO + Jupyter
├── docker/
│   ├── Dockerfile.spark            # image Spark 3.5 + JAR S3A / Kafka / Delta / GraphFrames
│   ├── Dockerfile.jupyter          # notebook PySpark aligné sur la même version
│   ├── requirements-spark.txt
│   └── spark-defaults.conf         # configuration S3A vers MinIO, Delta, event log
├── producer/
│   ├── producer.py                 # générateur d'événements (--mode file | kafka)
│   └── gen_merchants.py            # génère le référentiel des 300 commerçants
├── jobs/
│   ├── common.py                   # SparkSession, chemins du lac, chronomètre
│   ├── partie1_cluster_check.py    # Partie 1 — vérification du cluster
│   ├── partie2_rdd_batch.py        # Partie 2 — batch SparkCore (RDD)
│   ├── partie3_sql_dataframes.py   # Partie 3 — Spark SQL et DataFrames
│   ├── partie4_streaming_kafka.py  # Partie 4 — Structured Streaming depuis Kafka
│   ├── partie5_pipeline_production.py  # Partie 5 — dédoublonnage, fenêtres, Delta
│   ├── partie6_graph_prepare.py    # Partie 6 — sommets et arêtes du graphe
│   ├── partie6_graphframes.py      # Partie 6 — motifs, degrés, anomalies
│   └── partie6_compare.py          # Partie 6 — GraphFrames face à GraphX
├── scala/
│   └── partie6_graphx.scala        # Partie 6 — degrees, connectedComponents, pageRank
├── scripts/
│   ├── init-kafka.sh               # crée le topic transactions (3 partitions)
│   ├── init-minio.sh               # crée le bucket lake et ses préfixes
│   ├── seed-lake.sh                # dépose l'historique dans la couche Bronze
│   ├── submit.sh                   # raccourci spark-submit vers le Master
│   ├── run-graphx.sh               # lance le code Scala via spark-shell
│   └── kafka-consumer-groups.sh    # preuve offsets / consumer groups (Partie 5)
├── data/
│   ├── merchants.json              # 300 commerçants (JSON Lines)
│   ├── scenarios_injectes.json     # vérité terrain des scénarios suspects (Partie 6)
│   └── transactions_history.jsonl  # historique généré (50 000 événements)
├── notebooks/                      # exploration Jupyter
└── rapport/
    ├── rapport-final.md            # compte rendu des six parties
    ├── rapport-final.pdf           # version mise en page, à rendre
    ├── rapport-jalon1.md / .pdf    # compte rendu du jalon 1 (archivé)
    ├── build_pdf.py                # Markdown → PDF (Edge headless)
    └── captures/                   # copies d'écran à joindre
```

---

## 3. Prérequis

* Docker Engine ≥ 24 et Docker Compose v2 (`docker compose version`)
* 8 Go de RAM libres (Spark Master + 2 Workers à 2 Go chacun)
* Ports libres : 7077, 8080, 8081, 8082, 8888, 9000, 9001, 9092, 4040
* Python 3.11 sur le poste **uniquement** si vous lancez `producer.py` hors conteneur
  (`pip install kafka-python==2.0.2`)

---

## 4. Démarrage

```bash
docker compose build
```

```bash
docker compose up -d
```

```bash
docker compose ps
```

Les jobs `kafka-init` et `minio-init` s'exécutent une fois puis s'arrêtent
(statut `exited (0)`) : ils créent le topic `transactions` à 3 partitions et le
bucket `lake`.

| Interface | URL | Identifiants |
|---|---|---|
| Spark Master UI | <http://localhost:8080> | — |
| Spark Worker 1 / 2 | <http://localhost:8081> / <http://localhost:8082> | — |
| Spark UI du driver | <http://localhost:4040> | pendant l'exécution d'un job |
| Console MinIO | <http://localhost:9001> | `minioadmin` / `minioadmin` |
| Jupyter | <http://localhost:8888/?token=sahlpay> | token `sahlpay` |

Arrêt : `docker compose down` (ajouter `-v` pour supprimer aussi les volumes).

---

## 5. Génération des données

```bash
python producer/gen_merchants.py --n 300 --out data/merchants.json
```

```bash
python producer/producer.py --mode file --n 50000 --out data/transactions_history.jsonl --verite data/scenarios_injectes.json
```

`--verite` note les scénarios réellement injectés (appareils partagés, anneaux
de transferts, comptes collecteurs). La Partie 6 s'y compare **après** la
détection, pour mesurer ce qui est retrouvé et ce qui est un faux positif.

Dépôt dans la couche Bronze de MinIO :

```bash
./scripts/seed-lake.sh
```

Flux temps réel (Parties 4 et 5), à laisser tourner dans un terminal à part :

```bash
python producer/producer.py --mode kafka --rate 20 --bootstrap localhost:9092
```

Le générateur injecte volontairement ~5 % d'événements en retard (jusqu'à
15 minutes), ~2 % de doublons stricts `(tx_id, status)`, et trois scénarios
suspects (appareils utilisés par 25 comptes, cycles de transferts A→B→C→A,
comptes collecteurs).

---

## 6. Exécution des jobs

### Jalon 1 — batch

```bash
./scripts/submit.sh partie1_cluster_check.py --hold 120
```

```bash
./scripts/submit.sh partie2_rdd_batch.py --hold 180
```

```bash
./scripts/submit.sh partie3_sql_dataframes.py --hold 180
```

### Jalon 2 — streaming

Le producteur Kafka doit tourner en parallèle.

```bash
./scripts/submit.sh partie4_streaming_kafka.py --duration 300
```

```bash
./scripts/submit.sh partie5_pipeline_production.py --duration 600
```

Preuve de reprise après arrêt (Partie 5, point 6) : laisser le producteur
tourner deux minutes de plus, relancer le job avec les mêmes checkpoints, puis
comparer le comptage avant et après :

```bash
./scripts/submit.sh partie5_pipeline_production.py --mode historique --silver-check
```

### Jalon 2 — analyse de graphes

```bash
./scripts/submit.sh partie6_graph_prepare.py
```

```bash
./scripts/submit.sh partie6_graphframes.py
```

```bash
./scripts/run-graphx.sh
```

```bash
./scripts/submit.sh partie6_compare.py
```

Options utiles :

| Option | Job | Effet |
|---|---|---|
| `--hold N` | Parties 1 à 3 | garde la Spark UI ouverte N secondes (capture du DAG) |
| `--duration N` | Parties 4 et 5 | arrêt automatique après N secondes |
| `--depuis latest` | Parties 4 et 5 | ne lire que les nouveaux messages Kafka |
| `--dedup` | Partie 2 | supprime les doublons stricts avant agrégation |
| `--no-write` | Partie 3 | analyse seule, sans écriture Silver |
| `--source history` | Partie 6 | construire le graphe depuis la Silver du batch |
| `--tous-statuts` | Partie 6 | inclure les transactions non abouties |
| `--master local[4]` | tous | exécution locale, sans cluster |

---

## 7. Captures et preuves attendues

| Preuve | Où l'obtenir |
|---|---|
| Spark Master UI avec 2 Workers `ALIVE` | <http://localhost:8080> |
| Bucket `lake` dans MinIO | `mc ls --recursive local/lake/` |
| Version, master, appName, `defaultParallelism` | sortie de `partie1_cluster_check.py` |
| DAG et nombre de stages (Parties 2 et 3) | Spark UI → *Stages* → *DAG Visualization* |
| `toDebugString()` (lineage) | sortie de `partie2_rdd_batch.py` |
| Sortie de `explain(True)` | sortie de `partie3_sql_dataframes.py` |
| Sink console avec plusieurs micro-batchs | sortie de `partie4_streaming_kafka.py` |
| JSON dans la couche Bronze | `mc ls --recursive local/lake/bronze/transactions_raw/` |
| `DESCRIBE HISTORY` sur la table Delta Gold | `partie5_pipeline_production.py --mode historique` |
| Offsets et consumer groups | `./scripts/kafka-consumer-groups.sh --describe` |
| Modèle du graphe, motifs, degrés | sortie de `partie6_graphframes.py` |
| Algorithme GraphX (`connectedComponents`, `pageRank`) | sortie de `./scripts/run-graphx.sh` |
| Comparaison des deux analyses | sortie de `partie6_compare.py` |
| Sous-graphe suspect | `data/graph/sous_graphe_suspect.html` |

---

## 8. Rapport

Le compte rendu des six parties est rédigé en Markdown
([rapport/rapport-final.md](rapport/rapport-final.md)) et mis en page en PDF :

```bash
pip install markdown
```

```bash
python rapport/build_pdf.py --source rapport/rapport-final.md --sortie rapport/rapport-final.pdf --binome "Nom Prénom, Nom Prénom" --encadrant "Nom"
```

La conversion passe par Microsoft Edge en mode *headless* (présent par défaut
sous Windows ; `--navigateur` accepte aussi Chrome). Les marqueurs `CAPTURE` et
`MESURE` surlignés dans le PDF signalent les copies d'écran et les valeurs à
relever lors de votre propre exécution.

---

## 9. Versions et dépendances

| Dépendance | Version | Usage |
|---|---|---|
| Spark | 3.5 (Scala 2.12) | socle de calcul |
| Hadoop AWS | 3.3.4 | connecteur S3A vers MinIO |
| AWS SDK bundle | 1.12.262 | dépendance de hadoop-aws 3.3.4 |
| spark-sql-kafka-0-10 | 3.5.1 | source Kafka (Parties 4 et 5) |
| Delta Lake | 3.2.0 | couche Gold (Partie 5) |
| GraphFrames | 0.8.3-spark3.5-s_2.12 | motifs et degrés (Partie 6) |
| kafka-python | 2.0.2 | producteur Python |

Les JAR sont téléchargés **à la construction de l'image**, pas via
`--packages` : aucune résolution Ivy n'est nécessaire à chaque soumission, et
le cluster fonctionne sans accès réseau une fois construit. GraphX fait partie
de Spark, aucun ajout n'est nécessaire — mais il n'existe qu'en Scala/Java,
d'où le fichier `scala/partie6_graphx.scala`.

---

## 10. Échéances

| Jalon | Contenu | Date |
|---|---|---|
| Jalon 1 | Parties 1, 2 et 3 (batch) | 22/11/2026 |
| Jalon 2 | Parties 4, 5 et 6 + soutenance | 20/12/2026 |
