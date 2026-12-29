# SahlPay.ma — Plateforme Big Data pour un portefeuille mobile

Projet **Écosystème Big Data 2** — 5ème année EMSI — Année universitaire 2026–2027.

Suivi des paiements en temps réel et détection de structures inhabituelles avec
**Apache Spark, Kafka, GraphX et GraphFrames**.

```
SahlPay (API / PostgreSQL) → Kafka → Spark Streaming → GraphX / GraphFrames → Parquet / Tableau de bord
```

Ce README explique **comment exécuter chaque partie**, **ce que l'énoncé demande
pour chacune**, et **les règles à respecter** — y compris celles apprises en
faisant tourner le projet pour de vrai.

---

## Sommaire

1. [Prérequis](#1-prérequis)
2. [Démarrage de la plateforme](#2-démarrage-de-la-plateforme)
3. [Génération des données](#3-génération-des-données)
4. [Partie 1 — Cluster et positionnement](#partie-1--cluster-et-positionnement)
5. [Partie 2 — Batch avec SparkCore (RDD)](#partie-2--batch-avec-sparkcore-rdd)
6. [Partie 3 — Spark SQL et DataFrames](#partie-3--spark-sql-et-dataframes)
7. [Partie 4 — Structured Streaming depuis Kafka](#partie-4--structured-streaming-depuis-kafka)
8. [Partie 5 — Pipeline de production](#partie-5--pipeline-de-production)
9. [Partie 6 — Analyse de graphes](#partie-6--analyse-de-graphes)
10. [Règles générales et pièges rencontrés](#10-règles-générales-et-pièges-rencontrés)
11. [Arborescence et rapport](#11-arborescence-et-rapport)

---

## 1. Prérequis

| Élément | Détail |
|---|---|
| Docker Desktop | ≥ 24, **démarré** (le moteur, pas seulement le CLI) |
| Mémoire | 8 Go libres minimum (2 Workers × 2 Go + Kafka + MinIO) |
| Ports | 7077, 8080, 8081, 8082, 8888, 9000, 9001, 9092, 4040 |
| Python (hôte) | 3.8 à 3.11 **uniquement si** vous lancez `producer.py` hors conteneur |

> **Règle** — PySpark 3.5 ne fonctionne pas avec Python 3.12 ou 3.13 : les
> workers Python plantent sans message clair. Dans les conteneurs, Python 3.8
> est utilisé, donc le problème ne se pose pas. Lancez le producteur depuis le
> conteneur si votre Python local est trop récent (voir §3).

---

## 2. Démarrage de la plateforme

```bash
docker compose build
```

```bash
docker compose up -d
```

```bash
docker compose run --rm kafka-init
```

```bash
docker compose run --rm minio-init
```

Les deux derniers jobs créent le topic `transactions` (3 partitions) et
l'arborescence du bucket `lake`. Ils s'exécutent une fois puis s'arrêtent.

| Interface | URL | Identifiants |
|---|---|---|
| Spark Master UI | <http://localhost:8080> | — |
| Spark Workers | <http://localhost:8081> / <http://localhost:8082> | — |
| Spark UI du driver | <http://localhost:4040> | pendant un job |
| Console MinIO | <http://localhost:9001> | `minioadmin` / `minioadmin` |
| Jupyter | <http://localhost:8888/?token=sahlpay> | token `sahlpay` |

**Vérification avant d'aller plus loin** — la page <http://localhost:8080> doit
afficher `Alive Workers: 2` et `Cores in use: 4 Total`. Si elle affiche 0
Worker, les conteneurs workers n'ont pas réussi à joindre le Master.

Arrêt : `docker compose down` (ajouter `-v` pour supprimer aussi les volumes,
donc le contenu du lac).

---

## 3. Génération des données

```bash
python producer/gen_merchants.py --n 300 --out data/merchants.json
```

```bash
python producer/producer.py --mode file --n 50000 --out data/transactions_history.jsonl --verite data/scenarios_injectes.json
```

```bash
./scripts/seed-lake.sh
```

`seed-lake.sh` dépose l'historique et le référentiel dans
`lake/bronze/history/`. Sans cette étape, les Parties 2, 3 et 6 n'ont rien à
lire.

Si votre Python local est trop récent, générez depuis le conteneur :

```bash
docker exec -it sahlpay-spark-master python3 /opt/sahlpay/producer/producer.py --mode file --n 50000 --out /opt/sahlpay/data/transactions_history.jsonl --verite /opt/sahlpay/data/scenarios_injectes.json
```

> **Règle** — `--verite` écrit la liste des scénarios suspects réellement
> injectés. Ce fichier est la **vérité terrain** de la Partie 6 : la détection
> ne le lit jamais, elle s'y compare après coup. Ne le supprimez pas.

> **Règle** — les générateurs sont déterministes à graine fixée
> (`--seed 2026` et `--seed 42`). Si vous régénérez les données, **relancez les
> Parties 2, 3 et 6**, sinon les chiffres du rapport ne correspondront plus.

---

## Partie 1 — Cluster et positionnement

### Ce que demande l'énoncé
Déployer l'environnement (Kafka, Spark Master + 2 Workers, MinIO, Jupyter),
créer le bucket `lake` et le topic `transactions` à 3 partitions, puis lancer
une `SparkSession` connectée au Master et afficher la version de Spark, le
master, l'`appName` et `sc.defaultParallelism`. Expliquer dans le rapport le
rôle du Driver, des Executors, du Cluster Manager et du SparkContext, puis
citer deux limites de MapReduce que Spark corrige.

### Exécution

```bash
./scripts/submit.sh partie1_cluster_check.py --hold 120
```

### Ce qu'on doit observer

```
Version de Spark        : 3.5.1
Master                  : spark://spark-master:7077
appName                 : sahlpay-partie1-cluster-check
defaultParallelism      : 4  (coeurs disponibles)
Executors enregistres   : 2 (hors driver), apres 2.0 s d'attente
```

Le job teste aussi un calcul distribué et liste le bucket via S3A, ce qui
vérifie d'un coup le cluster **et** l'accès au stockage objet.

> **Règle** — l'allocation des executors est **asynchrone**. Les interroger
> juste après `getOrCreate()` renvoie une liste vide et donne l'impression
> fausse d'un cluster sans Workers. Le job attend donc explicitement leur
> enregistrement.

### Preuves à capturer
- Spark Master UI avec les 2 Workers en état `ALIVE`
- Console MinIO montrant le bucket `lake`
- La sortie ci-dessus

---

## Partie 2 — Batch avec SparkCore (RDD)

### Ce que demande l'énoncé
Charger l'historique en RDD avec `sc.textFile()`, parser chaque ligne avec
`json.loads`, filtrer les transactions `COMPLETED`, calculer le montant total
encaissé par ville avec `map` + `reduceByKey`, le montant moyen en un seul
passage, afficher le top 5 des commerçants avec `takeOrdered`, montrer le
lineage avec `toDebugString()` et distinguer transformations et actions.
Dans le rapport : capture du DAG, nombre de stages, explication du shuffle.

### Exécution

```bash
./scripts/submit.sh partie2_rdd_batch.py --hold 180
```

| Option | Effet |
|---|---|
| `--hold N` | garde la Spark UI ouverte N secondes, le temps de capturer le DAG |
| `--dedup` | supprime les doublons stricts `(tx_id, status)` avant agrégation |
| `--top N` | taille du classement des commerçants |
| `--input` | source alternative (`s3a://…`, `file:///…`) |

### Ce qu'on doit observer
50 000 événements lus, dont ~15 100 `COMPLETED`, le montant par ville, le top 5,
et le lineage avec `CachedPartitions` qui prouve que le cache a servi.

> **Règle** — cette partie s'écrit **uniquement en API RDD**. Utiliser un
> DataFrame ici ferait perdre tout l'intérêt : c'est le seul endroit où le
> lineage, les stages et le shuffle sont visibles à nu.

> **Règle** — `--hold` est nécessaire parce que la Spark UI du driver
> (port 4040) **disparaît à la fin du job**. Sans `--hold`, il n'y a plus rien
> à capturer.

---

## Partie 3 — Spark SQL et DataFrames

### Ce que demande l'énoncé
Relire les deux fichiers avec un schéma explicite (`StructType`, sans
inférence), refaire le calcul par ville en API DataFrame puis en SQL, joindre
les paiements `P2M` au référentiel, écrire une UDF `amount_band` et la comparer
à une version `when/otherwise`, écrire le résultat en Parquet partitionné par
ville, et commenter `explain(True)`.

### Exécution

```bash
./scripts/submit.sh partie3_sql_dataframes.py --hold 180
```

| Option | Effet |
|---|---|
| `--no-write` | analyse seule, sans écrire la couche Silver |
| `--output` | destination Parquet de la couche Silver |

### Ce qu'on doit observer
Les mêmes chiffres qu'en Partie 2 (c'est le contrôle), les durées des deux
variantes de `amount_band`, et le plan physique de la jointure.

> **Règle** — la Partie 3 **écrit la couche Silver**, dont la Partie 6 se sert.
> Lancez-la avant la Partie 6, ou utilisez `--source clean` si vous préférez
> partir de la Silver produite par la Partie 5.

> **Règle** — pas d'`inferSchema`. Outre le coût d'une passe de lecture, le
> même schéma est réutilisé par `from_json` en Partie 4, où l'inférence est
> impossible (un flux n'a pas de fin).

---

## Partie 4 — Structured Streaming depuis Kafka

### Ce que demande l'énoncé
Lire le topic avec `spark.readStream.format("kafka")`, convertir `value` avec
`from_json` et le schéma de la Partie 3, afficher le flux brut dans un sink
console, écrire en parallèle le flux brut en JSON dans la couche Bronze avec un
checkpoint, compter les transactions par ville et par statut en
`outputMode("complete")`, ajouter un watermark de 10 minutes et montrer ce que
devient un événement en retard.

### Exécution

**Le producteur doit tourner en parallèle.** Dans un terminal séparé :

```bash
docker exec -d sahlpay-spark-master python3 /opt/sahlpay/producer/producer.py --mode kafka --rate 20 --bootstrap kafka:29092 --merchants /opt/sahlpay/data/merchants.json
```

Puis :

```bash
./scripts/submit.sh partie4_streaming_kafka.py --duration 120 --trigger-ms 8000
```

| Option | Effet |
|---|---|
| `--duration N` | arrêt automatique après N **secondes** (0 = sans limite) |
| `--trigger-ms` | intervalle des micro-batchs |
| `--depuis latest` | ne lire que les nouveaux messages |
| `--retard-seuil` | seuil, en secondes, au-delà duquel un événement est dit en retard |

### Ce qu'on doit observer
Plusieurs micro-batchs successifs dans la console, des fichiers JSON qui
apparaissent dans `lake/bronze/transactions_raw/`, et une table d'événements en
retard montrant des retards de plusieurs minutes.

> **Règle** — si vous **recréez le topic** `transactions`, les offsets repartent
> à zéro alors que les checkpoints pointent encore sur les anciens. Spark
> échoue alors au démarrage. Purgez les checkpoints :
> ```bash
> docker run --rm --network sahlpay --entrypoint sh bitnamilegacy/minio-client -c "mc alias set local http://minio:9000 minioadmin minioadmin && mc rm -r --force local/lake/checkpoints/"
> ```

> **Règle** — le producteur en mode Kafka cale ses horodatages sur l'horloge
> réelle. S'il ne le faisait pas, les horodatages métier dériveraient dans le
> futur et le retard mesuré deviendrait **négatif**, ce qui rendrait la
> démonstration du watermark absurde.

> **Règle** — un sink fichier n'accepte que `outputMode("append")`. Le mode
> `complete` est réservé aux agrégations et conserve tout l'état : il ne tient
> pas à l'échelle sur un flux sans fin, c'est volontairement illustré ici.

---

## Partie 5 — Pipeline de production

### Ce que demande l'énoncé
Dédoublonner avec `dropDuplicates(["tx_id","status"])` combiné au watermark,
enrichir par une jointure stream-static avec le référentiel, écrire la couche
Silver en Parquet partitionné par ville et date, calculer trois fenêtrages
(tumbling 10 min, sliding 10 min/5 min pour le taux de rejet, session de
5 minutes d'inactivité par appareil), écrire les KPI en Delta Lake, les relire
en batch avec `DESCRIBE HISTORY`, et prouver la reprise au bon offset après un
arrêt.

### Exécution

Producteur toujours en marche, puis :

```bash
./scripts/submit.sh partie5_pipeline_production.py --duration 240 --trigger-ms 10000
```

Preuve de reprise — laisser le producteur tourner deux minutes de plus,
relancer le même job avec les **mêmes checkpoints**, puis comparer :

```bash
./scripts/submit.sh partie5_pipeline_production.py --mode historique --silver-check
```

| Option | Effet |
|---|---|
| `--mode historique` | relit la table Delta, affiche `DESCRIBE HISTORY` et les offsets |
| `--silver-check` | compte les doublons restants en Silver (attendu : 0) |

> **Règle** — ce job lance **cinq requêtes de streaming simultanées** pour
> quatre cœurs. Soumettez-le avec l'ordonnanceur équitable, sinon les premières
> requêtes peuvent affamer les suivantes :
> ```bash
> --conf spark.scheduler.mode=FAIR
> ```

> **Règle** — `countDistinct` est **interdit** sur un flux : il faudrait
> mémoriser toutes les valeurs vues. Utilisez `approx_count_distinct`, dont
> l'état est borné (HyperLogLog).

> **Règle** — le watermark est indispensable **avant** `dropDuplicates` :
> sans lui, Spark garderait en mémoire toutes les clés depuis le démarrage.

> **Règle** — la source Kafka de Structured Streaming **ne valide pas** ses
> offsets dans un consumer group. `kafka-consumer-groups.sh --list` montre bien
> un groupe `spark-kafka-source-…`, mais la position qui fait foi est celle du
> checkpoint. C'est voulu : sinon Spark ne pourrait plus garantir la cohérence
> entre la lecture et le contenu du sink après une panne.

---

## Partie 6 — Analyse de graphes

### Ce que demande l'énoncé
Construire, à partir de la couche Silver, un graphe *comptes–appareils–
bénéficiaires* avec les relations `USES_DEVICE`, `PAYS` et `TRANSFERS_TO`,
agrégées par nombre et montant. Charger ce graphe dans GraphFrames (PySpark) et
chercher des motifs avec `find()` : appareils partagés, transferts circulaires,
chaînes compte → compte → commerçant. Calculer les degrés. Refaire l'analyse
avec GraphX en Scala (`degrees`, `connectedComponents`, `pageRank`), comparer
les deux API, définir des seuils explicites, produire une liste motivée de cas
inhabituels, vérifier que les scénarios injectés sont retrouvés et estimer les
faux positifs.

### Exécution — dans cet ordre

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

| Option | Job | Effet |
|---|---|---|
| `--source history\|clean\|auto` | prepare | quelle couche Silver utiliser |
| `--tous-statuts` | prepare | inclure les transactions non abouties |
| `--verite` | graphframes | fichier de vérité terrain |
| `--viz` | graphframes | sortie HTML du sous-graphe suspect |

### Ce qu'on doit observer
Le nombre de sommets par type et d'arêtes par relation, zéro arête orpheline,
les motifs trouvés, la liste des cas inhabituels avec leur motif, et le tableau
de confrontation à la vérité terrain.

> **Règle d'ordre** — `partie6_graph_prepare.py` doit tourner en premier : les
> deux analyses lisent les **mêmes** tables Parquet qu'il produit. C'est ce qui
> rend la comparaison honnête.

> **Règle** — GraphX n'existe qu'en Scala/Java, il n'a pas d'API Python. C'est
> la raison pour laquelle cette partie est écrite en Scala et lancée via
> `spark-shell -i`, alors que GraphFrames s'utilise depuis PySpark.

> **Règle** — GraphX exige des identifiants de sommets **numériques (`Long`)**.
> La préparation calcule donc un `vid` déterministe par rang alphabétique, que
> les deux analyses partagent : sans lui, elles ne parleraient pas des mêmes
> sommets.

> **Règle d'interprétation** — la centralité et les motifs sont des indicateurs
> de **structure**, pas des preuves de fraude. Un compte collecteur et un
> commerce populaire produisent le même signal. Les sorties sont des files
> d'examen, pas des décisions.

---

## 10. Règles générales et pièges rencontrés

Ces points ont tous été découverts **en exécutant** le projet.

| Piège | Symptôme | Règle |
|---|---|---|
| Images Bitnami retirées | `bitnami/spark:3.5: not found` | Utiliser `apache/spark` et `apache/kafka`; MinIO n'a plus d'image publique, d'où `bitnamilegacy` |
| `awaitAnyTermination` | le job ne s'arrête jamais | L'argument est en **secondes** en PySpark, pas en millisecondes |
| `countDistinct` sur un flux | `AnalysisException` au démarrage | Utiliser `approx_count_distinct` |
| Topic recréé | Spark échoue sur des offsets absents | Purger les checkpoints |
| Executors lus trop tôt | « 0 executor » alors que le cluster tourne | Attendre leur enregistrement |
| Fins de ligne CRLF | `$'\r': command not found` dans un conteneur | `.gitattributes` force LF pour `*.sh`, `*.conf`, `*.py` |
| Python 3.12+ | les workers Python plantent | PySpark 3.5 demande Python 3.8 à 3.11 |
| `spark.sql.shuffle.partitions` | 200 partitions quasi vides | Ramené à 4, soit le nombre de cœurs |

---

## 11. Arborescence et rapport

```
.
├── docker-compose.yml              # 8 services : Kafka, MinIO, Spark (1+2), Jupyter, 2 jobs d'init
├── docker/                         # images du projet (JAR S3A, Kafka, Delta, GraphFrames inclus)
├── producer/                       # générateur d'événements et référentiel commerçants
├── jobs/                           # un fichier par partie, plus common.py
├── scala/partie6_graphx.scala      # analyse GraphX (Scala)
├── scripts/                        # init, soumission, GraphX, dépôt en Bronze
│                                   (.sh pour Git Bash, .cmd pour Windows)
├── data/                           # données générées + vérité terrain
└── rapport/
    ├── rapport_emsi.tex / .pdf     # rapport complet au format EMSI (45 pages)
    ├── fiche-soutenance.md / .pdf  # déroulé de la démonstration, 10 minutes
    ├── make_figures.py             # figures générées depuis les données réelles
    ├── figures/                    # sorties PDF des figures
    └── logs/                       # journaux des exécutions réelles, partie par partie
```

Le rapport se compile avec :

```bash
python rapport/make_figures.py
```

```bash
cd rapport && latexmk -pdf rapport_emsi.tex
```

Sous Windows, les jobs se lancent avec les équivalents `.cmd`, qui fonctionnent
aussi bien dans PowerShell que dans l'invite de commandes :

```powershell
.\scripts\submit.cmd partie2_rdd_batch.py
```

| Jalon | Contenu | Date |
|---|---|---|
| Jalon 1 | Parties 1, 2 et 3 (batch) | 22/11/2026 |
| Jalon 2 | Parties 4, 5 et 6 + soutenance | 20/12/2026 |
