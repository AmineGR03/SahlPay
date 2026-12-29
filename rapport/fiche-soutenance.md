# Fiche de soutenance — SahlPay.ma

**Projet** : plateforme Big Data pour un portefeuille mobile
**Durée** : 10 minutes de démonstration, puis questions
**Terminal** : depuis `C:\Etudes\5IIR\Projets\BigData\sahlpay`

> **Deux règles qui évitent 90 % des incidents.**
>
> 1. **Toujours faire le `cd` d'abord**, dans chaque nouvelle fenêtre. Les
>    commandes `docker compose` cherchent le `docker-compose.yml` dans le
>    dossier courant.
> 2. **Une commande = une ligne.** Si vous collez une commande coupée en deux,
>    le terminal exécute la première moitié puis se plaint de la seconde.
>
> Les lanceurs `.cmd` fonctionnent aussi bien dans PowerShell que dans l'invite
> de commandes. N'enchaînez pas deux commandes avec `;` dans l'invite : ce
> n'est pas un séparateur, contrairement à PowerShell.

> **Principe de la démo.** Dix minutes, c'est court. Tout ce qui dure plus de
> 90 secondes se prépare **avant**. Pendant la soutenance, vous ne lancez que
> trois jobs, et vous parlez pendant qu'ils tournent.

---

## 1. Les liens à ouvrir

| Interface | Lien | Ce qu'on y montre |
|---|---|---|
| **Spark Master UI** | <http://localhost:8080> | 2 Workers `ALIVE`, 4 cœurs, applications |
| Spark Worker 1 | <http://localhost:8081> | exécuteurs du worker |
| Spark Worker 2 | <http://localhost:8082> | exécuteurs du worker |
| Spark UI du driver | <http://localhost:4040> | DAG et stages, **pendant un job seulement** |
| **Console MinIO** | <http://localhost:9001> | bucket `lake`, couches Bronze/Silver/Gold |
| Sous-graphe suspect | `data\graph\sous_graphe_suspect.html` | D-SHARED00 et ses 25 comptes |

Identifiants MinIO : `minioadmin` / `minioadmin`.
Kafka écoute sur `localhost:9092` et n'a pas d'interface web.

**Onglets préparés à l'avance** : 8080, 9001 (positionné sur
`lake/bronze/transactions_raw`), le fichier `data\scenarios_injectes.json` dans
un éditeur, la visualisation HTML, et un terminal plein écran police agrandie.

---

## 2. Préparation, 20 minutes avant

Démarrer Docker Desktop **d'abord** : le moteur met plusieurs minutes.

```powershell
cd C:\Etudes\5IIR\Projets\BigData\sahlpay
```

```powershell
docker compose up -d kafka minio spark-master spark-worker-1 spark-worker-2
```

```powershell
docker compose run --rm kafka-init
```

```powershell
docker compose run --rm minio-init
```

```powershell
docker exec -d sahlpay-spark-master sh -c "python3 /opt/sahlpay/producer/producer.py --mode kafka --rate 20 --bootstrap kafka:29092 --merchants /opt/sahlpay/data/merchants.json > /opt/sahlpay/data/producer-kafka.log 2>&1"
```

Remplir la couche Gold et préparer le graphe — ces deux-là sont longs, d'où
leur place ici :

```powershell
.\scripts\submit.cmd partie5_pipeline_production.py --duration 150 --trigger-ms 10000 --fenetre "2 minutes" --glissement "1 minute" --watermark "1 minute" --session "1 minute"
```

```powershell
.\scripts\submit.cmd partie6_graph_prepare.py --source history
```

**Vérification avant d'entrer** — doit répondre `2` :

```powershell
(Invoke-WebRequest http://localhost:8080 -UseBasicParsing).Content -match "Alive Workers:</strong> (\d+)" | Out-Null; $Matches[1]
```

---

## 3. Déroulé minute par minute

| Temps | Séquence | Action |
|---|---|---|
| 0:00 – 0:45 | Le problème et l'architecture | schéma, pas de commande |
| 0:45 – 1:30 | Le cluster | onglet 8080 |
| 1:30 – 3:00 | Les données et la vérité terrain | `scenarios_injectes.json` |
| 3:00 – 4:15 | Batch RDD **en direct** | Partie 2 |
| 4:15 – 5:00 | Les deux plans de jointure | `Select-String` sur le journal |
| 5:00 – 6:45 | Streaming **en direct** | Partie 4, puis MinIO |
| 6:45 – 7:45 | Dédoublonnage et Delta | Partie 5 mode historique |
| 7:45 – 9:30 | Graphes **en direct** | Partie 6 GraphFrames |
| 9:30 – 10:00 | Limites et défauts corrigés | pas de commande |

### Ce qu'on dit à chaque étape

**Le problème.** « SahlPay encaisse des paiements dans PostgreSQL. Lancer une
analyse sur cette base entrerait en concurrence avec les paiements en cours. On
construit donc une chaîne séparée, alimentée par les événements. »

**Le cluster.** « 2 Workers, 4 cœurs. C'est petit exprès : sur un cluster à
deux nœuds le shuffle traverse réellement le réseau. En `local[*]` sur 20
cœurs, je n'aurais rien pu montrer. »

**Les données.** À placer tôt, c'est le meilleur argument : « le générateur
écrit ce qu'il a fabriqué — 4 appareils partagés, 6 anneaux, 5 comptes
collecteurs. La détection ne lit jamais ce fichier ; on s'y compare à la fin. »

**Le batch.** « Le décrochement marque la frontière de stage, le `ShuffledRDD`
est la trace du `reduceByKey`. Et `reduceByKey` agrège localement avant le
shuffle : 10 paires passent sur le réseau au lieu de 15 158. »

**Les plans.** « 300 commerçants, donc sous le seuil de 10 Mo : Spark diffuse
la petite table et le gros côté n'est jamais déplacé. Je force le seuil à −1 et
le plan repasse en `SortMergeJoin` avec deux `Exchange`. »

**Le streaming.** « 20 lignes par seconde en entrée, le cluster en traite 150 :
il n'accumule pas de retard. » Puis basculer sur MinIO et rafraîchir : les
fichiers apparaissent en direct.

**La production.** « 20 298 lignes en Silver, 0 doublon — c'est
`dropDuplicates` sous watermark. Et dans l'historique Delta, la plupart des
versions écrivent 0 ligne : seule celle où une fenêtre s'est fermée en écrit
dix. »

**Les graphes.** « W-10493 est premier par degré entrant chez GraphFrames et
premier par PageRank chez GraphX. Deux API, deux langages, le même compte. »

**La conclusion.** « Un PageRank élevé ne prouve rien : un commerce populaire
et un compte collecteur donnent le même signal. Ce sont des files d'examen, pas
des décisions. » Puis : « neuf défauts corrigés en exécutant, dont deux où le
pipeline tournait parfaitement alors que la propriété démontrée était
absente. »

---

## 4. Les preuves exigées par l'énoncé

L'énoncé impose huit preuves. Voici où chacune se trouve.

### 4.1 Spark Master UI avec les deux Workers actifs

<http://localhost:8080>. Doit afficher `Alive Workers: 2` et
`Cores in use: 4 Total`. C'est le premier écran de la démonstration.

### 4.2 DAG et stages dans la Spark UI (Parties 2 et 3)

L'interface du driver vit sur <http://localhost:4040> **pendant le job
seulement**. Lancez-le avec `--hold` pour qu'elle survive :

```powershell
.\scripts\submit.cmd partie2_rdd_batch.py --hold 180
```

Pendant ces 180 secondes : onglet *Stages*, puis *DAG Visualization*. Montrez
les **deux stages** séparés par le shuffle.

### 4.3 Sortie de `explain(True)` (Partie 3)

Le plan physique avec `BroadcastHashJoin`, puis le `SortMergeJoin` obtenu en
forçant le seuil à −1. Sans relancer le job :

```powershell
Select-String -Path rapport\logs\partie3.log -Pattern "BroadcastHashJoin|SortMergeJoin"
```

### 4.4 Sink console avec plusieurs micro-batchs (Partie 4)

Les `Batch: 0`, `Batch: 1`, `Batch: 2` qui défilent dans le terminal. C'est la
preuve qu'il s'agit bien de streaming et non de batch déguisé.

### 4.5 Les trois couches du lac

```powershell
docker run --rm --network sahlpay --entrypoint sh bitnamilegacy/minio-client:latest -c "mc alias set local http://minio:9000 minioadmin minioadmin > /dev/null && mc ls --recursive local/lake/ | more"
```

La console MinIO sur <http://localhost:9001> est plus lisible pour un jury.

### 4.6 `DESCRIBE HISTORY` sur la table Delta Gold

```powershell
.\scripts\submit.cmd partie5_pipeline_production.py --mode historique --silver-check
```

### 4.7 Offsets et consumer groups — un piège utile

```powershell
docker exec -i sahlpay-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --list
```

**La sortie est vide.** Ce n'est pas une panne, et c'est précisément ce qu'il
faut expliquer : la source Kafka de Structured Streaming ne valide pas ses
offsets dans un consumer group. Montrez alors où la position se trouve
réellement :

```powershell
docker run --rm --network sahlpay --entrypoint sh bitnamilegacy/minio-client:latest -c "mc alias set local http://minio:9000 minioadmin minioadmin > /dev/null && mc cat local/lake/checkpoints/gold_kpi_city_10min/offsets/9"
```

La dernière ligne du fichier est l'offset exact par partition :

```
{"transactions":{"2":6126,"1":5777,"0":6103}}
```

À dire : « si Spark s'appuyait sur Kafka pour mémoriser sa position, il ne
pourrait plus garantir qu'elle est cohérente avec ce qui a été écrit dans le
sink après une panne. » C'est la preuve la plus technique de la démonstration.

### 4.8 Partie 6 — quatre éléments

Le modèle du graphe (3 434 sommets, 16 581 arêtes, 0 orpheline), un motif
GraphFrames, le résultat d'un algorithme GraphX, et la liste motivée des cas
suspects avec sa confrontation à la vérité terrain.

---

## 5. Partie par partie

### Partie 1 — Cluster et positionnement (~30 s)

**Ce que ça démontre.** Que le calcul est réellement distribué et que Spark
atteint le stockage objet. C'est aussi là qu'on explique qui fait quoi : le
Driver planifie, les Executors calculent, le Cluster Manager alloue les
ressources, et le SparkContext est le point d'entrée du Driver vers le cluster.

```powershell
.\scripts\submit.cmd partie1_cluster_check.py
```

Attendu :

```
Version de Spark        : 3.5.1
Master                  : spark://spark-master:7077
appName                 : sahlpay-partie1-cluster-check
defaultParallelism      : 4  (coeurs disponibles)
Executors enregistres   : 2 (hors driver), apres 2.0 s d'attente
Contenu de s3a://lake : bronze, checkpoints, gold, silver
```

### Partie 2 — Batch avec SparkCore, API RDD (~15 s)

**Ce que ça démontre.** Le même calcul métier écrit en API bas niveau. Son
intérêt n'est pas la performance mais la visibilité : c'est le seul endroit où
le lineage, les stages et le shuffle apparaissent à nu. L'API structurée les
cache derrière son optimiseur.

```powershell
.\scripts\submit.cmd partie2_rdd_batch.py
```

Attendu : `Evenements lus : 50000`, `Dont COMPLETED : 15158 (30.3%)`, le
tableau du montant par ville avec **Marrakech en tête à 642 690,32 MAD**, le
top 5 des commerçants (`M-098 : 49 paiements valides`), puis le lineage
contenant `ShuffledRDD` et `CachedPartitions: 2`.

### Partie 3 — Spark SQL et DataFrames (~45 s)

**Ce que ça démontre.** Le même résultat, mais avec un schéma explicite et un
optimiseur. Trois choses à faire ressortir : l'API DataFrame et SQL produisent
le même plan, Catalyst choisit seul la stratégie de jointure, et une UDF Python
coûte cher parce que chaque ligne traverse la frontière entre la JVM et Python.

```powershell
.\scripts\submit.cmd partie3_sql_dataframes.py
```

Attendu : les deux tableaux identiques, les bandes de montant
`micro 4206 / standard 10596 / eleve 313`, les durées **UDF Python ~0,73 s
contre `when/otherwise` ~0,30 s**, le `BroadcastHashJoin` puis le
`SortMergeJoin` lorsque le seuil est forcé à −1, et `Relecture : 15158 lignes,
12 colonnes, partitionnement par city`.

### Partie 4 — Structured Streaming (~90 s, producteur requis)

**Ce que ça démontre.** Le passage du fichier au flux. La source Kafka est vue
comme une table qui ne se termine jamais, et les transformations s'écrivent
comme en batch. Trois notions apparaissent qui n'ont pas d'équivalent en
batch : le mode de sortie, le watermark et le checkpoint.

```powershell
.\scripts\submit.cmd partie4_streaming_kafka.py --duration 60 --trigger-ms 8000
```

Attendu : cinq requêtes démarrées, des micro-batchs qui défilent, une table
`evenements_en_retard` montrant des retards de 2 à 3 minutes, et en fin de job
`20.0 lignes/s en entree` contre 100 à 260 lignes par seconde traitées. Pendant
l'exécution, rafraîchir MinIO sur `lake/bronze/transactions_raw` : les fichiers
JSON apparaissent.

### Partie 5 — Pipeline de production (~3 min, ou déjà fait avant)

**Ce que ça démontre.** Comment un flux devient un pipeline fiable :
dédoublonner sous watermark, enrichir par une jointure avec un référentiel
statique, fenêtrer de trois façons différentes, écrire dans une table
transactionnelle, et reprendre au bon offset après un arrêt.

```powershell
.\scripts\submit.cmd partie5_pipeline_production.py --duration 150 --trigger-ms 10000 --fenetre "2 minutes" --glissement "1 minute" --watermark "1 minute" --session "1 minute"
```

La vraie preuve est la relecture batch :

```powershell
.\scripts\submit.cmd partie5_pipeline_production.py --mode historique --silver-check
```

Attendu : les KPI par fenêtre et par ville, le `DESCRIBE HISTORY` où la plupart
des versions écrivent 0 ligne et une seule en écrit 10, puis :

```
Lignes en Silver        : 20298
Couples (tx_id, status) : 20298
Doublons restants       : 0 (attendu : 0)
```

Les fenêtres courtes servent à voir un résultat en trois minutes. En 10 min /
10 min — les valeurs par défaut de l'énoncé — rien n'est écrit avant une
vingtaine de minutes, parce qu'en mode `append` une fenêtre n'est posée qu'une
fois fermée par le watermark. Le dire au jury est un bon point.

### Partie 6 — Analyse de graphes (~4 min au total)

**Ce que ça démontre.** Un changement de regard : on ne demande plus « combien
par ville » mais « qui est relié à qui ». C'est la seule structure qui fasse
apparaître un appareil partagé par vingt-cinq comptes ou un cycle de
transferts. L'analyse est menée deux fois, avec deux API différentes, sur
exactement les mêmes tables — c'est ce qui rend la comparaison honnête.

```powershell
.\scripts\submit.cmd partie6_graph_prepare.py --source history
```

Attendu : `3434` sommets (2 000 comptes, 1 134 appareils, 300 commerçants),
`16581` arêtes, `Aretes orphelines : 0`, `Boucles src = dst : 0`.

```powershell
.\scripts\submit.cmd partie6_graphframes.py
```

Attendu : `2336` paires de comptes partageant un appareil, `12` cycles de
longueur 3, `23944` chaînes, puis `Cas retenus : 15` et le tableau de
confrontation :

```
Type                    Injectes  Detectes  Retrouves  Faux positifs
appareil_partage               4         4          4              0
compte_collecteur              5         5          5              0
transfert_circulaire           6         6          6              0
```

```powershell
.\scripts\run-graphx.cmd
```

Attendu : `numVertices : 3434`, `numEdges : 16581`, `connectedComponents` en
~2,2 s, `pageRank` en ~7,2 s, `1449` composantes dont une de `1986` sommets, et
`W-10493` en tête du PageRank avec 29,35.

```powershell
.\scripts\submit.cmd partie6_compare.py
```

Attendu, et c'est la phrase de clôture : **`Sommets avec un ecart : 0`**.

---

## 6. Ce qui vous distingue, et ce qu'il ne faut pas montrer

| À montrer absolument | Pourquoi ça compte |
|---|---|
| `data\scenarios_injectes.json` | La vérité terrain. Sans elle, « j'ai trouvé 15 cas » est invérifiable |
| Le tableau **4/4, 5/5, 6/6, 0 faux positif** | Le résultat de la confrontation |
| `Sommets avec un ecart : 0` | Deux API, deux langages, le même graphe |
| Les 5 premiers PageRank | Quatre des cinq collecteurs injectés en tête d'un algorithme qui ne sait rien d'eux |
| `data\graph\sous_graphe_suspect.html` | Le seul visuel de la démonstration |
| `Doublons restants : 0` | Le dédoublonnage sous watermark |

**À éviter.** Ne faites défiler ni le code ligne à ligne, ni les journaux bruts
sans commentaire : dix minutes passent vite. Ne lancez pas la Partie 5 en
direct, trois minutes de silence tuent une soutenance — préparez-la avant et ne
montrez que la relecture batch.

Et n'annoncez jamais « ça détecte la fraude ». Dites « ça signale des
structures à examiner ». Si un membre du jury vous pousse sur ce point et que
vous avez déjà posé la limite vous-même, vous avez gagné l'échange.

---

## 7. Pièges et parades

| Risque | Signe | Parade |
|---|---|---|
| Docker pas démarré | tout échoue | le lancer 30 min avant |
| Mauvais dossier | `no configuration file provided` | refaire le `cd` |
| Invite au lieu de PowerShell | un `.ps1` s'ouvre dans un éditeur | utiliser les lanceurs `.cmd` |
| Producteur arrêté | la Partie 4 n'affiche aucune ligne | relancer la commande `docker exec -d` |
| Topic recréé le matin même | Spark échoue sur des offsets absents | purger `lake/checkpoints/` |
| Un job en direct échoue | — | montrer le journal dans `rapport\logs\` |

Replier sur une exécution passée :

```powershell
Select-String -Path rapport\logs\partie6-graphframes.log -Pattern "Injectes|appareil_partage|compte_collecteur|transfert_circulaire" | Select-Object -First 6
```

---

## 8. Questions probables

**Pourquoi deux bibliothèques de graphes ?**
GraphX n'a pas d'API Python ni de recherche de motifs ; GraphFrames n'a pas
Pregel. `find()` d'un côté, `connectedComponents` et `pageRank` de l'autre.

**Pourquoi aucune UDF dans le pipeline ?**
Mesuré : un facteur 2,4 sur 15 000 lignes. Le coût n'est pas le calcul mais la
sérialisation entre la JVM et Python, ligne à ligne.

**Comment garantissez-vous l'exactly-once ?**
Trois conditions conjointes : source rejouable, checkpoint écrit avant le
batch, sink idempotent ou transactionnel. Un sink console n'en offre aucune.

**Pourquoi le watermark à 10 minutes ?**
Mesuré sur le jeu : 688 événements sur 50 000 dépassent 10 minutes de retard.
Le porter à 20 minutes les rattraperait et doublerait l'état conservé.

**Vos seuils sont-ils arbitraires ?**
Non. La distribution montre un vide entre 6 et 24 comptes par appareil. À 5,
dix-huit faux positifs ; à 8, aucun.

**Est-ce que ça marcherait sur des données réelles ?**
Non en l'état, et le dire : les seuils sont calibrés sur un jeu dont nous
connaissons la fabrication. C'est la réponse qui inspire le plus confiance.

---

## 9. État de la plateforme à la remise de cette fiche

Le cluster est **démarré** — Kafka, MinIO, Spark Master et les deux Workers.
Le producteur Kafka est **arrêté** : les offsets du topic sont figés à
15 070 / 14 341 / 15 286, soit environ 44 700 messages déjà publiés. Le lac
contient les couches Bronze, Silver, Gold et les tables du graphe.

Pour une répétition complète à blanc, repartir de zéro :

```powershell
docker compose down
```

puis reprendre à la section 2.
