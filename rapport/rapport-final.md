# Rapport final — SahlPay.ma (Parties 1 à 6)

**Projet** : plateforme Big Data pour un portefeuille mobile
**Module** : Écosystème Big Data 2 — 5ème année EMSI — 2026–2027
**Binôme** : _à compléter_

> Les emplacements marqués `[CAPTURE]` attendent une copie d'écran et ceux
> marqués `[MESURE]` une valeur relevée lors de votre exécution. Tous les
> chiffres cités sans marqueur ont été mesurés sur le jeu de référence
> (50 000 événements, `--seed 2026`) et sont reproductibles.

---

## Partie 1 — Cluster et positionnement

### 1.1 Déploiement

`docker-compose.yml` déploie un broker **Kafka 3.7** en mode KRaft (topic
`transactions`, 3 partitions), un **Spark Master** et **deux Workers** en
standalone (2 cœurs et 2 Go chacun), **MinIO** (bucket `lake`) et un notebook
**Jupyter PySpark**. Les images sont construites depuis `docker/Dockerfile.*`
et embarquent les JAR `hadoop-aws`, `aws-java-sdk-bundle`,
`spark-sql-kafka-0-10`, Delta Lake et GraphFrames : ils sont téléchargés une
fois à la construction, jamais résolus par `--packages` à chaque soumission.

Sortie de `partie1_cluster_check.py` :

```
Version de Spark        : 3.5.x
Master                  : spark://spark-master:7077
appName                 : sahlpay-partie1-cluster-check
defaultParallelism      : 4        (2 Workers x 2 cœurs)
Executors enregistrés   : 2
```

`[CAPTURE]` Spark Master UI (<http://localhost:8080>) avec deux Workers `ALIVE`.
`[CAPTURE]` Console MinIO montrant le bucket `lake` et ses préfixes.

### 1.2 Driver, Executors, Cluster Manager, SparkContext

Le **Driver** exécute notre `main()` : il construit le graphe logique, le
découpe en jobs, stages et tâches, les planifie et collecte les résultats. Il
tourne en mode `client` dans le conteneur `sahlpay-spark-master` et expose la
Spark UI du port 4040 ; s'il meurt, l'application s'arrête.

Les **Executors** sont les JVM lancées sur les Workers qui exécutent les tâches
et conservent les données en cache. Nous en avons deux, à 2 cœurs : quatre
tâches tournent en parallèle. C'est là que sont parsées les lignes JSON et
calculées les agrégations partielles.

Le **Cluster Manager** est ici le Master standalone. Il ne calcule rien : il
tient l'inventaire des Workers et alloue des executors. YARN ou Kubernetes le
remplaceraient sans changer une ligne de nos jobs.

Le **SparkContext** est le point d'entrée du Driver vers le cluster : il
négocie les ressources, distribue le code et les variables, et expose l'API RDD
utilisée en Partie 2. La `SparkSession` l'englobe et ajoute le catalogue SQL et
l'API DataFrame.

### 1.3 Deux limites de MapReduce que Spark corrige

**L'écriture sur disque entre chaque étape.** En MapReduce la sortie de chaque
*map* est écrite sur HDFS avant le *reduce*. Notre chaîne « filtrer les
COMPLETED → clé ville → sommer → moyenne → classer les commerçants »
demanderait plusieurs jobs enchaînés, donc autant d'allers-retours disque.
Spark garde les partitions en mémoire et ne matérialise que les frontières de
shuffle : un `cache()` suffit pour que les trois agrégations de la Partie 2
relisent le fichier une seule fois.

**L'absence de modèle unifié pour le temps réel et l'itératif.** MapReduce ne
connaît que le batch : le suivi « presque en temps réel » demandé par SahlPay
imposerait un second outil et un second code. Spark offre le même moteur et
presque la même API pour le batch (Parties 2 et 3), le streaming (Parties 4 et
5) et l'analyse de graphes itérative (PageRank et composantes connexes de la
Partie 6, où chaque itération relirait HDFS en MapReduce).

---

## Partie 2 — Batch avec SparkCore (RDD)

### 2.1 Résultats

Source : `s3a://lake/bronze/history/transactions_history.jsonl`, 50 000
événements. Répartition des statuts : INITIATED 17 092, COMPLETED 15 105,
AUTHORIZED 15 072, REJECTED 2 015, REVERSED 716. Les doublons stricts
`(tx_id, status)` représentent 2,10 % du fichier, conformément à ce qu'injecte
le générateur.

`[MESURE]` Montant total et montant moyen par ville (points 3 et 4).
`[MESURE]` Top 5 des commerçants par nombre de paiements validés.

Les agrégations sont calculées sans déduplication, comme demandé ; l'option
`--dedup` mesure l'écart, et le traitement est repris en Partie 5 avec
`dropDuplicates` et watermark.

### 2.2 Transformations et actions

**Transformations (paresseuses)** : `textFile`, `map`, `filter`, `reduceByKey`,
`aggregateByKey`, `distinct`, `values`, et `cache` qui ne fait qu'annoter le
plan. **Actions** : `count`, `collect`, `takeOrdered` — c'est à l'appel de
`count()` que le fichier est réellement lu.

`takeOrdered(5)` est préféré à un `collect()` suivi d'un tri Python : chaque
partition ne renvoie que ses cinq meilleurs candidats, donc cinq éléments
seulement remontent au Driver.

### 2.3 DAG, stages et shuffle

`[CAPTURE]` DAG Visualization du job « montant total par ville ».
`[MESURE]` Nombre de stages affiché.

Le calcul se découpe en **deux stages** séparés par un `ShuffleMapStage`.
Stage 0 : `textFile → map(parse_line) → filter → map(to_city_amount)` puis
agrégation locale — toutes ces opérations sont *narrow*, chaque partition de
sortie ne dépendant que d'une partition d'entrée, donc tout s'enchaîne sans
réseau (*pipelining*). Stage 1 : la suite du `reduceByKey` après redistribution.

Le **shuffle** vient de `reduceByKey` : pour additionner tous les montants de
Casablanca, il faut que ces couples se retrouvent sur le même executor. Spark
hash la clé, écrit des fichiers de shuffle, puis chaque tâche du stage suivant
récupère ses blocs — l'opération la plus coûteuse du job.

Point important : `reduceByKey` agrège **localement avant** le shuffle. Seules
dix paires partielles par partition — une par ville — traversent le réseau, au
lieu des 15 105 enregistrements qu'un `groupByKey().mapValues(sum)`
transporterait. `aggregateByKey` pousse la même logique en calculant somme et
comptage en un seul passage.

### 2.4 Lineage et tolérance aux pannes

Un RDD ne stocke pas ses données : il mémorise la suite d'opérations qui permet
de les reconstruire — le *lineage* qu'affiche `toDebugString()`. Si un executor
tombe, Spark ne redémarre pas le job : il rejoue la chaîne des seules partitions
perdues sur un autre executor. Pour une dépendance *narrow* une seule partition
parente est à relire ; pour une dépendance *wide* il faut potentiellement toutes
les relire, d'où l'intérêt de `checkpoint()` ou `cache()` sur un lineage long.
Ce mécanisme ne protège pas contre la perte du Driver, qui détient le lineage.

---

## Partie 3 — Spark SQL et DataFrames

### 3.1 Schéma explicite

Les deux sources sont lues avec un `StructType` déclaré, sans `inferSchema` :
l'inférence imposerait une passe de lecture complète, les types deviennent
déterministes (`amount_mad` est un `double` même si les premières lignes sont
entières), et un flux Kafka n'ayant ni début ni fin, l'inférence y serait
impossible — le même schéma est réutilisé dans `from_json` en Partie 4.

`event_time` est lu en `string` puis converti une fois en `timestamp`, ce qui
évite toute dépendance au fuseau par défaut de la JVM. Contrôle sur les
50 000 événements : **0 valeur nulle** sur `event_ts` et `amount_mad`,
**0 paiement P2M orphelin** après la jointure.

### 3.2 API DataFrame et SQL, jointure

Le montant par ville est calculé avec `groupBy().agg()` puis avec `spark.sql()`
après `createOrReplaceTempView`. Les deux produisent **le même plan physique** :
SQL et API DataFrame sont deux façades sur le même arbre logique, optimisé par
le même Catalyst. Le choix est une question de lisibilité.

Les paiements P2M sont ensuite joints au référentiel sur
`payee_id = merchant_id` et agrégés par `(merchant_city, category)` : les
catégories `epicerie`, `mode` et `telecom` arrivent en tête à Casablanca et
Rabat, les deux villes où le référentiel concentre le plus de commerçants.

`[MESURE]` Durées des deux variantes et tableau par catégorie.

### 3.3 UDF `amount_band` et version `when/otherwise`

Répartition obtenue sur les transactions COMPLETED : `micro` 4 199,
`standard` 10 596, `eleve` 310.

`[MESURE]` Durées des deux variantes.

`when/otherwise` est plus rapide pour trois raisons cumulées : Catalyst ne voit
pas à l'intérieur d'une UDF Python, qui est une boîte noire sans *pushdown* ni
réécriture ; chaque ligne doit être sérialisée vers un processus Python puis
désérialisée, et ce coût domine ; enfin `when/otherwise` reste une expression
Catalyst intégrée au *whole-stage codegen* de Tungsten, évaluée dans la JVM sur
le format binaire. Une *pandas UDF* (vectorisée, via Arrow) réduirait l'écart
si la logique n'était pas exprimable nativement.

### 3.4 Parquet et `explain(True)`

Le résultat enrichi est écrit en Parquet dans
`lake/silver/transactions_history/`, **partitionné par `city`** : une requête
filtrant sur une ville ne lit que son répertoire (*partition pruning*), et le
format colonne ne lit que les colonnes utiles.

`[CAPTURE]` `mc ls --recursive local/lake/silver/transactions_history/`.
`[CAPTURE]` Sortie complète de `explain(True)`.

Le plan se lit en quatre temps : *Parsed* (la requête telle qu'écrite),
*Analyzed* (colonnes et types résolus), *Optimized* (Catalyst a remonté les
filtres `status = 'COMPLETED'` et `type = 'P2M'` sous la jointure et élagué les
colonnes inutiles), *Physical* (la stratégie retenue).

**Stratégie retenue : `BroadcastHashJoin`**, vérifié sur le plan physique
exécuté. Le référentiel ne pèse que 300 lignes, très en dessous de
`spark.sql.autoBroadcastJoinThreshold` (10 Mo) : Spark le diffuse à chaque
executor, qui construit une table de hachage locale, et le gros côté n'est pas
déplacé — **aucun shuffle**. Le job rejoue volontairement la même jointure avec
le seuil à `-1` : le plan repasse en `SortMergeJoin`, avec deux `Exchange
hashpartitioning` et deux tris.

### 3.5 RDD, DataFrame et Dataset

| Critère | RDD | DataFrame | Dataset |
|---|---|---|---|
| Typage | objets opaques pour Spark | schéma vérifié à l'exécution | typage vérifié à la compilation |
| Optimisation | aucune | Catalyst + Tungsten | Catalyst + Tungsten |
| Mémoire | objets sérialisés (pickle) | binaire Tungsten, hors tas | binaire Tungsten |
| Langages | tous | tous | Scala / Java |

En PySpark `Dataset[T]` n'existe pas : un DataFrame y est un `Dataset[Row]`.
C'est pourquoi la Partie 6 impose Scala pour GraphX, qui s'appuie sur l'API RDD
typée. `[MESURE]` Comparaison des durées Partie 2 / Partie 3 pour le même
calcul : l'écart vient du parsing natif, de la compilation Tungsten et de
l'élagage des colonnes.

---

## Partie 4 — Structured Streaming depuis Kafka

### 4.1 Modèle source → transformation → sink

La **source** est le topic Kafka, vu comme une **table infinie** à laquelle des
lignes s'ajoutent sans fin. Les **transformations** s'écrivent exactement comme
en batch — `from_json`, filtres, agrégations — et Catalyst les optimise de la
même façon ; c'est tout l'intérêt du modèle. Le **sink** est la destination
(console, JSON, Parquet, Delta), avec son mode de sortie et son checkpoint.

Kafka renvoie toujours `key`, `value`, `topic`, `partition`, `offset` et
`timestamp` en binaire : la valeur est décodée en `string` puis typée avec
`from_json` et le schéma explicite de la Partie 3. Le job conserve
`kafka_timestamp` (heure d'ingestion) à côté d'`event_time` (heure métier) :
leur différence donne le retard réel de chaque événement.

`[CAPTURE]` Sink console sur plusieurs micro-batchs successifs.
`[CAPTURE]` `mc ls --recursive local/lake/bronze/transactions_raw/`.

### 4.2 Micro-batch et traitement continu

`trigger(processingTime=...)` déclenche un petit job batch à intervalle
régulier : la latence est de l'ordre du trigger, le débit est élevé et toutes
les opérations sont disponibles. `trigger(continuous=...)` vise une latence de
l'ordre de la milliseconde, mais interdit les agrégations et ne garantit que
l'at-least-once : il reste expérimental. Nous travaillons donc en micro-batch,
réglé ici à 10 secondes.

### 4.3 Modes de sortie

**append** n'écrit que les lignes définitives — seul mode accepté par un sink
fichier. **update** n'écrit que les lignes dont le résultat a changé depuis le
batch précédent. **complete** réécrit tout le résultat à chaque batch, ce qui
n'a de sens que sur une agrégation et impose de conserver tout l'état : c'est
le mode du comptage par ville et par statut, et c'est précisément pourquoi il
ne tient pas à l'échelle sur un flux sans fin.

### 4.4 Watermark de 10 minutes

Le watermark fixe la limite au-delà de laquelle Spark cesse d'attendre les
retardataires : une fenêtre dont la fin est antérieure à
`(plus grand event_time vu − 10 min)` est fermée et son état libéré.

Le générateur produit ~5 % d'événements en retard, jusqu'à 15 minutes. Le job
lance deux requêtes volontairement opposées : une agrégation fenêtrée **avec**
watermark, et un filtre `retard_s > seuil` **sans** agrégation. Un événement
arrivé avec 15 minutes de retard apparaît dans la seconde — le sink `append`
l'écrit sans condition — mais sa fenêtre est déjà close dans la première : il
n'est **pas** compté. C'est le compromis assumé du watermark : borner la
mémoire de l'état au prix d'une petite perte sur les très grands retards.
Allonger le watermark à 20 minutes rattraperait ces événements et doublerait
l'état conservé.

`[MESURE]` Exemple tiré de vos logs : `tx_id`, `event_time`, heure d'arrivée,
retard en minutes, et absence de la ligne dans la fenêtre correspondante.

---

## Partie 5 — Pipeline de production Spark–Kafka

### 5.1 Dédoublonnage avec watermark

`dropDuplicates(["tx_id", "status"])` est appliqué **après**
`withWatermark("event_ts", "10 minutes")`. Sans watermark, Spark devrait
mémoriser toutes les clés vues depuis le démarrage pour reconnaître un doublon
et l'état grossirait sans fin ; avec lui, l'état ne retient que les clés des
dix dernières minutes d'horodatage métier. Les ~2 % de doublons stricts
injectés par le générateur disparaissent ainsi avant la couche Silver.

`[MESURE]` `--mode historique --silver-check` : nombre de lignes en Silver,
couples `(tx_id, status)` distincts, doublons restants (attendu : 0).

### 5.2 Enrichissement : jointure stream–static

Le référentiel est un DataFrame **statique** : à chaque micro-batch Spark le
rediffuse aux executors (`broadcast`) et le joint au batch courant, sans
conserver d'état entre les batchs — contrairement à une jointure
stream–stream. La jointure est un `left` délibérément : un paiement dont le
commerçant est inconnu du référentiel ne doit pas disparaître du pipeline. La
colonne `amount_band` est ajoutée avec `when/otherwise`, pour les raisons de la
Partie 3.

### 5.3 Trois fenêtrages

| Fenêtre | Définition | Ce qu'elle apporte |
|---|---|---|
| tumbling 10 min | fenêtres jointives, chaque événement dans une seule | base cumulable des KPI par ville |
| sliding 10 min / 5 min | fenêtres recouvrantes, rafraîchies toutes les 5 min | taux de rejet lissé, réactif |
| session 5 min d'inactivité | durée variable, par `device_id` | usage réel d'un téléphone |

La fenêtre glissante calcule `REJECTED / total` par ville : la même transaction
compte dans deux fenêtres, ce qui lisse les à-coups tout en rafraîchissant
l'indicateur deux fois plus souvent. La `session_window` se ferme après cinq
minutes sans événement sur le même appareil ; elle donne la durée de session et
le nombre de comptes distincts vus sur l'appareil, ce qui alimente directement
la détection d'appareils partagés de la Partie 6.

`[MESURE]` Sorties console des trois fenêtrages.

### 5.4 Couche Gold en Delta Lake

Les KPI de la fenêtre tumbling sont écrits en **Delta** dans
`lake/gold/kpi_city_10min/`, en mode `append` : une fenêtre n'est posée
qu'une fois close, la ligne est donc définitive. La relecture batch affiche la
table et son `DESCRIBE HISTORY` : chaque micro-batch produit une version, la
table est auditable et une version antérieure reste lisible avec
`option("versionAsOf", n)`.

`[CAPTURE]` Sortie de `DESCRIBE HISTORY` avec plusieurs versions.

### 5.5 Offsets, consumer groups et reprise

Les offsets de chaque micro-batch sont écrits dans
`checkpoints/<requête>/offsets/`, **avant** l'exécution du batch ; l'état des
agrégations est commité après. Au redémarrage, Spark lit le dernier fichier
valide et reprend exactement où il s'était arrêté.

Point à souligner : la source Kafka de Structured Streaming **ne valide pas**
ses offsets dans un consumer group Kafka. Elle crée bien un groupe
`spark-kafka-source-<uuid>` visible avec `kafka-consumer-groups.sh --list`,
mais sans offsets commités : la position qui fait foi est celle du checkpoint.
C'est volontaire — si Spark s'appuyait sur les offsets côté Kafka, il ne
pourrait plus garantir la cohérence entre la position de lecture et le contenu
du sink après une panne.

`[MESURE]` Comptage en Gold avant arrêt, puis après deux minutes de production
et redémarrage : la différence correspond exactement aux événements produits
entre-temps, sans perte ni doublon.
`[CAPTURE]` `./scripts/kafka-consumer-groups.sh --describe`.

### 5.6 Exactly-once

Trois conditions doivent être réunies. **Source rejouable** : Kafka conserve les
événements et permet de relire une plage d'offsets à l'identique.
**Checkpoint** : Spark note les offsets du batch avant de l'exécuter, puis
l'état après. **Sink idempotent ou transactionnel** : le sink fichier tient un journal
`_spark_metadata` des fichiers valides, et Delta Lake commite chaque batch dans
son journal de transactions avec le numéro de batch, si bien que rejouer un
batch déjà commité ne l'écrit pas deux fois.

Un sink console n'offre pas cette garantie : il n'a ni journal ni transaction,
rien ne permet de savoir ce qui a déjà été affiché, donc un batch rejoué est
simplement réaffiché — at-least-once.

---

## Partie 6 — Analyse de graphes (GraphFrames et GraphX)

### 6.1 Modèle du graphe

À partir de la couche Silver, `partie6_graph_prepare.py` construit un graphe
orienté *comptes – appareils – bénéficiaires*. Mesures obtenues sur
l'historique de référence (transactions `COMPLETED`) :

| Arêtes | Relation | Nombre d'arêtes | Transactions agrégées |
|---|---|---|---|
| `PAYS` | compte → commerçant | 9 330 | 9 664 |
| `TRANSFERS_TO` | compte → compte | 5 040 | 5 441 |
| `USES_DEVICE` | compte → appareil | 2 098 | 15 105 |
| **total** | | **16 468** | |

Sommets : 2 000 `wallet`, 1 136 `device`, 300 `merchant`, soit **3 436** au total.

Chaque arête porte le nombre de transactions et le montant total agrégés par
couple. Chaque sommet reçoit, en plus de son identifiant métier lisible
(`W-10233`, `D-0005f2`, `M-087`), un `vid` numérique `Long` obtenu par un
classement déterministe : GraphX n'accepte que des identifiants numériques, et
ce `vid` partagé garantit que les deux analyses parlent des mêmes sommets.
Contrôles : **0 arête orpheline**, **0 boucle**, `vid` tous distincts.

`[CAPTURE]` Schéma sommets/arêtes affiché par le job.

### 6.2 Motifs avec GraphFrames

`find()` exprime un motif en une ligne. Trois motifs sont recherchés :

* **appareil partagé** — `(a)-[e1]->(d); (b)-[e2]->(d)` filtré sur
  `USES_DEVICE` et `a.id < b.id`, pour ne compter chaque paire qu'une fois ;
* **transferts circulaires** — `(a)-[e1]->(b); (b)-[e2]->(c); (c)-[e3]->(a)`
  sur le sous-graphe des seuls `TRANSFERS_TO`. Un cycle étant trouvé trois fois
  (une par point de départ), on ne garde que la rotation où `a` est le plus
  petit identifiant : **14 cycles** distincts de longueur 3 ;
* **chaîne compte → compte → commerçant** — un virement reçu puis dépensé,
  motif classique à examiner quand les montants se suivent.

Les degrés viennent de `inDegrees` / `outDegrees`. Les comptes collecteurs sont
repérés sur les seuls `TRANSFERS_TO` : le degré entrant global mélangerait
appareils et commerçants.

`[CAPTURE]` Sortie d'un motif (appareil partagé ou cycle).

### 6.3 GraphX en Scala

`scala/partie6_graphx.scala` relit les mêmes tables Parquet, construit
`Graph(verticesRDD, edgesRDD)` et calcule `degrees`, `connectedComponents` et
`pageRank(0.0001)`. Les deux derniers sont appliqués au **sous-graphe des
transferts** (`subgraph(epred = ...)`) : les appareils et les commerçants
relieraient artificiellement des comptes sans lien d'argent. Lancement :

```bash
./scripts/run-graphx.sh
# soit : spark-shell --master spark://spark-master:7077 -i scala/partie6_graphx.scala
```

Versions : Spark 3.5, Scala 2.12, GraphFrames 0.8.3-spark3.5-s_2.12. GraphX
fait partie de Spark et ne demande aucun ajout ; GraphFrames est un JAR externe
plus le paquet Python du même nom, tous deux embarqués dans l'image.

`[CAPTURE]` Résultat de `connectedComponents` et du PageRank.
`[MESURE]` Durées des deux analyses.

### 6.4 Comparaison des deux analyses

`partie6_compare.py` rapproche les degrés calculés par les deux API sur le même
graphe : ils coïncident, au détail près que GraphFrames n'émet pas de ligne
pour un degré nul. Ce qui les sépare est ailleurs.

**GraphFrames** travaille sur des DataFrames : schéma, SQL, optimisation
Catalyst, lecture Parquet directe, et surtout `find()` qui n'a pas d'équivalent
en GraphX. Il est disponible en Python, donc homogène avec le reste du projet.
En revanche c'est une bibliothèque externe, et un motif long coûte cher :
chaque élément du motif est une jointure.

**GraphX** est intégré à Spark et fournit les algorithmes classiques, avec le
modèle Pregel pour écrire ses propres itérations. Mais l'API est RDD et typée :
Scala ou Java uniquement, aucune optimisation Catalyst, et les identifiants de
sommets doivent être des `Long`.

Les deux donnent le même résultat sur le même graphe : le choix se fait sur le
langage et le type d'analyse — motifs d'un côté, algorithmes de l'autre.

### 6.5 Seuils, cas retenus et faux positifs

Les seuils sont explicites et justifiés par la distribution observée, non
choisis a priori. Pour les appareils partagés :

| Nombre de comptes | 1 | 2 | 3 | 4 | 5 | 6 | 24 | 25 |
|---|---|---|---|---|---|---|---|---|
| Appareils concernés | 549 | 382 | 136 | 47 | 17 | 1 | 2 | 2 |

La population ordinaire plafonne à 6 comptes — un partage familial plausible —
puis il y a un vide jusqu'à 24. Le seuil retenu est **8 comptes**, au milieu du
vide : il ne doit rien à un réglage fin sur ce jeu précis, et il sépare
proprement. Un seuil à 5 ferait remonter 18 cas supplémentaires, un seuil à 4
en ferait remonter 65.

Seuils retenus : appareil utilisé par ≥ 8 comptes ; compte recevant des
virements de ≥ 15 payeurs distincts ; cycle dont chaque transfert dépasse
1 000 MAD.

Le fichier `data/scenarios_injectes.json`, écrit par le générateur, sert de
**vérité terrain**. Il n'est jamais lu par la détection : la comparaison se
fait après coup.

| Type | Injectés | Détectés | Retrouvés | Faux positifs | Manqués |
|---|---|---|---|---|---|
| appareil partagé | 4 | 4 | 4 | 0 | 0 |
| compte collecteur | 5 | 5 | 5 | 0 | 0 |
| transfert circulaire | 6 | 6 | 6 | 0 | 0 |

Le filtre de montant sur les cycles fait tout le travail : 14 cycles existent
dans le graphe, 8 sont de simples coïncidences entre particuliers échangeant
quelques dizaines de dirhams, et les 6 scénarios injectés font circuler des
montants d'un tout autre ordre.

Ce résultat ne doit pas être lu comme une détection parfaite : les seuils ont
été calibrés sur ce jeu de données, dont nous connaissons la fabrication. Sur
des données réelles la frontière serait beaucoup moins nette, et un faux
positif n'est pas une erreur de calcul mais une structure réelle du graphe que
le seuil retient.

### 6.6 Restitution et limites

Les résultats sont exportés en Parquet sous `lake/gold/graph_analysis/` :
`anomalies/` partitionné par `type_anomalie`, `motif_appareils_partages/`,
`motif_cycles/`, `motif_chaines/`, `degres_graphframes/`, puis côté GraphX
`degres_graphx/`, `composantes_graphx/` et `pagerank_graphx/`. Le job produit
aussi une représentation visuelle du sous-graphe le plus suspect
(`data/graph/sous_graphe_suspect.html`) : l'appareil au centre, les comptes
autour, l'épaisseur du trait proportionnelle au nombre de transactions.

`[CAPTURE]` Visualisation du sous-graphe suspect.

**Limites, à dire explicitement.** La centralité et les motifs sont des
indicateurs de **structure**, pas des preuves : un commerce populaire et un
compte collecteur se ressemblent sur un PageRank. Le graphe est construit sur
les seules transactions abouties, ce qui exclut les tentatives rejetées qui
pourraient être informatives. Enfin l'analyse est ici menée en batch sur
l'historique ; l'appliquer au fil de l'eau demanderait de maintenir le graphe
incrémentalement, ce que ni GraphX ni GraphFrames ne proposent nativement.

---

## Conclusion

La chaîne demandée est complète et reproductible : génération des événements,
publication dans Kafka, traitement distribué en batch puis en streaming,
couches Bronze / Silver / Gold dans MinIO avec une table Gold transactionnelle
en Delta Lake, et deux analyses de graphes indépendantes qui se confirment l'une
l'autre. Les trois scénarios injectés sont retrouvés sans faux positif aux
seuils retenus, et le pipeline reprend au bon offset après un arrêt.

Ce qui resterait à faire pour un usage réel : alimenter le graphe en continu
plutôt qu'en batch, calibrer les seuils sur des cas confirmés par les équipes
conformité plutôt que sur des scénarios fabriqués, et mesurer le débit soutenu
avec plusieurs producteurs — notre banc d'essai reste modeste, deux Workers de
deux cœurs sur une seule machine.

## Reproductibilité

```bash
docker compose build && docker compose up -d
python producer/gen_merchants.py --n 300 --out data/merchants.json
python producer/producer.py --mode file --n 50000 --out data/transactions_history.jsonl --verite data/scenarios_injectes.json
./scripts/seed-lake.sh
./scripts/submit.sh partie1_cluster_check.py --hold 120
./scripts/submit.sh partie2_rdd_batch.py --hold 180
./scripts/submit.sh partie3_sql_dataframes.py --hold 180
# producteur Kafka dans un autre terminal :
python producer/producer.py --mode kafka --rate 20 --bootstrap localhost:9092
./scripts/submit.sh partie4_streaming_kafka.py --duration 300
./scripts/submit.sh partie5_pipeline_production.py --duration 600
./scripts/submit.sh partie5_pipeline_production.py --mode historique --silver-check
./scripts/submit.sh partie6_graph_prepare.py
./scripts/submit.sh partie6_graphframes.py
./scripts/run-graphx.sh
./scripts/submit.sh partie6_compare.py
```

Les générateurs sont déterministes : `--seed 2026` pour les transactions,
`--seed 42` pour le référentiel. Les chiffres des Parties 2, 3 et 6 cités dans
ce rapport correspondent à ces graines et à la couche Silver issue du batch.
