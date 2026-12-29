# Fiche de présentation — SahlPay.ma

**Le but de chaque partie, ce qu'elle démontre, et les questions auxquelles
il faut savoir répondre.**

Cette fiche est faite pour ne pas être surpris. Pour chaque partie : à quoi
elle sert, ce qu'on a réellement fait, la capture qui le prouve, et les
questions que le jury peut poser avec leur réponse.

---

## Le projet en une page

SahlPay.ma est un portefeuille mobile fictif : paiement chez un commerçant par
code QR, transfert d'argent entre particuliers. L'application repose sur une
API Spring Boot et une base PostgreSQL.

**Le problème.** Analyser les paiements directement sur cette base entrerait en
concurrence avec les paiements en cours. Un rapport analytique lancé en pleine
journée ralentirait le service.

**La réponse.** Construire une chaîne analytique **séparée**, alimentée par les
événements du système de paiement, qui porte toute la charge d'analyse :

```
SahlPay (API / PostgreSQL) → Kafka → Spark → GraphX / GraphFrames → Parquet / Tableau de bord
```

**Les six parties** suivent cette chaîne : on déploie le cluster (1), on
traite un historique en batch de deux façons (2 et 3), on passe au temps réel
(4), on en fait un pipeline fiable (5), puis on change de regard avec une
analyse de graphes (6).

**Le fil conducteur, à dire d'emblée** : ne rien affirmer qui n'ait été mesuré.
Chaque chiffre de ce projet vient d'une exécution réelle, et les journaux sont
versionnés dans le dépôt.

---

## Partie 1 — Cluster et positionnement

### Le but
Déployer l'environnement et comprendre **qui fait quoi** dans Spark. Sans cette
partie, tout le reste est une boîte noire.

### Ce qu'on a fait
Huit services dans un seul `docker-compose.yml` : Kafka en mode KRaft avec
3 partitions, un Spark Master et **deux Workers**, MinIO comme stockage objet,
Jupyter, et deux jobs éphémères qui créent le topic et le bucket.

### Les quatre rôles à savoir expliquer

| Composant | Ce qu'il fait |
|---|---|
| **Driver** | exécute notre `main()`, découpe le travail en jobs, stages et tâches, planifie et collecte les résultats |
| **Executors** | les JVM sur les Workers qui exécutent réellement les tâches et gardent le cache |
| **Cluster Manager** | ici le Master standalone ; il ne calcule rien, il alloue les ressources |
| **SparkContext** | le point d'entrée du Driver vers le cluster ; la `SparkSession` l'englobe et ajoute SQL et DataFrame |

### Les deux limites de MapReduce que Spark corrige
**L'écriture disque entre chaque étape** — MapReduce écrit sur HDFS entre
chaque map et chaque reduce ; notre chaîne demanderait plusieurs jobs
enchaînés. Spark garde les partitions en mémoire.
**L'absence de modèle unifié** — MapReduce ne connaît que le batch ; le suivi
temps réel demanderait un second outil et un second code.

![Spark Master UI](captures/01-spark-master-ui.png)

Deux Workers `ALIVE`, quatre cœurs, une application en cours. **Le cluster est
petit exprès** : à deux nœuds, le shuffle traverse réellement le réseau. Un
`local[*]` sur vingt cœurs aurait tout masqué.

![Vérification du cluster](captures/03-partie1-cluster.png)

Version de Spark, URL du Master, `defaultParallelism = 4`, les deux executors
avec leur adresse IP, un calcul distribué de contrôle, puis le contenu du
bucket lu via S3A. Une exécution valide le cluster **et** l'accès au stockage.

### Questions probables
**« Pourquoi seulement deux Workers ? »** — Pour rendre la distribution
observable. Sur un cluster à un nœud, le shuffle est une copie mémoire ; ici
c'est un vrai transfert réseau entre deux processus.
**« Pourquoi `defaultParallelism` vaut 4 ? »** — Deux Workers × deux cœurs.
C'est aussi pourquoi `spark.sql.shuffle.partitions` a été ramené de 200 à 4 :
200 partitions sur 4 cœurs, ce serait 196 partitions vides et un coût
d'ordonnancement supérieur au calcul.

---

## Partie 2 — Batch avec SparkCore (API RDD)

### Le but
Faire le calcul métier avec l'API **de bas niveau**. L'intérêt n'est pas la
performance — l'API structurée est plus rapide — mais la **visibilité** :
c'est le seul endroit où le lineage, les stages et le shuffle apparaissent à
nu.

### Ce qu'on a fait
Chargement par `sc.textFile()`, parsing `json.loads`, filtre sur `COMPLETED`,
montant par ville avec `map` + `reduceByKey`, montant moyen en un seul passage
avec `aggregateByKey`, top 5 des commerçants avec `takeOrdered`.

### Transformations et actions
**Transformations (paresseuses)** : `textFile`, `map`, `filter`, `reduceByKey`,
`aggregateByKey`, `distinct`, `cache`. Elles n'exécutent rien, elles allongent
un graphe de dépendances.
**Actions** : `count`, `collect`, `takeOrdered`. Le fichier n'est lu qu'au
premier `count()`.

![Lineage du RDD](captures/05-partie2-lineage.png)

Le `ShuffledRDD` est la trace du `reduceByKey`. La ligne
`CachedPartitions: 2; MemorySize: 661.0 KiB` prouve que le cache a servi : les
trois agrégations qui suivent ne relisent pas le fichier.

![DAG d'exécution](captures/06-partie2-dag.png)

Les deux stages et la flèche qui les sépare : **cette flèche est le shuffle**.
Le point vert marque le RDD mis en cache.

![Stages et shuffle](captures/07-partie2-stages.png)

`Shuffle Write` et `Shuffle Read` à 891 octets : le volume réellement transféré
entre les deux executors. C'est l'effet de l'agrégation locale.

### La phrase qui fait la différence
*« `reduceByKey` agrège localement avant le shuffle : seules dix paires
partielles — une par ville — traversent le réseau, au lieu des 15 158
enregistrements que transporterait `groupByKey().mapValues(sum)`. Le résultat
serait le même, le coût réseau trois ordres de grandeur plus élevé. »*

### Questions probables
**« Qu'est-ce que le lineage ? »** — Un RDD ne stocke pas ses données, il
mémorise la suite d'opérations qui permet de les reconstruire. Si un executor
tombe, Spark rejoue la chaîne des seules partitions perdues, pas tout le job.
**« Et si le Driver tombe ? »** — Tout s'arrête : c'est lui qui détient le
lineage. Le mécanisme ne protège que contre la perte d'un executor.
**« Pourquoi `takeOrdered` et pas `collect` ? »** — `takeOrdered` ne fait
remonter que N éléments par partition. `collect` ferait transiter toute la
table par le Driver et le saturerait sur un volume réel.

---

## Partie 3 — Spark SQL et DataFrames

### Le but
Refaire le même calcul avec l'API **structurée**, et montrer ce que
l'optimiseur apporte.

### Ce qu'on a fait
Lecture avec un `StructType` explicite (sans inférence), calcul par ville en
API puis en SQL, jointure avec le référentiel des commerçants, UDF
`amount_band` comparée à `when/otherwise`, écriture Parquet partitionnée par
ville, et lecture du plan avec `explain(True)`.

### Pourquoi pas d'`inferSchema`
Trois raisons : l'inférence impose une passe de lecture complète ; les types
deviennent déterministes ; et sur un flux Kafka l'inférence est **impossible**
— un flux n'a pas de fin. Le même schéma est réutilisé par `from_json` en
partie 4.

![Plans logiques](captures/09-partie3-plans-logiques.png)

Les trois étapes de Catalyst : la requête telle qu'écrite, la version résolue
contre le catalogue, puis la version optimisée où les filtres sont descendus
jusqu'au `FileScan` — le *predicate pushdown*.

![UDF contre expression native](captures/08-partie3-udf.png)

Les deux versions donnent **exactement la même répartition**, donc seul le
temps change : 0,76 s contre 0,28 s, un facteur 2,7.

![BroadcastHashJoin](captures/10-partie3-broadcast.png)

Le référentiel ne pèse que 300 lignes, largement sous le seuil de 10 Mo :
Spark le diffuse à chaque executor et le gros côté n'est jamais déplacé —
**aucun shuffle pour la jointure**.

![SortMergeJoin](captures/11-partie3-sortmerge.png)

La contre-épreuve, seuil forcé à −1 : `SortMergeJoin`, avec un `Exchange` et un
`Sort` de chaque côté. La comparaison des deux montre ce que la diffusion
économise.

### Questions probables
**« Pourquoi l'UDF est-elle plus lente ? »** — Trois raisons cumulées :
Catalyst ne voit pas à l'intérieur d'une UDF Python, donc aucune optimisation ;
chaque ligne doit être sérialisée de la JVM vers un processus Python puis
désérialisée, et ce coût domine ; `when/otherwise` reste une expression
compilée par Tungsten dans la JVM.
**« Et si on a vraiment besoin d'une UDF ? »** — Une *pandas UDF*, vectorisée
via Arrow, réduit nettement l'écart par rapport à une UDF ligne à ligne.
**« RDD, DataFrame, Dataset ? »** — Le RDD est opaque pour Spark, aucune
optimisation. Le DataFrame a un schéma et passe par Catalyst et Tungsten. Le
Dataset ajoute un typage vérifié à la compilation, mais **n'existe qu'en
Scala et Java** : en PySpark, un DataFrame *est* un `Dataset[Row]`. C'est
précisément pourquoi la partie 6 impose Scala pour GraphX.

---

## Partie 4 — Structured Streaming depuis Kafka

### Le but
Passer du fichier au flux, **sans réécrire la logique**.

### L'idée centrale
Une source de streaming est vue comme une **table à laquelle des lignes
s'ajoutent sans fin**. Les transformations s'écrivent comme en batch et
Catalyst les optimise pareil. Seules les extrémités changent : une source qui
ne se termine pas, et un sink avec son mode de sortie et son checkpoint.

### Les trois modes de sortie

| Mode | Ce qu'il écrit | Contrainte |
|---|---|---|
| `append` | seulement les lignes définitives | seul mode accepté par un sink fichier |
| `update` | les lignes dont le résultat a changé | — |
| `complete` | tout le résultat à chaque batch | agrégations seulement, état conservé intégralement |

![Les cinq requêtes](captures/14-partie4-requetes.png)

Cinq requêtes sur le même flux : console, sink JSON, comptage en `complete`,
fenêtre avec watermark, détection des retardataires. Une source Kafka peut
alimenter plusieurs sinks indépendants.

![Flux brut et retardataires](captures/13-partie4-flux-retards.png)

Trois preuves en une image. En haut, le cycle de vie complet de `TX-00002174`
dans la **même partition Kafka** — conséquence du partitionnement par `tx_id`.
Au milieu, les retardataires : 2,2 à 5,4 minutes entre l'horodatage métier et
l'arrivée. En bas, l'agrégation fenêtrée.

![Couche Bronze](captures/15-partie4-bronze.png)

Les fichiers JSON écrits en continu, et `_spark_metadata` : le journal des
fichiers validés, qui rend le sink fichier idempotent.

### Le watermark, expliqué simplement
Le watermark dit à Spark **combien de temps attendre un retardataire**. Avec
10 minutes, une fenêtre dont la fin est antérieure à
`(plus grand event_time vu − 10 min)` est fermée et son état libéré.

Le job lance volontairement **deux requêtes opposées** : une agrégation
fenêtrée *avec* watermark, et un filtre *sans*. Un événement arrivé avec
15 minutes de retard apparaît dans la seconde mais n'est plus compté dans la
première. C'est le compromis assumé : borner la mémoire au prix d'une perte sur
les très grands retards. Mesuré sur notre jeu : 688 événements sur 50 000
dépassent 10 minutes, soit 1,4 %.

### Questions probables
**« Micro-batch ou continu ? »** — `trigger(processingTime=...)` lance un petit
job batch à intervalle régulier : latence de l'ordre du trigger, débit élevé,
toutes les opérations disponibles. Le mode continu vise la milliseconde mais
interdit les agrégations et ne garantit que l'at-least-once ; il est encore
expérimental.
**« Pourquoi le mode `complete` ne tient pas à l'échelle ? »** — Il réécrit
tout le résultat à chaque batch et conserve l'état depuis le démarrage. Sur un
flux sans fin, l'état grossit indéfiniment.

---

## Partie 5 — Pipeline de production

### Le but
Transformer un flux qui marche en un pipeline **fiable** : sans doublon,
enrichi, fenêtré, durable, et capable de reprendre après un arrêt.

### Les cinq briques
1. **Dédoublonnage** — `dropDuplicates(["tx_id","status"])` appliqué **après**
   `withWatermark`. L'ordre compte : sans watermark, Spark devrait mémoriser
   toutes les clés depuis le démarrage.
2. **Enrichissement** — jointure stream-static avec le référentiel, en `left`
   délibérément : un paiement dont le commerçant est inconnu ne doit pas
   disparaître.
3. **Trois fenêtrages** — tumbling 10 min (KPI cumulables), glissante
   10 min / 5 min (taux de rejet lissé), session de 5 min d'inactivité par
   appareil (usage réel d'un téléphone).
4. **Couche Gold en Delta Lake** — table transactionnelle, auditable.
5. **Reprise au bon offset** — grâce au checkpoint.

![Dédoublonnage](captures/17-partie5-dedoublonnage.png)

Nombre de lignes et nombre de couples `(tx_id, status)` distincts **égaux** :
aucun doublon, alors que le générateur en injecte 2 %.

![Historique Delta](captures/16-partie5-delta-history.png)

Dix-huit versions, une par micro-batch, mais seules deux écrivent des lignes.
**Ce n'est pas un bug** : en mode `append`, une fenêtre n'est posée qu'une fois
fermée par le watermark. La ligne écrite est donc définitive.

### Offsets : le point qui surprend
`kafka-consumer-groups.sh --list` ne renvoie **rien**. La source Kafka de
Structured Streaming ne valide pas ses offsets dans un consumer group. La
position qui fait foi est celle du **checkpoint**, un fichier dont la dernière
ligne est littéralement :

```
{"transactions":{"2":6126,"1":5777,"0":6103}}
```

*« Si Spark s'appuyait sur Kafka pour mémoriser sa position, il ne pourrait
plus garantir qu'elle est cohérente avec ce qui a été écrit dans le sink après
une panne. »*

### L'exactly-once en trois conditions
**Source rejouable** (Kafka relit une plage d'offsets à l'identique),
**checkpoint** (les offsets sont notés avant l'exécution du batch), **sink
idempotent ou transactionnel** (`_spark_metadata` pour les fichiers, journal de
transactions pour Delta). Un sink console n'en a aucune : un batch rejoué est
simplement réaffiché.

### Question piège probable
**« Pourquoi vos fenêtres sont-elles de 2 minutes et pas de 10 ? »** — Les
valeurs par défaut du code sont bien celles de l'énoncé, 10 minutes. En mode
`append`, une fenêtre de 10 minutes sous un watermark de 10 minutes n'est
écrite qu'une vingtaine de minutes après son début : impossible à montrer en
démonstration. Les paramètres ont donc été rendus configurables.

---

## Partie 6 — Analyse de graphes

### Le but
Changer de question. Les parties précédentes demandent « combien, et où ». Un
graphe demande **« qui est relié à qui »**. C'est la seule structure qui fasse
apparaître un appareil partagé par vingt-cinq comptes ou un cycle de
transferts — invisibles dans n'importe quelle somme par ville.

### Le modèle
Trois types de sommets — comptes, appareils, commerçants — et trois relations :
`USES_DEVICE`, `PAYS`, `TRANSFERS_TO`, agrégées par couple avec le nombre de
transactions et le montant.

![Modèle du graphe](captures/18-partie6-modele-graphe.png)

3 434 sommets, 16 581 arêtes, **0 arête orpheline et 0 boucle**.

L'avertissement `WindowExec: No Partition Defined` est attendu et il faut
savoir l'expliquer : le calcul du `vid` attribue un **rang global** aux
sommets, ce qui impose une partition unique. Sur 3 434 sommets le coût est nul ;
à grande échelle il faudrait une autre méthode. Ce `vid` est indispensable :
GraphX n'accepte que des identifiants numériques `Long`, et c'est lui qui
garantit que les deux analyses parlent des mêmes sommets.

### Les deux analyses

| | GraphFrames (PySpark) | GraphX (Scala) |
|---|---|---|
| Modèle | DataFrames, Catalyst | RDD typés |
| Point fort | `find()`, motifs en une ligne | algorithmes classiques, Pregel |
| Point faible | bibliothèque externe, un motif long = une jointure par élément | pas d'API Python, identifiants `Long` obligatoires |

![Cas inhabituels](captures/19-partie6-anomalies.png)

Les trois seuils en tête, les quinze cas retenus, et une colonne `motif` qui
explicite le critère déclenché pour chacun.

![GraphX](captures/21-partie6-graphx.png)

Les degrés sont instantanés, `connectedComponents` prend 1,8 s et `pageRank`
5,7 s : l'écart entre une agrégation en une passe et un algorithme itératif.

![Comparaison](captures/22-partie6-comparaison.png)

**Aucun écart sur 3 434 sommets.** Les colonnes `entrant_gf` et `entrant_gx`
sont identiques ligne par ligne.

### Les seuils, et pourquoi ils ne sont pas arbitraires
La distribution du partage d'appareil montre un **vide** : la population
ordinaire plafonne à 6 comptes, les appareils fabriqués en comptent 23 à 25.
Le seuil retenu est 8, au milieu du vide. À 5, dix-huit faux positifs ; à 4,
soixante-cinq.

![Vérité terrain](captures/20-partie6-verite-terrain.png)

**La capture la plus importante du projet.** Le générateur écrit ce qu'il a
fabriqué dans `scenarios_injectes.json` ; la détection ne lit jamais ce fichier
et s'y compare après coup. Quinze scénarios injectés, quinze retrouvés, zéro
faux positif.

![Sous-graphe suspect](captures/23-partie6-sous-graphe.png)

L'appareil au centre, les vingt-cinq comptes autour. La phrase sous le titre
fait partie de la figure : « structure à examiner, pas une fraude établie ».

### Questions probables
**« Pourquoi deux bibliothèques ? »** — GraphX n'a ni API Python ni recherche
de motifs ; GraphFrames n'a pas Pregel. `find()` d'un côté,
`connectedComponents` et `pageRank` de l'autre.
**« Votre détection est parfaite ? »** — Non, et il faut le dire franchement :
les seuils sont calibrés sur un jeu dont nous connaissons la fabrication. Sur
des données réelles, les deux populations se recouvriraient et le seuil
deviendrait un arbitrage entre dossiers à instruire et cas manqués.
**« Ça détecte la fraude ? »** — Non. Ça signale des **structures**. Un
commerce populaire et un compte collecteur produisent le même PageRank. Ce sont
des files d'examen pour des analystes, pas des décisions.

---

## Si on vous demande ce qui a été difficile

Neuf défauts réels ont été rencontrés **en exécutant** le projet, aucun en
relisant le code. Les trois à citer :

**Les images Docker ont disparu.** `bitnami/spark` et `bitnami/kafka` ont été
retirées de Docker Hub, MinIO ne publie plus d'image publique. Migration vers
les images officielles Apache, avec réécriture des commandes de démarrage et de
tous les chemins.

**Le générateur n'engendrait pas le défaut qu'il annonçait.** Il prétendait
produire 5 % d'événements en retard, mais les publiait immédiatement : aucun
retardataire n'apparaissait dans le flux. C'est le cas le plus dangereux — le
pipeline tournait, les tableaux se remplissaient, et la propriété censée être
démontrée était absente.

**Un timeout dans la mauvaise unité.** `awaitAnyTermination` prend des
secondes en PySpark ; le code passait des millisecondes. Le job censé s'arrêter
au bout de 160 secondes attendait 44 heures. Aucun contrôle de syntaxe ne
détecte ce genre d'erreur.

C'est ce qui justifie la vérité terrain de la partie 6 : sans un fichier disant
ce qui a été injecté, une détection trouvant « quinze cas » est invérifiable.
