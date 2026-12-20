# Projet Écosystème Big Data 2 : Plateforme Analytique SaaS Multi-Tenant

**Livrables :** [rapport PDF](Rapport_Final_BigData_Mokadami_Mhamdi.pdf) · [guide de soutenance](Soutenance_BigData.md) · [workflow Docker](https://github.com/zouh23/bigdata-saas-multitenant/actions/workflows/docker-verification.yml)

**Validation Docker complète :** [exécution réussie du 20 décembre 2026](https://github.com/zouh23/bigdata-saas-multitenant/actions/runs/50640048013). Les six parties ont été exécutées sur Spark 3.5.0. Le test Kafka a confirmé 26 messages, 24 clés Silver uniques, aucune perte ni doublon, et la comparaison GraphFrames/GraphX a confirmé les degrés identiques des 114 sommets.

[Preuves Docker](preuves-docker/run-50640048013/) · [preuves locales](preuves/) · [capture du cluster](preuves-docker/run-50640048013/spark-master-docker.png) · [DAG RDD](preuves-docker/run-50640048013/spark-dag-rdd-replay.png) · [DAG DataFrames](preuves-docker/run-50640048013/spark-dag-dataframe-replay.png)

Autres preuves : [sink console](preuves/extrait_streaming_console.png), [historique Delta](preuves/extrait_delta_history.png), [consumer groups](preuves/extrait_consumer_groups.png), [motifs GraphFrames](preuves/extrait_graphframes.png), [PageRank et comparaison GraphX](preuves/extrait_graphx.png) et [liste des objets MinIO](preuves-docker/run-50640048013/minio-objects.log).

Le rapport de 10 pages peut être régénéré avec `python -m pip install reportlab` puis `python generate_final_report.py --run-id 50640048013 --validated`.

**École Marocaine des Sciences de l'Ingénieur (EMSI)**  
**Niveau :** 5ème Année Ingénierie Informatique & Réseaux  
**Auteurs :** Binôme de projet  
**Année Universitaire :** 2026–2027  

---

## 1. Description du Projet

Ce projet a pour objectif de concevoir et déployer une **plateforme Big Data distribuée et résiliente pour un SaaS multi-tenant**, capable d'analyser en quasi temps réel et en mode batch d'importants volumes d'événements générés par différentes entreprises clientes (*tenants*).

### Chaîne Analytique Globale
```
Application SaaS (Next.js / PostgreSQL)
               │
               ▼ (Événements JSON / Kafka Producer)
   Apache Kafka (Topic 'orders' - 3 partitions)
               │
               ▼ (Ingestion Streaming & Traitement Distribué)
         Apache Spark 3.5 / 4.x
   (SparkCore RDD, Spark SQL / DataFrames, Structured Streaming)
               │
       ┌───────┴────────────────────────┐
       ▼                                ▼
 Stockage Objet MinIO             GraphX / GraphFrames
  (Architecture Médaillon)       (Relations Users-Roles-Ressources,
   - Bronze : JSON bruts          Isolation multi-tenant,
   - Silver : Parquet enrichi     Détection d'anomalies)
   - Gold   : Delta Lake KPIs
               │
               ▼
 Tableau de bord Analytique Next.js
```

---

## 2. Structure du Projet

```
.
├── docker-compose.yml              # Déploiement multi-conteneurs (Kafka KRaft, Spark Standalone, MinIO, Jupyter)
├── producer.py                     # Générateur de commandes (mode file et mode kafka streaming)
├── generate_restaurants.py         # Générateur du référentiel restaurants.json (200 restaurants marocains)
├── restaurants.json                # Référentiel des restaurants (id, nom, ville, catégorie, coordonnées)
├── partie1_cluster.py              # Script d'initialisation et d'inspection du cluster Spark
├── partie2_rdd.py                  # Script batch SparkCore RDD (CA, panier moyen, Top 5, Lineage, DAG)
├── partie3_dataframe.py            # Script batch Spark SQL / DataFrames (Catalyst, Explain, UDF vs Native, Parquet)
├── README.md                       # Guide de déploiement et d'exécution
└── lake/                           # Structure locale du Data Lake (MinIO S3)
    ├── bronze/
    │   ├── history/                # Historique batch brut (orders_history.jsonl)
    │   └── orders_raw/             # Flux brut Kafka streaming
    ├── silver/
    │   ├── orders_history/         # Données batch nettoyées et partitionnées par ville (Parquet)
    │   └── orders_clean/           # Flux streaming enrichi (Parquet)
    ├── gold/
    │   └── kpi_city_10min/         # Indicateurs agrégés en Delta Lake
    └── checkpoints/                # Checkpoints Spark Structured Streaming
```

---

## 3. Déploiement et Démarrage

### Prérequis
- Docker et Docker Compose (ou environnement Python 3.10+ / OpenJDK 17+)
- Dépendances Python : `pyspark`, `kafka-python`

### Étape 1 : Démarrage du cluster via Docker Compose
```bash
docker compose build minio
docker compose up -d
```
Services disponibles :
- **Spark Master UI** : http://localhost:8080
- **Spark Worker 1 UI** : http://localhost:8081
- **Spark Worker 2 UI** : http://localhost:8082
- **MinIO Console** : http://localhost:9001 (identifiants: `minioadmin` / `minioadmin`)
- **Jupyter Lab** : http://localhost:8888
- **Kafka Broker** : `localhost:9094` (interne : `kafka:9092`)

### Étape 2 : Génération des jeux de données
```bash
# 1. Générer le référentiel des 200 restaurants
python generate_restaurants.py

# 2. Générer 50 000 commandes historiques (avec 5% retard et 2% doublons)
python producer.py --mode file --n 50000 --output orders_history.jsonl
```

### Étape 3 : Exécution des Parties 1, 2 et 3
```bash
# Partie 1 : Vérification du cluster et métadonnées Spark
python partie1_cluster.py --master local[*]

# Partie 2 : Traitement batch SparkCore (RDD)
python partie2_rdd.py

# Partie 3 : Traitement batch Spark SQL & DataFrames
python partie3_dataframe.py
```

## 4. Jalon 2 — Partie 4 (Structured Streaming)

Le script `partie4_streaming.py` utilise le schéma des commandes du jalon 1 et convertit `event_time` en timestamp UTC. Le profil Docker utilise Spark 3.5.0 / Scala 2.12, Kafka KRaft et MinIO.

### Lancer Kafka et le cluster

Depuis la racine du projet, dans PowerShell :

```powershell
docker compose build minio
docker compose up -d
docker compose ps
docker compose logs create-topic create-bucket
docker compose exec kafka kafka-topics --bootstrap-server kafka:9092 --describe --topic orders
```

Vérifier que les deux workers sont actifs sur http://localhost:8080 et que le topic `orders` possède trois partitions. Le bucket `lake` est créé automatiquement.

Le `Dockerfile.minio` construit les exécutables serveur et client à partir des sources officielles des versions MinIO du 25 octobre 2023 et MC du 24 octobre 2023. Les images historiques de ces deux versions ne sont plus accessibles publiquement dans les registres Docker consultés. La compilation préalable rend les deux services reproductibles sans ces images.

### Lancer le producteur (terminal 1)

```powershell
python -m pip install kafka-python
python producer.py --mode kafka --rate 20 --bootstrap-servers 127.0.0.1:9094
```

### Lancer Structured Streaming (terminal 2)

```powershell
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.driver.host=spark-master --conf spark.driver.bindAddress=0.0.0.0 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.apache.hadoop:hadoop-aws:3.3.4 /project/partie4_streaming.py --master spark://spark-master:7077 --bootstrap-servers kafka:9092 --lake s3a://lake --minio-endpoint http://minio:9000
```

Le premier lancement télécharge les dépendances Maven. Quatre requêtes indépendantes s'exécutent avec un trigger de 5 secondes :

| Requête | Mode | Destination |
|---|---|---|
| `orders_console` | append | Événements typés en console |
| `orders_bronze` | append | `s3a://lake/bronze/orders_raw/` |
| `counts_city_status` | complete | Nombre cumulé d'événements par ville et statut |
| `watermark_windows` | update | Comptages par fenêtre de 10 minutes, watermark de 10 minutes |

Chaque requête possède un checkpoint dans `lake/checkpoints/partie4/`. Les fichiers Bronze contiennent les messages JSON Kafka originaux, ligne par ligne (le sink text utilise l'extension `.txt` ou aucune extension selon la version). Les événements en retard et les doublons restent présents dans Bronze.

### Vérifier les résultats

Ouvrir Spark UI sur http://localhost:4040 pendant le traitement et MinIO sur http://localhost:9001. Pour lister les objets :

```powershell
docker compose run --rm --entrypoint /bin/sh create-bucket -c 'mc alias set local http://minio:9000 minioadmin minioadmin && mc ls --recursive local/lake/bronze/orders_raw/'
```

Le watermark avance avec le plus grand `event_time` observé, moins dix minutes. Le comptage cumulatif en mode `complete` conserve son état. La requête fenêtrée en mode `update` peut éliminer les anciennes fenêtres et fournit `droppedByWatermark` dans ses logs. Un événement retardé de quinze minutes est écarté de cette agrégation lorsque sa fenêtre a déjà été fermée par le watermark. Il reste archivé dans Bronze.

### Modèle de traitement et modes de sortie

Spark représente les messages Kafka comme une table qui se complète continuellement. Les transformations `from_json`, le filtrage et les agrégations produisent des tables de résultats que les sinks actualisent à chaque micro-batch. Le trigger `processingTime` demande un lot toutes les cinq secondes, selon la durée réelle des traitements. Le trigger `continuous` utilise un traitement continu expérimental, avec des opérateurs plus limités et une garantie au moins une fois. Les agrégations de cette partie utilisent les micro-batches.

- `append` publie les nouvelles lignes du résultat, adapté aux événements bruts.
- `update` publie les lignes modifiées depuis le lot précédent, adapté aux agrégations évolutives.
- `complete` publie à chaque lot la totalité de la table agrégée.

Dans la démonstration contrôlée, les événements de 12:00, 12:30 et 12:31 font avancer le watermark à 12:21. L'événement suivant, horodaté à 12:16, a quinze minutes de retard par rapport au dernier événement. Sa fenêtre 12:10–12:20 est déjà dépassée. Spark relève un rejet dans `numRowsDroppedByWatermark`, tandis que Bronze conserve les quatre événements. Le journal `preuves/partie4_kafka.log` contient cette expérience effectuée avec un vrai broker Kafka.

### Vérification locale reproductible

En l'absence de Kafka/Docker, le script accepte une source de fichiers JSONL déposés progressivement dans un dossier. Utiliser un dossier de sortie de test indépendant pour éviter de mélanger les checkpoints Kafka et fichiers.

```powershell
python verification_partie4.py
```

Le test exécute les quatre requêtes sur un Spark local et injecte quatre micro-batches horodatés. Il contrôle que les quatre messages ont été archivés et qu'un événement tardif est écarté par le watermark. La preuve de l'exécution locale est disponible dans `preuves/partie4_local.log`.

### Alternative Windows testée sur cette machine

Docker et WSL étaient initialement absents. Pour la vérification, un broker Kafka 3.7.2 KRaft a été démarré localement sous Java 25 avec Spark 4.3.0 / Scala 2.13. Un premier test a utilisé le disque local. Le test suivant a utilisé le serveur MinIO réel et ses checkpoints S3A. Les instructions Docker ci-dessus restent le profil de déploiement Spark 3.5.0 / MinIO prévu par le sujet.

Si le broker temporaire est encore présent dans `%TEMP%\bigdata-partie4-kafka`, il peut être relancé depuis un terminal PowerShell :

```powershell
$KafkaBase = Join-Path $env:TEMP 'bigdata-partie4-kafka'
java -cp (Join-Path $KafkaBase 'kafka_2.13-3.7.2\libs\*') kafka.Kafka (Join-Path $KafkaBase 'server.properties')
```

Dans un autre terminal, utiliser le connecteur adapté à Spark 4.3.0 pour reproduire le test Kafka. Les dépendances ci-dessous sont spécifiques à ce runtime Windows.

```powershell
python -m pip install kafka-python
$env:SPARK_LOCAL_IP = '127.0.0.1'
$IvyConfig = (Join-Path $env:TEMP 'bigdata-partie4-kafka\ivysettings.xml').Replace('\','/')
$env:PYSPARK_SUBMIT_ARGS = "--conf spark.jars.ivySettings=file:///$IvyConfig --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0 pyspark-shell"
python verification_partie4.py --bootstrap-servers 127.0.0.1:9094
```

Le test crée un nouveau topic de trois partitions et utilise un dossier temporaire. Les preuves sous `preuves/` sont des journaux d'exécutions, notamment le débit mesuré par les offsets Kafka et les micro-batches Spark.

Résultats mesurés le 18/12/2026 avec le broker Windows :

| Vérification | Résultat |
|---|---|
| Producteur | 232 messages en 12 secondes, démarrage inclus |
| Topic `orders` | 3 partitions |
| Pipeline principal | 614 événements Kafka et 614 lignes JSON Bronze |
| Bronze | 15 fichiers de données, 597 couples `(order_id, status)` distincts |
| Test watermark | 4 messages archivés, 1 événement rejeté de la fenêtre |

Les fichiers produits sont accessibles dans `lake/bronze/orders_raw/`, et les quatre checkpoints dans `lake/checkpoints/partie4/`. Le journal `preuves/partie4_pipeline.log` contient les offsets et les résultats des micro-batches du pipeline principal.

### Déploiement et vérification MinIO

Le serveur MinIO et le client MC ont été compilés pour Windows depuis les mêmes révisions officielles que le `Dockerfile.minio`. Le serveur écoute sur `127.0.0.1:9000` et sa console sur http://127.0.0.1:9001. Le bucket privé `lake` utilise les identifiants de développement `minioadmin` / `minioadmin`. Les données du serveur Windows se trouvent dans `%TEMP%\bigdata-minio\data`.

Résultats du test Kafka → Spark → MinIO :

| Contrôle | Résultat |
|---|---|
| Offsets des trois partitions Kafka | 274 + 310 + 260 = 844 |
| Messages JSON archivés dans MinIO Bronze | 844 (15 fichiers) |
| Checkpoints d'ingestion | 4 requêtes |
| Silver historique transféré | 24 fichiers Parquet, six villes |
| Lecture par le cluster Spark Standalone | 844 événements Bronze et 51 018 lignes Silver |
| Master et Workers | 2 workers actifs, 4 cœurs, 4 Gio de mémoire |

La preuve est consultable dans `preuves/minio_verification.json`, `preuves/minio_mc_ls.log`, `preuves/partie4_pipeline_minio.log` et `preuves/spark_cluster_minio.log`. Les captures `preuves/minio_lake_reel.png`, `preuves/minio_bronze_reel.png` et `preuves/spark_master_reel.png` proviennent des véritables interfaces locales.

Pour consulter les objets avec le client MC compilé :

```powershell
$MinioBase = Join-Path $env:TEMP 'bigdata-minio'
& (Join-Path $MinioBase 'bin\mc.exe') --config-dir (Join-Path $MinioBase 'mc-config') ls --recursive local/lake/
```

### État de Docker Desktop

Docker Desktop 4.103.0 (CLI 29.10.2, Compose 5.8.1) et WSL 3.0.5 ont été installés le 18/12/2026. La commande `docker compose config --quiet` a validé le fichier Compose. Le démarrage du moteur Linux échoue encore car la virtualisation AMD SVM est désactivée dans le BIOS et la plateforme de machine virtuelle Windows nécessite son activation effective après redémarrage. Les services natifs Kafka, MinIO et Spark Master/Workers permettent de poursuivre les vérifications locales en attendant cette intervention.

### Exécution Docker distante via GitHub Actions

Le workflow [Vérification Docker Big Data](https://github.com/zouh23/bigdata-saas-multitenant/actions/workflows/docker-verification.yml) exécute Docker Compose sur un runner Linux `ubuntu-24.04`. Il démarre Kafka, MinIO, Jupyter et Spark Standalone avec deux Workers, génère le jeu batch, vérifie les offsets et les KPI du streaming, puis compare les métriques GraphFrames/GraphX. Le serveur MinIO compilé est conservé dans le cache GitHub Actions.

Dans l'onglet **Actions**, sélectionner le workflow et cliquer **Run workflow** pour relancer le test. Le runner publie l'artefact `preuves-docker`, qui contient les journaux des conteneurs, les résultats Spark et les preuves d'intégration. Les conteneurs de cette machine de test sont arrêtés en fin de workflow.

Pour la soutenance sous Windows, `demarrer_demo_windows.ps1` relance les services natifs installés. Les commandes et les questions de préparation sont documentées dans `Soutenance_BigData.md`.

## 5. Jalon 2 — Pipeline de production Spark–Kafka

`partie5_pipeline.py` lit Kafka, valide les champs, dédoublonne la clé `(order_id, status)` dans un horizon de dix minutes et enrichit les événements avec le référentiel des restaurants. La version `dropDuplicatesWithinWatermark`, disponible à partir de Spark 3.5, borne l'état sans intégrer `event_time` dans la clé métier. Silver est écrit en Parquet, partitionné par `city` et `date`. Les trois requêtes Gold lisent Silver indépendamment, ce qui évite de chaîner deux opérateurs stateful dans la même requête.

| Sortie | Format | Calcul |
|---|---|---|
| `silver/orders_clean` | Parquet | Commandes nettoyées et enrichies |
| `gold/kpi_city_10min` | Delta Lake | Nombre d'événements métier dédoublonnés et CA des livraisons, fenêtre de 10 minutes |
| `gold/kpi_cancellation_10min` | Parquet | Annulations / événements, fenêtre de 10 minutes, pas de 5 minutes |
| `gold/courier_sessions` | Parquet | Session de 5 minutes d'inactivité par livreur, durée de session et durée d'activité |

### Exécution locale Windows (Spark 4.3.0 / Scala 2.13 / Delta 4.5.0)

Avec Kafka et MinIO démarrés, configurer les connecteurs Maven du runtime installé sur ce PC :

```powershell
$IvyConfig = (Join-Path $env:TEMP 'bigdata-partie4-kafka\ivysettings.xml').Replace('\','/')
$env:SPARK_LOCAL_IP = '127.0.0.1'
$env:PYSPARK_SUBMIT_ARGS = "--conf spark.jars.ivySettings=file:///$IvyConfig --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0,org.apache.hadoop:hadoop-aws:3.5.0,io.delta:delta-spark_4.3_2.13:4.5.0 pyspark-shell"
python partie5_pipeline.py --available-now
python partie5_pipeline.py --stage show
```

Sans `--available-now`, le script traite les messages continuellement avec des micro-batches de cinq secondes. `--stage silver`, `--stage gold` et `--stage show` permettent d'exécuter une étape séparément. Les fenêtres sont publiées en mode append lorsqu'elles sont fermées par le watermark. Tant que de nouveaux événements n'avancent pas le watermark, les fenêtres récentes restent ouvertes dans les checkpoints.

Pour le profil Docker Spark 3.5.0 / Scala 2.12, après démarrage des conteneurs :

```powershell
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.driver.host=spark-master --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.apache.hadoop:hadoop-aws:3.3.4,io.delta:delta-spark_2.12:3.0.0 /project/partie5_pipeline.py --master spark://spark-master:7077 --bootstrap-servers kafka:9092 --minio-endpoint http://minio:9000 --available-now
```

### Reprise et garanties mesurées

Le checkpoint Silver contient les offsets consommés et les commits de micro-batch. Exécuter Silver une première fois, arrêter la requête, laisser `producer.py --mode kafka --rate 20` tourner 120 secondes, puis relancer Silver avec le même checkpoint. Le producteur peut être arrêté avant le relevé des comptes pour obtenir un instantané stable.

| Mesure réelle | Avant arrêt | Après reprise |
|---|---:|---:|
| Offsets Kafka partition 0 / 1 / 2 | 274 / 310 / 260 | 1094 / 1065 / 1062 |
| Messages Kafka | 844 | 3221 |
| Clés distinctes dans Silver | 824 | 3161 |
| Doublons Silver | 0 | 0 |

Pendant l'arrêt de 120,06 secondes, 2 377 événements ont été publiés. Spark a repris au micro-batch 2, traité les 2 377 événements et supprimé 40 doublons supplémentaires. Le contrôle final a trouvé 0 clé Kafka manquante dans Silver. La source Kafka est rejouable, les checkpoints enregistrent les offsets et l'état, le sink fichier publie les fichiers via son journal de commits et Delta utilise son journal transactionnel. Le sink console ne garantit pas une restitution exactement une fois après un redémarrage. Les événements hors watermark ou invalides peuvent être écartés selon les règles métier.

Le contrôle final des objets MinIO a confirmé 3 221 messages Bronze, 3 161 lignes Silver sans doublon, 17 lignes Delta tumbling, 33 fenêtres sliding et 197 sessions de livreurs. La table Delta a deux versions (0 et 1). Les fenêtres encore ouvertes ne sont pas comptabilisées dans ces exports append.

Le groupe Kafka témoin `jalon2-observation` a lu les messages et committé indépendamment ses offsets. `kafka-consumer-groups --describe` donne ses commits et le lag, alors que Spark conserve ses offsets de traitement dans `checkpoints/partie5/orders_clean/offsets/`. Les deux résultats concordent pour l'instantané testé.

Preuves : `preuves/partie5_pause.json`, `preuves/partie5_checkpoint_offsets.log`, `preuves/partie5_consumer_groups.log`, `preuves/partie5_reprise_gold.log` et `preuves/partie5_verification.log` (lecture batch, historique Delta, trois fenêtres et contrôle des clés).

## 6. Jalon 2 — GraphFrames et GraphX (Scala)

`partie6_graphframes.py` génère trois tenants avec 20 utilisateurs, 6 rôles et 12 ressources chacun. Chaque identifiant est préfixé par le tenant. La clé numérique `vertex_id` globale permet de construire le même graphe dans GraphX. Une relation inter-tenant volontairement injectée est détectée et exclue avant les analyses.

GraphFrames utilise `find`, `inDegrees`, `outDegrees`. Les règles d'alerte détectent les utilisateurs avec au moins quatre rôles, les ressources accessibles par au moins quatre rôles et les utilisateurs ayant accès à au moins neuf ressources. Ces seuils pédagogiques devront être adaptés aux politiques métier réelles.

GraphX calcule les degrés, les composantes connexes et PageRank pour chaque tenant à partir de `silver/graph_vertices` et `silver/graph_edges`. Les degrés entrants, sortants et totaux sont comparés avec GraphFrames, sommet par sommet. Les résultats sont écrits dans `gold/graph_analysis/`, partitionnés par `tenant_id`. Le PageRank décrit la centralité structurelle du graphe.

### Exécution Windows

```powershell
python -m pip install graphframes-py==0.12.3 matplotlib
$env:PYSPARK_SUBMIT_ARGS = "--conf spark.jars.ivySettings=file:///$IvyConfig --packages io.graphframes:graphframes-spark4_2.13:0.12.3,org.apache.hadoop:hadoop-aws:3.5.0 pyspark-shell"
python partie6_graphframes.py

$SparkRoot = python -c "import pyspark,pathlib; print(pathlib.Path(pyspark.__file__).parent)"
$Classes = Join-Path $env:TEMP 'bigdata-graphx-classes'
New-Item -ItemType Directory -Force $Classes | Out-Null
java -cp (Join-Path $SparkRoot 'jars\*') scala.tools.nsc.Main -usejavacp -d $Classes Partie6GraphX.scala
jar cf (Join-Path $env:TEMP 'partie6-graphx.jar') -C $Classes .
& (Join-Path $SparkRoot 'bin\spark-submit.cmd') --master 'local[2]' --conf "spark.jars.ivySettings=file:///$IvyConfig" --packages org.apache.hadoop:hadoop-aws:3.5.0 --class Partie6GraphX (Join-Path $env:TEMP 'partie6-graphx.jar') s3a://lake http://127.0.0.1:9000
```

Pour Spark 3.5.0 / Scala 2.12, utiliser `io.graphframes:graphframes-spark3_2.12:0.12.3` et le connecteur Hadoop AWS 3.3.4. Installer `graphframes-py==0.12.3`, `typing_extensions` et `matplotlib` dans l'environnement Python 3.10 du driver. Compiler `Partie6GraphX.scala` avec les JAR Scala du runtime cible, puis soumettre ce JAR via `spark-submit --class Partie6GraphX`. Les binaires Scala 2.13 et 2.12 ne sont pas interchangeables.

### Résultats mesurés

| Tenant | Sommets | Arêtes autorisées | Motifs | Composantes GraphX | Écarts de degrés |
|---|---:|---:|---:|---:|---:|
| tenant_a | 38 | 46 | 84 | 3 | 0 |
| tenant_b | 38 | 49 | 100 | 2 | 0 |
| tenant_c | 38 | 43 | 75 | 3 | 0 |
| Total | 114 | 138 | 259 | 8 | 0 |

La relation inter-tenant `tenant_a:user:01 → tenant_b:role:00` a été isolée. Cinq alertes ont été produites, dont l'utilisateur `tenant_a:user:00` avec cinq rôles et dix ressources accessibles. À côté des métriques GraphX, le sous-graphe généré `preuves/graphe_tenant_a.png` représente ces relations. Les preuves sont `preuves/partie6_graphframes.log` et `preuves/partie6_graphx.log`.

GraphFrames a nécessité 260,087 secondes lors du premier passage, puis 4,901 secondes pour l'analyse avec les DataFrames intermédiaires mis en cache. GraphX a nécessité 21,826 secondes, incluant les calculs itératifs de composantes et de PageRank ainsi que les exports. Ces durées couvrent des traitements différents et ne constituent pas un benchmark isolé du seul calcul de degré. Le contrôle indépendant des données finales a trouvé zéro arête inter-tenant dans le graphe nettoyé et 114 degrés concordants. Voir `preuves/partie6_graphframes_optimise.log` et `preuves/jalon2_verification.json`.
