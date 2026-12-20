# Soutenance Big Data — présentation de 10 minutes

**Binôme : MOKADAMI Zouhair et MHAMDI ALAOUI Hamza**

## Déroulé chronométré

| Temps | Intervenant | Démonstration et message oral |
|---|---|---|
| 0:00–0:45 | Zouhair | Présenter la problématique SaaS multi-tenant et la chaîne Kafka → Spark → MinIO. |
| 0:45–2:00 | Zouhair | Montrer Spark Master avec 2 Workers, expliquer Driver, Executors et SparkContext, puis les résultats RDD/SQL et le DAG. |
| 2:00–3:30 | Zouhair | Montrer la console du flux, les micro-batches et les objets Bronze. Expliquer le watermark avec le message de 15 minutes de retard. |
| 3:30–5:15 | Hamza | Ouvrir Silver/Gold, montrer les fenêtres tumbling, sliding et session et la table Delta. |
| 5:15–6:15 | Hamza | Montrer la reprise après les 120 secondes d’arrêt : 844 → 3 221 messages, 3 161 clés uniques, zéro perte et zéro doublon Silver. |
| 6:15–8:15 | Hamza | Présenter les trois tenants, le sous-graphe et les motifs, puis l’analyse GraphX (degrés, composantes et PageRank). |
| 8:15–9:15 | Les deux | Montrer le rejet du lien inter-tenant, les cinq alertes et les 114 degrés identiques. |
| 9:15–10:00 | Les deux | Expliquer la reproductibilité Docker sur GitHub Actions et conclure. |

## Démonstration à préparer avant la soutenance

Lancer les services natifs Windows depuis PowerShell dans le dossier du projet :

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\demarrer_demo_windows.ps1
```

- Intégration Docker et journaux : ouvrir le [workflow réussi du 20 décembre 2026](https://github.com/zouh23/bigdata-saas-multitenant/actions/runs/50640048013).
- Spark Master : http://127.0.0.1:8080 (deux Workers actifs).
- MinIO : http://127.0.0.1:9001, identifiants de démonstration `minioadmin` / `minioadmin`.
- Dans `lake`, ouvrir `bronze/orders_raw`, `silver/orders_clean`, `gold/kpi_city_10min` et `gold/graph_analysis`.
- Ouvrir `preuves/graphe_tenant_a.png`, `preuves/jalon2_verification.json` et `preuves/partie5_checkpoint_offsets.log` avant de présenter.

### Flux en direct, si demandé

Dans un premier terminal, préparer les dépendances Maven du runtime Windows :

```powershell
$IvyConfig = (Join-Path $env:TEMP 'bigdata-partie4-kafka\ivysettings.xml').Replace('\','/')
$env:SPARK_LOCAL_IP = '127.0.0.1'
$env:PYSPARK_SUBMIT_ARGS = "--conf spark.jars.ivySettings=file:///$IvyConfig --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0,org.apache.hadoop:hadoop-aws:3.5.0 pyspark-shell"
python partie4_streaming.py --master 'local[2]' --lake s3a://lake --minio-endpoint http://127.0.0.1:9000
```

Dans un deuxième terminal :

```powershell
python producer.py --mode kafka --rate 20
```

Laisser tourner quelques micro-batches, puis arrêter le producteur et le traitement avec Ctrl+C. Pour afficher la table Delta déjà calculée et les autres fenêtres :

```powershell
$env:PYSPARK_SUBMIT_ARGS = "--conf spark.jars.ivySettings=file:///$IvyConfig --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0,org.apache.hadoop:hadoop-aws:3.5.0,io.delta:delta-spark_4.3_2.13:4.5.0 pyspark-shell"
python partie5_pipeline.py --available-now
python partie5_pipeline.py --stage show
```

Les nouvelles publications modifient les nombres cumulés. Les journaux historiques et les résultats du rapport correspondent à l'expérience enregistrée du 18 décembre.

## Questions possibles du professeur

**Pourquoi Spark plutôt que MapReduce ?** Spark peut enchaîner les transformations et réutiliser des données intermédiaires en mémoire. Son API unifie batch, SQL, streaming et graphes, ce qui réduit les écritures entre jobs et permet des algorithmes itératifs.

**Pourquoi reduceByKey entraîne un shuffle ?** Les commandes d'une même ville doivent être regroupées dans la même partition pour effectuer l'agrégation globale. Le shuffle est une dépendance large et sépare les stages. Le lineage permet la reconstruction des partitions en cas de panne.

**Pourquoi l'expression native est-elle plus rapide que l'UDF Python ?** Catalyst peut analyser et optimiser when/otherwise et le moteur Spark peut l'exécuter dans la JVM. L'UDF implique la sérialisation et les échanges avec Python.

**Quel est le rôle du watermark ?** Le plus grand event_time observé moins dix minutes définit la limite utilisée pour fermer les fenêtres et borner l'état. Les événements tardifs peuvent encore être acceptés jusqu'à cette limite. Un message de 15 minutes de retard peut être rejeté si sa fenêtre a déjà été fermée, tandis que Bronze conserve le message brut.

**Quelle est la différence entre tumbling, sliding et session ?** Tumbling répartit les événements dans des fenêtres disjointes de 10 minutes. Sliding utilise des fenêtres de 10 minutes qui avancent toutes les 5 minutes. Session regroupe l'activité d'un livreur jusqu'à une inactivité de 5 minutes.

**Comment garantir exactement une fois ?** Kafka conserve les messages rejouables, Spark conserve offsets et état dans les checkpoints, le sink fichier publie ses commits et Delta Lake conserve son journal transactionnel. Le test de reprise a retrouvé toutes les clés distinctes Kafka. Les données invalides ou hors watermark peuvent être filtrées selon les règles métier.

**Pourquoi les offsets Spark diffèrent des consumer groups ?** Spark gère ses propres offsets dans le checkpoint. Kafka expose les commits de ses consommateurs classiques. Le groupe témoin a lu et committé les mêmes offsets que le checkpoint après le test.

**Comment éviter les collisions et les accès inter-tenant ?** Chaque identifiant contient le tenant et possède un VertexId numérique unique. Les arêtes sont vérifiées en reliant les deux extrémités aux sommets. Une relation inter-tenant non autorisée est enregistrée comme alerte puis exclue des analyses.

**GraphFrames ou GraphX ?** GraphFrames manipule des DataFrames et facilite les motifs déclaratifs. GraphX travaille avec des RDD et fournit des algorithmes comme PageRank et connectedComponents. Les degrés des 114 mêmes sommets concordent exactement ; la centralité aide à orienter l'analyse des privilèges.

**Pourquoi utiliser GitHub Actions ?** Le test Docker est exécuté sur un runner Linux indépendant du PC Windows. Les preuves sont archivées en artefacts. Une fois le workflow terminé, les conteneurs sont arrêtés automatiquement.
