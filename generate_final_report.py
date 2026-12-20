#!/usr/bin/env python3
"""Generate the final ten-page report from the actual execution evidence."""
import argparse
import json
import re
from pathlib import Path
from xml.sax.saxutils import escape

from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
from reportlab.lib.units import cm
from reportlab.platypus import (Image, PageBreak, Paragraph, SimpleDocTemplate, Spacer,
                               Table, TableStyle, Preformatted)


ROOT = Path(__file__).resolve().parent
BLUE = colors.HexColor('#163753')
TEAL = colors.HexColor('#107F80')
GRAY = colors.HexColor('#526273')
LIGHT = colors.HexColor('#EAF3F5')
styles = getSampleStyleSheet()
styles.add(ParagraphStyle(name='ReportTitle', fontName='Helvetica-Bold', fontSize=29, leading=34, textColor=BLUE))
styles.add(ParagraphStyle(name='ReportSubtitle', fontName='Helvetica', fontSize=13, leading=19, textColor=GRAY))
styles.add(ParagraphStyle(name='SectionTitle', fontName='Helvetica-Bold', fontSize=22, leading=27, spaceAfter=10, textColor=BLUE))
styles.add(ParagraphStyle(name='SectionSub', fontName='Helvetica-Bold', fontSize=12, leading=15, textColor=TEAL, spaceBefore=7, spaceAfter=5))
styles.add(ParagraphStyle(name='ReportBody', fontName='Helvetica', fontSize=11, leading=16, textColor=colors.HexColor('#263442'), spaceAfter=8))
styles.add(ParagraphStyle(name='Small', fontName='Helvetica', fontSize=9, leading=12, textColor=GRAY, spaceAfter=6))
styles.add(ParagraphStyle(name='TableBody', fontName='Helvetica', fontSize=10, leading=12.5))
styles.add(ParagraphStyle(name='TableHead', fontName='Helvetica-Bold', fontSize=10, leading=12.5, textColor=colors.white))
styles.add(ParagraphStyle(name='CodeEvidence', fontName='Courier', fontSize=7.8, leading=10.1, textColor=BLUE, backColor=colors.HexColor('#F1F5F7'), borderPadding=7, spaceAfter=7))


def read(path):
    raw = path.read_bytes()
    return raw.decode('utf-16' if raw.startswith(b'\xff\xfe') else 'utf-8-sig', errors='replace')


def number(text, pattern, default='—'):
    m = re.search(pattern, text, flags=re.MULTILINE)
    return m.group(1) if m else default


def build(report_path, run_dir, run_id, validated):
    rdd = read(run_dir / 'partie2.log')
    df = read(run_dir / 'partie3.log')
    cluster = read(run_dir / 'partie1.log')
    counts = json.loads((ROOT / 'preuves/jalon2_verification.json').read_text(encoding='utf-8'))
    graphx_path = run_dir / 'partie6-graphx.log'
    graphx = read(graphx_path if graphx_path.exists() else ROOT / 'preuves/partie6_graphx.log')
    graphframes_path = run_dir / 'partie6-graphframes.log'
    graphframes = read(graphframes_path) if graphframes_path.exists() else ''
    story = []
    width = A4[0] - 3.4 * cm

    def p(value, style='ReportBody'):
        story.append(Paragraph(escape(str(value)), styles[style]))

    def title(part, heading):
        p(part.upper(), 'SectionSub')
        p(heading, 'SectionTitle')

    def sub(heading):
        p(heading, 'SectionSub')

    def code(value):
        story.append(Preformatted(value, styles['CodeEvidence'], maxLineLength=108))

    def table(rows, widths=None):
        values = [[Paragraph(escape(str(value)), styles['TableHead' if row_index == 0 else 'TableBody'])
                   for value in row] for row_index, row in enumerate(rows)]
        t = Table(values, colWidths=[width * item for item in widths] if widths else None, hAlign='LEFT')
        t.setStyle(TableStyle([
            ('BACKGROUND', (0, 0), (-1, 0), BLUE), ('VALIGN', (0, 0), (-1, -1), 'TOP'),
            ('ROWBACKGROUNDS', (0, 1), (-1, -1), [colors.white, LIGHT]),
            ('LEFTPADDING', (0, 0), (-1, -1), 7), ('RIGHTPADDING', (0, 0), (-1, -1), 7),
            ('TOPPADDING', (0, 0), (-1, -1), 5), ('BOTTOMPADDING', (0, 0), (-1, -1), 5),
            ('LINEBELOW', (0, 0), (-1, 0), 0.5, TEAL),
        ]))
        story.extend([t, Spacer(1, 7)])

    def figure(paths, caption, height=6.0 * cm):
        path = next((path for path in paths if path.exists()), None)
        if path is None:
            return False
        img = Image(str(path))
        scale = min(width / img.imageWidth, height / img.imageHeight)
        img.drawWidth, img.drawHeight = img.imageWidth * scale, img.imageHeight * scale
        story.append(img)
        p(caption, 'Small')
        return True

    def page():
        story.append(PageBreak())

    # Page 1 — cover
    logo = ROOT / 'images/logo_emsi.png'
    if logo.exists():
        img = Image(str(logo), width=4.6 * cm, height=2.2 * cm, kind='proportional')
        img.hAlign = 'LEFT'
        story.append(img)
    story.append(Spacer(1, 1.5 * cm))
    p('ÉCOLE MAROCAINE DES SCIENCES DE L’INGÉNIEUR', 'SectionSub')
    p('Plateforme Big Data pour un SaaS multi-tenant', 'ReportTitle')
    p('Analyse en temps réel avec Apache Spark, Kafka, MinIO, Delta Lake, GraphFrames et GraphX', 'ReportSubtitle')
    story.append(Spacer(1, 1.2 * cm))
    table([['Rapport final', 'Jalons 1 et 2 — six parties'], ['Module', 'Écosystème Big Data 2'],
           ['Binôme', 'MOKADAMI Zouhair — MHAMDI ALAOUI Hamza'], ['Classe', '5 SDIA 7 — EMSI Casablanca'],
           ['Année universitaire', '2026–2027'], ['Date de rendu', '20 décembre 2026']], [.32, .68])
    story.append(Spacer(1, 0.7 * cm))
    p('Le projet met en œuvre une chaîne analytique distribuée allant de la collecte de commandes à la production d’indicateurs durables et à l’analyse des droits d’accès par tenant.')
    p('Dépôt GitHub · zouh23/bigdata-saas-multitenant', 'Small')
    page()

    # Page 2 — Part 1
    title('Partie 1', 'Architecture et environnement distribué')
    code('Producteur Python -> Kafka (orders, 3 partitions) -> Spark Structured Streaming\n'
         '                      Spark RDD / SQL       |      GraphFrames / GraphX\n'
         '                  MinIO : Bronze JSON -> Silver Parquet -> Gold Delta / Parquet')
    p('Le Master Spark Standalone alloue les ressources de deux Workers. Le Driver construit les plans et le DAG, le SparkContext coordonne les jobs et les Executors exécutent les tâches distribuées, gèrent le cache et échangent les données lors du shuffle.')
    p('MapReduce multiplie les écritures intermédiaires entre jobs, ce qui augmente la latence des agrégations successives. Spark peut conserver des données intermédiaires en mémoire. Son moteur unifié permet aussi de gérer les micro-batches et les algorithmes itératifs de graphe.')
    table([['Composant', 'Configuration Docker'], ['Spark', '3.5.0 / Scala 2.12 / Java 17 / Python 3.10'],
           ['Cluster', '1 Master, 2 Workers, 4 cœurs, 4 Gio'], ['Kafka', 'Confluent 7.5.0, KRaft, 3 partitions'],
           ['MinIO / Jupyter', 'MinIO et MC compilés (octobre 2023), Jupyter Spark 3.5']], [.32, .68])
    p('Métadonnées SparkSession : master spark://spark-master:7077, application Projet_SaaS_MultiTenant_Partie1, sc.defaultParallelism = ' + number(cluster, r'parallélisme:\s*(\d+)') + ' lors de l’initialisation.', 'Small')
    if figure([run_dir / 'spark-master-docker.png'], 'Figure 1 — interface du Master Spark sur le runner GitHub Actions.', 8.0 * cm):
        pass
    else:
        figure([ROOT / 'preuves/spark_master_reprise.png', ROOT / 'preuves/spark_master_reel.png'], 'Figure 1 — interface Spark Standalone du test Windows. Le JSON du runner confirme aussi deux Workers actifs.', 8.0 * cm)
    p('Exécution Docker distante sur GitHub Actions. Le runtime Windows (Spark 4.3.0, Scala 2.13, Java 25) a servi aux essais complémentaires de reprise et d’analyse.', 'Small')
    page()

    # Page 3 — Part 2
    title('Partie 2', 'Traitement batch avec SparkCore RDD')
    total = number(rdd, r'Nombre total de lignes lues dans le fichier brut\s*:\s*(\d+)')
    delivered = number(rdd, r'Nombre de commandes livrées.*?:\s*(\d+)')
    rdd_time = number(rdd, r'Temps total d.exécution Partie 2 \(RDD\)\s*:\s*([\d.]+)')
    p(f'Le jeu de données Docker contient {total} événements, dont {delivered} livraisons. La lecture textFile suivie de map(json.loads) et filter sélectionne les commandes DELIVERED. Le calcul panier moyen agrège le couple (somme, nombre) en un passage.')
    rows = [['Ville', 'CA (MAD)', 'Livrées', 'Panier (MAD)']]
    for match in re.finditer(r'^([\w]+)\s*\|\s*([\d.]+) MAD\s*\|\s*(\d+)\s*\|\s*([\d.]+) MAD', rdd, re.M):
        rows.append(list(match.groups()))
    table(rows, [.27, .29, .2, .24])
    top = [(m.group(2), m.group(3)) for m in re.finditer(r'^\s*(\d+)\s*\|\s*(R-\d+)\s*\|\s*(\d+)\s*$', rdd, re.M)]
    p('Top 5 restaurants par livraisons — ' + ', '.join(f'{rid} ({count})' for rid, count in top) + '.', 'Small')
    p('map, filter et reduceByKey sont des transformations paresseuses. count, collect et takeOrdered déclenchent les jobs. reduceByKey impose un shuffle pour regrouper les clés et crée une frontière entre deux stages. Le lineage permet de recalculer une partition perdue à partir des dépendances. Le traitement complet prend ' + rdd_time + ' s.')
    jobs_path = run_dir / 'spark-jobs-rdd.json'
    if jobs_path.exists():
        jobs = json.loads(jobs_path.read_text(encoding='utf-8'))
        stages = len({stage for job in jobs for stage in job.get('stageIds', [])})
        p(f'Historique Spark UI : {len(jobs)} jobs, {stages} stages distincts. Le job représenté contient {max(len(job.get("stageIds", [])) for job in jobs)} stages.', 'Small')
    if not figure([run_dir / 'spark-dag-rdd-replay.png', run_dir / 'spark-dag-rdd.png'], 'Figure 2 — DAG et stages d’un job RDD (interface Spark History et événements Docker réels).', 8.0 * cm):
        code('Lineage réel (toDebugString)\nPythonRDD -> MapPartitionsRDD -> ShuffledRDD\n  -> PairwiseRDD (reduceByKey) -> PythonRDD -> HadoopRDD')
        p('La sortie complète se trouve dans partie2.log. Le journal des événements Spark permet de rejouer les détails du DAG.', 'Small')
    page()

    # Page 4 — Part 3
    title('Partie 3', 'Spark SQL et DataFrames')
    p('Deux schémas StructType décrivent les commandes et les 200 restaurants. Les colonnes montants et distance sont numériques. Les agrégations par ville en DataFrame et SQL concordent avec les RDD. La jointure sur restaurant_id enrichit les commandes et permet le CA par ville et catégorie.')
    category = re.search(r'\|category\s*\|city\s*\|ca_total_mad\|nb_commandes\|\s*\n\+[^\n]+\n\|([^|]+)\|([^|]+)\|([^|]+)\|([^|]+)\|', df)
    if category:
        c, city, ca, n = (item.strip() for item in category.groups())
        p(f'Exemple de résultat category × city : {c}, {city}, {ca} MAD et {n} commandes livrées.', 'Small')
    udf = number(df, r'Temps d.exécution avec UDF Python\s*:\s*([\d.]+)')
    native = number(df, r'Temps d.exécution sans UDF \(when/native\):\s*([\d.]+)')
    df_time = number(df, r'Temps total d.exécution Partie 3 \(DataFrames\)\s*:\s*([\d.]+)')
    table([['Mesure réelle', 'Durée'], ['RDD complet', rdd_time + ' s'], ['DataFrames complet', df_time + ' s'],
           ['UDF Python distance_band', udf + ' s'], ['Expression native when/otherwise', native + ' s']], [.66, .34])
    p('L’expression native évite les transferts et la sérialisation entre JVM et Python. Catalyst peut optimiser l’expression, tandis que le moteur Tungsten améliore l’exécution et la gestion mémoire. Les temps globaux ont des périmètres différents (jointure, benchmark et écritures supplémentaires dans la partie 3).')
    table([['RDD', 'DataFrame', 'Dataset (Scala)'], ['Objets et fonctions explicites', 'Schéma et expressions SQL', 'Typage statique via encoders'],
           ['Transformations RDD', 'Catalyst et Tungsten', 'Catalyst, Tungsten, encoders']], [.32, .34, .34])
    sub('Plan physique réellement observé')
    code('== Optimized Logical Plan ==\nProject ...\n+- Join Inner, (restaurant_id#1 = restaurant_id#20)\n== Physical Plan ==\nAdaptiveSparkPlan\n+- BroadcastHashJoin [restaurant_id#1], [restaurant_id#20], Inner, BuildRight')
    p('Catalyst pousse les filtres vers la lecture JSON. Le référentiel restaurants est diffusé aux Executors par broadcast. Le résultat Parquet est partitionné par les six villes et transféré dans Silver.')
    figure([run_dir / 'spark-dag-dataframe-replay.png', run_dir / 'spark-dag-dataframe.png'], 'Figure 3 — DAG Spark SQL issu des événements Docker dans Spark History.', 6.2 * cm)
    page()

    # Page 5 — Part 4
    title('Partie 4', 'Ingestion et Structured Streaming')
    p('Kafka publie des messages JSON. Spark traite la table infinie par micro-batches de cinq secondes, parse value avec from_json et convertit event_time en timestamp UTC. Quatre sorties ont leur propre checkpoint.')
    table([['Requête', 'Mode / destination'], ['orders_console', 'append — événements typés'], ['orders_bronze', 'append — JSONL bruts dans MinIO'],
           ['counts_city_status', 'complete — comptage cumulé par ville et statut'], ['watermark_windows', 'update — agrégation fenêtrée avec watermark']], [.40, .60])
    p('Append publie les lignes nouvelles, update les lignes modifiées, complete l’ensemble de la table agrégée. Le trigger processingTime déclenche les lots périodiques. Le traitement continuous est expérimental et offre une garantie au moins une fois pour les opérateurs compatibles.')
    p('Le journal orders_console du 18/12 enregistre cinq lots de 614, 8, 100, 99 et 23 événements.', 'Small')
    figure([ROOT / 'preuves/extrait_streaming_console.png'], 'Extrait du journal réel du sink console, deux micro-batches.', 2.6 * cm)
    sub('Expérience sur un événement tardif')
    code('12:00 -> 12:30 -> 12:31 : watermark = 12:21 UTC\nÉvénement suivant : 12:16 UTC (15 minutes de retard)\nnumRowsDroppedByWatermark = 1 ; Bronze contient les 4 messages')
    p('Le watermark dépend du plus grand event_time observé. La fenêtre 12:10–12:20 est fermée au moment où le message retardé arrive. La requête fenêtrée l’écarte. Bronze conserve le message original.')
    figure([ROOT / 'preuves/minio_bronze_reel.png'], 'Figure 4 — objets JSONL Bronze visibles dans la console MinIO réelle.', 4.8 * cm)
    p('Le producteur a publié 232 messages en 12 secondes (19,3 messages/s, démarrage inclus). Le test contrôlé du watermark est conservé dans partie4_kafka.log.', 'Small')
    page()

    # Page 6 — Part 5 pipeline and windows
    title('Partie 5', 'Silver, Gold et indicateurs temporels')
    p('Silver filtre les champs invalides, applique dropDuplicatesWithinWatermark sur (order_id, status), enrichit les messages par jointure stream-static et ajoute distance_band ainsi que la date. Les fichiers Parquet sont partitionnés par city et date. Les requêtes Gold lisent Silver et disposent de checkpoints séparés.')
    table([['Fenêtre', 'Mesure et format', 'Lignes finalisées'], ['Tumbling 10 min', 'Nombre d’événements et CA DELIVERED, Delta', counts['tumbling_rows']],
           ['Sliding 10 min / 5 min', 'Annulations / événements × 100, Parquet', counts['sliding_rows']],
           ['Session, inactivité 5 min', 'Durée par courier_id, Parquet', counts['session_rows']]], [.29, .52, .19])
    p('Exemple local pour Casablanca, de 21:30 à 21:40 UTC : 86 événements et 13 896,57 MAD de CA. La fenêtre glissante 21:35–21:45 compte 6 annulations sur 86 événements, soit 6,98 %. Pour L-CAS-04, la session dure 308 s dont 8 s entre la première et la dernière activité.')
    sub('Historique Delta Lake')
    code('DESCRIBE HISTORY delta.`s3a://lake/gold/kpi_city_10min`\nversion 0  STREAMING UPDATE  numOutputRows = 0\nversion 1  STREAMING UPDATE  numOutputRows = 17')
    figure([ROOT / 'preuves/jalon2_minio_gold.png'], 'Figure 5 — couche Gold contenant les trois familles de KPI et graph_analysis.', 8.0 * cm)
    p('Résultats de l’essai Windows du 18/12. Les fenêtres sont publiées en append après fermeture par le watermark.', 'Small')
    page()

    # Page 7 — Part 5 recovery
    title('Partie 5 · suite', 'Reprise sur checkpoint et fiabilité')
    p('Le flux Silver est arrêté, le producteur continue pendant 120,06 s, puis Silver reprend depuis son checkpoint. Les offsets Kafka sont comparés aux commits et aux données réellement écrites.')
    table([['Mesure', 'Avant arrêt', 'Après reprise'], ['Partition 0', '274', '1094'], ['Partition 1', '310', '1065'], ['Partition 2', '260', '1062'],
           ['Messages Kafka', '844', '3221'], ['Clés Silver distinctes', '824', '3161'], ['Doublons dans Silver', '0', '0']], [.48, .26, .26])
    p('Le producteur a publié 2 377 messages pendant l’arrêt. Spark reprend au batch 2, retire 40 doublons supplémentaires et n’abandonne aucun événement par watermark pendant cette expérience. Les 60 doublons cumulés sont éliminés et aucune clé distincte Kafka ne manque dans Silver.')
    code('Offset checkpoint 0 : {"orders":{"0":274,"1":310,"2":260}}\nOffset checkpoint 2 : {"orders":{"0":1094,"1":1065,"2":1062}}\n'
         'GROUP               PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG\n'
         'jalon2-observation  0          1094            1094            0\n'
         'jalon2-observation  1          1065            1065            0\n'
         'jalon2-observation  2          1062            1062            0')
    p('Le groupe témoin kafka-consumer-groups a committé ses offsets indépendamment. Spark utilise ses checkpoints pour reprendre les offsets et son état. Kafka fournit une source rejouable, le sink Parquet tient un journal de fichiers committés et Delta Lake une transaction par micro-batch. Ces mécanismes permettent une écriture exactement une fois dans les conditions testées. Le sink console peut réafficher les résultats après reprise.')
    p('Vérification Docker indépendante : 26 messages pour 24 clés distinctes, 24 lignes Silver, zéro clé manquante et zéro doublon.', 'Small')
    page()

    # Page 8 — GraphFrames
    title('Partie 6', 'Modèle multi-tenant et GraphFrames')
    p('Le jeu synthétique déterministe contient trois tenants, chacun avec 20 utilisateurs, 6 rôles et 12 ressources. Le préfixe tenant et le VertexId numérique global évitent les collisions. Les relations modélisent HAS_ROLE et CAN_ACCESS.')
    table([['Table', 'Schéma'], ['Sommets', 'id, vertex_id (Long), tenant_id, type, label'],
           ['Arêtes', 'src, dst, relationship, authorised (brut) ; src_id, dst_id, tenant_id (Silver)']], [.26, .74])
    code('GraphFrame(vertices, edges)\nfind("(u)-[ur]->(r); (r)-[rr]->(s)")\nfiltre : ur.relationship=HAS_ROLE et rr.relationship=CAN_ACCESS\ninDegrees / outDegrees / degree')
    table([['Tenant', 'Sommets', 'Arêtes valides', 'Motifs'], ['tenant_a', '38', '46', '84'], ['tenant_b', '38', '49', '100'],
           ['tenant_c', '38', '43', '75'], ['Total', '114', '138', '259']], [.30, .23, .24, .23])
    p('Exemple de motif retourné : tenant_a:user:00 → tenant_a:role:00 → tenant_a:resource:06.', 'Small')
    figure([run_dir / 'graphe_tenant_a.png', ROOT / 'preuves/graphe_tenant_a.png'], 'Figure 6 — sous-graphe réel tenant_a:user:00, cinq rôles et dix ressources accessibles.', 9.0 * cm)
    page()

    # Page 9 — GraphX
    title('Partie 6 · suite', 'GraphX, comparaison et anomalies')
    p('GraphX charge les mêmes sommets et arêtes Parquet, convertit les identifiants numériques en VertexId, puis construit un Graph par tenant. Les degrés, connectedComponents et pageRank(0.001) sont calculés en Scala.')
    table([['Tenant', 'Composantes', 'Sommets comparés', 'Écarts'], ['tenant_a', '3', '38', '0'], ['tenant_b', '2', '38', '0'],
           ['tenant_c', '3', '38', '0'], ['Total', '8', '114', '0']], [.28, .25, .26, .21])
    rank = next((line.strip() for line in graphx.splitlines() if 'tenant_c:role:01' in line and '|' in line), '')
    if rank:
        code('Extrait réel GraphX :\n' + rank)
    p('La comparaison des API oppose les motifs déclaratifs et les DataFrames optimisés de GraphFrames aux RDD et algorithmes de graphe de GraphX. Sur Windows, GraphFrames a pris 260,087 s au premier passage et 4,901 s avec cache, tandis que GraphX a pris 21,826 s avec PageRank, composantes et exports. Les périmètres de calcul diffèrent.')
    docker_gf = number(graphframes, r'Temps GraphFrames \(analyses et exports\)\s*:\s*([\d.,]+)')
    docker_gx = number(graphx, r'Temps GraphX \(analyses et exports\)\s*:\s*([\d.,]+)')
    if validated and docker_gf != '—' and docker_gx != '—':
        p(f'Sur le cluster Docker : GraphFrames {docker_gf} s et GraphX {docker_gx} s, exports compris.', 'Small')
    table([['Règle', 'Anomalies observées'], ['Au moins 4 rôles', 'tenant_a:user:00 — 5 rôles'], ['Au moins 4 rôles par ressource', 'tenant_b:resource:00 — 6 ; tenant_c:resource:09 — 4'],
           ['Au moins 9 ressources accessibles', 'tenant_a:user:00 — 10'], ['Lien inter-tenant', 'tenant_a:user:01 → tenant_b:role:00 — rejeté']], [.40, .60])
    p('Le graphe nettoyé contient zéro arête inter-tenant. PageRank décrit la centralité structurelle. Les cinq alertes appellent une vérification des politiques de droits réelles et les seuils sont pédagogiques.')
    figure([ROOT / 'preuves/jalon2_minio_graph.png'], 'Figure 7 — exports Parquet des analyses et comparaison visibles dans MinIO.', 4.5 * cm)
    page()

    # Page 10 — deployment, evidence and limits
    title('Conclusion', 'Reproductibilité et preuves de validation')
    p('La chaîne traite des événements Kafka en batch et en streaming, conserve les données brutes et nettoyées dans MinIO, produit des KPI transactionnels et analyse les relations d’accès par tenant. Les six scripts PySpark et le programme Scala sont disponibles dans le dépôt.')
    table([['Runtime', 'Dépendances'], ['Docker (Linux)', 'Spark 3.5.0, Scala 2.12, Delta 3.0.0, GraphFrames 0.12.3, Hadoop AWS 3.3.4'],
           ['Windows (tests complémentaires)', 'Spark 4.3.0, Scala 2.13, Delta 4.5.0, GraphFrames 0.12.3, Hadoop AWS 3.5.0']], [.38, .62])
    code('docker compose build minio\ndocker compose up -d\nspark-submit --packages ... partie5_pipeline.py --available-now\nspark-submit --packages io.graphframes:graphframes-spark3_2.12:0.12.3,...\n  partie6_graphframes.py\nspark-submit --class Partie6GraphX ... partie6-graphx.jar')
    sub('Dépôt et preuves')
    p('https://github.com/zouh23/bigdata-saas-multitenant')
    p(f'Workflow Docker : https://github.com/zouh23/bigdata-saas-multitenant/actions/runs/{run_id}', 'Small')
    if validated:
        p('Le workflow d’intégration a exécuté les six parties avec Docker Compose sur un runner Linux. Ses artefacts contiennent la preuve de démarrage, les journaux Spark, les résultats Bronze/Silver/Gold ainsi que les analyses de graphes.')
    else:
        graph_log = run_dir / 'partie6-graphframes.log'
        if graph_log.exists() and 'Temps GraphFrames' in read(graph_log):
            p('Docker a validé les parties 1 à 5 ainsi que GraphFrames. GraphX a été validé sous Windows et la vérification de son empaquetage Scala dans Docker reste en cours.')
        else:
            p('Docker a démarré et les parties 1 à 5 ont été vérifiées. Les graphes ont été vérifiés sous Windows. Le statut final du test GraphFrames/GraphX sous Docker reste à confirmer.')
    table([['Preuve', 'Fichier'], ['Spark UI / DAG', 'spark-master-docker.png, spark-dag-rdd-replay.png, spark-dag-dataframe-replay.png'],
           ['Batch / SQL / streaming', 'partie2.log, partie3.log, partie4.log'], ['Reprise et Delta', 'partie5_checkpoint_offsets.log, partie5_consumer_groups.log, partie5_verification.log'],
           ['Graphes / stockage', 'partie6-graphframes.log, partie6-graphx.log, minio-objects.log, jalon2_verification.json']], [.32, .68])
    p('Limites : les données sont synthétiques, le Kafka utilisé comporte un broker et les fenêtres ouvertes attendent l’avancement du watermark. Le déploiement local Docker nécessite la virtualisation ; GitHub Actions fournit un environnement Linux distant éphémère. Les preuves et le README décrivent les commandes de reproduction.')

    def footer(canvas, doc):
        canvas.setStrokeColor(TEAL)
        canvas.setLineWidth(.7)
        canvas.line(1.7 * cm, A4[1] - 1.35 * cm, A4[0] - 1.7 * cm, A4[1] - 1.35 * cm)
        canvas.setFont('Helvetica', 8)
        canvas.setFillColor(GRAY)
        canvas.drawString(1.7 * cm, A4[1] - 1.12 * cm, 'EMSI  |  Écosystème Big Data 2  |  Projet SaaS multi-tenant')
        canvas.drawString(1.7 * cm, .9 * cm, 'MOKADAMI Zouhair  -  MHAMDI ALAOUI Hamza')
        canvas.drawRightString(A4[0] - 1.7 * cm, .9 * cm, str(doc.page))

    doc = SimpleDocTemplate(str(report_path), pagesize=A4, topMargin=1.7 * cm, bottomMargin=1.45 * cm,
                            leftMargin=1.7 * cm, rightMargin=1.7 * cm,
                            title='Rapport final Big Data — SaaS multi-tenant', author='MOKADAMI Zouhair et MHAMDI ALAOUI Hamza')
    doc.build(story, onFirstPage=footer, onLaterPages=footer)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run-id', default='50640048013')
    parser.add_argument('--validated', action='store_true')
    parser.add_argument('--output', default='Rapport_Final_BigData_Mokadami_Mhamdi.pdf')
    args = parser.parse_args()
    build(ROOT / args.output, ROOT / 'preuves-docker' / f'run-{args.run_id}', args.run_id, args.validated)


if __name__ == '__main__':
    main()
