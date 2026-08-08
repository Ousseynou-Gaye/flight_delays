✈️ Flight Delays Analysis — Pipeline Spark + Cassandra
Mini-projet de traitement et stockage de données massives
L3 Data Science & Big Data / ISI Dakar — Semestre 6 — Big Data
📋 Table des matières
Contexte & Objectifs
Architecture technique
Technologies utilisées
Prérequis
Installation & Lancement
Structure du projet
Dataset
Modélisation NoSQL (Cassandra)
Traitement Spark
Résultats & Visualisations
Troubleshooting
Auteur
🎯 Contexte & Objectifs
Ce projet conclut la partie "Traitement et stockage de données massives" du cours (chapitres 3 — Apache Spark, et 4 — Bases NoSQL). L'objectif est de construire une chaîne de traitement de bout en bout :
Ingestion : lecture d'un jeu de données volumineux (5,8M+ lignes)
Traitement : nettoyage, transformation et agrégation avec Apache Spark
Stockage : persistance des résultats dans Apache Cassandra
Visualisation : génération de graphiques analytiques
Objectifs pédagogiques
Manipuler l'API DataFrame / Spark SQL pour nettoyer et agréger des données
Concevoir un modèle de données adapté à une base NoSQL orientée colonnes
Connecter Spark à une base NoSQL et y écrire des résultats de traitement
Justifier des choix techniques (partitionnement, schéma, format de stockage)
🏗️ Architecture technique
plain
┌─────────────────┐     ┌──────────────────┐     ┌─────────────────┐     ┌──────────────┐
│   Dataset CSV   │────▶│  Apache Spark    │────▶│   Cassandra     │────▶│  Graphiques  │
│  (5,8M lignes)  │     │  Master + Worker │     │  (3 tables)     │     │   Matplotlib │
└─────────────────┘     └──────────────────┘     └─────────────────┘     └──────────────┘
                              Docker Compose
Flux de données
Ingestion : Spark lit les fichiers CSV (flights.csv, airlines.csv, airports.csv) depuis le volume Docker partagé
Nettoyage : suppression des lignes avec valeurs nulles, création du flag is_delayed (seuil : 15 min)
Enrichissement : jointures avec les tables de référence compagnies et aéroports
Agrégation : calcul de 3 indicateurs clés via groupBy et fonctions d'agrégation Spark
Persistance : écriture des agrégats dans Cassandra via le driver Python natif
Visualisation : génération de graphiques PNG depuis le conteneur Spark
Pourquoi Cassandra ?
Feuilles de calcul
Critère	Cassandra	MongoDB
Modèle de données	Colonnes (wide rows)	Documents (JSON)
Requêtes prévisibles	✅ Optimisé pour requêtes par clé de partition	Flexible mais moins prédictif
Écriture massive	✅ Très rapide (LSM tree)	Bon mais moins optimisé
Partitionnement natif	✅ Intégré	Sharding manuel
Adapté à notre cas	Requêtes par aéroport/jour/compagnie	Moins pertinent ici
Choix retenu : Cassandra pour son modèle orienté colonnes parfaitement adapté aux requêtes analytiques par dimensions (compagnie, aéroport, jour de semaine) et sa capacité d'écriture massive.
🛠️ Technologies utilisées
Feuilles de calcul
Technologie	Version	Rôle
Apache Spark	3.5.1	Traitement distribué (PySpark)
Apache Cassandra	4.1	Base NoSQL orientée colonnes
Python	3.8 (conteneur) / 3.13 (hôte)	Scripting & visualisation
Docker & Docker Compose	Latest	Conteneurisation & orchestration
Matplotlib	3.7.5	Génération de graphiques
Pandas	2.x	Manipulation des données agrégées
cassandra-driver	3.29.3	Connexion Python → Cassandra
📦 Prérequis
Docker Desktop installé et démarré
Minimum 4 Go de RAM alloués à Docker (Settings → Resources)
WSL2 activé (Windows)
Dataset : télécharger flights.csv, airlines.csv, airports.csv et les placer dans ./data/
🚀 Installation & Lancement
1. Cloner / préparer le projet
bash
cd flight-delays-project
2. Lancer l'infrastructure
bash
docker compose up -d
Vérifie que les conteneurs sont actifs :
bash
docker ps
Vous devez voir :
cassandra — Up (healthy)
spark-master — Up
spark-worker-1 — Up
3. Initialiser le schéma Cassandra
bash
docker exec -i cassandra cqlsh < cql/init.cql
Vérification :
bash
docker exec cassandra cqlsh -e "USE flight_delays; DESCRIBE TABLES;"
4. Installer les dépendances Python dans le conteneur Spark
bash
docker exec -u root spark-master pip install cassandra-driver pandas matplotlib
5. Exécuter le pipeline de traitement
bash
docker exec -it spark-master bash -c \
  "/opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    /opt/spark/scripts/process_delays.py"
Sortie attendue :
plain
============================================================
  LECTURE DES DATASETS
============================================================
Flights  : 5,819,079 lignes
Airlines : 14 lignes
Airports : 322 lignes

[1/3] Agrégation par COMPAGNIE...
[2/3] Agrégation par AÉROPORT...
[3/3] Agrégation par JOUR DE SEMAINE...

[4/4] Écriture dans Cassandra...
   → delays_by_airline : 162 lignes
   → delays_by_airport : 110,784 lignes
   → delays_by_weekday : 98 lignes

============================================================
  ✅ TRAITEMENT TERMINÉ AVEC SUCCÈS
============================================================
6. Générer les visualisations
bash
docker exec spark-master python3 /opt/spark/scripts/generate_charts.py
Les graphiques sont créés dans scripts/ :
charts_delays_by_airline.png
charts_delays_by_airport.png
charts_delays_by_weekday.png
7. Vérifier les données dans Cassandra
bash
docker exec -it cassandra cqlsh
sql
USE flight_delays;
SELECT airline_name, delay_rate, avg_arrival_delay 
FROM delays_by_airline 
LIMIT 5;

SELECT airport_name, delay_rate, avg_arrival_delay 
FROM delays_by_airport 
LIMIT 5;

SELECT day_name, delay_rate, avg_arrival_delay 
FROM delays_by_weekday;
📁 Structure du projet
plain
flight-delays-project/
│
├── docker-compose.yml          # Orchestration Docker (Spark + Cassandra)
│
├── cql/
│   └── init.cql                # Schéma Cassandra (keyspace + 3 tables)
│
├── scripts/
│   ├── process_delays.py       # Pipeline Spark principal
│   ├── generate_charts.py      # Génération des graphiques Matplotlib
│   ├── dashboard.py            # Dashboard Streamlit (optionnel)
│   ├── charts_delays_by_airline.png   # Résultat visuel
│   ├── charts_delays_by_airport.png   # Résultat visuel
│   └── charts_delays_by_weekday.png   # Résultat visuel
│
├── data/
│   ├── flights.csv             # Dataset principal (5,8M lignes)
│   ├── airlines.csv            # Référence compagnies (14 lignes)
│   └── airports.csv            # Référence aéroports (322 lignes)
│
└── README.md                   # Ce fichier
📊 Dataset
Feuilles de calcul
Fichier	Lignes	Description
flights.csv	5 819 079	Vols US 2015 avec retards, annulations, distances
airlines.csv	14	Codes IATA et noms des compagnies
airports.csv	322	Codes IATA, noms, villes et états des aéroports
Colonnes clés de flights.csv
YEAR, MONTH, DAY — Date du vol
AIRLINE — Code IATA de la compagnie
ORIGIN_AIRPORT — Aéroport de départ
ARRIVAL_DELAY — Retard à l'arrivée (en minutes)
DEPARTURE_DELAY — Retard au départ (en minutes)
DAY_OF_WEEK — Jour de la semaine (1=Lundi, 7=Dimanche)
🗄️ Modélisation NoSQL (Cassandra)
Keyspace
sql
CREATE KEYSPACE IF NOT EXISTS flight_delays
WITH REPLICATION = {
  'class': 'SimpleStrategy',
  'replication_factor': 1
};
Table 1 : delays_by_airline
Requête métier : "Quel est le taux de retard de chaque compagnie, par mois ?"
sql
CREATE TABLE IF NOT EXISTS delays_by_airline (
    airline_code TEXT,
    airline_name TEXT,
    year INT,
    month INT,
    total_flights BIGINT,
    delayed_flights BIGINT,
    delay_rate DOUBLE,
    avg_arrival_delay DOUBLE,
    avg_departure_delay DOUBLE,
    PRIMARY KEY ((airline_code), year, month)
) WITH CLUSTERING ORDER BY (year DESC, month DESC);
Partitionnement : airline_code (clé de partition) → tous les mois d'une même compagnie sont co-localisés.
Clustering : year DESC, month DESC → ordre chronologique inversé pour les requêtes récentes.
Table 2 : delays_by_airport
Requête métier : "Quel est le taux de retard par aéroport et par jour ?"
sql
CREATE TABLE IF NOT EXISTS delays_by_airport (
    airport_code TEXT,
    airport_name TEXT,
    flight_date DATE,
    total_flights BIGINT,
    delayed_flights BIGINT,
    delay_rate DOUBLE,
    avg_arrival_delay DOUBLE,
    avg_departure_delay DOUBLE,
    PRIMARY KEY ((airport_code), flight_date)
) WITH CLUSTERING ORDER BY (flight_date DESC);
Partitionnement : airport_code → requêtes rapides par aéroport.
Clustering : flight_date DESC → historique temporel par aéroport.
Table 3 : delays_by_weekday
Requête métier : "Quels jours de la semaine ont le plus de retards ?"
sql
CREATE TABLE IF NOT EXISTS delays_by_weekday (
    day_of_week INT,
    day_name TEXT,
    airline_code TEXT,
    airline_name TEXT,
    total_flights BIGINT,
    delayed_flights BIGINT,
    delay_rate DOUBLE,
    avg_arrival_delay DOUBLE,
    PRIMARY KEY ((day_of_week), airline_code)
);
Partitionnement : day_of_week (1-7) → tous les vols d'un même jour groupés.
Clustering : airline_code → comparaison inter-compagnies par jour.
Pourquoi pas de jointures CQL ?
Cassandra est optimisé pour les requêtes par clé de partition. Les jointures sont interdites par design. On a donc dénormalisé volontairement les données : chaque table contient déjà les noms des compagnies/aéroports (via les jointures Spark en amont) pour éviter toute jointure en lecture.
⚡ Traitement Spark
Architecture du job
plain
┌─────────────┐    ┌──────────────┐    ┌─────────────────┐    ┌─────────────┐
│   Read CSV  │───▶│   Cleanse    │───▶│   Enrich (join) │───▶│  Aggregate  │
│  5.8M rows  │    │  nulls, cast │    │ airlines,airports│    │  3 groupBy  │
└─────────────┘    └──────────────┘    └─────────────────┘    └──────┬──────┘
                                                                     │
                                                              ┌──────▼──────┐
                                                              │ Write to C* │
                                                              │  (Python)   │
                                                              └─────────────┘
Nettoyage
Python
flights_clean = flights.filter(
    (col("YEAR").isNotNull()) &
    (col("MONTH").isNotNull()) &
    (col("DAY").isNotNull()) &
    (col("AIRLINE").isNotNull()) &
    (col("ARRIVAL_DELAY").isNotNull())
).withColumn("flight_date", to_date(...)
).withColumn("is_delayed", when(col("ARRIVAL_DELAY") > 15, 1).otherwise(0))
Indicateurs calculés
Feuilles de calcul
Indicateur	Formule Spark
Taux de retard	avg("is_delayed") * 100
Retard moyen arrivée	avg("ARRIVAL_DELAY")
Retard moyen départ	avg("DEPARTURE_DELAY")
Nombre total de vols	count("*")
Nombre de vols retardés	sum("is_delayed")
Écriture dans Cassandra
Le connecteur Spark-Cassandra officiel (spark-cassandra-connector) présentait des conflits de classpath dans l'image apache/spark sous Docker Windows. Nous avons adopté une approche hybride :
Spark calcule les agrégations sur les 5,8M lignes (partie lourde, parallélisée)
Python natif (cassandra-driver) écrit les résultats agrégés (quelques milliers de lignes) dans Cassandra
Cette approche est valide car les données agrégées tiennent en mémoire et l'écriture est instantanée.
📈 Résultats & Visualisations
Statistiques globales
Feuilles de calcul
Métrique	Valeur
Vols analysés	5 819 079
Compagnies uniques	14
Aéroports uniques	322
Lignes agrégées (compagnies)	162
Lignes agrégées (aéroports)	110 784
Lignes agrégées (jours)	98
Graphiques générés
Taux de retard par compagnie — Barres horizontales avec code couleur (vert/orange/rouge selon le taux)
Taux de retard par aéroport — Top 15 aéroports les plus retardataires
Taux de retard par jour de semaine — Courbe avec zone remplie
Accès à l'UI Spark
Master UI : http://localhost:8080
Application UI : http://localhost:4040 (pendant l'exécution)
🔧 Troubleshooting
Cassandra ne démarre pas
Symptôme : container is not running
Cause : Cassandra consomme trop de RAM par défaut (8 Go)
Solution : Le docker-compose.yml limite à 512 Mo de heap + 1,5 Go de container
Erreur Ivy (NoClassDefFoundError)
Symptôme : Le connecteur Spark-Cassandra ne se télécharge pas
Cause : Permissions en écriture refusées dans /home/spark/.ivy2
Solution : Utiliser --conf spark.jars.ivy=/tmp/ivy ou l'approche hybride Python
Driver Cassandra incompatible Python 3.12+
Symptôme : Unable to load a default connection class
Cause : Le module asyncore a été supprimé en Python 3.12
Solution : Utiliser scylla-driver (fork compatible) ou exécuter les scripts dans le conteneur Docker
Connexion refusée depuis le conteneur Spark
Symptôme : ConnectionRefusedError vers Cassandra
Cause : localhost dans le conteneur ne pointe pas vers le conteneur Cassandra
Solution : Utiliser le hostname Docker cassandra (résolution DNS interne)
📚 Références
Apache Spark Documentation
DataStax Spark Cassandra Connector
Apache Cassandra Documentation
BTS On-Time Performance Data
Kaggle Flight Delays 2015
👤 Auteur
Nom : [Ousseynou GAYE]
Formation : L3 Data Science & Big Data — Semestre 6
Date : Août 2026
Ce projet a été réalisé dans le cadre du cours de Big Data. Toutes les technologies utilisées sont open-source et déployées via Docker pour garantir la reproductibilité.#   f l i g h t _ d e l a y s  
 