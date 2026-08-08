✈️ Flight Delays Analysis — Pipeline Spark + Cassandra
Mini-projet de traitement et stockage de donnees massives
Licence 3 Data Science — Semestre 6 — Big Data
📋 Table des matieres
Contexte & Objectifs
Architecture technique
Technologies utilisees
Prerequis
Installation & Lancement
Structure du projet
Dataset
Modelisation NoSQL (Cassandra)
Traitement Spark
Resultats & Visualisations
Troubleshooting
Auteur
🎯 Contexte & Objectifs
Ce projet conclut la partie "Traitement et stockage de donnees massives" du cours (chapitres 3 — Apache Spark, et 4 — Bases NoSQL). L'objectif est de construire une chaine de traitement de bout en bout :
Ingestion : lecture d'un jeu de donnees volumineux (5,8M+ lignes)
Traitement : nettoyage, transformation et agregation avec Apache Spark
Stockage : persistance des resultats dans Apache Cassandra
Visualisation : generation de graphiques analytiques
Objectifs pedagogiques
Manipuler l'API DataFrame / Spark SQL pour nettoyer et agreger des donnees
Concevoir un modele de donnees adapte a une base NoSQL orientee colonnes
Connecter Spark a une base NoSQL et y ecrire des resultats de traitement
Justifier des choix techniques (partitionnement, schema, format de stockage)
🏗️ Architecture technique
plain
┌─────────────────┐     ┌──────────────────┐     ┌─────────────────┐     ┌──────────────┐
│   Dataset CSV   │────▶│  Apache Spark    │────▶│   Cassandra     │────▶│  Graphiques  │
│  (5,8M lignes)  │     │  Master + Worker │     │  (3 tables)     │     │   Matplotlib │
└─────────────────┘     └──────────────────┘     └─────────────────┘     └──────────────┘
                              Docker Compose
Flux de donnees
Ingestion : Spark lit les fichiers CSV (flights.csv, airlines.csv, airports.csv) depuis le volume Docker partage
Nettoyage : suppression des lignes avec valeurs nulles, creation du flag is_delayed (seuil : 15 min)
Enrichissement : jointures avec les tables de reference compagnies et aeroports
Agregation : calcul de 3 indicateurs cles via groupBy et fonctions d'agregation Spark
Persistance : ecriture des agregats dans Cassandra via le driver Python natif
Visualisation : generation de graphiques PNG depuis le conteneur Spark
Pourquoi Cassandra ?
Feuilles de calcul
Critere	Cassandra	MongoDB
Modele de donnees	Colonnes (wide rows)	Documents (JSON)
Requetes previsibles	Optimise pour requetes par cle de partition	Flexible mais moins predictif
Ecriture massive	Tres rapide (LSM tree)	Bon mais moins optimise
Partitionnement natif	Integre	Sharding manuel
Adapte a notre cas	Requetes par aeroport/jour/compagnie	Moins pertinent ici
Choix retenu : Cassandra pour son modele oriente colonnes parfaitement adapte aux requetes analytiques par dimensions (compagnie, aeroport, jour de semaine) et sa capacite d'ecriture massive.
🛠️ Technologies utilisees
Feuilles de calcul
Technologie	Version	Role
Apache Spark	3.5.1	Traitement distribue (PySpark)
Apache Cassandra	4.1	Base NoSQL orientee colonnes
Python	3.8 (conteneur) / 3.13 (hote)	Scripting & visualisation
Docker & Docker Compose	Latest	Conteneurisation & orchestration
Matplotlib	3.7.5	Generation de graphiques
Pandas	2.x	Manipulation des donnees agreges
cassandra-driver	3.29.3	Connexion Python vers Cassandra
📦 Prerequis
Docker Desktop installe et demarre
Minimum 4 Go de RAM alloues a Docker (Settings → Resources)
WSL2 active (Windows)
Dataset : telecharger flights.csv, airlines.csv, airports.csv et les placer dans ./data/
🚀 Installation & Lancement
1. Cloner / preparer le projet
bash
cd flight-delays-project
2. Lancer l'infrastructure
bash
docker compose up -d
Verifie que les conteneurs sont actifs :
bash
docker ps
Vous devez voir :
cassandra — Up (healthy)
spark-master — Up
spark-worker-1 — Up
3. Initialiser le schema Cassandra
bash
docker exec -i cassandra cqlsh < cql/init.cql
Verification :
bash
docker exec cassandra cqlsh -e "USE flight_delays; DESCRIBE TABLES;"
4. Installer les dependances Python dans le conteneur Spark
bash
docker exec -u root spark-master pip install cassandra-driver pandas matplotlib
5. Executer le pipeline de traitement
bash
docker exec -it spark-master bash -c   "/opt/spark/bin/spark-submit     --master spark://spark-master:7077     /opt/spark/scripts/process_delays.py"
Sortie attendue :
plain
============================================================
  LECTURE DES DATASETS
============================================================
Flights  : 5,819,079 lignes
Airlines : 14 lignes
Airports : 322 lignes

[1/3] Agregation par COMPAGNIE...
[2/3] Agregation par AEROPORT...
[3/3] Agregation par JOUR DE SEMAINE...

[4/4] Ecriture dans Cassandra...
   → delays_by_airline : 162 lignes
   → delays_by_airport : 110,784 lignes
   → delays_by_weekday : 98 lignes

============================================================
  ✅ TRAITEMENT TERMINE AVEC SUCCES
============================================================
6. Generer les visualisations
bash
docker exec spark-master python3 /opt/spark/scripts/generate_charts.py
Les graphiques sont crees dans scripts/ :
charts_delays_by_airline.png
charts_delays_by_airport.png
charts_delays_by_weekday.png
7. Verifier les donnees dans Cassandra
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
│   └── init.cql                # Schema Cassandra (keyspace + 3 tables)
│
├── scripts/
│   ├── process_delays.py       # Pipeline Spark principal
│   ├── generate_charts.py      # Generation des graphiques Matplotlib
│   ├── dashboard.py            # Dashboard Streamlit (optionnel)
│   ├── charts_delays_by_airline.png   # Resultat visuel
│   ├── charts_delays_by_airport.png   # Resultat visuel
│   └── charts_delays_by_weekday.png   # Resultat visuel
│
├── data/
│   ├── flights.csv             # Dataset principal (5,8M lignes)
│   ├── airlines.csv            # Reference compagnies (14 lignes)
│   └── airports.csv            # Reference aeroports (322 lignes)
│
└── README.md                   # Ce fichier
📊 Dataset
Feuilles de calcul
Fichier	Lignes	Description
flights.csv	5 819 079	Vols US 2015 avec retards, annulations, distances
airlines.csv	14	Codes IATA et noms des compagnies
airports.csv	322	Codes IATA, noms, villes et etats des aeroports
Colonnes cles de flights.csv
YEAR, MONTH, DAY — Date du vol
AIRLINE — Code IATA de la compagnie
ORIGIN_AIRPORT — Aeroport de depart
ARRIVAL_DELAY — Retard a l'arrivee (en minutes)
DEPARTURE_DELAY — Retard au depart (en minutes)
DAY_OF_WEEK — Jour de la semaine (1=Lundi, 7=Dimanche)
🗄️ Modelisation NoSQL (Cassandra)
Keyspace
sql
CREATE KEYSPACE IF NOT EXISTS flight_delays
WITH REPLICATION = {
  'class': 'SimpleStrategy',
  'replication_factor': 1
};
Table 1 : delays_by_airline
Requete metier : "Quel est le taux de retard de chaque compagnie, par mois ?"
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
Partitionnement : airline_code (cle de partition) → tous les mois d'une meme compagnie sont co-localises.
Clustering : year DESC, month DESC → ordre chronologique inverse pour les requetes recentes.
Table 2 : delays_by_airport
Requete metier : "Quel est le taux de retard par aeroport et par jour ?"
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
Partitionnement : airport_code → requetes rapides par aeroport.
Clustering : flight_date DESC → historique temporel par aeroport.
Table 3 : delays_by_weekday
Requete metier : "Quels jours de la semaine ont le plus de retards ?"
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
Partitionnement : day_of_week (1-7) → tous les vols d'un meme jour groupes.
Clustering : airline_code → comparaison inter-compagnies par jour.
Pourquoi pas de jointures CQL ?
Cassandra est optimise pour les requetes par cle de partition. Les jointures sont interdites par design. On a donc denormalise volontairement les donnees : chaque table contient deja les noms des compagnies/aeroports (via les jointures Spark en amont) pour eviter toute jointure en lecture.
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
Indicateurs calcules
Feuilles de calcul
Indicateur	Formule Spark
Taux de retard	avg("is_delayed") * 100
Retard moyen arrivee	avg("ARRIVAL_DELAY")
Retard moyen depart	avg("DEPARTURE_DELAY")
Nombre total de vols	count("*")
Nombre de vols retardes	sum("is_delayed")
Ecriture dans Cassandra
Le connecteur Spark-Cassandra officiel (spark-cassandra-connector) presentait des conflits de classpath dans l'image apache/spark sous Docker Windows. Nous avons adopte une approche hybride :
Spark calcule les agregations sur les 5,8M lignes (partie lourde, parallelisee)
Python natif (cassandra-driver) ecrit les resultats agreges (quelques milliers de lignes) dans Cassandra
Cette approche est valide car les donnees agreges tiennent en memoire et l'ecriture est instantanee.
📈 Resultats & Visualisations
Statistiques globales
Feuilles de calcul
Metrique	Valeur
Vols analyses	5 819 079
Compagnies uniques	14
Aeroports uniques	322
Lignes agreges (compagnies)	162
Lignes agreges (aeroports)	110 784
Lignes agreges (jours)	98
Graphiques generes
Taux de retard par compagnie — Barres horizontales avec code couleur (vert/orange/rouge selon le taux)
Taux de retard par aeroport — Top 15 aeroports les plus retardataires
Taux de retard par jour de semaine — Courbe avec zone remplie
Acces a l'UI Spark
Master UI : http://localhost:8080
Application UI : http://localhost:4040 (pendant l'execution)
🔧 Troubleshooting
Cassandra ne demarre pas
Symptome : container is not running
Cause : Cassandra consomme trop de RAM par defaut (8 Go)
Solution : Le docker-compose.yml limite a 512 Mo de heap + 1,5 Go de container
Erreur Ivy (NoClassDefFoundError)
Symptome : Le connecteur Spark-Cassandra ne se telecharge pas
Cause : Permissions en ecriture refusees dans /home/spark/.ivy2
Solution : Utiliser --conf spark.jars.ivy=/tmp/ivy ou l'approche hybride Python
Driver Cassandra incompatible Python 3.12+
Symptome : Unable to load a default connection class
Cause : Le module asyncore a ete supprime en Python 3.12
Solution : Utiliser scylla-driver (fork compatible) ou executer les scripts dans le conteneur Docker
Connexion refusee depuis le conteneur Spark
Symptome : ConnectionRefusedError vers Cassandra
Cause : localhost dans le conteneur ne pointe pas vers le conteneur Cassandra
Solution : Utiliser le hostname Docker cassandra (resolution DNS interne)
📚 References
Apache Spark Documentation
DataStax Spark Cassandra Connector
Apache Cassandra Documentation
BTS On-Time Performance Data
Kaggle Flight Delays 2015
👤 Auteur
Nom : [Ousseynou GAYE]
Formation : L3 Data Science — Semestre 6
Date : Aout 2026
Ce projet a ete realise dans le cadre du cours de Big Data. Toutes les technologies utilisees sont open-source et deployees via Docker pour garantir la reproductibilite.