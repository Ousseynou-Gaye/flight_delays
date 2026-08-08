import streamlit as st
from cassandra.cluster import Cluster
import pandas as pd

st.set_page_config(page_title="Flight Delays Dashboard", layout="wide")
st.title("✈️ Analyse des Retards de Vols — Cassandra")

# Connexion directe (pas de cache)
try:
    cluster = Cluster(["localhost"], port=9042)
    session = cluster.connect("flight_delays")
    st.success("✅ Connecté à Cassandra")
except Exception as e:
    st.error(f"❌ Erreur connexion Cassandra : {e}")
    st.stop()

# ── 1. Par compagnie ──
st.header("1. Taux de retard par compagnie aérienne")
rows = list(session.execute("SELECT airline_name, delay_rate, avg_arrival_delay, total_flights FROM delays_by_airline"))
df = pd.DataFrame(rows).sort_values("delay_rate", ascending=False)
st.dataframe(df.head(15), use_container_width=True)

# ── 2. Par aéroport ──
st.header("2. Taux de retard par aéroport")
rows = list(session.execute("SELECT airport_name, delay_rate, avg_arrival_delay, total_flights FROM delays_by_airport"))
df = pd.DataFrame(rows).sort_values("delay_rate", ascending=False)
st.dataframe(df.head(20), use_container_width=True)

# ── 3. Par jour de semaine ──
st.header("3. Taux de retard par jour de semaine")
rows = list(session.execute("SELECT day_name, delay_rate, avg_arrival_delay, total_flights FROM delays_by_weekday"))
df = pd.DataFrame(rows)
day_order = ["Monday","Tuesday","Wednesday","Thursday","Friday","Saturday","Sunday"]
df["day_name"] = pd.Categorical(df["day_name"], categories=day_order, ordered=True)
df = df.sort_values("day_name")
st.dataframe(df, use_container_width=True)

st.caption("Données issues de Cassandra — Projet Spark / NoSQL")