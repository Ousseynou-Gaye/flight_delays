import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from cassandra.cluster import Cluster
import pandas as pd

# ── Connexion Cassandra (hostname du conteneur, pas localhost) ──
print("Connexion à Cassandra...")
cluster = Cluster(["cassandra"], port=9042)
session = cluster.connect("flight_delays")

# ── 1. Retards par compagnie ──
print("Récupération données compagnies...")
rows = list(session.execute(
    "SELECT airline_name, delay_rate, avg_arrival_delay, total_flights FROM delays_by_airline"
))
df_airline = pd.DataFrame(rows).sort_values("delay_rate", ascending=True)

fig, ax = plt.subplots(figsize=(10, 6))
colors = ["#2ecc71" if x < 30 else "#f39c12" if x < 40 else "#e74c3c" for x in df_airline["delay_rate"].tail(10)]
ax.barh(df_airline["airline_name"].tail(10), df_airline["delay_rate"].tail(10), color=colors)
ax.set_xlabel("Taux de retard (%)")
ax.set_title("Top 10 compagnies — Taux de retard à l\'arrivée")
ax.axvline(df_airline["delay_rate"].mean(), color="red", linestyle="--", label=f'Moyenne: {df_airline["delay_rate"].mean():.1f}%')
ax.legend()
plt.tight_layout()
plt.savefig("/opt/spark/scripts/charts_delays_by_airline.png", dpi=150)
print("✅ charts_delays_by_airline.png sauvegardé")

# ── 2. Retards par aéroport (top 15) ──
print("Récupération données aéroports...")
rows = list(session.execute(
    "SELECT airport_name, delay_rate, avg_arrival_delay, total_flights FROM delays_by_airport"
))
df_airport = pd.DataFrame(rows).sort_values("delay_rate", ascending=False).head(15)

fig, ax = plt.subplots(figsize=(10, 6))
ax.barh(df_airport["airport_name"], df_airport["delay_rate"], color="#3498db")
ax.set_xlabel("Taux de retard (%)")
ax.set_title("Top 15 aéroports — Taux de retard à l\'arrivée")
ax.invert_yaxis()
plt.tight_layout()
plt.savefig("/opt/spark/scripts/charts_delays_by_airport.png", dpi=150)
print("✅ charts_delays_by_airport.png sauvegardé")

# ── 3. Retards par jour de semaine ──
print("Récupération données jours...")
rows = list(session.execute(
    "SELECT day_name, delay_rate, avg_arrival_delay, total_flights FROM delays_by_weekday"
))
df_week = pd.DataFrame(rows)
day_order = ["Monday","Tuesday","Wednesday","Thursday","Friday","Saturday","Sunday"]
df_week["day_name"] = pd.Categorical(df_week["day_name"], categories=day_order, ordered=True)
df_week = df_week.sort_values("day_name")

fig, ax = plt.subplots(figsize=(10, 5))
ax.plot(df_week["day_name"], df_week["delay_rate"], marker="o", linewidth=2, markersize=8, color="#9b59b6")
ax.fill_between(df_week["day_name"], df_week["delay_rate"], alpha=0.3, color="#9b59b6")
ax.set_ylabel("Taux de retard (%)")
ax.set_title("Taux de retard par jour de la semaine")
ax.grid(True, alpha=0.3)
plt.tight_layout()
plt.savefig("/opt/spark/scripts/charts_delays_by_weekday.png", dpi=150)
print("✅ charts_delays_by_weekday.png sauvegardé")

cluster.shutdown()
print("\n🎉 Tous les graphiques générés avec succès !")