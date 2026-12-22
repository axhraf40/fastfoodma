"""Dessine le schema d'architecture et le cycle de vie d'une commande (report/figures/guide_*.png)."""
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch  # noqa: E402

FIG = os.path.join(os.path.dirname(os.path.abspath(__file__)), "figures")
os.makedirs(FIG, exist_ok=True)


def box(ax, x, y, w, h, title, sub, color):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.08",
                                fc=color, ec="#33415c", lw=1.2))
    ax.text(x + w / 2, y + h * 0.64, title, ha="center", va="center", fontsize=11, weight="bold", color="#14213d")
    ax.text(x + w / 2, y + h * 0.30, sub, ha="center", va="center", fontsize=8.2, color="#333")


def arrow(ax, a, b, label=""):
    ax.add_patch(FancyArrowPatch(a, b, arrowstyle="-|>", mutation_scale=14, lw=1.4, color="#33415c"))
    if label:
        ax.text((a[0] + b[0]) / 2, (a[1] + b[1]) / 2 + 0.12, label, ha="center", fontsize=7.8, color="#555")


# ---------------------------------------------------------------- architecture
fig, ax = plt.subplots(figsize=(12, 5.6))
ax.set_xlim(0, 12); ax.set_ylim(0, 5.6); ax.axis("off")
box(ax, 0.2, 2.3, 2.0, 1.2, "producer.py", "20 événements/s\n5 % en retard, 2 % doublons", "#fde7c8")
box(ax, 2.9, 2.3, 2.0, 1.2, "Kafka (KRaft)", "topic orders\n3 partitions", "#f8d5d5")
ax.add_patch(FancyBboxPatch((5.5, 1.1), 3.1, 3.7, boxstyle="round,pad=0.02,rounding_size=0.1",
                            fc="#e6efff", ec="#33415c", lw=1.2, ls="--"))
ax.text(7.05, 4.55, "Cluster Spark 3.5.3 (standalone)", ha="center", fontsize=10, weight="bold", color="#14213d")
box(ax, 5.75, 3.25, 2.6, 0.95, "Driver (conteneur jupyter)", "spark-submit, Structured Streaming", "#cfe0ff")
box(ax, 5.75, 2.15, 2.6, 0.8, "Spark Master :7077", "UI http://localhost:8090", "#cfe0ff")
box(ax, 5.75, 1.3, 1.25, 0.65, "Worker 1", "2 cœurs", "#dbe8ff")
box(ax, 7.1, 1.3, 1.25, 0.65, "Worker 2", "2 cœurs", "#dbe8ff")
ax.add_patch(FancyBboxPatch((9.2, 0.5), 2.6, 4.6, boxstyle="round,pad=0.02,rounding_size=0.1",
                            fc="#e3f4e8", ec="#33415c", lw=1.2))
ax.text(10.5, 4.8, "MinIO : bucket lake", ha="center", fontsize=10, weight="bold", color="#14213d")
for i, (t, s) in enumerate([("Bronze", "JSON brut"), ("Silver", "Parquet nettoyé"), ("Gold", "Delta Lake : KPI"),
                            ("checkpoints", "offsets + état")]):
    box(ax, 9.4, 3.8 - i * 1.0, 2.2, 0.8, t, s, "#c9ecd4" if i < 3 else "#eeeeee")
arrow(ax, (2.2, 2.9), (2.9, 2.9), "JSON")
arrow(ax, (4.9, 2.9), (5.75, 3.6), "readStream")
arrow(ax, (8.35, 3.7), (9.4, 4.2))
arrow(ax, (8.35, 3.5), (9.4, 3.2))
arrow(ax, (8.35, 3.35), (9.4, 2.2))
arrow(ax, (8.35, 3.3), (9.4, 1.2))
ax.text(0.2, 0.55, "Partie 6 : les commandes Silver deviennent un graphe client → commande → restaurant / livreur,\n"
        "analysé avec GraphFrames (PySpark) et GraphX (Scala). Résultats dans gold/graph_analysis.",
        fontsize=8.6, color="#333")
fig.tight_layout(); fig.savefig(os.path.join(FIG, "guide_architecture.png"), dpi=170); plt.close(fig)

# ---------------------------------------------------------------- cycle de vie
fig, ax = plt.subplots(figsize=(11, 2.6))
ax.set_xlim(0, 11); ax.set_ylim(0, 2.6); ax.axis("off")
box(ax, 0.2, 0.9, 2.2, 1.0, "CREATED", "le client commande", "#fde7c8")
box(ax, 3.3, 0.9, 2.2, 1.0, "PICKED_UP", "un livreur la prend", "#dbe8ff")
box(ax, 6.4, 1.5, 2.2, 0.9, "DELIVERED", "livrée : compte dans le CA", "#c9ecd4")
box(ax, 6.4, 0.1, 2.2, 0.9, "CANCELLED", "annulée", "#f8d5d5")
arrow(ax, (2.4, 1.4), (3.3, 1.4))
arrow(ax, (5.5, 1.5), (6.4, 1.9))
arrow(ax, (5.5, 1.2), (6.4, 0.6))
arrow(ax, (1.3, 0.88), (6.38, 0.35))   # annulation avant la prise en charge
ax.text(8.9, 1.25, "Chaque changement d'état\n= 1 message JSON dans Kafka\n(clé = order_id)", fontsize=9, color="#333", va="center")
fig.tight_layout(); fig.savefig(os.path.join(FIG, "guide_cycle_commande.png"), dpi=170); plt.close(fig)
print("figures ecrites")
