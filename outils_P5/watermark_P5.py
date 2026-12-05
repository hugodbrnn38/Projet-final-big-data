"""P5 - Expérience approfondie M6 : comparaison de 5 watermarks (2, 5, 10, 20, 30 min).

Lit Elasticsearch (localhost:9200, lecture seule) et resultats/controle_p5_wm*.json,
puis écrit resultats/watermark_P5.json, resultats/watermark_P5.csv et
rapport/captures/watermark_P5.png.

Référence : courses distinctes de la zone nettoyée (le champ « ecart » de 06 compte
les doublons dus aux 5 rejeux de la même plage).
"""
import csv
import json
import sys
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from statistics import mean

DEPOT = Path(sys.argv[1])
ES = "http://localhost:9200"
WATERMARKS = [2, 5, 10, 20, 30]
PUBLIEES = 14596          # sortie du producteur (29 avril 06:00-10:00)
HEURE_LOCALE = timezone(timedelta(hours=-4))   # America/Toronto, heure avancée (EDT) le 29 avril
REQUETES = ["indicateurs", "indicateur_mandat"]


def chercher(index):
    corps = json.dumps({"size": 1000, "query": {"match_all": {}}}).encode()
    req = urllib.request.Request(f"{ES}/{index}/_search", data=corps,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req) as r:
        reponse = json.load(r)
    assert reponse["hits"]["total"]["value"] <= 1000, index
    return [h["_source"] for h in reponse["hits"]["hits"]]


def fenetres(wm):
    """nb_courses par début de fenêtre (heure locale HH:MM)."""
    sortie = {}
    for d in chercher(f"indicateurs_15min_p5_wm{wm}"):
        debut = datetime.fromisoformat(d["debut"].replace("Z", "+00:00")).astimezone(HEURE_LOCALE)
        sortie[debut.strftime("%H:%M")] = d["nb_courses"]
    return dict(sorted(sortie.items()))


essais, par_fenetre = [], {wm: fenetres(wm) for wm in WATERMARKS}
reference_fenetres = par_fenetre[30]
for wm in WATERMARKS:
    controle = json.loads((DEPOT / f"resultats/controle_p5_wm{wm}.json").read_text(encoding="utf-8"))
    coherence = controle["coherence_depuis_2026-04-29"]
    reference = coherence["courses_distinctes_zone_nettoyee"]
    comptees = sum(par_fenetre[wm].values())
    assert comptees == coherence["somme_nb_courses_elasticsearch"], wm
    progression = chercher(f"progression_p5_wm{wm}")
    etat = {}
    for q in REQUETES:
        docs = [d for d in progression if d["requete"] == q]
        etat[q] = {"micro_lots": len({d["id_lot"] for d in docs}),
                   "rejets_watermark": sum(d["rejetees_par_watermark_dernier_lot"] for d in docs),
                   "etat_max": max(d["lignes_en_etat"] for d in docs),
                   "etat_moyen": round(mean(d["lignes_en_etat"] for d in docs), 1)}
    essais.append({
        "essai": f"p5_wm{wm}", "watermark_min": wm, "publiees": PUBLIEES,
        "reference_hdfs_distinctes": reference, "comptees_elasticsearch": comptees,
        "perdues": reference - comptees,
        "pct_perdues": round(100 * (reference - comptees) / reference, 2),
        "requetes": etat,
        "latence_mediane_ms": controle["latence_ms"]["mediane_des_medianes"],
        "latence_p95_ms": controle["latence_ms"]["mediane_des_p95"],
        "pertes_par_fenetre": {f: reference_fenetres[f] - par_fenetre[wm].get(f, 0)
                               for f in reference_fenetres},
    })

resultat = {
    "experience": "M6 - comparaison de watermarks (P5)",
    "rejeu": {"plage": "2026-04-29 06:00-10:00 (heure de fin, America/Toronto)",
              "producteur": "--mode demo --acceleration 120 --retard-pct 20 --retard-max 30 --graine 6303",
              "messages_publies": PUBLIEES},
    "reference": "courses distinctes de la zone nettoyée HDFS ; perdues = référence - somme nb_courses",
    "nb_courses_par_fenetre": {f"p5_wm{wm}": par_fenetre[wm] for wm in WATERMARKS},
    "essais": essais,
}
(DEPOT / "resultats/watermark_P5.json").write_text(
    json.dumps(resultat, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

colonnes = ["essai", "watermark_min", "publiees", "reference_hdfs_distinctes", "comptees_elasticsearch",
            "perdues", "pct_perdues"]
with open(DEPOT / "resultats/watermark_P5.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(colonnes + [f"{c}_{q}" for q in REQUETES for c in ("rejets", "etat_max", "etat_moyen")]
               + ["latence_mediane_ms", "latence_p95_ms"])
    for e in essais:
        w.writerow([e[c] for c in colonnes]
                   + [e["requetes"][q][c] for q in REQUETES
                      for c in ("rejets_watermark", "etat_max", "etat_moyen")]
                   + [e["latence_mediane_ms"], e["latence_p95_ms"]])

# Graphique : pertes (barres, axe gauche) et état max de la requête du mandat (courbe, axe droit)
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

x = range(len(WATERMARKS))
fig, ax1 = plt.subplots(figsize=(8, 4.8), dpi=150)
barres = ax1.bar(x, [e["perdues"] for e in essais], color="#26374a", width=0.55,
                 label="Courses perdues (référence HDFS − Elasticsearch)")
for b in barres:   # valeur dans la barre (blanc), ou au-dessus si la barre est vide
    h = b.get_height()
    ax1.annotate(f"{h:.0f}", (b.get_x() + b.get_width() / 2, h * 0.3 if h else 0),
                 textcoords="offset points", xytext=(0, 0 if h else 4), ha="center",
                 va="center" if h else "bottom", fontsize=9, color="white" if h else "black")
ax1.set_xticks(list(x), [f"{wm} min" for wm in WATERMARKS])
ax1.set_xlabel("Watermark")
ax1.set_ylabel("Courses perdues (sur 14 556)")
ax1.set_ylim(0, max(e["perdues"] for e in essais) * 1.18)
ax2 = ax1.twinx()
ax2.plot(list(x), [e["requetes"]["indicateur_mandat"]["etat_max"] for e in essais],
         color="#d3080c", marker="o", linewidth=2, label="État max, requête du mandat (lignes)")
for i, e in enumerate(essais):
    ax2.annotate(e["requetes"]["indicateur_mandat"]["etat_max"],
                 (i, e["requetes"]["indicateur_mandat"]["etat_max"]),
                 textcoords="offset points", xytext=(9, -12), ha="left", fontsize=9, color="#d3080c")
ax2.set_ylabel("Lignes en état (maximum)")
ax2.set_ylim(0, max(e["requetes"]["indicateur_mandat"]["etat_max"] for e in essais) * 1.25)
poignees = [barres, ax2.get_lines()[0]]
ax1.legend(poignees, [p.get_label() for p in poignees], loc="upper center", fontsize=8.5, frameon=False)
ax1.set_title("Watermark : courses perdues et mémoire d'état — rejeu du 29 avril 06:00-10:00", fontsize=10.5)
fig.tight_layout()
fig.savefig(DEPOT / "rapport/captures/watermark_P5.png")

for e in essais:
    print(e["essai"], e["perdues"], e["pct_perdues"], e["requetes"], e["latence_mediane_ms"], e["latence_p95_ms"])
print("fenêtre  " + "  ".join(f"wm{wm:>2}" for wm in WATERMARKS))
for f in reference_fenetres:
    print(f, "  ".join(f"{reference_fenetres[f] - par_fenetre[wm].get(f, 0):>4}" for wm in WATERMARKS),
          f"(ref {reference_fenetres[f]})")
