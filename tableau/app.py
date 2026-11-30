"""INF6303 - Projet de session - Tableau de bord  [À COMPLÉTER : TODO 6]

Lit la vue de service (MongoDB, base « projet ») et se rafraîchit toutes les 5 secondes.
Ouvert automatiquement par Docker : http://localhost:8501
Après une modification de ce fichier, rechargez simplement la page du navigateur.

Collections écrites par l'étape 3 :
  indicateurs_15min : debut, fin_fenetre, nb_courses, revenu_total, distance_moy_km, duree_moy_min
  indicateur_mandat : (TODO 2) indicateur propre au mandat du groupe (colonne debut + vos colonnes)
  erreur_modele     : (TODO 3) debut, nb_courses, cible_reelle_moy, prediction_moy,
                      erreur_abs_moy (régression) ou exactitude (classification)
  latence           : ts, nb_messages, mediane_ms, p95_ms
  progression       : ts, requete, watermark, rejetees_par_watermark_dernier_lot

Exigence : au moins QUATRE visualisations, chacune répondant à une question d'affaires.
Deux sont fournies ; ajoutez-en au moins deux (TODO 6).
"""
import pandas as pd
import plotly.express as px
import streamlit as st
from pymongo import DESCENDING, MongoClient

st.set_page_config(page_title="VTC Gatineau–Ottawa en temps réel", layout="wide")
st.title("VTC Gatineau–Ottawa en temps réel")
st.caption("INF6303 - Projet de session - courses d'avril 2026 rejouées en temps réel accéléré")


@st.cache_resource
def base():
    return MongoClient("mongodb://inf6303:inf6303@mongo:27017/?authSource=admin")["projet"]


def lire(collection, tri="debut", limite=200):
    docs = list(base()[collection].find({}, {"_id": 0}).sort(tri, DESCENDING).limit(limite))
    return pd.DataFrame(docs)


@st.fragment(run_every="5s")
def tableau_de_bord():
    ind = lire("indicateurs_15min")
    lat = lire("latence", tri="ts", limite=50)
    if ind.empty:
        st.info("En attente des premiers résultats : lancez l'étape 3, puis le producteur en mode demo.")
        return
    ind = ind.sort_values("debut")
    derniere = ind.iloc[-1]

    # Visualisation 1 [FOURNIE] : indicateurs clés de la dernière fenêtre
    st.subheader(f"Dernière fenêtre : {derniere['debut']:%Y-%m-%d %H:%M}")
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Courses (15 min)", f"{int(derniere['nb_courses']):,}".replace(",", " "))
    c2.metric("Revenu (15 min)", f"{derniere['revenu_total']:,.0f} $".replace(",", " "))
    c3.metric("Durée moyenne", f"{derniere['duree_moy_min']} min")
    if not lat.empty:
        c4.metric("Latence médiane", f"{lat['mediane_ms'].median() / 1000:.1f} s")

    # Visualisation 2 [FOURNIE] : courses par fenêtre de 15 minutes
    st.plotly_chart(px.line(ind, x="debut", y="nb_courses", markers=True,
                            title="Courses terminées par fenêtre de 15 minutes",
                            labels={"debut": "Début de la fenêtre", "nb_courses": "Courses"}),
                    use_container_width=True)

    # TODO 6 - Au moins deux visualisations supplémentaires : l'indicateur de votre
    #          mandat (indicateur_mandat) et la qualité du modèle sur le flux (erreur_modele).
    st.info("TODO 6 : visualisations à ajouter.")


tableau_de_bord()
