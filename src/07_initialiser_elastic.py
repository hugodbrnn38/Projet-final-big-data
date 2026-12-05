"""Initialisation des index M6 et jeu synthétique isolé (option --demo)."""
import argparse
import os
from datetime import datetime, timedelta, timezone
from elasticsearch import Elasticsearch, helpers

SCHEMAS = {
    'indicateurs_15min': dict(debut='date', fin_fenetre='date', nb_courses='long', revenu_total='double', distance_moy_km='double', duree_moy_min='double', id_lot='long'),
    'indicateur_mandat': dict(debut='date', fin_fenetre='date', secteur='keyword', nb_courses='long', nb_vitesses_valides='long', nb_courses_lentes='long', duree_moy_min='double', vitesse_moy_kmh='double', pct_courses_lentes='double', id_lot='long'),
    'erreur_modele': dict(debut='date', nb_courses='long', cible_reelle_moy='double', prediction_moy='double', exactitude='double', id_lot='long'),
    'latence': dict(ts='date', id_lot='long', nb_messages='long', retardes_injectes='long', mediane_ms='double', p95_ms='double'),
    'progression': dict(ts='date', requete='keyword', watermark='keyword', rejetees_par_watermark_dernier_lot='long', lignes_en_etat='long', lignes_par_seconde='double', id_lot='long'),
}

def mapping(nom):
    return {'dynamic': 'strict', 'properties': {k: {'type': v} for k,v in SCHEMAS[nom].items()}}

def initialiser(es, suffixe=''):
    for nom in SCHEMAS:
        index = nom + suffixe
        if not es.indices.exists(index=index):
            es.indices.create(index=index, settings={'number_of_shards': 1, 'number_of_replicas': 0}, mappings=mapping(nom))
        else:
            actuel = es.indices.get_mapping(index=index)[index]['mappings']
            if actuel != mapping(nom):
                raise RuntimeError(f'Mapping incompatible : {index}; aucune suppression automatique')
        print(index, 'OK')

def documents_demo():
    for i in range(96):
        debut = datetime(2026,4,24,4,tzinfo=timezone.utc)+timedelta(minutes=15*i)
        fin = debut+timedelta(minutes=15)
        n = 400+10*(i%20)
        for nom, doc, cle in [
            ('indicateurs_15min', dict(debut=debut, fin_fenetre=fin, nb_courses=n, revenu_total=n*18.5, distance_moy_km=7.2, duree_moy_min=22.0, id_lot=i), str(i)),
            ('erreur_modele', dict(debut=debut, nb_courses=n-20, cible_reelle_moy=.3, prediction_moy=.28, exactitude=.8+(i%5)*.02, id_lot=i), str(i)),
            ('latence', dict(ts=fin, id_lot=i, nb_messages=n, retardes_injectes=8, mediane_ms=1200+i*10, p95_ms=2500+i*20), str(i)),
        ]:
            yield {'_index':nom+'_demo_p5','_id':cle,'_source':doc}
        for j, secteur in enumerate(['Secteur fictif A','Secteur fictif B']):
            v=n//2-10; lentes=v//(3+j)
            yield {'_index':'indicateur_mandat_demo_p5','_id':f'{i}-{j}','_source':dict(debut=debut,fin_fenetre=fin,secteur=secteur,nb_courses=n//2,nb_vitesses_valides=v,nb_courses_lentes=lentes,duree_moy_min=22.0,vitesse_moy_kmh=18+j*4,pct_courses_lentes=round(100*lentes/v,2),id_lot=i)}
        for q in ['indicateurs','indicateur_mandat','erreur_modele']:
            yield {'_index':'progression_demo_p5','_id':f'{q}-{i}','_source':dict(ts=fin,requete=q,watermark='20 minutes',rejetees_par_watermark_dernier_lot=i%3,lignes_en_etat=12,lignes_par_seconde=200.0,id_lot=i)}

def main():
    p=argparse.ArgumentParser(); p.add_argument('--demo',action='store_true'); args=p.parse_args()
    es=Elasticsearch(os.getenv('ELASTICSEARCH_URL','http://elasticsearch:9200'))
    initialiser(es)
    if args.demo:
        initialiser(es,'_demo_p5')
        n,_=helpers.bulk(es,documents_demo(),refresh=True)
        print(f'{n} documents SYNTHETIQUES indexes')
    for nom in SCHEMAS:
        for suffixe in (['','_demo_p5'] if args.demo else ['']):
            index=nom+suffixe; print(index,es.count(index=index)['count'])

if __name__=='__main__': main()
