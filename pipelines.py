import os
import pandas as pd
from pymongo import MongoClient

client = MongoClient(os.environ["MONGO_URI"])
db = client["dvf"]


def med(champ):
    return {"$median": {"input": champ, "method": "approximate"}}


def ratio(num, den, facteur):
    """num / den * facteur, arrondi à 1 décimale (None si le dénominateur est vide)."""
    return {"$cond": [{"$gt": [den, 0]},
                      {"$round": [{"$multiply": [{"$divide": [num, den]}, facteur]}, 1]},
                      None]}


TRANCHES = ["< 300 m", "300-600 m", "600 m-1 km", "1-2 km", "> 2 km"]

PIPELINES = [
    # ---------- MARCHÉ ----------
    ("mutations", "res_prix_annee", [
        {"$group": {"_id": "$annee", "nb_ventes": {"$sum": 1}, "prix_m2_median": med("$prix_m2")}},
        {"$project": {"_id": 0, "annee": "$_id", "nb_ventes": 1,
                      "prix_m2_median": {"$round": ["$prix_m2_median", 0]}}},
        {"$sort": {"annee": 1}},
    ]),
    ("mutations", "res_departement_type", [
        {"$group": {"_id": {"dep": "$code_departement", "type": "$type_local"},
                    "nb_ventes": {"$sum": 1}, "prix_m2_median": med("$prix_m2"),
                    "surface_moyenne": {"$avg": "$surface"}}},
        {"$project": {"_id": 0, "departement": "$_id.dep", "type_local": "$_id.type", "nb_ventes": 1,
                      "prix_m2_median": {"$round": ["$prix_m2_median", 0]},
                      "surface_moyenne": {"$round": ["$surface_moyenne", 0]}}},
        {"$sort": {"departement": 1, "type_local": 1}},
    ]),
    ("mutations", "res_ventes_mois", [
        {"$group": {"_id": {"annee": "$annee", "mois": "$mois"}, "nb_ventes": {"$sum": 1}}},
        {"$project": {"_id": 0, "annee": "$_id.annee", "mois": "$_id.mois", "nb_ventes": 1}},
        {"$sort": {"annee": 1, "mois": 1}},
    ]),
    ("mutations", "res_commune_annee", [
        {"$group": {"_id": {"c": "$code_commune", "a": "$annee"}, "nom": {"$first": "$nom_commune"},
                    "dep": {"$first": "$code_departement"}, "nb_ventes": {"$sum": 1},
                    "prix_m2_median": med("$prix_m2")}},
        {"$match": {"nb_ventes": {"$gte": 10}}},
        {"$lookup": {"from": "communes", "localField": "_id.c", "foreignField": "_id", "as": "com"}},
        {"$unwind": {"path": "$com", "preserveNullAndEmptyArrays": True}},
        {"$project": {"_id": 0, "code_commune": "$_id.c", "annee": "$_id.a", "nom": 1,
                      "departement": "$dep", "nb_ventes": 1,
                      "prix_m2_median": {"$round": ["$prix_m2_median", 0]},
                      "population": "$com.population",
                      "lat": {"$arrayElemAt": ["$com.centre.coordinates", 1]},
                      "lon": {"$arrayElemAt": ["$com.centre.coordinates", 0]}}},
    ]),
    ("res_commune_annee", "res_evolution_commune", [
        {"$match": {"annee": {"$in": [2022, 2025]}, "nb_ventes": {"$gte": 20}}},
        {"$group": {"_id": "$code_commune", "nom": {"$first": "$nom"},
                    "departement": {"$first": "$departement"},
                    "lat": {"$first": "$lat"}, "lon": {"$first": "$lon"},
                    "prix_2022": {"$max": {"$cond": [{"$eq": ["$annee", 2022]}, "$prix_m2_median", None]}},
                    "prix_2025": {"$max": {"$cond": [{"$eq": ["$annee", 2025]}, "$prix_m2_median", None]}}}},
        {"$match": {"prix_2022": {"$ne": None}, "prix_2025": {"$ne": None}}},
        {"$project": {"_id": 0, "code_commune": "$_id", "nom": 1, "departement": 1, "lat": 1, "lon": 1,
                      "prix_2022": 1, "prix_2025": 1,
                      "evolution_pct": {"$round": [{"$multiply": [{"$divide": [
                          {"$subtract": ["$prix_2025", "$prix_2022"]}, "$prix_2022"]}, 100]}, 1]}}},
    ]),
    # ---------- TRANSPORTS ----------
    ("mutations", "res_prix_distance_gare", [
        {"$match": {"dist_gare_m": {"$lte": 100000}}},
        {"$addFields": {"ordre": {"$switch": {"branches": [
            {"case": {"$lt": ["$dist_gare_m", 300]}, "then": 1},
            {"case": {"$lt": ["$dist_gare_m", 600]}, "then": 2},
            {"case": {"$lt": ["$dist_gare_m", 1000]}, "then": 3},
            {"case": {"$lt": ["$dist_gare_m", 2000]}, "then": 4}], "default": 5}}}},
        {"$group": {"_id": {"dep": "$code_departement", "type": "$type_local", "ordre": "$ordre"},
                    "nb_ventes": {"$sum": 1}, "prix_m2_median": med("$prix_m2")}},
        {"$match": {"nb_ventes": {"$gte": 30}}},
        {"$project": {"_id": 0, "departement": "$_id.dep", "type_local": "$_id.type",
                      "tranche_ordre": "$_id.ordre",
                      "tranche": {"$arrayElemAt": [TRANCHES, {"$subtract": ["$_id.ordre", 1]}]},
                      "nb_ventes": 1, "prix_m2_median": {"$round": ["$prix_m2_median", 0]}}},
        {"$sort": {"departement": 1, "type_local": 1, "tranche_ordre": 1}},
    ]),
    ("mutations", "res_prix_mode_gare", [
        {"$match": {"dist_gare_m": {"$lte": 100000}}},
        {"$addFields": {"categorie": {"$cond": [{"$lte": ["$dist_gare_m", 600]},
                                                "$mode_gare_proche", "Loin (> 600 m)"]}}},
        {"$group": {"_id": {"dep": "$code_departement", "cat": "$categorie"},
                    "nb_ventes": {"$sum": 1}, "prix_m2_median": med("$prix_m2")}},
        {"$match": {"nb_ventes": {"$gte": 30}}},
        {"$project": {"_id": 0, "departement": "$_id.dep", "categorie": "$_id.cat", "nb_ventes": 1,
                      "prix_m2_median": {"$round": ["$prix_m2_median", 0]}}},
        {"$sort": {"departement": 1, "categorie": 1}},
    ]),
    ("mutations", "res_nouvelles_lignes", [
        {"$match": {"dist_nouvelle_gare_m": {"$exists": True}}},
        {"$addFields": {"zone": {"$switch": {"branches": [
            {"case": {"$lte": ["$dist_nouvelle_gare_m", 800]}, "then": "Proche d'une nouvelle station (< 800 m)"},
            {"case": {"$gte": ["$dist_nouvelle_gare_m", 3000]}, "then": "Loin (> 3 km)"}], "default": None}}}},
        {"$match": {"zone": {"$ne": None}}},
        {"$group": {"_id": {"dep": "$code_departement", "zone": "$zone", "annee": "$annee"},
                    "nb_ventes": {"$sum": 1}, "prix_m2_median": med("$prix_m2")}},
        {"$match": {"nb_ventes": {"$gte": 30}}},
        {"$project": {"_id": 0, "departement": "$_id.dep", "zone": "$_id.zone", "annee": "$_id.annee",
                      "nb_ventes": 1, "prix_m2_median": {"$round": ["$prix_m2_median", 0]}}},
        {"$sort": {"departement": 1, "zone": 1, "annee": 1}},
    ]),
    # ---------- ACTIVITÉ ET ÉQUIPEMENTS (jointures sur 4 collections) ----------
    ("mutations", "res_commune_facteurs", [
        {"$match": {"annee": {"$in": [2022, 2024]}}},
        {"$group": {"_id": {"c": "$code_commune", "a": "$annee"}, "nom": {"$first": "$nom_commune"},
                    "dep": {"$first": "$code_departement"}, "nb_ventes": {"$sum": 1},
                    "prix_m2_median": med("$prix_m2"), "dist_gare_moy_m": {"$avg": "$dist_gare_m"}}},
        {"$match": {"nb_ventes": {"$gte": 10}}},
        {"$lookup": {"from": "entreprises", "let": {"c": "$_id.c", "a": "$_id.a"},
                     "pipeline": [{"$match": {"$expr": {"$and": [{"$eq": ["$code_commune", "$$c"]},
                                                                  {"$eq": ["$annee", "$$a"]}]}}}],
                     "as": "ent"}},
        {"$lookup": {"from": "communes", "localField": "_id.c", "foreignField": "_id", "as": "com"}},
        {"$lookup": {"from": "equipements", "localField": "_id.c", "foreignField": "code_commune", "as": "equip"}},
        {"$unwind": {"path": "$ent", "preserveNullAndEmptyArrays": True}},
        {"$unwind": {"path": "$com", "preserveNullAndEmptyArrays": True}},
        {"$unwind": {"path": "$equip", "preserveNullAndEmptyArrays": True}},
        {"$set": {"emplois_industrie": {"$sum": [{"$ifNull": ["$ent.secteurs.%s.empl" % k, 0]}
                                                 for k in ["C1", "C2", "C3", "C4", "C5"]]},
                  "emplois_hebergement_resto": {"$ifNull": ["$ent.secteurs.IZ.empl", 0]}}},
        {"$project": {"_id": 0, "code_commune": "$_id.c", "annee": "$_id.a", "nom": 1,
                      "departement": "$dep", "nb_ventes": 1,
                      "prix_m2_median": {"$round": ["$prix_m2_median", 0]},
                      "dist_gare_moy_m": {"$round": ["$dist_gare_moy_m", 0]},
                      "population": "$com.population",
                      "emplois": "$ent.emplois", "etablissements": "$ent.etablissements",
                      "emplois_pour_100_hab": ratio("$ent.emplois", "$com.population", 100),
                      "etablissements_pour_1000_hab": ratio("$ent.etablissements", "$com.population", 1000),
                      "part_industrie_pct": ratio("$emplois_industrie", "$ent.emplois", 100),
                      "part_hebergement_resto_pct": ratio("$emplois_hebergement_resto", "$ent.emplois", 100),
                      "equipements_pour_1000_hab": ratio("$equip.total", "$com.population", 1000),
                      "commerces_pour_1000_hab": ratio("$equip.domaines.B", "$com.population", 1000),
                      "tourisme_pour_1000_hab": ratio("$equip.domaines.G", "$com.population", 1000),
                      "lat": {"$arrayElemAt": ["$com.centre.coordinates", 1]},
                      "lon": {"$arrayElemAt": ["$com.centre.coordinates", 0]}}},
    ]),
]

if __name__ == "__main__":
    for source, sortie, pipeline in PIPELINES:
        list(db[source].aggregate(pipeline + [{"$out": sortie}]))
        print(f"{sortie:28s} {db[sortie].count_documents({})} documents")

    # Corrélations de Spearman entre les facteurs (commune, année 2024)
    f = pd.DataFrame(list(db.res_commune_facteurs.find({"annee": 2024}, {"_id": 0})))
    variables = ["prix_m2_median", "emplois_pour_100_hab", "etablissements_pour_1000_hab",
                 "part_industrie_pct", "part_hebergement_resto_pct", "equipements_pour_1000_hab",
                 "commerces_pour_1000_hab", "tourisme_pour_1000_hab", "dist_gare_moy_m"]
    corr = f[variables].apply(pd.to_numeric, errors="coerce").corr(method="spearman")
    lignes = [{"variable_x": a, "variable_y": b, "correlation": round(float(corr.loc[a, b]), 3)}
              for a in variables for b in variables if pd.notna(corr.loc[a, b])]
    db.res_correlations.drop()
    db.res_correlations.insert_many(lignes)
    print(f"{'res_correlations':28s} {db.res_correlations.count_documents({})} documents")
    print(corr["prix_m2_median"].round(2).to_string())