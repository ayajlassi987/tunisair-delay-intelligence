# Databricks notebook source
# MAGIC %md
# MAGIC # 20 - Simulateur du flux d'événements de vols
# MAGIC Rejoue une journée réelle de vols Tunisair comme un flux opérationnel : un petit fichier JSON
# MAGIC d'événements est déposé toutes les `pause_s` secondes dans `raw_landing/stream/events/`.
# MAGIC Lancé à la main pour la démonstration ; ce n'est pas une tâche du workflow.

# COMMAND ----------

# MAGIC %run ../00_config

# COMMAND ----------

import json
import os
import random
import time
from datetime import datetime, timedelta, timezone

dbutils.widgets.text("jour_rejoue", "")      # AAAA-MM-JJ ; vide = la journée la plus chargée
dbutils.widgets.text("nb_fichiers", "40")
dbutils.widgets.text("pause_s", "15")
DOSSIER_FLUX = f"{LANDING}/stream/events"
R = random.Random(7)  # graine fixe : anomalies reproductibles

# COMMAND ----------

def normaliser_sta(s):
    """'2016-01-03 12.55.00' -> datetime ; None si illisible."""
    s = (s or "").strip().replace(".", ":")
    try:
        return datetime.strptime(s, "%Y-%m-%d %H:%M:%S")
    except ValueError:
        return None


def construire_evenements(vols, nb_fichiers, maintenant):
    """vols : dicts bruts (colonnes du CSV Zindi). Retourne une liste de fichiers (listes d'événements).
    Chaque vol arrivé produit un événement horodaté à l'arrivée réelle (STA + retard)."""
    evts = []
    for v in vols:
        sta = normaliser_sta(v.get("STA"))
        try:
            retard = float(v.get("target") or "")
        except ValueError:
            retard = None
        if sta is None or retard is None or (v.get("STATUS") or "").strip() in ("SCH", "DEL"):
            continue
        evts.append({
            "event_id": f"{(v.get('ID') or '').strip()}-ARR",
            "datop": v.get("DATOP"), "fltid": v.get("FLTID"), "depstn": v.get("DEPSTN"), "arrstn": v.get("ARRSTN"),
            "std": v.get("STD"), "statut": v.get("STATUS"), "ac": v.get("AC"), "retard_min": retard,
            "heure_evenement": (sta + timedelta(minutes=retard)).strftime("%Y-%m-%dT%H:%M:%S")})
    evts.sort(key=lambda e: e["heure_evenement"])
    fichiers = [[] for _ in range(nb_fichiers)]
    stats = {"evenements": len(evts), "doublons": 0, "en_retard": 0, "retard_illisible": 0, "casse": 0}
    for i, e in enumerate(evts):
        k = min(i * nb_fichiers // max(len(evts), 1), nb_fichiers - 1)
        x = R.random()
        if x < .03 and k + 10 < nb_fichiers:          # événement livré très en retard
            k += 10
            stats["en_retard"] += 1
        elif x < .05:                                  # valeur illisible -> _rescued_data
            e["retard_min"] = "N/A"
            stats["retard_illisible"] += 1
        elif x < .07:
            e["depstn"] = (e["depstn"] or "").lower() + " "
            stats["casse"] += 1
        fichiers[k].append(e)
        if R.random() < .05 and k + 1 < nb_fichiers:  # renvoi du même événement
            fichiers[k + 1].append(dict(e))
            stats["doublons"] += 1
    for k, f in enumerate(fichiers):
        horodatage = (maintenant + timedelta(seconds=k)).strftime("%Y-%m-%dT%H:%M:%SZ")
        for e in f:
            e["emis_le"] = horodatage   # remplacé par l'heure réelle d'envoi au dépôt
    return fichiers, stats

# COMMAND ----------

# MAGIC %md
# MAGIC ## Exécution : dépôt progressif des fichiers

# COMMAND ----------

if __name__ == "__main__" and "SANS_EXECUTION" not in globals():
    brut = lire("bronze", "flights_raw")
    jour = dbutils.widgets.get("jour_rejoue").strip()
    if not jour:
        # date réelle uniquement : exclut les dates invalides injectées (ex. 2016-13-45)
        valide = F.col("DATOP").rlike(r"^\d{4}-(0[1-9]|1[0-2])-(0[1-9]|[12]\d|3[01])$")
        jour = (brut.groupBy("DATOP").count().filter(valide)
                .orderBy(F.desc("count")).first()["DATOP"])
    vols = [r.asDict() for r in brut.filter(F.col("DATOP") == jour).dropDuplicates(["ID"]).collect()]
    nb, pause = int(dbutils.widgets.get("nb_fichiers")), float(dbutils.widgets.get("pause_s"))
    fichiers, stats = construire_evenements(vols, nb, datetime.now(timezone.utc))
    print(f"Journée rejouée : {jour} | {len(vols)} vols | {stats}")
    os.makedirs(DOSSIER_FLUX, exist_ok=True)
    for k, f in enumerate(fichiers):
        envoi = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        lignes = "\n".join(json.dumps({**e, "emis_le": envoi}, ensure_ascii=False) for e in f)
        nom = f"{DOSSIER_FLUX}/evt_{jour}_{datetime.now(timezone.utc):%Y%m%d%H%M%S}_{k:03d}.json"
        with open(nom, "w", encoding="utf-8") as fh:
            fh.write(lignes)
        print(f"{k + 1}/{nb} : {len(f)} événements -> {os.path.basename(nom)}")
        time.sleep(pause)
