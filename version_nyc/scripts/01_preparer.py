"""Prépare les fichiers à déposer dans Databricks. A lancer SUR VOTRE PC (sans Internet).
  python scripts/01_preparer.py                   -> data/*.csv, avec quelques anomalies injectées
  python scripts/01_preparer.py --sans-anomalies  -> fichiers d'origine
Entrée : data/nycflights13-0.0.3.tar.gz (paquet PyPI, licence CC0)."""
import csv
import io
import json
import os
import random
import sys
import tarfile
import zipfile

DATA = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data")
BASE = "nycflights13-0.0.3/nycflights13/data/"
R = random.Random(42)  # graine fixe : résultat reproductible


def salir(lignes):
    stats = {"doublons": 0, "casse_espaces": 0, "mois_invalide": 0}
    out = []
    for ligne in lignes:
        l, x = dict(ligne), R.random()
        if x < .01:
            l["origin"] = l["origin"].lower() + " "
            stats["casse_espaces"] += 1
        elif x < .011:
            l["month"] = "13"
            stats["mois_invalide"] += 1
        out.append(l)
        if R.random() < .01:
            out.append(dict(l))
            stats["doublons"] += 1
    return out, stats


if __name__ == "__main__":
    with tarfile.open(os.path.join(DATA, "nycflights13-0.0.3.tar.gz")) as tar:
        for nom in ("weather", "airports", "planes", "airlines"):
            with open(os.path.join(DATA, nom + ".csv"), "wb") as f:
                f.write(tar.extractfile(BASE + nom + ".csv").read())
        with zipfile.ZipFile(io.BytesIO(tar.extractfile(BASE + "flights.csv.zip").read())) as z:
            lignes = list(csv.DictReader(io.TextIOWrapper(z.open("flights.csv"), encoding="utf-8")))
    print("vols d'origine :", len(lignes))
    if "--sans-anomalies" not in sys.argv:
        lignes, stats = salir(lignes)
        with open(os.path.join(DATA, "anomalies_injectees.json"), "w", encoding="utf-8") as f:
            json.dump(stats, f, indent=2)
        print("anomalies :", stats)
    with open(os.path.join(DATA, "flights.csv"), "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(lignes[0]))
        w.writeheader()
        w.writerows(lignes)
    print("écrit data/flights.csv :", len(lignes), "lignes")
