"""Prépare data/flights.csv, le fichier à déposer dans Databricks. A lancer SUR VOTRE PC.
  python scripts/02_preparer_vols.py                   -> data/Train.csv + anomalies injectées
  python scripts/02_preparer_vols.py --sans-anomalies  -> simple copie contrôlée
  python scripts/02_preparer_vols.py --demo            -> vols FICTIFS, pour répéter (PAS pour le rendu)
Les anomalies sont comptées dans data/anomalies_injectees.json, à citer dans le rapport."""
import csv
import json
import os
import random
import sys
from datetime import datetime, timedelta

DATA = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data")
R = random.Random(42)  # graine fixe : résultat reproductible


def demo(n=3000):
    ap = ["TUN", "DJE", "MIR", "SFA", "ORY", "CDG", "MRS", "FCO", "LGW", "CMN", "IST", "YUL"]
    out = []
    for i in range(n):
        d = datetime(2016, 1, 1) + timedelta(minutes=R.randrange(60 * 24 * 365) // 5 * 5)
        a, b = R.sample(ap, 2)
        retard = 0 if R.random() < .35 else int(R.expovariate(1 / 60))
        out.append({
            "ID": f"demo_{i}", "DATOP": d.strftime("%Y-%m-%d"), "FLTID": f"TU {R.randrange(1, 900):04d} ",
            "DEPSTN": a, "ARRSTN": b, "STD": d.strftime("%Y-%m-%d %H:%M:%S"),
            "STA": (d + timedelta(minutes=150)).strftime("%Y-%m-%d %H.%M.%S"), "STATUS": "ATA",
            "AC": R.choice(["TU 32AIMN", "TU 31AIMO", "TU 736IOK", "TU 332IFM", "UG AT7LBD"]),
            "target": float(retard)})
    return out


def salir(lignes):
    stats = {"doublons": 0, "casse_espaces": 0, "date_JJ/MM/AAAA": 0, "date_invalide": 0, "retard_vide": 0}
    out = []
    for ligne in lignes:
        l, x = dict(ligne), R.random()
        if x < .02:
            l["DEPSTN"] = l["DEPSTN"].lower() + " "
            stats["casse_espaces"] += 1
        elif x < .04:
            a, m, j = l["DATOP"][:10].split("-")
            l["DATOP"] = f"{j}/{m}/{a}"
            stats["date_JJ/MM/AAAA"] += 1
        elif x < .045:
            l["DATOP"] = "2016-13-45"
            stats["date_invalide"] += 1
        elif x < .055 and "target" in l:
            l["target"] = ""
            stats["retard_vide"] += 1
        out.append(l)
        if R.random() < .02:
            out.append(dict(l))
            stats["doublons"] += 1
    return out, stats


if __name__ == "__main__":
    os.makedirs(DATA, exist_ok=True)
    if "--demo" in sys.argv:
        lignes = demo()
    else:
        with open(os.path.join(DATA, "Train.csv"), encoding="utf-8-sig", newline="") as f:
            lignes = list(csv.DictReader(f))
    print("colonnes :", list(lignes[0]))
    print("lignes :", len(lignes))
    manquantes = {"DATOP", "FLTID", "DEPSTN", "ARRSTN", "STD", "STA", "STATUS", "AC"} - set(lignes[0])
    if manquantes:
        sys.exit(f"Colonnes manquantes : {manquantes}")
    if "target" not in lignes[0] and "ATA" not in lignes[0]:
        sys.exit("Ni target ni ATA : retard impossible à calculer")
    if "--sans-anomalies" not in sys.argv:
        lignes, stats = salir(lignes)
        print("anomalies :", stats)
        with open(os.path.join(DATA, "anomalies_injectees.json"), "w", encoding="utf-8") as f:
            json.dump(stats, f, indent=2)
    with open(os.path.join(DATA, "flights.csv"), "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(lignes[0]))
        w.writeheader()
        w.writerows(lignes)
    print("écrit data/flights.csv :", len(lignes), "lignes")
