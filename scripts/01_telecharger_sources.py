"""Sources complémentaires, à lancer SUR VOTRE PC.
  python scripts/01_telecharger_sources.py          -> airports.csv + exchange.json
  python scripts/01_telecharger_sources.py --meteo  -> + weather/*.json (secours si Databricks bloque l'API)
Résultat dans data/. Relancer reprend la météo là où elle s'est arrêtée."""
import csv
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime

DATA = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data")


def get(url):
    req = urllib.request.Request(url, headers={"User-Agent": "projet-etudiant"})
    return urllib.request.urlopen(req, timeout=120).read()


def ecrire(nom, octets):
    chemin = os.path.join(DATA, nom)
    os.makedirs(os.path.dirname(chemin), exist_ok=True)
    with open(chemin, "wb") as f:
        f.write(octets)
    print("écrit", nom, len(octets), "octets")


def date_ou_none(s):
    try:
        return datetime.strptime((s or "").strip()[:10], "%Y-%m-%d").strftime("%Y-%m-%d")
    except ValueError:
        return None


def meteo():
    with open(os.path.join(DATA, "flights.csv"), encoding="utf-8", newline="") as f:
        vols = list(csv.DictReader(f))
    nb = {}
    for v in vols:
        for c in ("DEPSTN", "ARRSTN"):
            k = (v[c] or "").strip().upper()
            if k:
                nb[k] = nb.get(k, 0) + 1
    jours = [j for j in (date_ou_none(v["DATOP"]) for v in vols) if j]
    with open(os.path.join(DATA, "airports.csv"), encoding="utf-8", newline="") as f:
        coord = {a["iata_code"]: a for a in csv.DictReader(f) if a["iata_code"]}
    for k in sorted(nb, key=nb.get, reverse=True):
        if k not in coord or os.path.exists(os.path.join(DATA, "weather", k + ".json")):
            continue
        q = urllib.parse.urlencode({
            "latitude": coord[k]["latitude_deg"], "longitude": coord[k]["longitude_deg"],
            "start_date": min(jours), "end_date": max(jours), "timezone": "UTC",
            "daily": "precipitation_sum,wind_gusts_10m_max,snowfall_sum,weather_code"})
        try:
            ecrire(f"weather/{k}.json", get("https://archive-api.open-meteo.com/v1/archive?" + q))
        except urllib.error.HTTPError as e:
            if e.code == 429:
                print("Quota atteint : relancez plus tard")
                return
            print(k, "ignoré", e.code)
        time.sleep(9)


if __name__ == "__main__":
    if not os.path.exists(os.path.join(DATA, "airports.csv")):
        ecrire("airports.csv", get("https://davidmegginson.github.io/ourairports-data/airports.csv"))
    ecrire("exchange.json", get("https://open.er-api.com/v6/latest/EUR"))
    if "--meteo" in sys.argv:
        meteo()
