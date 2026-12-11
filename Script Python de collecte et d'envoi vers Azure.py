"""Collecte d'offres Adzuna et import marocain, puis chargement Azure Blob."""
import argparse
import csv
import io
import json
import os
import re
import time
from datetime import datetime, timezone
from pathlib import Path

import requests
from azure.identity import DefaultAzureCredential
from azure.storage.blob import BlobServiceClient, ContentSettings

COUNTRIES = {"fr": "France", "de": "Allemagne", "at": "Autriche", "pl": "Pologne", "gb": "Royaume-Uni", "us": "Etats-Unis", "ca": "Canada", "au": "Australie", "nz": "Nouvelle-Zelande", "in": "Inde", "br": "Bresil", "za": "Afrique du Sud"}
EU = {"de", "at", "pl"}
QUERIES = ["materials data scientist", "materials informatics", "battery machine learning", "materials data analyst", "computational materials scientist"]
MATERIALS = re.compile(r"materials?|mat[eé]riaux|battery|batteries|batterie|metallurg|m[eé]tallurg|polymer|polym[eè]re|semiconductor|semi-conducteur|chemistry|chimie|nanomaterial|composite", re.I)
DATA = re.compile(r"data scientist|data analyst|machine learning|deep learning|data science|informatique des mat[eé]riaux|materials informatics|intelligence artificielle|\bAI\b|\bML\b|analytics|python", re.I)
SKILLS = {"Python": r"\bpython\b", "SQL": r"\bsql\b", "Power BI": r"power\s*bi", "Machine Learning": r"machine learning", "Deep Learning": r"deep learning", "Materials Informatics": r"materials informatics", "PyTorch": r"pytorch", "TensorFlow": r"tensorflow"}

def zone(code):
    return "France" if code == "fr" else "Europe hors France" if code in EU else "Reste du monde"

def normalize(record):
    text = " ".join(str(record.get(k) or "") for k in ("job_title", "description"))
    record["skills_detected"] = [name for name, pattern in SKILLS.items() if re.search(pattern, text, re.I)]
    record["materials_relevant"] = bool(MATERIALS.search(text) and DATA.search(text))
    return record

def adzuna(country, query, pages, per_page, app_id, app_key):
    out = []
    for page in range(1, pages + 1):
        url = f"https://api.adzuna.com/v1/api/jobs/{country}/search/{page}"
        try:
            response = requests.get(url, params={"app_id": app_id, "app_key": app_key, "what": query, "results_per_page": per_page}, timeout=35)
            if response.status_code in (429, 500, 502, 503, 504):
                print(f"API {country}: HTTP {response.status_code}, requete ignoree")
                continue
            response.raise_for_status()
            results = response.json().get("results", [])
        except (requests.RequestException, ValueError) as exc:
            print(f"Erreur API {country} / {query}: {exc}")
            continue
        for item in results:
            loc = item.get("location") or {}
            out.append(normalize({
                "job_id": f"adzuna:{country}:{item.get('id', '')}", "source": "Adzuna", "country_code": country,
                "country": COUNTRIES[country], "zone": zone(country), "job_title": item.get("title", ""),
                "company": (item.get("company") or {}).get("display_name", ""),
                "city_or_location": loc.get("display_name", ""), "description": item.get("description", ""),
                "publication_date": item.get("created", ""), "job_url": item.get("redirect_url", ""),
                "salary_min": item.get("salary_min"), "salary_max": item.get("salary_max"),
                "salary_currency": {"fr":"EUR","de":"EUR","at":"EUR","pl":"PLN","gb":"GBP","us":"USD","ca":"CAD","au":"AUD","nz":"NZD","in":"INR","br":"BRL","za":"ZAR"}.get(country, ""),
                "collected_at_utc": datetime.now(timezone.utc).isoformat(),
            }))
        time.sleep(0.35)
    return out

def morocco_csv(path):
    if not path.exists():
        return []
    out = []
    with path.open(encoding="utf-8-sig", newline="") as f:
        for index, row in enumerate(csv.DictReader(f), 1):
            if not row.get("job_url") or not row.get("job_title"):
                print(f"Maroc ligne {index}: ignoree (titre ou URL absent)")
                continue
            out.append(normalize({
                "job_id": f"maroc:{row['job_url'].strip()}", "source": row.get("source", "Saisie verifiee"),
                "country_code": "ma", "country": "Maroc", "zone": "Maroc", "job_title": row["job_title"],
                "company": row.get("company", ""), "city_or_location": row.get("city_or_location", ""),
                "description": row.get("description", ""), "publication_date": row.get("publication_date", ""),
                "job_url": row["job_url"], "salary_min": row.get("salary_min") or None,
                "salary_max": row.get("salary_max") or None, "salary_currency": "MAD",
                "collected_at_utc": datetime.now(timezone.utc).isoformat(),
            }))
    return out

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--pages", type=int, default=1)
    parser.add_argument("--per-page", type=int, default=20)
    parser.add_argument("--all-jobs", action="store_true", help="Ne pas filtrer sur la pertinence materiaux + data")
    parser.add_argument("--local-only", action="store_true", help="Sauvegarde locale sans Azure")
    args = parser.parse_args()
    if not 1 <= args.pages <= 10 or not 1 <= args.per_page <= 50:
        parser.error("pages doit etre 1..10 et per-page 1..50")
    app_id, app_key = os.getenv("ADZUNA_APP_ID"), os.getenv("ADZUNA_APP_KEY")
    if not app_id or not app_key:
        parser.error("Configurer ADZUNA_APP_ID et ADZUNA_APP_KEY")
    selected = ["fr", "de", "at", "pl", "gb", "us", "ca", "au"]
    jobs = morocco_csv(Path("morocco_jobs.csv"))
    for country in selected:
        for query in QUERIES:
            jobs.extend(adzuna(country, query, args.pages, args.per_page, app_id, app_key))
    unique = {j["job_id"]: j for j in jobs if j.get("job_url")}
    records = list(unique.values())
    if not args.all_jobs:
        records = [r for r in records if r["materials_relevant"]]
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    path = Path(f"jobs_{stamp}.json")
    path.write_text(json.dumps(records, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"{len(records)} offres conservees dans {path} (Maroc: {sum(j['zone']=='Maroc' for j in records)})")
    if args.local_only:
        return
    account = os.getenv("AZURE_STORAGE_ACCOUNT")
    if not account:
        parser.error("Configurer AZURE_STORAGE_ACCOUNT ou utiliser --local-only")
    service = BlobServiceClient(f"https://{account}.blob.core.windows.net", credential=DefaultAzureCredential())
    name = f"adzuna-morocco/jobs/{stamp}.json"
    service.get_blob_client(container="raw-data", blob=name).upload_blob(
        path.read_bytes(), overwrite=False, content_settings=ContentSettings(content_type="application/json"))
    print(f"Azure: raw-data/{name}")

if __name__ == "__main__":
    main()
