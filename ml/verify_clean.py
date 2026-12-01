import pandas as pd, json, os

DIR = "data/processed"
FILES = {"train": "train_history.csv", "val": "val_tuning.csv", "test": "test_stream.csv"}
COLS = ["step","type","amount","nameOrig","oldbalanceOrg","newbalanceOrig",
        "nameDest","oldbalanceDest","newbalanceDest","isFraud","isFlaggedFraud"]

report, ranges = {}, {}
for name, f in FILES.items():
    df = pd.read_csv(os.path.join(DIR, f))
    ranges[name] = (int(df.step.min()), int(df.step.max()))
    report[name] = {
        "lignes": len(df),
        "colonnes_attendues": list(df.columns) == COLS,
        "colonnes_manquantes": [c for c in COLS if c not in df.columns],
        "valeurs_manquantes": int(df.isna().sum().sum()),
        "montants_negatifs": int((df.amount < 0).sum()),
        "ids_vides": int(df.nameOrig.isna().sum()),
        "doublons": int(df.duplicated().sum()),
        "trie_par_step": bool(df.step.is_monotonic_increasing),
        "step_min_max": ranges[name],
        "fraudes": int(df.isFraud.sum()),
        "taux_fraude_%": round(100 * df.isFraud.mean(), 4),
        "types": df.type.value_counts().to_dict(),
    }

# Pas de chevauchement temporel (anti-fuite)
report["chevauchement_train_val"] = ranges["train"][1] >= ranges["val"][0]
report["chevauchement_val_test"] = ranges["val"][1] >= ranges["test"][0]

# Lignes rejetées
rej = os.path.join(DIR, "rejected_records.csv")
if os.path.exists(rej):
    r = pd.read_csv(rej)
    report["rejetes"] = {"lignes": len(r), "colonnes": list(r.columns)}

# Comparaison avec le manifeste
if os.path.exists("data/manifest.json"):
    report["manifest"] = json.load(open("data/manifest.json"))

os.makedirs("data/manifest", exist_ok=True)
json.dump(report, open("data/manifest/verify_clean.json", "w"), indent=2, default=str)
print(json.dumps(report, indent=2, default=str))