import json
import hashlib
from pathlib import Path

# Charger le manifest
with open("data/manifest.json", "r") as f:
    manifest = json.load(f)

print("VERIFICATION DU MANIFEST")

for name, info in manifest["splits"].items():

    path = Path(info["path"])

    if not path.exists():
        print(f"ERREUR : {name} introuvable")
        continue

    # Vérifier le checksum
    sha256 = hashlib.sha256()

    with open(path, "rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            sha256.update(chunk)

    if sha256.hexdigest() == info["sha256"]:
        print(f"OK : {name} - SHA256 valide")
    else:
        print(f"ERREUR : {name} - SHA256 incorrect")

print("\nVerification terminee")