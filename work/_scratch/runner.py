"""Execute pipeline.py cellule par cellule, comme le ferait le notebook."""
import os, re, sys, time, traceback
from pathlib import Path

os.environ.setdefault("MPLBACKEND", "Agg")
DOSSIER = Path("/home/jovyan/work")
os.chdir(DOSSIER)

source = Path(__file__).with_name("pipeline.py").read_text(encoding="utf-8")
blocs = re.split(r"^# === CELL (\S+) ===$", source, flags=re.M)[1:]
cellules = list(zip(blocs[0::2], blocs[1::2]))

choisies = sys.argv[1:]
if os.environ.get("FIGURES"):
    import matplotlib.pyplot as plt
    compteur = [0]
    def enregistrer(*a, **k):
        compteur[0] += 1
        plt.gcf().savefig(f"/home/jovyan/work/_scratch/fig{compteur[0]}.png", bbox_inches="tight")
        plt.close("all")
    plt.show = enregistrer

espace = {}
for nom, code in cellules:
    if choisies and not any(nom.startswith(c) for c in choisies):
        continue
    corps = code.lstrip("\n")
    cible = re.match(r"# %%writefile (\S+)\n", corps)
    print(f"\n{'='*70}\n>>> CELL {nom}\n{'='*70}", flush=True)
    debut = time.time()
    try:
        if cible:
            chemin = DOSSIER / cible.group(1)
            chemin.parent.mkdir(parents=True, exist_ok=True)
            chemin.write_text(corps[cible.end():], encoding="utf-8")
            print(f"Writing {chemin}")
        else:
            exec(compile(corps, f"<cell {nom}>", "exec"), espace)
    except Exception:
        traceback.print_exc()
        print(f"!!! ECHEC cellule {nom}", flush=True)
        sys.exit(1)
    print(f"--- {nom} ok en {time.time()-debut:.1f}s", flush=True)

print("\nTOUTES LES CELLULES OK", flush=True)
