# -*- coding: utf-8 -*-
"""Injecte les cellules de pipeline.py dans le notebook, avec leurs textes markdown."""
import json, re, sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from markdowns import AVANT, FIN

import nbformat
from nbformat.v4 import new_code_cell, new_markdown_cell

RACINE = Path(__file__).resolve().parent.parent      # .../work
NOTEBOOK = RACINE / "TP_KAFKA.ipynb"
SAUVEGARDE = Path(__file__).parent / "TP_KAFKA.backup.ipynb"

source = (Path(__file__).parent / "pipeline.py").read_text(encoding="utf-8")
blocs = re.split(r"^# === CELL (\S+) ===$", source, flags=re.M)[1:]
cellules = [(n, c) for n, c in zip(blocs[0::2], blocs[1::2]) if n != "ex1_rappel"]

nb = nbformat.read(NOTEBOOK, as_version=4)
if not SAUVEGARDE.exists():
    SAUVEGARDE.write_text(json.dumps(nb, default=str), encoding="utf-8")

garde = nb.cells[:10]            # intro + exercice 1, deja rediges et executes
nouvelles = []
for nom, code in cellules:
    if nom in AVANT:
        nouvelles.append(new_markdown_cell(AVANT[nom].strip()))
    corps = code.strip("\n")
    corps = re.sub(r"^# (%%writefile \S+)", r"\1", corps)   # commentaire -> vraie magie Jupyter
    nouvelles.append(new_code_cell(corps + "\n"))
nouvelles.append(new_markdown_cell(FIN.strip()))

nb.cells = garde + nouvelles
nbformat.validate(nb)
nbformat.write(nb, NOTEBOOK)

code = [c for c in nb.cells if c.cell_type == "code"]
vides = [i for i, c in enumerate(nb.cells) if c.cell_type == "code" and not c.source.strip()]
print(f"{len(nb.cells)} cellules ({len(code)} code, {len(nb.cells)-len(code)} markdown), "
      f"{len(vides)} vide(s)")

erreurs = 0
for i, c in enumerate(code):
    s = c.source
    if s.lstrip().startswith("%%writefile"):
        continue
    try:
        compile(s, f"<cell {i}>", "exec")
    except SyntaxError as e:
        erreurs += 1
        print(f"  SYNTAXE cellule code {i} : {e}")
print(f"{erreurs} erreur(s) de syntaxe")
print(f"{NOTEBOOK} : {NOTEBOOK.stat().st_size:,} octets".replace(",", " "))
