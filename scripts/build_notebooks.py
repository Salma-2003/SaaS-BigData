#!/usr/bin/env python3
"""Convertit src/part*.py (cellules séparées par `# %%`) en notebooks Jupyter dans notebooks/."""
import glob, os, re
import nbformat as nbf

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

for path in sorted(glob.glob(os.path.join(ROOT, "src", "part*.py"))):
    text = open(path, encoding="utf-8").read()
    chunks = re.split(r"^# %%(?: \[markdown\])?\n", text, flags=re.M)
    kinds = re.findall(r"^# %%( \[markdown\])?\n", text, flags=re.M)
    nb = nbf.v4.new_notebook()
    nb.metadata["kernelspec"] = {"display_name": "Python 3", "language": "python", "name": "python3"}
    cells = []
    for kind, chunk in zip(kinds, chunks[1:]):
        chunk = chunk.strip("\n")
        if kind:  # cellule markdown : retirer le préfixe "# "
            md = "\n".join(re.sub(r"^# ?", "", l) for l in chunk.splitlines())
            cells.append(nbf.v4.new_markdown_cell(md))
        else:
            cells.append(nbf.v4.new_code_cell(chunk))
    # `from common import ...` : le dossier src/ doit être dans le path
    setup = nbf.v4.new_code_cell("import sys; sys.path.insert(0, '/workspace/src')")
    nb.cells = [setup] + cells
    out = os.path.join(ROOT, "notebooks", os.path.basename(path).replace(".py", ".ipynb"))
    nbf.write(nb, out)
    print("écrit", os.path.relpath(out, ROOT), f"({len(nb.cells)} cellules)")
