#!/usr/bin/env python3
"""Convertit les scripts « # %% » (format percent) en notebooks Jupyter."""
import json, re, sys
for path in sys.argv[1:]:
    cells, cur, kind = [], [], None
    def flush():
        if kind is None: return
        lines = list(cur)
        while lines and not lines[-1].strip(): lines.pop()
        while lines and not lines[0].strip(): lines.pop(0)
        if kind == "markdown":
            lines = [re.sub(r"^# ?", "", l) for l in lines]
        src = [l + "\n" for l in lines]
        if src: src[-1] = src[-1].rstrip("\n")
        c = {"cell_type": kind, "metadata": {}, "source": src}
        if kind == "code": c.update(execution_count=None, outputs=[])
        cells.append(c)
    for line in open(path, encoding="utf-8").read().split("\n"):
        if line.startswith("# %%"):
            flush(); cur = []; kind = "markdown" if "[markdown]" in line else "code"
        else:
            cur.append(line)
    flush()
    nb = {"cells": cells, "metadata": {"kernelspec": {"display_name": "Python 3 (ipykernel)", "language": "python", "name": "python3"},
          "language_info": {"name": "python"}}, "nbformat": 4, "nbformat_minor": 5}
    out = path[:-3] + ".ipynb"
    json.dump(nb, open(out, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print(out, len(cells), "cellules")
