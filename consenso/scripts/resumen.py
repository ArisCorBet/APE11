#!/usr/bin/env python3
"""Parte 4: compara las rondas con 0, 1 y 2 nodos bizantinos y verifica N >= 3f + 1."""
import csv
import os
import sys

N = 4
BASE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "resultados")
CASOS = [("f0", 0), ("f1", 1), ("f2", 2)]

filas = []
for etiqueta, f in CASOS:
    ruta = os.path.join(BASE, f"{etiqueta}.csv")
    if not os.path.exists(ruta):
        print(f"Falta el archivo {ruta}")
        continue
    with open(ruta, newline="", encoding="utf-8") as fh:
        rondas = list(csv.DictReader(fh))
    total = len(rondas)
    consenso = sum(1 for r in rondas if r["consenso_honestos"] == "True")
    consistentes = sum(1 for r in rondas if r["consistente"] == "True")
    detectados = sorted({x for r in rondas for x in r["contradictorios"].split(",")
                         if x not in ("", "-")})
    filas.append({
        "f": f,
        "total": total,
        "consenso": consenso,
        "pct": 100 * consenso / total if total else 0,
        "consistentes": consistentes,
        "detectados": ",".join(detectados) or "ninguno",
        "minimo": 3 * f + 1,
        "cumple": "Sí" if N >= 3 * f + 1 else "No",
    })

print(f"Comparación con N = {N} nodos\n")
print(f"{'f':>2} | {'Rondas':>6} | {'Consenso honestos':>17} | {'Consistentes':>12} | "
      f"{'Detectados':>10} | {'3f+1':>4} | {'N >= 3f+1':>9}")
print("-" * 80)
for r in filas:
    print(f"{r['f']:>2} | {r['total']:>6} | {r['consenso']:>3}/{r['total']} ({r['pct']:>5.1f} %) | "
          f"{r['consistentes']:>12} | {r['detectados']:>10} | {r['minimo']:>4} | {r['cumple']:>9}")

try:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
except ImportError:
    print("\nmatplotlib no está instalado: se omite el gráfico.")
    sys.exit(0)

pos = list(range(len(filas)))
ys = [r["pct"] for r in filas]
colores = ["#2e7d32" if r["cumple"] == "Sí" else "#c62828" for r in filas]
fig, ax = plt.subplots(figsize=(6.5, 4))
ax.bar(pos, ys, color=colores, width=0.6)
ax.set_xticks(pos, [f"f = {r['f']}" for r in filas])
ax.set_xlabel("Nodos bizantinos")
ax.set_ylabel("Rondas con consenso de los honestos (%)")
ax.set_ylim(0, 115)
ax.set_title(f"Consenso de los nodos honestos con N = {N}")
for x, y in zip(pos, ys):
    ax.text(x, y + 3, f"{y:.0f} %", ha="center")
ax.axvline(1.5, linestyle="--", color="gray")
ax.text(1.55, 105, "límite N ≥ 3f + 1", color="gray")
salida = os.path.join(BASE, "consenso_por_f.png")
fig.tight_layout()
fig.savefig(salida, dpi=150)
print(f"\nGráfico guardado en {os.path.normpath(salida)}")
