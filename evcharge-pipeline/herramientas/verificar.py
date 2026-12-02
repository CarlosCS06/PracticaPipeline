"""Compara lo que han recibido los consumidores: huecos y duplicados.

Uso: juntad en una carpeta los ficheros consumidor-N.jsonl de los 3 portatiles
(NO los *-alertas.jsonl) y ejecutad:  python verificar.py carpeta
HUECO     = falta un seq de una estacion -> evento perdido.
DUPLICADO = mismo (particion, offset) visto 2 veces -> reproceso tras un
            rebalanceo (normal con "al menos una vez"; no es perdida).
"""
import glob
import json
import os
import sys
from collections import defaultdict

carpeta = sys.argv[1] if len(sys.argv) > 1 else "."
seqs = defaultdict(set)
vistos = defaultdict(int)
total = 0
for fich in sorted(glob.glob(os.path.join(carpeta, "consumidor-*.jsonl"))):
    if fich.endswith("-alertas.jsonl"):
        continue
    for linea in open(fich):
        e = json.loads(linea)
        total += 1
        seqs[e["estacion_id"]].add(e["seq"])
        vistos[(e["particion"], e["offset"])] += 1

duplicados = sum(v - 1 for v in vistos.values() if v > 1)
print(f"Lineas leidas: {total} | eventos distintos: {len(vistos)} | duplicados por reproceso: {duplicados}")
huecos_total = 0
for est in sorted(seqs):
    s = seqs[est]
    falta = sorted(set(range(min(s), max(s) + 1)) - s)
    huecos_total += len(falta)
    print(f"{'OK    ' if not falta else 'FALTAN'} {est}: seq {min(s)}..{max(s)}  recibidos={len(s)}  faltan={falta[:10]}{'...' if len(falta) > 10 else ''}")
print(f"\nEventos perdidos (huecos): {huecos_total}")
