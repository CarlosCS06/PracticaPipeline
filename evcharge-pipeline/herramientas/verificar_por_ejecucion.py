"""Verificacion por ejecucion del productor (complementa a verificar.py).

El productor reinicia su contador `seq` a 1 cada vez que se relanza. Si se
juntan datos de varias ejecuciones, verificar.py mezcla los seq de todas y un
hueco de una ejecucion puede quedar tapado por los eventos de otra. Este script:

  1. Separa, por estacion, cada ejecucion del productor (cuando `seq` vuelve a
     empezar) y busca huecos de `seq` dentro de cada una.
  2. Comprueba que los offsets de cada particion son continuos en los ficheros
     recogidos (un salto de offset = eventos que estan en Kafka pero que no
     estan en ningun fichero recogido).

Uso:  python verificar_por_ejecucion.py carpeta
"""
import glob
import json
import os
import sys
from collections import defaultdict

carpeta = sys.argv[1] if len(sys.argv) > 1 else "."
eventos = defaultdict(list)           # estacion -> [(ts, seq)]
offsets = defaultdict(dict)           # particion -> {offset: ts}
vistos = set()
for fich in sorted(glob.glob(os.path.join(carpeta, "consumidor-*.jsonl"))):
    if fich.endswith("-alertas.jsonl"):
        continue
    for linea in open(fich, encoding="utf-8"):
        e = json.loads(linea)
        clave = (e["particion"], e["offset"])
        if clave in vistos:           # duplicado por reproceso: se cuenta una vez
            continue
        vistos.add(clave)
        offsets[e["particion"]][e["offset"]] = e.get("ts", "")
        eventos[e["estacion_id"]].append((e.get("ts", ""), e["seq"]))

print("== 1. Huecos de seq por ejecucion del productor ==")
huecos_total = 0
for est in sorted(eventos):
    xs = sorted(eventos[est])
    ejecuciones = [[xs[0]]]
    for x in xs[1:]:
        if x[1] < ejecuciones[-1][-1][1]:     # seq vuelve atras -> nueva ejecucion
            ejecuciones.append([x])
        else:
            ejecuciones[-1].append(x)
    for ej in ejecuciones:
        s = {x[1] for x in ej}
        falta = sorted(set(range(min(s), max(s) + 1)) - s)
        huecos_total += len(falta)
        estado = "OK    " if not falta else "FALTAN"
        print(f"{estado} {est}: {ej[0][0] or '-'} .. {ej[-1][0] or '-'}  seq {min(s)}..{max(s)}  "
              f"recibidos={len(s)}  faltan={falta[:10]}{'...' if len(falta) > 10 else ''}")
print(f"\nHuecos de seq dentro de alguna ejecucion: {huecos_total}")

print("\n== 2. Continuidad de offsets por particion ==")
for p in sorted(offsets):
    o = offsets[p]
    ks = sorted(o)
    saltos = [(a, b) for a, b in zip(ks, ks[1:]) if b != a + 1]
    print(f"P{p}: offsets {ks[0]}..{ks[-1]}  eventos={len(ks)}  saltos={len(saltos)}")
    for a, b in saltos:
        print(f"    no recogidos: offsets {a + 1}..{b - 1} ({b - a - 1} eventos), entre {o[a] or '-'} y {o[b] or '-'}")
