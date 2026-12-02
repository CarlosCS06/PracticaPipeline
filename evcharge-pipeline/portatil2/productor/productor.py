"""Productor simulado: red de puntos de carga de vehiculos electricos (EVCharge).

12 estaciones (CARGA-01..CARGA-12) en 4 ciudades, 2 conectores cada una.
Cada INTERVALO_S segundos manda 1 lectura por estacion a Node-RED (HTTP POST).
Cada lectura lleva un contador `seq` propio de la estacion: sirve para detectar
huecos (eventos perdidos) y duplicados al final de las pruebas.
"""
import os
import random
import time
import uuid
from datetime import datetime, timezone

import requests

URL = os.environ.get("NODERED_URL", "http://localhost:1880/evento")
INTERVALO_S = float(os.environ.get("INTERVALO_S", "2"))

CIUDADES = ["Cordoba", "Sevilla", "Malaga", "Granada"]
ESTACIONES = [f"CARGA-{i:02d}" for i in range(1, 13)]
POT_MAX = {e: random.choice([50, 100, 150]) for e in ESTACIONES}  # kW segun tipo de cargador


class Estacion:
    def __init__(self, eid, idx):
        self.id = eid
        self.ciudad = CIUDADES[idx // 3]   # 3 estaciones por ciudad
        self.seq = 0
        self.estado = "libre"
        self.soc = 0.0
        self.energia = 0.0
        self.temp = random.uniform(25, 32)

    def tick(self):
        """Avanza el estado de la estacion y devuelve el evento."""
        self.seq += 1
        if self.estado == "libre":
            if random.random() < 0.15:
                self.estado, self.soc, self.energia = "cargando", random.uniform(5, 40), 0.0
            potencia, tension, corriente = 0.0, 0.0, 0.0
            self.temp = max(22.0, self.temp - 0.8)
        else:
            self.soc = min(100.0, self.soc + random.uniform(0.8, 2.5))
            potencia = round(POT_MAX[self.id] * (0.95 - self.soc / 160) * random.uniform(0.93, 1.0), 1)
            tension = round(random.gauss(400, 6), 1)
            corriente = round(potencia * 1000 / max(tension, 1), 1)
            self.energia += potencia * INTERVALO_S / 3600
            self.temp += random.uniform(-0.5, 1.0) if self.temp < 55 else random.uniform(-1.5, 0.2)
            if self.soc >= 100:
                self.estado = "libre"

        evento = {
            "evento_id": str(uuid.uuid4()),
            "seq": self.seq,
            "estacion_id": self.id,
            "ciudad": self.ciudad,
            "conector": random.randint(1, 2),
            "ts": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "estado": self.estado,
            "potencia_kw": potencia,
            "tension_v": tension,
            "corriente_a": corriente,
            "energia_kwh": round(self.energia, 2),
            "bateria_pct": round(self.soc, 1),
            "temperatura_c": round(self.temp, 1),
        }
        # ---- eventos fuera de lo normal (~4-5 % de las lecturas) ----
        r = random.random()
        if r < 0.010:
            evento["temperatura_c"] = round(random.uniform(78, 95), 1)       # sobretemperatura
        elif r < 0.020 and evento["estado"] == "cargando":
            evento["tension_v"] = round(random.uniform(210, 290), 1)         # caida de tension
        elif r < 0.027 and evento["estado"] == "cargando":
            evento["potencia_kw"] = 0.0                                       # cargador colgado
        elif r < 0.030:
            evento["estado"] = "fallo"                                        # fallo de estacion
        return evento


def main():
    estaciones = [Estacion(e, i) for i, e in enumerate(ESTACIONES)]
    sesion = requests.Session()
    enviados = 0
    print(f"[productor] enviando a {URL} cada {INTERVALO_S}s ({len(estaciones)} estaciones)", flush=True)
    while True:
        t0 = time.time()
        for est in estaciones:
            ev = est.tick()
            while True:  # reintenta el MISMO evento hasta que Node-RED lo acepte
                try:
                    r = sesion.post(URL, json=ev, timeout=5)
                    if r.status_code in (200, 202):
                        enviados += 1
                        break
                    raise RuntimeError(f"HTTP {r.status_code}")
                except Exception as exc:
                    print(f"[productor] ERROR enviando {ev['estacion_id']} seq={ev['seq']}: {exc}. Reintento en 2 s", flush=True)
                    time.sleep(2)
            if ev["seq"] % 5 == 0 or ev["estado"] == "fallo":
                print(f"[productor] enviados={enviados} | {ev['estacion_id']} seq={ev['seq']} "
                      f"{ev['estado']} {ev['potencia_kw']}kW {ev['temperatura_c']}C", flush=True)
        time.sleep(max(0.0, INTERVALO_S - (time.time() - t0)))


if __name__ == "__main__":
    main()
