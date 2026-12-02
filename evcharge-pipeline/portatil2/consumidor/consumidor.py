"""Consumidor del pipeline EVCharge. MISMO codigo en los 3 portatiles.

Que hace con los datos (comprobable):
  1. Guarda cada evento recibido en /data/<NOMBRE>.jsonl (con particion y offset).
  2. Cuenta eventos por estacion y por particion y los imprime cada 10 s.
  3. Avisa (ALERTA) cuando detecta un evento fuera de lo normal y lo guarda en
     /data/<NOMBRE>-alertas.jsonl.
  4. Detecta huecos en la secuencia (seq) de cada estacion.
"""
import json
import os
import signal
import time
from collections import Counter

from confluent_kafka import Consumer, KafkaError

NOMBRE = os.environ.get("NOMBRE", "consumidor")
BOOTSTRAP = os.environ["KAFKA_BOOTSTRAP"]
TOPIC = os.environ.get("TOPIC", "evcharge-lecturas")
GRUPO = os.environ.get("GRUPO_CONSUMIDORES", "evcharge-group")
DATA_DIR = os.environ.get("DATA_DIR", "/data")

TEMP_MAX_C = 75.0      # por encima: sobretemperatura
TENSION_MIN_V = 300.0  # por debajo (y >0): caida de tension

corriendo = True


def parar(*_):
    global corriendo
    corriendo = False


signal.signal(signal.SIGTERM, parar)
signal.signal(signal.SIGINT, parar)


def motivo_alerta(e):
    motivos = []
    if e.get("temperatura_c", 0) > TEMP_MAX_C:
        motivos.append(f"sobretemperatura {e['temperatura_c']} C")
    if 0 < e.get("tension_v", 400) < TENSION_MIN_V:
        motivos.append(f"caida de tension {e['tension_v']} V")
    if e.get("estado") == "cargando" and e.get("potencia_kw", 1) == 0:
        motivos.append("cargando con 0 kW")
    if e.get("estado") == "fallo":
        motivos.append("estacion en fallo")
    return motivos


def on_assign(consumer, particiones):
    print(f"[{NOMBRE}] >>> ASIGNADAS: {sorted(p.partition for p in particiones)}", flush=True)


def on_revoke(consumer, particiones):
    print(f"[{NOMBRE}] <<< REVOCADAS: {sorted(p.partition for p in particiones)}", flush=True)


def main():
    os.makedirs(DATA_DIR, exist_ok=True)
    f_datos = open(os.path.join(DATA_DIR, f"{NOMBRE}.jsonl"), "a", buffering=1)
    f_alert = open(os.path.join(DATA_DIR, f"{NOMBRE}-alertas.jsonl"), "a", buffering=1)

    c = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": GRUPO,
        "client.id": NOMBRE,                 # sale en kafka-consumer-groups --describe
        "auto.offset.reset": "earliest",     # solo si el grupo NO tiene offset guardado
        "enable.auto.commit": True,          # guarda el offset leido cada 5 s
        "session.timeout.ms": 10000,
        "heartbeat.interval.ms": 3000,
    })
    c.subscribe([TOPIC], on_assign=on_assign, on_revoke=on_revoke)

    total = 0
    por_estacion = Counter()
    por_particion = Counter()
    alertas = 0
    huecos = 0
    ultima_seq = {}
    t_resumen = time.time()
    print(f"[{NOMBRE}] arrancado. grupo={GRUPO} topic={TOPIC} brokers={BOOTSTRAP}", flush=True)

    while corriendo:
        msg = c.poll(1.0)
        if msg is not None:
            if msg.error():
                if msg.error().code() != KafkaError.UNKNOWN_TOPIC_OR_PART:
                    print(f"[{NOMBRE}] aviso Kafka: {msg.error()}", flush=True)
            else:
                try:
                    e = json.loads(msg.value())
                except ValueError:
                    print(f"[{NOMBRE}] evento no JSON en p{msg.partition()} o{msg.offset()}", flush=True)
                    continue
                total += 1
                est = e.get("estacion_id", "?")
                por_estacion[est] += 1
                por_particion[msg.partition()] += 1
                f_datos.write(json.dumps({"particion": msg.partition(), "offset": msg.offset(),
                                          "clave": msg.key().decode() if msg.key() else None,
                                          **e}) + "\n")
                seq = e.get("seq")
                if seq is not None:
                    prev = ultima_seq.get(est)
                    if prev is not None and seq > prev + 1:
                        huecos += 1
                        print(f"[{NOMBRE}] HUECO en {est}: seq {prev} -> {seq}", flush=True)
                    ultima_seq[est] = max(seq, prev or 0)
                m = motivo_alerta(e)
                if m:
                    alertas += 1
                    print(f"[{NOMBRE}] ALERTA {est} (p{msg.partition()} o{msg.offset()}): {', '.join(m)}", flush=True)
                    f_alert.write(json.dumps({"particion": msg.partition(), "offset": msg.offset(),
                                              "motivos": m, **e}) + "\n")
        if time.time() - t_resumen >= 10:
            t_resumen = time.time()
            print(f"[{NOMBRE}] RESUMEN total={total} alertas={alertas} huecos={huecos} "
                  f"por_particion={dict(sorted(por_particion.items()))} "
                  f"estaciones={len(por_estacion)}", flush=True)

    print(f"[{NOMBRE}] cerrando (se despide del grupo)...", flush=True)
    c.close()
    f_datos.close()
    f_alert.close()


if __name__ == "__main__":
    main()
