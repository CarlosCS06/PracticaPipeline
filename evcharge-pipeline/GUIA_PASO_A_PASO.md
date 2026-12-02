# Guía paso a paso · Práctica UD2 · Pipeline de streaming (EVCharge)

> Esta guía es para vosotros, **no se entrega**. Lo que se entrega es la memoria (`MEMORIA_UD2.md` → PDF) y el zip.
> En todos los comandos, **`N` es el número de vuestro grupo** (si sois el grupo 5: `10.0.5.1`).

## 0. Qué vamos a montar

**Tema propuesto: EVCharge**, una red de 12 puntos de carga de vehículos eléctricos en 4 ciudades andaluzas. Cada lectura trae potencia, tensión, temperatura, estado de la estación… y de vez en cuando un evento raro (sobretemperatura, caída de tensión, cargador colgado, fallo). No es ninguno de los escenarios vistos en clase (invernadero, tienda online, Open-Meteo, terremotos, pedidos). Aun así, **preguntadle a la profesora si le vale** antes de invertir horas, y si preferís otro tema, solo cambia el productor.

```
PORTÁTIL 2 (10.0.N.2)        PORTÁTIL 1 (10.0.N.1)              Kafka (3 brokers, KRaft)
┌───────────────┐  HTTP POST ┌──────────────────────┐   clave = estacion_id
│  productor    │──────────▶ │ Node-RED             │──────────────────────────┐
│  (Python)     │  :1880     │ http in→function→    │                          ▼
└───────────────┘            │ kafkajs-producer     │      ┌──────────┬──────────┬──────────┐
                             └──────────────────────┘      │ kafka-1  │ kafka-2  │ kafka-3  │
                                                           │ (P1)     │ (P2)     │ (P3)     │
                                    topic evcharge-lecturas: 3 particiones, 3 réplicas
                                                           └────┬─────┴────┬─────┴────┬─────┘
                                                                ▼          ▼          ▼
                                                         consumidor-1 consumidor-2 consumidor-3
                                                            (P1)         (P2)         (P3)
                                                        mismo código, mismo grupo: evcharge-group
```

| Portátil | IP del cable | Contenedores |
|---|---|---|
| 1 | `10.0.N.1` | `kafka-1`, `nodered`, `consumidor-1` |
| 2 | `10.0.N.2` | `kafka-2`, `productor`, `consumidor-2` |
| 3 | `10.0.N.3` | `kafka-3`, `consumidor-3` |

Por qué así: 3 brokers en 3 portátiles (el requisito pide ≥2), Node-RED en el 1, y consumidores en los 3 (los de los portátiles 2 y 3 cumplen "al menos uno en un portátil distinto del de Node-RED"). El productor va en el 2 para que el primer salto cruce el cable de verdad.

**Qué hay en la carpeta que os he preparado**

```
evcharge-pipeline/
├── portatil1/  docker-compose.yml  .env  nodered/  consumidor/
├── portatil2/  docker-compose.yml  .env  productor/  consumidor/
├── portatil3/  docker-compose.yml  .env  consumidor/
└── herramientas/verificar.py        (cuenta huecos y duplicados)
```

Cada portátil usa **solo su carpeta**. El `.env` de cada una tiene `GRUPO=` (vuestro N) y `CLUSTER_ID=` (igual en las tres).

---

## FASE 1 · Red (los 3 portátiles) · ~15 min

Cada portátil: wifi del centro (Internet) **+** cable al switch (pipeline). El cable lleva IP manual, máscara `255.255.255.0`, **sin puerta de enlace** (así Internet sigue saliendo por la wifi).

**Windows** (PowerShell como administrador):

```powershell
Get-NetAdapter                      # buscad el nombre del adaptador cableado, p. ej. "Ethernet"
netsh interface ip set address name="Ethernet" static 10.0.N.1 255.255.255.0
# Puertos del pipeline + ping
New-NetFirewallRule -DisplayName "UD2 pipeline" -Direction Inbound -Protocol TCP -LocalPort 9092,9093,1880 -Action Allow -Profile Any
netsh advfirewall firewall add rule name="UD2 ICMP" protocol=icmpv4:8,any dir=in action=allow
```

**Linux** (NetworkManager):

```bash
nmcli connection show                                   # nombre de la conexión cableada
sudo nmcli con mod "Wired connection 1" ipv4.method manual ipv4.addresses 10.0.N.1/24 ipv4.never-default yes
sudo nmcli con up "Wired connection 1"
sudo ufw allow from 10.0.N.0/24                         # solo si usáis ufw
```

**macOS**: Ajustes → Red → el adaptador Ethernet → Configurar IPv4 «manualmente», IP `10.0.N.x`, máscara `255.255.255.0`, router vacío.

Usad `10.0.N.1`, `.2` y `.3` según el portátil.

**Comprobación (cada portátil):**

```bash
ping 10.0.N.1 ; ping 10.0.N.2 ; ping 10.0.N.3     # los otros dos deben responder
ping 8.8.8.8                                       # Internet por la wifi sigue funcionando
```

Si el ping falla en Windows, casi siempre es el firewall o que el cable está marcado como red «Pública» (cambiadlo a «Privada»).

> No hace falta captura, pero guardad un `ipconfig`/`ip a` por si luego queréis justificar la tabla del apartado 2.

---

## FASE 2 · Preparar Docker y carpetas (los 3) · ~10 min

1. Instalad Docker (Docker Desktop en Windows/macOS, Docker Engine en Linux) y comprobad:

   ```bash
   docker --version
   docker compose version
   ```

2. Copiad `evcharge-pipeline` a los tres portátiles (pendrive, o `git` si lo subís a un repo privado).
3. En **cada portátil**, entrad en su carpeta (`portatil1`, `portatil2` o `portatil3`) y editad `.env`:

   ```
   GRUPO=N          # vuestro número de grupo
   CLUSTER_ID=...   # IGUAL en los tres portátiles. Si queréis uno propio:
   ```

   ```bash
   docker run --rm apache/kafka:4.3.1 /opt/kafka/bin/kafka-storage.sh random-uuid
   ```

4. Descargad las imágenes ya (así luego no depende de la wifi): `docker compose pull kafka-X` en cada portátil (X = 1, 2 o 3).

> Si el tag `4.3.1` no existiera cuando lo hagáis, usad otro `apache/kafka:4.x` y cambiadlo en el `docker-compose.yml` **de los tres**. Los 3 brokers deben llevar la misma versión.

---

## FASE 3 · Clúster Kafka (los 3, a la vez) · ~10 min

Un controlador KRaft necesita mayoría (2 de 3) para arrancar, así que **lanzad los tres casi a la vez**. Cada portátil, desde su carpeta:

```bash
# Portátil 1
docker compose up -d kafka-1
# Portátil 2
docker compose up -d kafka-2
# Portátil 3
docker compose up -d kafka-3
```

**Comprobación** (en cualquiera de los tres, cambiando `kafka-1` por el vuestro):

```bash
docker logs --tail 20 kafka-1                       # debe acabar en "Kafka Server started"
docker exec kafka-1 /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --status
docker exec kafka-1 /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092 | grep "10.0"
```

- `describe --status` debe mostrar `CurrentVoters: [1,2,3]` y un `LeaderId` (el **controlador activo**; apuntadlo, os servirá en la pregunta 2 de la prueba del broker).
- `broker-api-versions` debe listar **tres** brokers `10.0.N.1:9092`, `.2`, `.3`.

---

## FASE 4 · Crear el topic · CAPTURA 3 · ~5 min

Desde cualquier portátil (una sola vez):

```bash
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic evcharge-lecturas --partitions 3 --replication-factor 3 \
  --config min.insync.replicas=2
```

Ahora la descripción:

```bash
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --describe --topic evcharge-lecturas
```

Debéis ver 3 filas (Partition 0, 1, 2), cada una con `Leader`, `Replicas: x,y,z` e `Isr: x,y,z` con **los tres brokers**.

> 📸 **CAPTURA 3 (hacedla ya):** esta descripción, con las 3 particiones, 3 réplicas y los 3 en ISR. Es el "antes" de la prueba del broker. *Importante:* haced la captura otra vez más tarde si el líder cambia por otra razón; la de la memoria debe ser la inmediatamente anterior a tirar el broker (ver Fase 9).

---

## FASE 5 · Node-RED (portátil 1) · CAPTURA 2 · ~30 min

```bash
# Portátil 1
docker compose up -d --build nodered
docker logs --tail 20 nodered         # "Started flows"
```

Abrid `http://localhost:1880`. En el menú ☰ → *Manage palette* → *Nodes* debe aparecer `node-red-contrib-kafkajs`.

**Montad el flujo** (5 nodos):

1. **`http in`**: método `POST`, URL `/evento`.
2. **`function`** (nombre: *Poner clave y topic*), **2 salidas**:

   ```javascript
   const e = msg.payload;
   if (!e || !e.estacion_id) {
       return [null, { res: msg.res, statusCode: 400, payload: { error: "falta estacion_id" } }];
   }
   const aKafka = {
       topic: "evcharge-lecturas",
       key: e.estacion_id,                 // <- LA CLAVE
       payload: JSON.stringify(e)
   };
   const respuesta = { res: msg.res, statusCode: 202, payload: { ok: true } };
   return [aKafka, respuesta];
   ```

3. **`kafkajs-producer`**. Al crear su *Client* (kafkajs-client) poned:
   - Brokers: `10.0.N.1:9092,10.0.N.2:9092,10.0.N.3:9092` (**los tres**, para que no dependa de uno solo)
   - Client ID: `nodered-evcharge`
   - En el productor: Topic `evcharge-lecturas`; deja vacíos Key/Partition/Headers de las opciones avanzadas (la clave la lleva `msg.key`). Si hay opción de *acks*, dejadla en "all" (-1).
4. **`http response`** (conectado a la salida 2 de la función).
5. (Opcional pero útil para la captura 7) un **`debug`** conectado a la salida 1.

Cableado: `http in` → `function`; salida 1 → `kafkajs-producer` (+ `debug`); salida 2 → `http response`. Pulsad **Deploy**.

> Los nombres exactos de los campos del nodo `kafkajs` pueden variar un poco según la versión; lo importante es que el mensaje salga con `topic`, `key` y `payload`. Si el nodo se queda en rojo ("connecting"), revisad que los tres portátiles tienen Kafka arriba y el firewall abierto.

**Prueba a mano** (el productor aún no está):

```bash
# Linux/macOS/Git Bash
curl -X POST http://localhost:1880/evento -H "Content-Type: application/json" \
  -d '{"estacion_id":"PRUEBA-01","seq":1}'
# Windows PowerShell
Invoke-RestMethod -Method Post -Uri http://localhost:1880/evento -ContentType "application/json" -Body '{"estacion_id":"PRUEBA-01","seq":1}'
```

Y comprobad que llegó **con clave**:

```bash
docker exec kafka-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic evcharge-lecturas --from-beginning --max-messages 1 \
  --property print.key=true --property print.partition=true --property print.offset=true
```

Debe salir algo como `Partition:2  Offset:0  PRUEBA-01  {"estacion_id":...}`. Si la clave sale como `null`, el flujo no está poniendo la clave y **el criterio 1 vale 0**: arreglad antes de seguir.

> 📸 **CAPTURA 2:** el flujo completo de Node-RED (los 4-5 nodos cableados, ya desplegado, sin triángulos rojos).
>
> 💾 Exportad el flujo: ☰ → *Export* → *all flows* → *Download* → guardadlo como `flujo_nodered.json` (va en el zip).

---

## FASE 6 · Consumidores (los 3) · ~10 min

En cada portátil, desde su carpeta:

```bash
# Portátil 1
docker compose up -d --build consumidor-1
# Portátil 2
docker compose up -d --build consumidor-2
# Portátil 3
docker compose up -d --build consumidor-3
```

Comprobad con `docker logs -f consumidor-X`: debe aparecer `arrancado. grupo=evcharge-group` y, cuando los tres estén arriba, una línea `>>> ASIGNADAS: [n]` en cada uno (con 3 consumidores y 3 particiones, **una cada uno**; puede haber un par de rebalanceos al arrancar, es normal).

Es el **mismo código** (`consumidor/consumidor.py`) y el **mismo grupo** (`evcharge-group`); solo cambia la variable `NOMBRE`.

---

## FASE 7 · Productor (portátil 2) · CAPTURA 1 · ~5 min

```bash
# Portátil 2
docker compose up -d --build productor
docker logs -f productor
```

Debe ir sacando `[productor] enviados=… | CARGA-07 seq=35 cargando 62.4kW 41.3C`. Si dice `ERROR enviando…`, no llega a Node-RED (IP, firewall o Node-RED sin desplegar).

> 📸 **CAPTURA 1:** `docker logs` del productor funcionando (con varias líneas de envío; si sale alguna con `fallo`, mejor: se ve un evento anómalo).

Dejadlo corriendo **hasta el final de las pruebas**.

---

## FASE 8 · Comprobar que todo reparte bien · CAPTURAS 4 y 5 · ~10 min

**8.1 ¿Reciben datos las 3 particiones?**

```bash
docker exec kafka-1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic evcharge-lecturas
```

Salen 3 líneas `evcharge-lecturas:0:…`, `:1:…`, `:2:…`; las tres con número > 0 y parecidas. Con las claves `CARGA-01…12` y el hash de Kafka, las estaciones se reparten **4 por partición**:

| Partición | Estaciones |
|---|---|
| 0 | CARGA-04, 05, 06, 09 |
| 1 | CARGA-02, 03, 07, 11 |
| 2 | CARGA-01, 08, 10, 12 |

Si vuestra distribución sale distinta (depende del cliente que use el nodo de Node-RED) pero las 3 tienen datos, vale igual. **Si alguna partición está a 0**, ese consumidor no recibirá nada y el criterio 3 pierde puntos: cambiad los nombres de las estaciones en `productor.py` (por ejemplo `ESTACION-xx`) hasta que las 3 tengan datos.

**8.2 Reparto de particiones entre consumidores:**

```bash
docker exec kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group evcharge-group
```

Debe aparecer cada partición con un `CONSUMER-ID`, un `HOST` (la IP de cada portátil) y un `CLIENT-ID` distinto (`consumidor-1`, `-2`, `-3`), más `CURRENT-OFFSET`, `LOG-END-OFFSET` y `LAG`.

> 📸 **CAPTURA 4:** esta tabla, con las 3 particiones repartidas entre `consumidor-1`, `consumidor-2` y `consumidor-3`.

**8.3 Resultado del trabajo de los consumidores:**

```bash
docker logs --tail 15 consumidor-1        # y en cada portátil el suyo
wc -l datos/*.jsonl                       # eventos guardados (dentro de la carpeta del portátil)
tail -n 2 datos/consumidor-1.jsonl
tail -n 3 datos/consumidor-1-alertas.jsonl
```

El consumidor guarda cada evento, cuenta por partición y avisa de las anomalías (`ALERTA CARGA-05 …`).

> 📸 **CAPTURA 5:** el resultado de su trabajo: los `RESUMEN`/`ALERTA` del log de al menos un consumidor y el fichero que ha guardado (`wc -l` + `tail`). Mejor aún: una captura por portátil, o un montaje de las tres.

---

## FASE 9 · Prueba: se cae un broker · CAPTURAS 6 y 7 · ~20 min

El productor tiene que seguir corriendo.

**9.1 El "antes" (CAPTURA 3, de nuevo si hace falta):** repetid el `--describe` de la Fase 4 y quedaos con **esta** como captura 3. Apuntad qué broker lidera qué partición. Tirad un broker que sea **líder de al menos una partición** (así el cambio de líder se ve).

**9.2 Quién es el controlador activo (para la pregunta 2):**

```bash
docker exec kafka-1 /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --status
```

**9.3 Tirar el broker** (ejemplo con `kafka-3`; en el portátil 3):

```bash
docker stop kafka-3          # parada ordenada
# docker stop -t 0 kafka-3   # alternativa: parada brusca, como un fallo real
```

Esperad 15-30 segundos y describid el topic **desde un broker que siga vivo**:

```bash
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --describe --topic evcharge-lecturas
```

> 📸 **CAPTURA 6:** la descripción tras la caída (líderes nuevos, `Isr` sin el broker caído).

**9.4 ¿Sigue el pipeline?**

```bash
docker logs --tail 10 productor           # portátil 2: sigue enviando sin ERROR (o con algún reintento)
docker logs --tail 10 consumidor-3        # portátil 3: sigue recibiendo (su broker local está caído, pero usa los otros dos)
```

Y en Node-RED, mirad la pestaña *debug* (mensajes pasando) y el estado del nodo productor.

> 📸 **CAPTURA 7:** el pipeline funcionando tras la caída. Hacedla en dos o tres trozos (7a Node-RED con *debug* lleno de mensajes recientes y nodo sin errores; 7b productor y consumidores con logs posteriores a la caída) y poned la hora visible, o un montaje único.

**9.5 ¿Se ha perdido algún evento? (pregunta 3)** Dejadlo correr un minuto más, juntad los `consumidor-*.jsonl` de los tres portátiles en una carpeta (por `scp` por el cable, o pendrive) y ejecutad:

```bash
python herramientas/verificar.py carpeta_con_los_jsonl
```

Os dice, por estación, si falta algún `seq` (**hueco = evento perdido**) y cuántos duplicados hay (reprocesos tras un rebalanceo, que no son pérdida). Guardad esa salida: es vuestra evidencia para la pregunta 3.

**9.6 Recuperar:**

```bash
docker start kafka-3
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic evcharge-lecturas
```

En unos segundos el `Isr` vuelve a tener 3 brokers. (Captura opcional, queda bien en la memoria.) **No sigáis hasta que los tres estén otra vez en el ISR.**

---

## FASE 10 · Prueba: se cae un consumidor · CAPTURA 8 · ~10 min

**10.1** Repetid la CAPTURA 4 (`kafka-consumer-groups --describe`) si ha pasado mucho rato; la de la memoria debe ser la última antes de tirar el consumidor.

**10.2 Tirar un consumidor** (ejemplo: `consumidor-2`, en el portátil 2):

```bash
docker stop consumidor-2          # sale ordenado y avisa al grupo: reasignación inmediata
# docker stop -t 0 consumidor-2   # brusco: Kafka tarda ~10 s (session.timeout.ms) en darse cuenta
```

**10.3** Esperad unos segundos y repetid:

```bash
docker exec kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group evcharge-group
docker logs --tail 8 consumidor-1      # veréis REVOCADAS / ASIGNADAS con la partición extra
```

> 📸 **CAPTURA 8:** las particiones asignadas a los dos consumidores que quedan (uno de ellos con 2). Fijaos en `CURRENT-OFFSET` de la partición reasignada: **continúa donde se quedó**, no vuelve a 0 (pregunta 2).

**10.4 Recuperar:** `docker start consumidor-2` (el grupo se reequilibra otra vez).

---

## FASE 11 · Memoria y entrega

1. Abrid `MEMORIA_UD2.md`, buscad **`[RELLENAR`** y rellenad cada hueco (nombres, capturas, vuestras salidas reales). Las explicaciones están escritas como base: **reescribidlas con vuestras palabras y con vuestros datos** (nombre del broker que tirasteis, qué partición cambió de líder…). Una respuesta que valdría para cualquier clúster no pasa de 1 punto.
2. Guardad las capturas en `capturas/` con estos nombres: `01_productor.png`, `02_nodered.png`, `03_topic_antes.png`, `04_consumidores_antes.png`, `05_resultado.png`, `06_topic_despues.png`, `07_pipeline_despues.png`, `08_consumidores_despues.png`.
3. Convertid a PDF. Opciones: extensión *Markdown PDF* de VS Code (clic derecho → *Markdown PDF: Export (pdf)*), Typora, o `pandoc` con motor HTML (`pandoc MEMORIA_UD2.md -o memoria.pdf --pdf-engine=wkhtmltopdf`). Revisad que se ven **las imágenes y los saltos de página**.
4. Armad el zip **`UD2_Practica_Apellido1_Apellido2_Apellido3.zip`** con:
   - la memoria en PDF,
   - `portatil1/docker-compose.yml`, `portatil2/docker-compose.yml`, `portatil3/docker-compose.yml` (+ los `.env`),
   - `productor/productor.py` y `consumidor/consumidor.py` (con sus Dockerfile),
   - `flujo_nodered.json`.
5. **Plazo: martes 22 de diciembre de 2026.** Cada uno de los tres sube el zip a su tarea de Moodle.

---

## Si algo no va

| Síntoma | Causa probable | Qué hacer |
|---|---|---|
| Los brokers no forman clúster / `kafka-metadata-quorum` no muestra 3 votantes | `CLUSTER_ID` distinto entre portátiles, `GRUPO` mal, firewall en 9093, o no se lanzaron a la vez | Revisad `.env`; `docker compose down` y volved a `up -d`; probad `Test-NetConnection 10.0.N.2 -Port 9093` (Windows) |
| Cliente conecta pero se queda colgado ("broker not available") | El broker anuncia una dirección inalcanzable | `KAFKA_ADVERTISED_LISTENERS` debe ser `10.0.N.X:9092` de **su** portátil |
| Node-RED reinicia en bucle | El nodo kafkajs puede caerse si no logra conectar la primera vez | Arrancad antes Kafka; `restart: unless-stopped` lo levanta solo |
| Productor da `ERROR enviando` | Node-RED sin Deploy, IP/firewall del 1880 | `curl http://10.0.N.1:1880/evento` desde el portátil 2 |
| `cannot create topic: replication factor 3 larger than available brokers` | Falta algún broker | Mirad `docker ps` en los otros portátiles |
| Un consumidor no recibe nada | Su partición no tiene datos (mala distribución de claves) o solo hay 2 miembros en el grupo | Fase 8.1 |
| Windows: el contenedor no alcanza `10.0.N.X` de su propio portátil | Docker Desktop/WSL y firewall | Permitid los puertos para *todos* los perfiles de red y reiniciad Docker Desktop |
| Hecho un `docker compose down` y se pierde el clúster | El `down` borra los contenedores y sus datos | Para las pruebas usad solo `docker stop` / `docker start` |
