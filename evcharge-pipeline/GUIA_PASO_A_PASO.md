# Guía paso a paso · Práctica UD2 · Pipeline de streaming (EVCharge)

> Esta guía es para vosotros, **no se entrega**. Lo que se entrega es la memoria (`MEMORIA_UD2.md` → PDF) y el zip.
> Nuestro grupo es el **2**, así que las IPs son **`10.0.2.1`, `10.0.2.2` y `10.0.2.3`**. Los comandos están escritos para **PowerShell de Windows**; donde cambia en Linux/macOS se indica.

## 0. Qué vamos a montar

**Tema: EVCharge**, una red de 12 puntos de carga de vehículos eléctricos en 4 ciudades andaluzas. El productor es un **simulador en Python** (el enunciado permite API *o* simulador). Cada lectura trae potencia, tensión, temperatura, estado… y de vez en cuando un evento raro (sobretemperatura, caída de tensión, cargador colgado, fallo).

```
PORTÁTIL 2 (10.0.2.2)        PORTÁTIL 1 (10.0.2.1)              Kafka (3 brokers, KRaft)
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

| Portátil | IP del cable | Contenedores | Carpeta |
|---|---|---|---|
| 1 | `10.0.2.1` | `kafka-1`, `nodered`, `consumidor-1` | `portatil1` |
| 2 | `10.0.2.2` | `kafka-2`, `productor`, `consumidor-2` | `portatil2` |
| 3 | `10.0.2.3` | `kafka-3`, `consumidor-3` | `portatil3` |

### Reglas de oro (leedlas, nos ahorrarán media hora)

1. **Cada portátil trabaja solo dentro de SU carpeta** (`portatil1`, `portatil2` o `portatil3`). Los comandos `docker compose …` se ejecutan **dentro de esa carpeta**, nunca en la carpeta `evcharge-pipeline` de arriba.
2. En `.env` de **los tres portátiles**: `GRUPO=2` y el **mismo** `CLUSTER_ID`.
   - `GRUPO` es solo el número que se pone en la IP (`10.0.2.x`).
   - `CLUSTER_ID` es el identificador del clúster de Kafka: los tres brokers deben llevar el mismo valor, si no no se unen. Ya viene puesto igual en los tres; no lo toquéis.
3. **Para las pruebas de caída usad solo `docker stop` / `docker start`**. Un `docker compose down` borra los contenedores y los datos del broker.
4. Cada portátil solo tiene **su** contenedor de Kafka. Para ejecutar comandos de Kafka usad el de vuestro portátil (`kafka-1`, `kafka-2` o `kafka-3`). Para no equivocaros, definid esta variable al abrir PowerShell (cambiad el número):

   ```powershell
   $K = "kafka-2"        # portátil 1 → kafka-1 · portátil 2 → kafka-2 · portátil 3 → kafka-3
   ```

   (En Linux/macOS: `K=kafka-2` y luego `$K`.)

---

# PARTE A · Antes de juntarnos (no hace falta el switch)

Cada uno, en su portátil, **por separado y cuanto antes**. Si lo dejamos hecho, el día del switch solo hay que arrancar.

## A1 · Docker

```powershell
docker --version
docker compose version
```

Si no lo tenéis: Docker Desktop (Windows/macOS) o Docker Engine (Linux). Esto sí necesita Internet (cualquiera vale: casa, datos del móvil…).

## A2 · Carpeta y `.env`

1. Copiad `evcharge-pipeline` al portátil y **entrad en vuestra carpeta**:

   ```powershell
   cd portatil2        # (o portatil1 / portatil3)
   dir
   ```

   Tenéis que ver `docker-compose.yml`, `.env`, `consumidor` y, según el portátil, `nodered` (portátil 1) o `productor` (portátil 2).

2. Abrid `.env` y comprobad que pone **`GRUPO=2`** y que `CLUSTER_ID` es el mismo que en los otros dos portátiles.

## A3 · IP del cable (sin cable ni wifi)

La IP se guarda en el adaptador aunque el cable no esté enchufado. Solo hace falta que el adaptador exista (si usáis adaptador USB, conectadlo al portátil, sin el cable al switch).

**Windows, PowerShell como administrador:**

```powershell
Get-NetAdapter                                   # buscad el cableado (p. ej. "Ethernet"); saldrá "Disconnected", es normal
netsh interface ip set address name="Ethernet" static 10.0.2.X 255.255.255.0
netsh interface ip delete dnsservers name="Ethernet" all
```

- Cambiad `X` por **1, 2 o 3** según el portátil.
- **Sin puerta de enlace** (así Internet sigue saliendo por la wifi).
- Si el nombre del adaptador no es `Ethernet`, usad el que salga en `Get-NetAdapter`.
- "**El objeto ya existe**" no es un error: significa que esa IP ya estaba guardada.
- "**No hay ningún servidor DNS configurado**" tampoco: es lo que queremos.

También se puede por la interfaz gráfica: *Panel de control → Centro de redes → Cambiar configuración del adaptador → clic derecho en Ethernet → Propiedades → Protocolo de Internet versión 4 (TCP/IPv4) → «Usar la siguiente dirección IP»*: IP `10.0.2.X`, máscara `255.255.255.0`, **puerta de enlace vacía** y DNS vacíos (si quedan DNS de otra red, borradlos).

**Comprobar que ha quedado guardada** (con el cable desconectado, Windows no la enseña en `ipconfig` ni en `netsh … show config`, y eso no significa que no esté guardada):

- Reabrid *Propiedades → IPv4* y mirad que está `10.0.2.X` / `255.255.255.0`, sin puerta de enlace; o bien
- `Get-NetIPAddress -InterfaceAlias "Ethernet" -AddressFamily IPv4` (puede no devolver nada hasta que haya cable).

**Linux** (NetworkManager; cambiad `enp3s0` por vuestra interfaz, la veis con `nmcli device`):

```bash
sudo nmcli con add type ethernet ifname enp3s0 con-name pipeline ipv4.method manual ipv4.addresses 10.0.2.X/24 ipv4.never-default yes
```

**macOS**: Ajustes → Red → adaptador Ethernet → Configurar IPv4 «manualmente», IP `10.0.2.X`, máscara `255.255.255.0`, router vacío.

## A4 · Firewall (puertos y ping)

**Windows, PowerShell como administrador:**

```powershell
New-NetFirewallRule -DisplayName "UD2 pipeline" -Direction Inbound -Protocol TCP -LocalPort 9092,9093,1880 -Action Allow -Profile Any
netsh advfirewall firewall add rule name="UD2 ICMP" protocol=icmpv4:8,any dir=in action=allow
Get-NetFirewallRule -DisplayName "UD2 pipeline","UD2 ICMP" | Select DisplayName,Enabled,Direction,Action
```

Las dos reglas deben salir `Enabled: True` y `Action: Allow`.

- **9092 y 9093**: el broker (clientes y cuórum de controladores).
- **1880**: Node-RED (solo se usa en el portátil 1, pero no estorba en los otros).
- **ICMP**: para que los otros portátiles puedan hacer `ping`. Windows lo bloquea por defecto.

Cuando arranquéis Kafka por primera vez, Docker Desktop puede mostrar un aviso del firewall: **permitidlo en redes privadas**.

**Linux** (solo si usáis ufw): `sudo ufw allow from 10.0.2.0/24`

## A5 · Comprobar que Compose lee bien el `.env`

Dentro de **vuestra carpeta** (`portatil1`, `portatil2` o `portatil3`):

```powershell
docker compose config | Select-String "ADVERTISED_LISTENERS|QUORUM_VOTERS|NODERED_URL"
```

(En Linux/macOS: `docker compose config | grep -E "ADVERTISED_LISTENERS|QUORUM_VOTERS|NODERED_URL"`.)

Debe salir, **sin ningún aviso `WARN`**, algo así (cambia según el portátil):

| Portátil | `KAFKA_ADVERTISED_LISTENERS` | `NODERED_URL` |
|---|---|---|
| 1 | `PLAINTEXT://10.0.2.1:9092` | (no sale, no hay productor) |
| 2 | `PLAINTEXT://10.0.2.2:9092` | `http://10.0.2.1:1880/evento` |
| 3 | `PLAINTEXT://10.0.2.3:9092` | (no sale, no hay productor) |

Y en los tres: `KAFKA_CONTROLLER_QUORUM_VOTERS: 1@10.0.2.1:9093,2@10.0.2.2:9093,3@10.0.2.3:9093`.

**Si sale otra cosa:**

- Avisos `WARN … BROKER_1_HOST is not set` o brokers en puertos `19092/29092/39092`: estáis en la carpeta equivocada (la de arriba, `evcharge-pipeline`) o hay otro `docker-compose.yml` que no es el nuestro. Entrad en `portatilX` y repetid.
- `10.0..2` o IPs vacías: no se lee el `.env` (no está junto al `docker-compose.yml` o falta `GRUPO=2`).

## A6 · Descargar y construir las imágenes (necesita Internet)

Hacedlo ahora, para no depender de la wifi del centro. Dentro de vuestra carpeta:

```powershell
# Portátil 1
docker compose pull kafka-1
docker compose build nodered consumidor-1
# Portátil 2
docker compose pull kafka-2
docker compose build productor consumidor-2
# Portátil 3
docker compose pull kafka-3
docker compose build consumidor-3
```

> Si el tag `apache/kafka:4.3.1` no existiera, cambiad la versión en el `docker-compose.yml` **de los tres** portátiles por otro `apache/kafka:4.x` (los 3 brokers deben llevar la misma).

## A7 · (Solo portátil 2) Probar el productor suelto

Comprueba que el simulador funciona sin necesitar Node-RED ni Kafka. Requiere Python y `pip install requests` (con Internet). Desde la carpeta `evcharge-pipeline`:

```powershell
# Terminal 1: receptor falso que acepta los POST
python herramientas\receptor_prueba.py

# Terminal 2: el productor apuntando al receptor falso
pip install requests
$env:NODERED_URL = "http://localhost:8080/evento"; $env:INTERVALO_S = "1"
python portatil2\productor\productor.py
```

Debe ir saliendo `[productor] enviados=… | CARGA-07 seq=… cargando …kW …C`. Paradlos con Ctrl+C. **Esto no vale como captura 1**: la captura 1 tiene que ser con Node-RED de verdad.

## A8 · Empezar la memoria

Sin necesitar la red podéis ir rellenando `MEMORIA_UD2.md`: portada, apartado 1 (tema y simulador, ya redactado), apartado 2 (tabla de reparto con `10.0.2.x`) y apartado 4 (explicación de las direcciones que anuncia cada broker).

## ✅ Checklist de la Parte A (cada portátil)

- [ ] `docker --version` y `docker compose version` funcionan.
- [ ] Estoy en mi carpeta `portatilX` y el `.env` tiene `GRUPO=2` y el `CLUSTER_ID` común.
- [ ] La IP `10.0.2.X` está guardada en el adaptador cableado, sin puerta de enlace.
- [ ] Las reglas de firewall `UD2 pipeline` y `UD2 ICMP` están activas.
- [ ] `docker compose config` muestra mis IPs `10.0.2.x` y ningún `WARN`.
- [ ] Imágenes descargadas y construidas (A6).

---

# PARTE B · Con los tres portátiles conectados al switch

## B1 · Red (los 3) · ~5 min

1. Enchufad el cable al switch. Los 3 al **mismo** switch.
2. Windows: marcad el cable como red privada (si no, Windows bloquea lo que entra):

   ```powershell
   Set-NetConnectionProfile -InterfaceAlias "Ethernet" -NetworkCategory Private
   ```

3. Probad los pings (los otros dos deben responder) y que Internet sigue entrando por la wifi:

   ```powershell
   ping 10.0.2.1
   ping 10.0.2.2
   ping 10.0.2.3
   ping 8.8.8.8
   ```

Si algún ping falla: cable/puerto del switch, la IP mal escrita, el firewall (A4) o que el cable sigue como red «Pública».

> No hace falta captura, pero guardad un `ipconfig` por si queréis justificar la tabla del apartado 2.

## B2 · Clúster Kafka (los 3, a la vez) · ~10 min

Un controlador KRaft necesita mayoría (2 de 3) para arrancar, así que **lanzad los tres casi a la vez** (contad «3, 2, 1»). Cada portátil, desde su carpeta:

```powershell
# Portátil 1
docker compose up -d kafka-1
# Portátil 2
docker compose up -d kafka-2
# Portátil 3
docker compose up -d kafka-3
```

**Comprobación** (en cada portátil, con `$K` definido como en las reglas de oro):

```powershell
docker logs --tail 20 $K
docker exec $K /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --status
docker exec $K /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092 | Select-String "10.0.2"
```

- Los logs deben acabar en `Kafka Server started`.
- `describe --status` debe mostrar `CurrentVoters: [1,2,3]` y un `LeaderId` (el **controlador activo**; apuntadlo para la pregunta 2 de la prueba del broker).
- `broker-api-versions` debe listar **tres** brokers: `10.0.2.1:9092`, `10.0.2.2:9092` y `10.0.2.3:9092`.

## B3 · Crear el topic · CAPTURA 3 · ~5 min

**Un solo portátil** (el que sea), una sola vez:

```powershell
docker exec $K /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic evcharge-lecturas --partitions 3 --replication-factor 3 --config min.insync.replicas=2
```

Y la descripción (**en cualquiera**):

```powershell
docker exec $K /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic evcharge-lecturas
```

Debéis ver 3 filas (Partition 0, 1, 2), cada una con `Leader`, `Replicas: x,y,z` e `Isr: x,y,z` con **los tres brokers**.

> 📸 **CAPTURA 3:** esta descripción, con las 3 particiones, 3 réplicas y los 3 en ISR. Es el "antes" de la prueba del broker. Repetidla justo antes de tirar el broker (B8) y quedaos con esa.

## B4 · Node-RED (portátil 1) · CAPTURA 2 · ~30 min

```powershell
# Portátil 1
docker compose up -d nodered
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
   - Brokers: `10.0.2.1:9092,10.0.2.2:9092,10.0.2.3:9092` (**los tres**, para que no dependa de uno solo)
   - Client ID: `nodered-evcharge`
   - En el productor: Topic `evcharge-lecturas`; dejad vacíos Key/Partition/Headers de las opciones avanzadas (la clave la lleva `msg.key`). Si hay opción de *acks*, dejadla en "all" (-1).
4. **`http response`** (conectado a la salida 2 de la función).
5. (Opcional pero útil para la captura 7) un **`debug`** conectado a la salida 1.

Cableado: `http in` → `function`; salida 1 → `kafkajs-producer` (+ `debug`); salida 2 → `http response`. Pulsad **Deploy**.

> Los nombres exactos de los campos del nodo `kafkajs` pueden variar un poco según la versión; lo importante es que el mensaje salga con `topic`, `key` y `payload`. Si el nodo se queda en rojo ("connecting"), revisad que los tres portátiles tienen Kafka arriba y el firewall abierto.

**Prueba a mano** (el productor aún no está), en PowerShell:

```powershell
Invoke-RestMethod -Method Post -Uri http://localhost:1880/evento -ContentType "application/json" -Body '{"estacion_id":"PRUEBA-01","seq":1}'
```

(Linux/macOS/Git Bash: `curl -X POST http://localhost:1880/evento -H "Content-Type: application/json" -d '{"estacion_id":"PRUEBA-01","seq":1}'`)

Y comprobad que llegó **con clave** (desde cualquier portátil, con `$K`):

```powershell
docker exec $K /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic evcharge-lecturas --from-beginning --max-messages 1 --property print.key=true --property print.partition=true --property print.offset=true
```

Debe salir algo como `Partition:2  Offset:0  PRUEBA-01  {"estacion_id":...}`. Si la clave sale como `null`, el flujo no está poniendo la clave y **el criterio 1 vale 0**: arreglad antes de seguir.

> 📸 **CAPTURA 2:** el flujo completo de Node-RED (los 4-5 nodos cableados, ya desplegado, sin triángulos rojos).
>
> 💾 Exportad el flujo: ☰ → *Export* → *all flows* → *Download* → guardadlo como `flujo_nodered.json` (va en el zip).

## B5 · Consumidores (los 3) · ~10 min

En cada portátil, desde su carpeta:

```powershell
# Portátil 1
docker compose up -d consumidor-1
# Portátil 2
docker compose up -d consumidor-2
# Portátil 3
docker compose up -d consumidor-3
```

Comprobad con `docker logs -f consumidor-X`: debe aparecer `arrancado. grupo=evcharge-group` y, cuando los tres estén arriba, una línea `>>> ASIGNADAS: [n]` en cada uno (con 3 consumidores y 3 particiones, **una cada uno**; puede haber un par de rebalanceos al arrancar, es normal).

Es el **mismo código** (`consumidor/consumidor.py`) y el **mismo grupo** (`evcharge-group`); solo cambia la variable `NOMBRE`.

## B6 · Productor (portátil 2) · CAPTURA 1 · ~5 min

```powershell
# Portátil 2
docker compose up -d productor
docker logs -f productor
```

Debe ir sacando `[productor] enviados=… | CARGA-07 seq=35 cargando 62.4kW 41.3C`. Si dice `ERROR enviando…`, no llega a Node-RED (IP, firewall o Node-RED sin desplegar). Se prueba desde el portátil 2 con `Test-NetConnection 10.0.2.1 -Port 1880`.

> 📸 **CAPTURA 1:** `docker logs` del productor funcionando (con varias líneas de envío; si sale alguna con `fallo`, mejor: se ve un evento anómalo).

Dejadlo corriendo **hasta el final de las pruebas**.

## B7 · Comprobar que todo reparte bien · CAPTURAS 4 y 5 · ~10 min

**B7.1 ¿Reciben datos las 3 particiones?**

```powershell
docker exec $K /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic evcharge-lecturas
```

Salen 3 líneas `evcharge-lecturas:0:…`, `:1:…`, `:2:…`; las tres con número > 0 y parecidas. Con las claves `CARGA-01…12` y el hash de Kafka, las estaciones deberían repartirse **4 por partición**:

| Partición | Estaciones |
|---|---|
| 0 | CARGA-04, 05, 06, 09 |
| 1 | CARGA-02, 03, 07, 11 |
| 2 | CARGA-01, 08, 10, 12 |

Si vuestra distribución sale distinta (depende del cliente que use el nodo de Node-RED) pero las 3 tienen datos, vale igual. **Si alguna partición está a 0**, ese consumidor no recibirá nada y el criterio 3 pierde puntos: cambiad los nombres de las estaciones en `productor.py` (por ejemplo `ESTACION-xx`) hasta que las 3 tengan datos.

**B7.2 Reparto de particiones entre consumidores:**

```powershell
docker exec $K /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group evcharge-group
```

Debe aparecer cada partición con un `CONSUMER-ID`, un `HOST` (la IP de cada portátil) y un `CLIENT-ID` distinto (`consumidor-1`, `-2`, `-3`), más `CURRENT-OFFSET`, `LOG-END-OFFSET` y `LAG`.

> 📸 **CAPTURA 4:** esta tabla, con las 3 particiones repartidas entre `consumidor-1`, `consumidor-2` y `consumidor-3`.

**B7.3 Resultado del trabajo de los consumidores** (en cada portátil, dentro de su carpeta):

```powershell
docker logs --tail 15 consumidor-2                       # el de vuestro portátil
(Get-Content datos\consumidor-2.jsonl).Count             # eventos guardados
Get-Content datos\consumidor-2.jsonl -Tail 2
Get-Content datos\consumidor-2-alertas.jsonl -Tail 3
```

(En Linux/macOS: `wc -l datos/*.jsonl` y `tail -n 2 datos/consumidor-2.jsonl`.) El consumidor guarda cada evento, cuenta por partición y avisa de las anomalías (`ALERTA CARGA-05 …`).

> 📸 **CAPTURA 5:** el resultado de su trabajo: los `RESUMEN`/`ALERTA` del log de al menos un consumidor y el fichero que ha guardado. Mejor aún: una captura por portátil, o un montaje de las tres.

## B8 · Prueba: se cae un broker · CAPTURAS 6 y 7 · ~20 min

El productor tiene que seguir corriendo.

**B8.1 El "antes" (CAPTURA 3, de nuevo si hace falta):** repetid el `--describe` de B3 y quedaos con **esta** como captura 3. Apuntad qué broker lidera qué partición. Tirad un broker que sea **líder de al menos una partición** (así el cambio de líder se ve).

**B8.2 Quién es el controlador activo (para la pregunta 2):**

```powershell
docker exec $K /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --status
```

**B8.3 Tirar el broker** (ejemplo con `kafka-3`, **en el portátil 3**):

```powershell
docker stop kafka-3          # parada ordenada
# docker stop -t 0 kafka-3   # alternativa: parada brusca, como un fallo real
```

Esperad 15-30 segundos y describid el topic **desde un portátil cuyo broker siga vivo** (portátil 1 o 2):

```powershell
docker exec $K /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic evcharge-lecturas
```

> 📸 **CAPTURA 6:** la descripción tras la caída (líderes nuevos, `Isr` sin el broker caído).

**B8.4 ¿Sigue el pipeline?**

```powershell
docker logs --tail 10 productor           # portátil 2: sigue enviando sin ERROR (o con algún reintento)
docker logs --tail 10 consumidor-3        # portátil 3: sigue recibiendo (su broker local está caído, pero usa los otros dos)
```

Y en Node-RED, mirad la pestaña *debug* (mensajes pasando) y el estado del nodo productor.

> 📸 **CAPTURA 7:** el pipeline funcionando tras la caída. Hacedla en dos o tres trozos (7a Node-RED con *debug* lleno de mensajes recientes y nodo sin errores; 7b productor y consumidores con logs posteriores a la caída) y poned la hora visible, o un montaje único.

**B8.5 ¿Se ha perdido algún evento? (pregunta 3)** Dejadlo correr un minuto más, juntad los `consumidor-*.jsonl` de los tres portátiles (carpetas `datos`) en una sola carpeta (pendrive, o por el cable) y ejecutad, desde `evcharge-pipeline`:

```powershell
python herramientas\verificar.py carpeta_con_los_jsonl
```

Os dice, por estación, si falta algún `seq` (**hueco = evento perdido**) y cuántos duplicados hay (reprocesos tras un rebalanceo, que no son pérdida). Guardad esa salida: es vuestra evidencia para la pregunta 3.

**B8.6 Recuperar** (en el portátil 3):

```powershell
docker start kafka-3
docker exec $K /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic evcharge-lecturas
```

En unos segundos el `Isr` vuelve a tener 3 brokers. (Captura opcional, queda bien en la memoria.) **No sigáis hasta que los tres estén otra vez en el ISR.**

## B9 · Prueba: se cae un consumidor · CAPTURA 8 · ~10 min

**B9.1** Repetid la CAPTURA 4 (`kafka-consumer-groups --describe`) si ha pasado mucho rato; la de la memoria debe ser la última antes de tirar el consumidor.

**B9.2 Tirar un consumidor** (ejemplo: `consumidor-2`, **en el portátil 2**):

```powershell
docker stop consumidor-2          # sale ordenado y avisa al grupo: reasignación inmediata
# docker stop -t 0 consumidor-2   # brusco: Kafka tarda ~10 s (session.timeout.ms) en darse cuenta
```

**B9.3** Esperad unos segundos y repetid (desde cualquier portátil):

```powershell
docker exec $K /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group evcharge-group
docker logs --tail 8 consumidor-1      # (portátil 1) veréis REVOCADAS / ASIGNADAS con la partición extra
```

> 📸 **CAPTURA 8:** las particiones asignadas a los dos consumidores que quedan (uno de ellos con 2). Fijaos en `CURRENT-OFFSET` de la partición reasignada: **continúa donde se quedó**, no vuelve a 0 (pregunta 2).

**B9.4 Recuperar:** `docker start consumidor-2` (el grupo se reequilibra otra vez).

## B10 · Memoria y entrega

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
| `docker compose config` sale con `WARN … BROKER_1_HOST` o puertos `19092/29092/39092` | Estáis en la carpeta equivocada o hay otro compose que no es el nuestro | `cd portatilX` y repetid desde ahí |
| `docker compose config` sale con IPs `10.0..2` o vacías | No se lee el `.env` | Que esté junto al `docker-compose.yml` y con `GRUPO=2` |
| `docker exec kafka-1 …` da "No such container" | Ese broker está en otro portátil | Usad el broker de vuestro portátil (`$K`) |
| `ping` entre portátiles falla | Cable/switch, IP mal puesta, firewall o red «Pública» | A3, A4 y `Set-NetConnectionProfile … Private` |
| Los brokers no forman clúster / `kafka-metadata-quorum` no muestra 3 votantes | `CLUSTER_ID` distinto entre portátiles, `GRUPO` mal, firewall en 9093, o no se lanzaron a la vez | Revisad `.env`; `docker compose down` y volved a `up -d`; probad `Test-NetConnection 10.0.2.X -Port 9093` |
| Cliente conecta pero se queda colgado ("broker not available") | El broker anuncia una dirección inalcanzable | `KAFKA_ADVERTISED_LISTENERS` debe ser `10.0.2.X:9092` de **su** portátil |
| Node-RED reinicia en bucle | El nodo kafkajs puede caerse si no logra conectar la primera vez | Arrancad antes Kafka; `restart: unless-stopped` lo levanta solo |
| Productor da `ERROR enviando` | Node-RED sin Deploy, IP/firewall del 1880 | `Test-NetConnection 10.0.2.1 -Port 1880` desde el portátil 2 |
| `cannot create topic: replication factor 3 larger than available brokers` | Falta algún broker | Mirad `docker ps` en los otros portátiles |
| Un consumidor no recibe nada | Su partición no tiene datos (mala distribución de claves) o solo hay 2 miembros en el grupo | B7.1 |
| Windows: el contenedor no alcanza `10.0.2.X` de su propio portátil | Docker Desktop/WSL y firewall | Permitid los puertos para *todos* los perfiles de red y reiniciad Docker Desktop |
| Hecho un `docker compose down` y se pierde el clúster | El `down` borra los contenedores y sus datos | Para las pruebas usad solo `docker stop` / `docker start` |
