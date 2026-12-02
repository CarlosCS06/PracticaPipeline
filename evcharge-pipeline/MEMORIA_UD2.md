<!--
INSTRUCCIONES (borrar este comentario antes de convertir):
- Buscad "[RELLENAR" y sustituid cada hueco por vuestros datos reales.
- Las explicaciones son una base: reescribidlas con vuestras palabras y vuestros nombres (brokers, particiones, capturas).
- Capturas en la carpeta capturas/ con los nombres indicados.
- Los saltos de página usan <div style="page-break-after: always;"></div> (funcionan con Markdown PDF de VS Code).
-->

<br><br><br>

# PRÁCTICA UD2
## Pipeline de streaming repartido entre varios equipos

**Sistemas de Big Data · Curso 2026/27**

<br>

**Grupo:** [RELLENAR: nombre del grupo, p. ej. «Grupo N · EVCharge»]

**Integrantes:**

- [RELLENAR: Nombre y apellidos 1]
- [RELLENAR: Nombre y apellidos 2]
- [RELLENAR: Nombre y apellidos 3]

**Tema:** EVCharge — telemetría en streaming de una red de puntos de carga de vehículos eléctricos.

<div style="page-break-after: always;"></div>

## 1. Tema y origen de los datos

### 1.1 Qué datos ingerimos

Ingerimos las lecturas de telemetría de una red de **12 estaciones de carga** de vehículos eléctricos repartidas por 4 ciudades andaluzas (Córdoba, Sevilla, Málaga y Granada, 3 estaciones por ciudad, 2 conectores cada una). **Cada evento representa una lectura de una estación en un instante**: en qué estado está (libre, cargando o en fallo), qué potencia entrega, a qué tensión, con qué temperatura y cuánta energía lleva cargada la sesión en curso.

El tema es inventado por el grupo y no repite ninguno de los escenarios vistos en clase.

### 1.2 Origen: productor simulado en Python

No usamos una API pública: el origen es un **simulador en Python** (`productor.py`) que se ejecuta en un contenedor y manda una lectura por estación cada 2 segundos (12 lecturas cada 2 s, unas 6 por segundo) mediante una petición HTTP POST a Node-RED. Cada estación mantiene su propio estado (se vacía, empieza a cargar, avanza la batería, se enfría al terminar), así que los valores evolucionan de forma verosímil en vez de ser aleatorios independientes.

**Campos que genera y rango de cada valor:**

| Campo | Significado | Rango / valores |
|---|---|---|
| `evento_id` | Identificador único del evento | UUID |
| `seq` | Contador propio de la estación (para detectar huecos) | 1, 2, 3… sin saltos |
| `estacion_id` | Estación que emite (es la clave de Kafka) | `CARGA-01` … `CARGA-12` |
| `ciudad` | Ciudad de la estación | Córdoba, Sevilla, Málaga, Granada |
| `conector` | Conector usado | 1 o 2 |
| `ts` | Instante de la lectura (UTC) | ISO 8601 |
| `estado` | Estado de la estación | `libre`, `cargando`, `fallo` |
| `potencia_kw` | Potencia entregada | 0 si libre; cargando ≈ 15–150 kW (según el tipo de cargador: 50, 100 o 150 kW máx., y baja al llenarse la batería) |
| `tension_v` | Tensión | 0 si libre; cargando ≈ 380–420 V (media 400, σ = 6) |
| `corriente_a` | Corriente | potencia / tensión, ≈ 35–375 A |
| `energia_kwh` | Energía acumulada de la sesión | 0 al empezar, crece mientras carga |
| `bateria_pct` | Carga de la batería del vehículo | 0–100 % |
| `temperatura_c` | Temperatura del equipo | ≈ 22–55 °C en condiciones normales |

**Eventos fuera de lo normal que produce** (en total, alrededor del 4–5 % de las lecturas):

- **Sobretemperatura:** `temperatura_c` entre 78 y 95 °C (≈ 1 %).
- **Caída de tensión:** `tension_v` entre 210 y 290 V mientras carga (≈ 1 %).
- **Cargador colgado:** `estado = cargando` con `potencia_kw = 0` (≈ 0,7 %).
- **Fallo de estación:** `estado = fallo` (≈ 2–3 %).

### 1.3 Evento de ejemplo, tal como llega

Copiado de `kafka-console-consumer` (partición, offset, clave y valor):

```text
[RELLENAR: pegad aquí la línea real de kafka-console-consumer con print.key/partition/offset, p. ej.]
Partition:2  Offset:1234  CARGA-08  {"evento_id": "53e57e82-841e-408a-bc63-e8f83cff2f7c", "seq": 42, "estacion_id": "CARGA-08", "ciudad": "Sevilla", "conector": 2, "ts": "2026-12-12T18:20:38+00:00", "estado": "cargando", "potencia_kw": 62.4, "tension_v": 401.2, "corriente_a": 155.5, "energia_kwh": 3.12, "bateria_pct": 41.3, "temperatura_c": 38.6}
```

### Captura 1 · El productor funcionando

![Captura 1: log del contenedor productor enviando lecturas a Node-RED](capturas/01_productor.png)

*Captura 1: salida de `docker logs productor` con las lecturas enviadas a Node-RED [RELLENAR: y la línea con un evento anómalo, si se ve].*

<div style="page-break-after: always;"></div>

## 2. Reparto del pipeline

### 2.1 Reparto por portátil

Cada portátil usa dos conexiones: la wifi del centro (Internet, para descargar imágenes) y el cable al switch del grupo (el pipeline), con IP manual `10.0.[RELLENAR: N].x`, máscara `255.255.255.0` y sin router. Las piezas se hablan entre portátiles por la IP del cable.

| Portátil | IP del cable | Contenedores |
|---|---|---|
| 1 | `10.0.[RELLENAR: N].1` | `kafka-1`, `nodered`, `consumidor-1` |
| 2 | `10.0.[RELLENAR: N].2` | `kafka-2`, `productor`, `consumidor-2` |
| 3 | `10.0.[RELLENAR: N].3` | `kafka-3`, `consumidor-3` |

### 2.2 Recorrido de un evento

```text
 PORTÁTIL 2                  PORTÁTIL 1                 KAFKA (portátiles 1, 2 y 3)               CONSUMIDORES
┌────────────┐  HTTP POST  ┌───────────────────┐  clave=estacion_id  ┌──────────────────────────┐
│ productor  │───────────▶ │ Node-RED          │───────────────────▶ │ topic evcharge-lecturas  │──▶ consumidor-1 (portátil 1)
│ (Python)   │  :1880      │ http in → function│  kafkajs-producer   │ 3 particiones, 3 réplicas│──▶ consumidor-2 (portátil 2)
└────────────┘  /evento    │ → kafka producer  │  acks = all         │ kafka-1 · kafka-2 · kafka-3│──▶ consumidor-3 (portátil 3)
                           └───────────────────┘                     └──────────────────────────┘     grupo: evcharge-group
```

1. El **productor** genera la lectura de una estación y la envía por HTTP a Node-RED (`10.0.N.1:1880/evento`).
2. **Node-RED** extrae `estacion_id`, lo pone como **clave** y publica el JSON en el topic `evcharge-lecturas`. Para ello conoce los tres brokers.
3. **Kafka** asigna el evento a una partición según el hash de la clave y lo replica en 3 brokers.
4. Los **tres consumidores**, del mismo grupo, se reparten las particiones: cada partición la lee uno solo, y cada uno guarda, cuenta y avisa sobre los eventos que le tocan.

<div style="page-break-after: always;"></div>

## 3. Node-RED

El productor no escribe directamente en Kafka: Node-RED es el intermediario que recibe cada evento y lo publica con clave.

### Captura 2 · El flujo completo

![Captura 2: flujo de Node-RED completo](capturas/02_nodered.png)

*Captura 2: flujo de Node-RED con `http in` (POST `/evento`) → función → `kafkajs-producer`, y la respuesta HTTP al productor.*

El flujo tiene: un nodo `http in` que recibe el evento, un nodo `function` que pone el topic y la clave y deja el JSON como texto, el nodo `kafkajs-producer` que escribe en Kafka (con los tres brokers en su lista de arranque) y un nodo `http response` que contesta al productor.

### Qué clave lleva cada evento y por qué esa

La clave es **`estacion_id`** (`CARGA-01` … `CARGA-12`). Elegimos esa por tres motivos:

1. **Orden por estación.** Kafka solo garantiza orden dentro de una partición, y una misma clave va siempre a la misma partición. Así las lecturas de cada estación llegan en el orden en que se produjeron (primero «cargando», después «libre»…), que es lo que importa para interpretar su evolución.
2. **Reparto de la carga.** Con 12 claves distintas y 3 particiones, el hash reparte las estaciones entre las particiones [RELLENAR: de forma equilibrada, 4 por partición; comprobadlo con la captura 4 o con `kafka-get-offsets`], de modo que los tres consumidores reciben datos.
3. **Es la entidad natural del problema.** Las alertas (temperatura, tensión) se evalúan por estación; que todas las lecturas de una estación vayan al mismo consumidor evita que dos consumidores tengan que coordinarse para seguir a la misma estación.

[RELLENAR: comprobación de que la clave llega — pegad una línea de kafka-console-consumer con `print.key=true` que lo muestre, o indicad cuál estación cayó en qué partición.]

<div style="page-break-after: always;"></div>

## 4. Clúster de Kafka

El clúster tiene **3 brokers en modo KRaft** (imagen `apache/kafka:[RELLENAR: versión]`), uno en cada portátil. Cada nodo hace de broker y de controlador a la vez (modo combinado), y los tres forman el cuórum de controladores. No hay ZooKeeper.

### Qué dirección anuncia cada broker y por qué esa

| Broker | Portátil | Dirección anunciada (`advertised.listeners`) | Escucha en el contenedor |
|---|---|---|---|
| `kafka-1` | 1 | `10.0.[RELLENAR: N].1:9092` | `9092` (clientes), `9093` (controlador) |
| `kafka-2` | 2 | `10.0.[RELLENAR: N].2:9092` | `9092`, `9093` |
| `kafka-3` | 3 | `10.0.[RELLENAR: N].3:9092` | `9092`, `9093` |

Cada broker anuncia **la IP del cable de su propio portátil**. La razón es que un cliente se conecta primero a cualquier broker para pedirle los metadatos y, a partir de ahí, se conecta **a la dirección que cada broker ha anunciado** para hablar con el líder de cada partición. Esa dirección tiene que ser alcanzable desde todos los demás equipos:

- `localhost` no sirve: un cliente de otro portátil intentaría conectarse a sí mismo.
- El nombre del contenedor (`kafka-1`) solo lo resuelve Docker dentro de su propio portátil.
- La IP de la wifi cambia y la wifi no está pensada para el pipeline.
- La IP del cable es fija, pertenece a la red del grupo y la ven los tres portátiles.

Los brokers usan esa misma dirección para hablar entre ellos (replicación), y el cuórum de controladores usa `10.0.N.x:9093`. Además, las configuraciones del topic y de los temas internos están a 3 réplicas con `min.insync.replicas = 2`, para que el sistema siga funcionando con un broker caído.

### Captura 3 · Descripción del topic con el clúster completo

Topic `evcharge-lecturas`: 3 particiones, factor de replicación 3.

![Captura 3: kafka-topics --describe del topic con el clúster completo](capturas/03_topic_antes.png)

*Captura 3: `kafka-topics.sh --describe` con el líder, las réplicas y el ISR de cada partición; [RELLENAR: los tres brokers (1, 2, 3) están en el ISR de las tres particiones].*

[RELLENAR: apuntad en una línea qué broker lidera cada partición, p. ej. «P0 → kafka-2, P1 → kafka-3, P2 → kafka-1».]

<div style="page-break-after: always;"></div>

## 5. Consumidores

### Qué hacen con los datos

Los tres consumidores ejecutan **el mismo código** (`consumidor.py`) con el mismo grupo (`evcharge-group`), cada uno en su contenedor (`consumidor-1`, `consumidor-2`, `consumidor-3`, uno en cada portátil; los de los portátiles 2 y 3 están en un portátil distinto del de Node-RED). Con los eventos de las particiones que Kafka les asigna, cada uno:

1. **Guarda** cada evento en un fichero `consumidor-N.jsonl` junto con su partición y su offset.
2. **Cuenta** los eventos por partición y por estación y escribe un resumen cada 10 segundos.
3. **Avisa** (`ALERTA`) cuando un evento es anómalo (temperatura > 75 °C, tensión < 300 V, cargando con 0 kW o estación en fallo) y lo guarda en `consumidor-N-alertas.jsonl`.
4. **Vigila los huecos** en el contador `seq` de cada estación.

### Captura 4 · Particiones asignadas a cada consumidor

![Captura 4: kafka-consumer-groups --describe con el reparto de las particiones](capturas/04_consumidores_antes.png)

*Captura 4: `kafka-consumer-groups.sh --describe --group evcharge-group`; [RELLENAR: partición 0 → consumidor-X (IP), partición 1 → consumidor-Y, partición 2 → consumidor-Z].*

### Captura 5 · Resultado de su trabajo

![Captura 5: resultado de los consumidores (resumen, alertas y ficheros guardados)](capturas/05_resultado.png)

*Captura 5: [RELLENAR: qué se ve — p. ej. los `RESUMEN` y `ALERTA` de los consumidores y el número de eventos guardados en cada fichero].*

<div style="page-break-after: always;"></div>

## 6. Prueba: se cae un broker

### Qué broker hemos tirado y cómo

Hemos tirado **[RELLENAR: kafka-X]** (portátil [RELLENAR: X]), que era líder de la/s partición/es [RELLENAR: …], con el comando:

```bash
docker stop [RELLENAR: kafka-X]
```

con el productor enviando datos todo el tiempo.

### Captura 6 · Descripción del topic después de la caída

![Captura 6: kafka-topics --describe tras la caída del broker](capturas/06_topic_despues.png)

*Captura 6: descripción del topic con [RELLENAR: kafka-X] caído.*

### Captura 7 · El pipeline después de la caída

![Captura 7: Node-RED publicando y los consumidores recibiendo tras la caída](capturas/07_pipeline_despues.png)

*Captura 7: [RELLENAR: Node-RED con mensajes recientes en la pestaña debug y el productor y los consumidores con logs posteriores a la caída].*

### Respuestas

**1. ¿Qué ha cambiado entre las capturas 3 y 6, y por qué?**

[RELLENAR: adaptad a vuestras capturas. Base:] En la captura 3 las tres particiones tenían los tres brokers en el ISR. En la captura 6, **[RELLENAR: kafka-X] ha desaparecido de la columna `Isr` de las tres particiones** (el ISR pasa de `[…]` a `[…]`), porque ya no puede seguir al líder. Las particiones que lideraba [RELLENAR: kafka-X] — la/s [RELLENAR: …] — **tienen ahora otro líder** ([RELLENAR: kafka-Y]); las demás conservan el suyo. La columna `Replicas` no cambia: la asignación de réplicas es la misma, solo que una de ellas está caída. Sigue habiendo 3 réplicas por partición pero solo 2 están en sincronía, y no se reasignan a otro broker porque no hay un cuarto.

**2. ¿Quién elige al nuevo líder de una partición, y entre qué brokers lo elige?**

[RELLENAR: adaptad.] Lo elige el **controlador activo de KRaft**, que es el líder del cuórum de controladores (en nuestra prueba, el nodo [RELLENAR: LeaderId de `kafka-metadata-quorum describe --status`]). Cuando deja de recibir los latidos del broker caído, lo retira del ISR de cada partición y, para las que lideraba, elige un nuevo líder **solo entre las réplicas que están en el ISR**, es decir, entre los brokers vivos que tienen todos los datos confirmados: aquí [RELLENAR: kafka-Y y kafka-Z]. Así el nuevo líder nunca es una réplica desactualizada.

**3. ¿Se ha perdido algún evento? ¿Por qué?**

[RELLENAR: adaptad con vuestra salida de `verificar.py`.] No: la comprobación con el contador `seq` de cada estación [RELLENAR: muestra 0 huecos — pegad la línea «Eventos perdidos (huecos): 0»]. No se pierden eventos porque el productor de Node-RED escribe con `acks = all` y el topic tiene `min.insync.replicas = 2`: Kafka solo confirma un evento cuando al menos 2 réplicas lo tienen. El nuevo líder sale del ISR, así que contiene todos los eventos confirmados; los que se enviaban justo durante la elección se reintentaron hasta que hubo líder. [RELLENAR: si veis duplicados, explicadlo: «al menos una vez» puede repetir algún evento tras un reintento o un rebalanceo.]

**4. ¿Qué pasaría si se cayera un segundo broker?**

Quedaría un único broker en pie y el clúster dejaría de ser utilizable, por dos motivos distintos:

- **Datos:** cada partición tendría un solo broker en el ISR (1 < `min.insync.replicas` = 2), así que los productores con `acks = all` recibirían errores y no se podría escribir. Los eventos ya guardados no se pierden: siguen en el disco del broker que queda y de los que se cayeron.
- **Coordinación:** como cada broker es además controlador, con dos nodos caídos el cuórum de KRaft (3 nodos, mayoría = 2) no tiene mayoría: no habría controlador activo ni se podrían elegir líderes, retirar réplicas o dar de alta consumidores en el grupo.

Al volver al menos un broker caído se recuperaría el cuórum, el ISR se repondría y el sistema volvería a escribir sin perder lo anterior.

<div style="page-break-after: always;"></div>

## 7. Prueba: se cae un consumidor

### Qué consumidor hemos tirado y cómo

Hemos tirado **[RELLENAR: consumidor-X]** (portátil [RELLENAR: X]), que tenía asignada la partición [RELLENAR: n], con:

```bash
docker stop [RELLENAR: consumidor-X]
```

### Captura 8 · Particiones asignadas a los consumidores que quedan

![Captura 8: kafka-consumer-groups --describe tras la caída del consumidor](capturas/08_consumidores_despues.png)

*Captura 8: reparto de las particiones entre [RELLENAR: consumidor-Y y consumidor-Z].*

### Respuestas

**1. ¿Qué ha pasado con las particiones del consumidor caído, comparando las capturas 4 y 8?**

[RELLENAR: adaptad.] En la captura 4 cada consumidor tenía una partición. Al caerse [RELLENAR: consumidor-X], el grupo se **reequilibró** («rebalanceo»): Kafka, que es quien asigna las particiones (los consumidores no se comunican entre sí), reasignó su partición [RELLENAR: n] a [RELLENAR: consumidor-Y], que en la captura 8 lee **dos particiones**, [RELLENAR: …] y [RELLENAR: …], y [RELLENAR: consumidor-Z] sigue con la suya. No se pierde ninguna partición: siguen leyéndose las tres, ahora con dos consumidores.

**2. ¿Por dónde siguen leyendo los consumidores que quedan esas particiones, y por qué no empiezan desde el principio?**

[RELLENAR: adaptad con los offsets de vuestras capturas 4 y 8.] Siguen **desde el último offset confirmado (commit) del grupo `evcharge-group` para esa partición**: en la captura 8 la partición [RELLENAR: n] tiene `CURRENT-OFFSET` [RELLENAR: …], continuación del que tenía en la captura 4 ([RELLENAR: …]) y no 0. No empiezan desde el principio porque Kafka **conserva los eventos** y guarda, por grupo, hasta qué offset se ha leído cada partición (en el topic interno `__consumer_offsets`, replicado también en 3 brokers). El consumidor nuevo de esa partición consulta ese offset y continúa desde ahí. La configuración `auto.offset.reset = earliest` solo se usa cuando el grupo no tiene ningún offset guardado, que no es el caso. [RELLENAR: si se ve algún evento repetido en los ficheros, es porque el offset se confirma cada 5 s y puede haber unos pocos eventos ya procesados pero aún no confirmados.]

<div style="page-break-after: always;"></div>

## Anexo · Ficheros entregados

- `portatil1/docker-compose.yml`, `portatil2/docker-compose.yml`, `portatil3/docker-compose.yml` (y sus `.env`).
- `productor/productor.py` (simulador) y `consumidor/consumidor.py` (mismo código en los 3 portátiles), con sus `Dockerfile`.
- `flujo_nodered.json`: flujo exportado de Node-RED.
