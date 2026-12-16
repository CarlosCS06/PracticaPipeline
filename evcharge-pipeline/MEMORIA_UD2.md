<br><br><br>

# PRÁCTICA UD2
## Pipeline de streaming repartido entre varios equipos

**Sistemas de Big Data · Curso 2026/27**

**Grupo:** Grupo 2 · EVCharge

**Integrantes:**

- Alfonso Reyes Pedraza
- Carlos Clavero Sánchez
- Alonso Coronado Alcalde

**Tema:** EVCharge - telemetría en streaming de una red de puntos de carga de vehículos eléctricos.

<div style="page-break-after: always;"></div>

## 1. Tema y origen de los datos

### 1.1 Qué datos ingerimos

Ingerimos las lecturas de telemetría de una red de **12 estaciones de carga** de vehículos eléctricos repartidas por 4 ciudades andaluzas (Córdoba, Sevilla, Málaga y Granada, 3 estaciones por ciudad, 2 conectores cada una). **Cada evento representa una lectura de una estación en un instante**: en qué estado está (libre, cargando o en fallo), qué potencia entrega, a qué tensión, con qué temperatura y cuánta energía lleva cargada la sesión en curso.

### 1.2 Origen: productor simulado en Python

No usamos una API pública: el origen es un **simulador en Python** (`productor.py`) que se ejecuta en un contenedor en el portátil 2 y manda una lectura por estación cada 2 segundos (12 lecturas cada 2 s, unas 6 por segundo) mediante una petición HTTP POST a Node-RED. Cada estación mantiene su propio estado (se vacía, empieza a cargar, avanza la batería, se enfría al terminar), así que los valores evolucionan de forma verosímil en vez de ser aleatorios independientes.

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

Un evento real del topic `evcharge-lecturas`, tal como lo recibió `consumidor-2` de Kafka (partición 1, offset 12216):

```text
Clave: CARGA-01
Valor: {"evento_id": "59801f1b-0212-41c9-a074-ee4e2f41b05f", "seq": 687, "estacion_id": "CARGA-01", "ciudad": "Cordoba", "conector": 1, "ts": "2026-12-16T16:39:02+00:00", "estado": "cargando", "potencia_kw": 76, "tension_v": 393.6, "corriente_a": 193.1, "energia_kwh": 1.21, "bateria_pct": 69.2, "temperatura_c": 54.9}
```

El valor es exactamente el JSON que envía el productor. La clave la pone Node-RED a partir de `estacion_id` (apartado 3). Es el primer evento que leyó `consumidor-2` al volver al grupo en la prueba del apartado 7.

### Captura 1 · El productor funcionando

![Captura 1: log del contenedor productor enviando lecturas a Node-RED](capturas/01_productor.png)

*Captura 1: el productor enviando las lecturas de las 12 estaciones a Node-RED (`http://10.0.2.1:1880/evento`), con un evento anómalo (`CARGA-03 seq=7 fallo`).*

El productor escribe una línea en el log cada 5 lecturas de cada estación y siempre que hay un fallo; `enviados` cuenta todas las lecturas que Node-RED ha aceptado.

<div style="page-break-after: always;"></div>

## 2. Reparto del pipeline

### 2.1 Reparto por portátil

Cada portátil usa dos conexiones: la wifi del centro (Internet, para descargar imágenes) y el cable al switch del grupo (el pipeline), con IP manual `10.0.2.x`, máscara `255.255.255.0` y sin router. Las piezas se hablan entre portátiles por la IP del cable. En los tres portátiles tuvimos que abrir en el firewall de Windows los puertos 9092, 9093 y 1880 y el ping (ICMP), y marcar la red del cable como privada.

| Portátil | Integrante | IP del cable | Contenedores |
|---|---|---|---|
| 1 | Carlos | `10.0.2.1` | `kafka-1`, `nodered`, `consumidor-1` |
| 2 | Alonso | `10.0.2.2` | `kafka-2`, `productor`, `consumidor-2` |
| 3 | Alfonso | `10.0.2.3` | `kafka-3`, `consumidor-3` |

### 2.2 Recorrido de un evento

```text
┌─────────────────────────────────────────┐
│ productor (Python) · portátil 2         │
└────────────────────┬────────────────────┘
                     │ HTTP POST  10.0.2.1:1880/evento
                     ▼
┌─────────────────────────────────────────┐
│ Node-RED · portátil 1                   │
│ http in → function → kafkajs-producer   │
└────────────────────┬────────────────────┘
                     │ clave = estacion_id · acks = all
                     ▼
┌─────────────────────────────────────────┐
│ topic evcharge-lecturas                 │
│ 3 particiones · 3 réplicas              │
│ kafka-1 · kafka-2 · kafka-3             │
│ (portátiles 1, 2 y 3)                   │
└──────┬──────────────┬──────────────┬────┘
       ▼              ▼              ▼
 consumidor-1   consumidor-2   consumidor-3
 (portátil 1)   (portátil 2)   (portátil 3)
 └────────── grupo evcharge-group ──────────┘
```

1. El **productor** genera la lectura de una estación y la envía por HTTP a Node-RED (`10.0.2.1:1880/evento`).
2. **Node-RED** extrae `estacion_id`, lo pone como **clave** y publica el JSON en el topic `evcharge-lecturas`. Para ello conoce los tres brokers (`10.0.2.1:9092,10.0.2.2:9092,10.0.2.3:9092`).
3. **Kafka** asigna el evento a una partición según el hash de la clave y lo replica en los 3 brokers.
4. Los **tres consumidores**, del mismo grupo, se reparten las particiones: cada partición la lee uno solo, y cada uno guarda, cuenta y avisa sobre los eventos que le tocan.

<div style="page-break-after: always;"></div>

## 3. Node-RED

El productor no escribe directamente en Kafka: Node-RED es el intermediario que recibe cada evento y lo publica con clave.

### Captura 2 · El flujo completo

![Captura 2: flujo de Node-RED completo](capturas/02_nodered.png)

*Captura 2: el flujo de Node-RED completo: `[post] /evento` → `clave y topic` → `kafkajs-producer`, con `debug 1` y la respuesta `http` al productor.*

El flujo tiene: un nodo `http in` que recibe el evento, un nodo `function` (`clave y topic`) con dos salidas, el nodo `kafkajs-producer` que escribe en Kafka y un nodo `http response` que contesta al productor. La función:

- Si el evento no trae `estacion_id`, contesta `400` y no publica nada.
- Si lo trae, saca por la primera salida un mensaje con `topic = "evcharge-lecturas"`, `key = estacion_id` y el JSON como texto, que va a Kafka y al nodo `debug`. Por la segunda salida contesta `202` al productor.

El cliente de Kafka (`nodered-evcharge`) tiene los tres brokers en su lista de arranque y el productor está configurado con `acks = all` y hasta 5 reintentos.

### Qué clave lleva cada evento y por qué esa

La clave es **`estacion_id`** (`CARGA-01` … `CARGA-12`). Elegimos esa por tres motivos:

1. **Orden por estación.** Kafka solo garantiza orden dentro de una partición, y una misma clave va siempre a la misma partición. Así las lecturas de cada estación llegan en el orden en que se produjeron (primero «cargando», después «libre»…), que es lo que importa para interpretar su evolución.
2. **Reparto de la carga.** Con 12 claves distintas y 3 particiones, el hash reparte las estaciones entre las particiones y los tres consumidores reciben datos. En nuestro caso el reparto **no salió equilibrado**: el hash de las 12 claves dejó **2 estaciones en la partición 0, 8 en la 1 y 2 en la 2** (la tabla de abajo). Las tres particiones tienen datos, así que los tres consumidores trabajan, pero `consumidor-2`, que lee la partición 1, recibe unas cuatro veces más eventos que los otros dos (se ve en la captura 4: la partición 1 va por el offset 11112 y las otras dos por el 2776 y el 2780). Con tan pocas claves el hash no garantiza un reparto equilibrado.
3. **Es la entidad natural del problema.** Las alertas (temperatura, tensión) se evalúan por estación; que todas las lecturas de una estación vayan al mismo consumidor evita que dos consumidores tengan que coordinarse para seguir a la misma estación.

**Comprobación de que la clave llega.** Con `kafka-console-consumer.sh` y `print.key=true`, `print.partition=true` y `print.offset=true` vimos nuestro evento de prueba con su clave: `Partition:2 Offset:0 PRUEBA-01 {...}`; lo enviamos dos veces y las dos fueron a la partición 2 (offsets 0 y 1), como debe ser con la misma clave. Además, cada consumidor guarda la clave de cada evento, y en todos los datos recogidos **cada estación aparece siempre en la misma partición**:

| Partición | Estaciones (clave) | La lee (captura 4) |
|---|---|---|
| 0 | `CARGA-05`, `CARGA-08` | `consumidor-1` |
| 1 | `CARGA-01`, `CARGA-02`, `CARGA-03`, `CARGA-06`, `CARGA-07`, `CARGA-09`, `CARGA-10`, `CARGA-12` | `consumidor-2` |
| 2 | `CARGA-04`, `CARGA-11` (y la prueba `PRUEBA-01`) | `consumidor-3` |

<div style="page-break-after: always;"></div>

## 4. Clúster de Kafka

El clúster tiene **3 brokers en modo KRaft** (imagen `apache/kafka:4.3.1`), uno en cada portátil. Cada nodo hace de broker y de controlador a la vez (modo combinado), y los tres forman el cuórum de controladores. No hay ZooKeeper. Los tres comparten el mismo `CLUSTER_ID`.

### Qué dirección anuncia cada broker y por qué esa

| Broker | Portátil | Dirección anunciada (`advertised.listeners`) | Escucha en el contenedor |
|---|---|---|---|
| `kafka-1` | 1 | `10.0.2.1:9092` | `9092` (clientes), `9093` (controlador) |
| `kafka-2` | 2 | `10.0.2.2:9092` | `9092`, `9093` |
| `kafka-3` | 3 | `10.0.2.3:9092` | `9092`, `9093` |

Cada broker anuncia **la IP del cable de su propio portátil**. La razón es que un cliente se conecta primero a cualquier broker para pedirle los metadatos y, a partir de ahí, se conecta **a la dirección que cada broker ha anunciado** para hablar con el líder de cada partición. Esa dirección tiene que ser alcanzable desde todos los demás equipos:

- `localhost` no sirve: un cliente de otro portátil intentaría conectarse a sí mismo.
- El nombre del contenedor (`kafka-1`) solo lo resuelve Docker dentro de su propio portátil.
- La IP de la wifi cambia y la wifi no está pensada para el pipeline.
- La IP del cable es fija, pertenece a la red del grupo y la ven los tres portátiles.

Los brokers usan esa misma dirección para hablar entre ellos (replicación), y el cuórum de controladores usa `10.0.2.x:9093` (`controller.quorum.voters = 1@10.0.2.1:9093, 2@10.0.2.2:9093, 3@10.0.2.3:9093`). Además, el topic y los topics internos están a 3 réplicas con `min.insync.replicas = 2`, para que el sistema siga funcionando con un broker caído, y la creación automática de topics está desactivada.

### Captura 3 · Descripción del topic con el clúster completo

Topic `evcharge-lecturas`: 3 particiones, factor de replicación 3.

![Captura 3: kafka-topics --describe del topic con el clúster completo](capturas/03_topic_antes.png)

*Captura 3: el topic con el clúster completo: cada partición con su líder, sus 3 réplicas y los tres brokers en el ISR.*

Líderes con el clúster completo: **P0 → kafka-3, P1 → kafka-1, P2 → kafka-2**. Cada broker lidera una partición y es seguidor en las otras dos. El controlador activo del cuórum (`LeaderId` de `kafka-metadata-quorum.sh describe --status`) era el **nodo 3**.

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

*Captura 4: el grupo `evcharge-group` con una partición por consumidor: P0 → `consumidor-1`, P1 → `consumidor-2`, P2 → `consumidor-3`.*

Los tres reciben datos: sus `CURRENT-OFFSET` son 2776, 11112 y 2780, y el `LAG` es de muy pocos eventos, así que van al día. La columna `HOST` sale como `/172.26.0.1` en los tres porque cada consumidor corre en un contenedor detrás de la NAT de Docker de su portátil: el broker ve la dirección de la red de Docker y no la IP del cable. Por eso identificamos a cada consumidor por su `CLIENT-ID`.

### Captura 5 · Resultado de su trabajo

![Captura 5: resultado de los consumidores (resumen, alertas y ficheros guardados)](capturas/05_resultado.png)

*Captura 5: el resultado de los tres consumidores (5a, 5b y 5c): resúmenes, alertas y los eventos guardados en sus ficheros.*

En cada consumidor se ven sus `RESUMEN` (eventos totales, alertas, `huecos=0` y eventos por partición), las `ALERTA` de eventos anómalos (cargando con 0 kW, caída de tensión, sobretemperatura, estación en fallo), el número de líneas guardadas en su `.jsonl` y los últimos eventos de sus ficheros de datos y de alertas. Cada consumidor solo ve las estaciones de su partición: `consumidor-1` las 2 de la partición 0, `consumidor-2` las 8 de la partición 1 y `consumidor-3` las 2 de la partición 2.

<div style="page-break-after: always;"></div>

## 6. Prueba: se cae un broker

### Qué broker hemos tirado y cómo

Hemos tirado **`kafka-3`** (portátil 3), que era líder de la **partición 0** y además era el **controlador activo** del cuórum, con el comando:

```bash
docker stop kafka-3
```

con el productor enviando datos todo el tiempo. Lo elegimos precisamente porque lideraba una partición, para que se viera el cambio de líder. Después lo volvimos a arrancar con `docker start kafka-3` y esperamos a que el 3 volviera al ISR de las tres particiones antes de seguir.

### Captura 6 · Descripción del topic después de la caída

![Captura 6: kafka-topics --describe tras la caída del broker](capturas/06_topic_despues.png)

*Captura 6: el topic con `kafka-3` caído: la partición 0 pasa a tener como líder a `kafka-1` y el ISR de las tres particiones es `1,2`.*

### Captura 7 · El pipeline después de la caída

![Captura 7: Node-RED publicando y los consumidores recibiendo tras la caída](capturas/07_pipeline_despues.png)

*Captura 7: el pipeline con `kafka-3` caído: Node-RED (7a), el productor (7b) y `consumidor-3` (7c) siguen funcionando.*

Cada parte tiene la hora visible:

- **7a (Node-RED, 17:30):** los avisos de `kafkajs` «This server is not the leader for that topic-partition», con `retryCount: 0`. Cada envío falló una vez porque la partición había cambiado de líder y se publicó en el reintento, ya contra el líder nuevo. No aparece ningún error definitivo.
- **7b (productor, 17:30):** sigue enviando (`enviados=5098` → `5160`) sin ningún `ERROR`, porque Node-RED le sigue contestando.
- **7c (`consumidor-3`, 17:28):** sigue recibiendo eventos de la partición 2, con `huecos=0`.

Que Node-RED siguió publicando y que **los tres consumidores** siguieron recibiendo lo confirman también sus ficheros. Entre las 17:28 y las 17:31 (hora local), con `kafka-3` caído, guardaron:

| Consumidor | Partición | Eventos guardados (17:28–17:31) |
|---|---|---|
| `consumidor-1` | 0 (2 estaciones) | 180 |
| `consumidor-2` | 1 (8 estaciones) | 720 |
| `consumidor-3` | 2 (2 estaciones) | 180 |

Son 1080 eventos: las 12 estaciones × 90 lecturas (una cada 2 s durante 3 minutos). No falta ninguna.

### Respuestas

**1. ¿Qué ha cambiado entre las capturas 3 y 6, y por qué?**

En la captura 3 las tres particiones tenían los tres brokers en el ISR. En la captura 6, **el broker 3 ha desaparecido de la columna `Isr` de las tres particiones**: en la partición 0 el ISR pasa de `3,1,2` a `1,2`, en la 1 de `1,2,3` a `1,2` y en la 2 de `2,3,1` a `1,2`. Al estar parado, `kafka-3` ya no puede seguir al líder. La **partición 0**, que lideraba `kafka-3`, **tiene ahora como líder a `kafka-1`**, que era la siguiente réplica de su lista (`Replicas: 3,1,2`). Las particiones 1 y 2 conservan su líder (`kafka-1` y `kafka-2`) porque su líder sigue vivo. La columna `Replicas` no cambia: la asignación de réplicas es la misma, solo que una de ellas está caída. Sigue habiendo 3 réplicas por partición pero solo 2 están en sincronía, y no se reasignan a otro broker porque no hay un cuarto.

**2. ¿Quién elige al nuevo líder de una partición, y entre qué brokers lo elige?**

Lo elige el **controlador activo de KRaft**, que es el líder del cuórum de controladores. En nuestra prueba había un detalle más: el controlador activo antes de la caída era el **nodo 3**, el mismo que tiramos. Por eso primero los dos controladores que quedaban (1 y 2), que siguen siendo mayoría (2 de 3), eligieron entre ellos un **nuevo controlador activo**, el nodo 1 o el 2. Ese nuevo controlador, al dejar de recibir los latidos de `kafka-3`, lo retiró del ISR de cada partición y, para la partición 0, eligió un nuevo líder **solo entre las réplicas que estaban en el ISR**, es decir, entre los brokers vivos que tienen todos los datos confirmados: `kafka-1` y `kafka-2`. Eligió `kafka-1`. Así el nuevo líder nunca es una réplica desactualizada.

**3. ¿Se ha perdido algún evento? ¿Por qué?**

No. Juntamos los ficheros de los tres consumidores y los pasamos por `verificar.py`, que busca saltos en el contador `seq` de cada estación:

```text
Lineas leidas: 18330 | eventos distintos: 18326 | duplicados por reproceso: 4
Eventos perdidos (huecos): 0
```

Como el productor vuelve a empezar `seq` desde 1 cada vez que se relanza, y lo relanzamos entre la primera sesión y la segunda, lo comprobamos también **separando cada ejecución del productor** (`verificar_por_ejecucion.py`). La ejecución en la que hicimos las dos pruebas, de 17:16 a 17:42 hora local del 16 de diciembre, tiene las **12 estaciones completas, de `seq` 1 a 780, sin ningún hueco**: 9360 eventos. La salida completa está en `verificacion.txt`.

¿Por qué no se perdió nada?

- Node-RED escribe con `acks = all` y el topic tiene `min.insync.replicas = 2`: Kafka solo confirma un evento cuando al menos 2 réplicas del ISR lo tienen. Con un broker caído quedan 2 en el ISR, así que se puede seguir escribiendo.
- El nuevo líder sale del ISR, así que tiene todos los eventos confirmados.
- Los eventos que se enviaron justo durante el cambio de líder fallaron una vez («not the leader», captura 7a) y **el cliente `kafkajs` de Node-RED los reintentó** contra el líder nuevo. Esto es importante en nuestro flujo: Node-RED contesta `202` al productor **sin esperar** la confirmación de Kafka, así que el productor no se entera de estos fallos y la garantía depende de los reintentos de `kafkajs` (5 reintentos y hasta 30 s). La elección de líder fue mucho más rápida que eso. Si hubiera tardado más, el productor no habría podido reenviar esos eventos y habrían aparecido huecos.

Los **4 duplicados** no son pérdidas. Son eventos con la misma partición y el mismo offset que se leyeron dos veces, todos de la partición 2 y siempre al parar o arrancar un consumidor: los offsets 1400 y 1401, al final de la primera sesión, los guardaron tanto `consumidor-3` como `consumidor-1`; y los offsets 1682 y 1683 los volvió a leer `consumidor-3` al reiniciarse el 16 de diciembre. El offset se confirma cada 5 s, así que tras un rebalanceo se pueden volver a leer unos pocos eventos (semántica «al menos una vez»).

*Nota sobre los datos recogidos:* en la partición 1 faltan en los ficheros los offsets 5600 a 6727 (1128 eventos). Corresponden a una ejecución corta de arranque, del 16 de diciembre entre las 16:51 y las 16:56 hora local, anterior a las pruebas (8 estaciones × 141 lecturas = 1128). Los leyó un consumidor cuyo fichero de esa ejecución no recogimos. No afectan a las pruebas: las de la ejecución de 17:16 a 17:42 están todas.

**4. ¿Qué pasaría si se cayera un segundo broker?**

Quedaría un único broker en pie y el clúster dejaría de ser utilizable, por dos motivos distintos:

- **Datos:** cada partición tendría un solo broker en el ISR (1 < `min.insync.replicas` = 2), así que los productores con `acks = all` recibirían errores y no se podría escribir. Los eventos ya guardados no se pierden: siguen en el disco del broker que queda y de los que se cayeron.
- **Coordinación:** como cada broker es además controlador, con dos nodos caídos el cuórum de KRaft (3 nodos, mayoría = 2) no tiene mayoría: no habría controlador activo ni se podrían elegir líderes, retirar réplicas o dar de alta consumidores en el grupo.

En nuestro pipeline, además, Node-RED seguiría contestando `202` al productor mientras `kafkajs` agota sus reintentos, así que esos eventos se perderían sin que el productor lo supiera.

Al volver al menos un broker caído se recuperaría el cuórum, el ISR se repondría y el sistema volvería a escribir sin perder lo anterior.

<div style="page-break-after: always;"></div>

## 7. Prueba: se cae un consumidor

### Qué consumidor hemos tirado y cómo

Hemos tirado **`consumidor-2`** (portátil 2), que tenía asignada la **partición 1**, con:

```bash
docker stop consumidor-2
```

Es una parada ordenada: el consumidor recibe la señal, confirma su offset y **se despide del grupo** (en su log sale `cerrando (se despide del grupo)...` y `<<< REVOCADAS: [1]`), así que Kafka reasigna su partición al momento, sin esperar al `session.timeout.ms`. Después lo volvimos a arrancar con `docker start consumidor-2`.

### Captura 8 · Particiones asignadas a los consumidores que quedan

![Captura 8: kafka-consumer-groups --describe tras la caída del consumidor](capturas/08_consumidores_despues.png)

*Captura 8: las particiones repartidas entre los dos consumidores que quedan: `consumidor-1` lee la 0 y la 1, y `consumidor-3` la 2.*

Como complemento, los logs de los consumidores durante la prueba:

![Captura 8b: logs de los consumidores durante la prueba del consumidor](capturas/08b_logs_consumidores.png)

*Captura 8b: los logs de los consumidores durante la prueba: `consumidor-1` con dos particiones, `consumidor-3` con la suya y `consumidor-2` al volver.*

En la parte de `consumidor-1`, su resumen ya cuenta eventos de dos particiones (`por_particion={0: 1294, 1: 543}`, `estaciones=10`) y lanza alertas de estaciones de la partición 1 (`p1`). `consumidor-3` sigue con su partición 2. Al volver a arrancar `consumidor-2`, Kafka le asigna de nuevo la partición 1 (`>>> ASIGNADAS: [1]`).

### Respuestas

**1. ¿Qué ha pasado con las particiones del consumidor caído, comparando las capturas 4 y 8?**

En la captura 4 cada consumidor tenía una partición (P0 → `consumidor-1`, P1 → `consumidor-2`, P2 → `consumidor-3`). Al caerse `consumidor-2`, el grupo se **reequilibró** («rebalanceo»). Kafka, que es quien asigna las particiones (los consumidores no se comunican entre sí), reasignó su **partición 1 a `consumidor-1`**, que en la captura 8 lee **dos particiones, la 0 y la 1**, mientras `consumidor-3` sigue con la 2. No se pierde ninguna partición: siguen leyéndose las tres, ahora con dos consumidores. Durante ese tiempo `consumidor-1` pasó de ver 2 estaciones a ver 10. Cuando `consumidor-2` volvió, hubo otro rebalanceo y recuperó la partición 1 (captura 8c).

**2. ¿Por dónde siguen leyendo los consumidores que quedan esas particiones, y por qué no empiezan desde el principio?**

Siguen **desde el último offset confirmado (commit) del grupo `evcharge-group` para esa partición**. En la captura 8 la partición 1 tiene `CURRENT-OFFSET` **11648**: es continuación del **11112** que tenía en la captura 4, y no 0. En los ficheros se ve el relevo exacto: el último evento de la partición 1 que guardó `consumidor-2` antes de pararse es el **offset 11360**, y el primero que guardó `consumidor-1` de esa partición es el **11361**. Cuando `consumidor-2` volvió, pasó lo mismo al revés: `consumidor-1` llegó hasta el 12215 y `consumidor-2` siguió por el **12216** (el evento del apartado 1.3).

No empiezan desde el principio porque Kafka **conserva los eventos** y guarda, por grupo, hasta qué offset se ha leído cada partición (en el topic interno `__consumer_offsets`, replicado también en 3 brokers). El consumidor nuevo de esa partición consulta ese offset y continúa desde ahí. La configuración `auto.offset.reset = earliest` solo se usa cuando el grupo no tiene ningún offset guardado, que no es el caso.

En esta prueba no hubo eventos repetidos en el relevo, porque `docker stop` hace una parada ordenada y el consumidor confirma su offset al despedirse. Con una caída brusca (`docker stop -t 0`), el offset solo estaría confirmado hasta el último commit automático (cada 5 s), y el consumidor que heredase la partición volvería a leer unos pocos eventos (semántica «al menos una vez»).

<div style="page-break-after: always;"></div>

## Anexo · Ficheros entregados

- `portatil1/docker-compose.yml`, `portatil2/docker-compose.yml`, `portatil3/docker-compose.yml` (y sus `.env`, con `GRUPO=2`).
- `portatil2/productor/productor.py` (simulador) y `consumidor/consumidor.py` (mismo código en los 3 portátiles), con sus `Dockerfile`.
- `flujo_nodered.json`: flujo exportado de Node-RED.
- `verificacion.txt`: salida de `verificar.py` y de `verificar_por_ejecucion.py` sobre los datos de los tres consumidores.
