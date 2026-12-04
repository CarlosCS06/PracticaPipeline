# Guía paso a paso · Práctica UD2 · Pipeline de streaming (EVCharge)

> 📌 Esta guía es **para vosotros, no se entrega**. Lo que se entrega es la memoria (`MEMORIA_UD2.md` → PDF) y el zip.
>
> Nuestro grupo es el **2** → las IPs son **`10.0.2.1`**, **`10.0.2.2`** y **`10.0.2.3`**.
>
> **Cómo está organizada:** cada portátil tiene su propia sección con **todos** sus pasos, en orden, con los comandos ya escritos con vuestros nombres (`kafka-1`, `consumidor-2`…). **Ya no hay variables que definir** (se acabó el `$K`). El contenido se repite entre portátiles a propósito: así cada uno sigue solo su sección de arriba abajo sin tener que preguntar.
>
> **Cada comando** lleva debajo: **Qué hace** (qué significa), **Debe salir** (cómo sabes que fue bien) y, cuando procede, **Si falla** (qué mirar).

---

<a id="menu"></a>

## 🧭 MENÚ · ¿A dónde tengo que ir?

**1️⃣ Todos, antes de nada (10 minutos de lectura):** [👉 0. Lo que hay que saber](#cero)

**2️⃣ Cada uno, a SU portátil.** Seguid vuestra sección de arriba abajo, sin saltaros nada:

| Soy el… | IP del cable | Mis contenedores | Mi tarea, en una frase | Ir a mi sección |
|---|---|---|---|---|
| **Portátil 1** | `10.0.2.1` | `kafka-1`, `nodered`, `consumidor-1` | Monto el flujo de Node-RED y creo el topic | [👉 **PORTÁTIL 1**](#portatil1) |
| **Portátil 2** | `10.0.2.2` | `kafka-2`, `productor`, `consumidor-2` | Lanzo el simulador de datos | [👉 **PORTÁTIL 2**](#portatil2) |
| **Portátil 3** | `10.0.2.3` | `kafka-3`, `consumidor-3` | Soy el broker que «se cae» en la prueba | [👉 **PORTÁTIL 3**](#portatil3) |

**3️⃣ Todos, al final:** [👉 Memoria y entrega](#entrega) · [👉 Si algo no va](#problemas)

> Cada sección de portátil tiene dos partes: **Parte A** (cada uno por su cuenta, **sin** switch, se puede hacer en casa) y **Parte B** (los tres juntos, **con** el switch). Los pasos se llaman `A1…A8` y `B1…B10`, y **son los mismos números en los tres portátiles**: si alguien dice «voy por el B5», todos sabéis dónde está.

---

<a id="cero"></a>

## 0. Lo que hay que saber (todos)

### 0.1 Qué vamos a montar

**Tema: EVCharge**, una red de 12 puntos de carga de vehículos eléctricos en 4 ciudades andaluzas. El productor es un **simulador en Python**. Cada lectura trae potencia, tensión, temperatura, estado… y de vez en cuando un evento raro (sobretemperatura, caída de tensión, cargador colgado, fallo).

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

### 0.2 Reglas de oro (leedlas, ahorran media hora)

1. **Cada portátil trabaja solo dentro de SU carpeta** (`portatil1`, `portatil2` o `portatil3`). Los comandos `docker compose …` se ejecutan **dentro de esa carpeta**, nunca en la carpeta `evcharge-pipeline` de arriba.
2. El archivo **`.env`** de los tres portátiles debe tener **`GRUPO=2`** y **el mismo `CLUSTER_ID`**.
   - `GRUPO` es solo el número que se pone en la IP (`10.0.2.x`). **La plantilla trae `GRUPO=1`: hay que cambiarlo a 2** (lo hacéis en el paso A2).
   - `CLUSTER_ID` es el identificador del clúster de Kafka: los tres brokers deben llevar el mismo valor o no se unen. Ya viene igual en los tres; **no lo toquéis**.
3. **Para las pruebas de caída usad solo `docker stop` y `docker start`.** Un `docker compose down` **borra** los contenedores y los datos del broker. **Prohibido** hasta haber entregado.
4. **Cada portátil solo tiene SU contenedor de Kafka.** `docker exec kafka-1 …` solo funciona en el portátil 1; en el 2 da «No such container». En esta guía ya están puestos los nombres de cada portátil.
5. **Usad PowerShell** (no CMD ni Git Bash: en Git Bash las rutas tipo `/opt/kafka/...` se estropean).
6. Cuando veáis **🛑 PUNTO DE SINCRONIZACIÓN**: **parad y esperad** a que los otros dos lo tengan hecho. Avisaos por voz o por el chat del grupo.

### 0.3 Cómo se usa PowerShell (para que ningún comando sea un misterio)

- **Abrir PowerShell normal:** botón Inicio → escribir `PowerShell` → Enter.
- **Abrir PowerShell como administrador** (lo marcamos con 🔐): Inicio → escribir `PowerShell` → **clic derecho → Ejecutar como administrador** → Sí. Lo sabéis porque la ventana pone «Administrador:» en el título.
- **Abrir PowerShell ya dentro de tu carpeta (truco):** abrid la carpeta en el Explorador de archivos → clic en la **barra de dirección** de arriba → borrad lo que ponga, escribid `powershell` y Enter. Se abre PowerShell **ya dentro de esa carpeta**.
- **Copiar un comando:** cada bloque gris se copia **entero**. En PowerShell se pega con **clic derecho** o `Ctrl+V`. Luego **Enter**.
- Las líneas que empiezan por `#` son **comentarios**: no hacen nada (podéis copiarlas o no).
- **Cortar un comando que no termina** (por ejemplo `docker logs -f`): `Ctrl+C`. Eso corta **la vista**, **no** para el contenedor.
- **Dónde estoy:** el texto antes del `>` (la «ruta») dice en qué carpeta está la ventana. Con `pwd` también se ve.
- Una ventana de PowerShell **no se comparte** con otra: si abrís una nueva, está vacía y empieza en otra carpeta. Por eso, en cada paso, la guía dice en qué carpeta tenéis que estar.

### 0.4 Diccionario de comandos Docker (los que más vais a ver)

| Comando | Qué hace |
|---|---|
| `docker compose up -d NOMBRE` | **Crea y arranca** ese servicio del `docker-compose.yml` **en segundo plano** (`-d` = *detached*: no os ocupa la ventana). Hay que estar en la carpeta `portatilX`. |
| `docker compose pull NOMBRE` | **Descarga** de Internet la imagen oficial de ese servicio. |
| `docker compose build NOMBRE` | **Construye** una imagen propia a partir de un `Dockerfile` (usa Internet para instalar paquetes). |
| `docker compose config` | **Enseña** el `docker-compose.yml` ya con las variables del `.env` sustituidas. **No arranca nada.** Sirve para comprobar que las IPs son las vuestras. |
| `docker ps` | Lista los contenedores **en marcha**. `docker ps -a` incluye también los **parados**. |
| `docker logs NOMBRE` | Enseña lo que ha escrito ese contenedor por pantalla (su «diario»). |
| `docker logs --tail 20 NOMBRE` | Solo las **últimas 20** líneas. |
| `docker logs -f NOMBRE` | **Sigue** el diario en directo (`-f` = *follow*). Se sale con `Ctrl+C` **sin parar** el contenedor. |
| `docker exec NOMBRE COMANDO` | Ejecuta un comando **dentro** de un contenedor que está en marcha. |
| `docker stop NOMBRE` | **Para** el contenedor de forma ordenada (le avisa y espera hasta 10 s). El contenedor y sus datos **siguen existiendo**. |
| `docker stop -t 0 NOMBRE` | Lo para **de golpe**, casi sin avisar (como un fallo real). |
| `docker start NOMBRE` | **Vuelve a arrancar** un contenedor que paramos con `docker stop`. |
| `docker compose down` | ⚠️ **NO LO USÉIS.** Borra los contenedores. |

### 0.5 Anatomía de un comando de Kafka

Casi todos los comandos de Kafka tienen esta forma. Ejemplo (portátil 1):

```powershell
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic evcharge-lecturas
```

| Trozo | Significado |
|---|---|
| `docker exec` | «Ejecuta un comando **dentro** de un contenedor que ya está en marcha». |
| `kafka-1` | El contenedor donde se ejecuta. **Cada portátil usa el suyo.** |
| `/opt/kafka/bin/kafka-topics.sh` | El programa de Kafka que se ejecuta. Esta ruta existe **dentro** del contenedor (no en vuestro Windows). |
| `--bootstrap-server localhost:9092` | «¿A qué broker le pregunto?». `localhost` = el propio contenedor, o sea, su propio broker. Ese broker responde con la lista de **todos** los brokers del clúster. |
| `--describe` | La acción: describir. |
| `--topic evcharge-lecturas` | Sobre qué topic. |

Los programas de Kafka que usaremos:

| Programa | Para qué sirve |
|---|---|
| `kafka-metadata-quorum.sh` | Ver el estado del **cuórum de controladores** de KRaft: quiénes son y cuál manda (el **LeaderId**). |
| `kafka-broker-api-versions.sh` | Ver qué **brokers** forman el clúster (uno por línea). |
| `kafka-topics.sh` | Crear y describir topics: **líder, réplicas e ISR** de cada partición. |
| `kafka-get-offsets.sh` | Ver cuántos eventos lleva **cada partición** (su último offset). |
| `kafka-consumer-groups.sh` | Ver **qué consumidor lee qué partición** y hasta qué offset. |
| `kafka-console-consumer.sh` | Leer eventos del topic desde la terminal (para ver la **clave**). |

Cómo leer la descripción de un topic (columnas de `--describe`):

| Columna | Significa |
|---|---|
| `Partition` | Número de la partición (0, 1, 2). |
| `Leader` | Broker que **manda** en esa partición (el único que recibe escrituras). |
| `Replicas` | Brokers que **tienen copia** (la lista completa, estén vivos o no). |
| `Isr` | *In-Sync Replicas*: de las réplicas, las que **están vivas y al día**. |

### 0.6 Si algún portátil no es Windows (Linux/macOS)

| Windows (PowerShell) | Linux / macOS |
|---|---|
| `dir` | `ls -a` |
| `Get-Content fichero` | `cat fichero` |
| `Get-Content fichero -Tail 2` | `tail -n 2 fichero` |
| `(Get-Content fichero).Count` | `wc -l fichero` |
| `… \| Select-String "texto"` | `… \| grep "texto"` |
| `Test-NetConnection IP -Port 1880` | `nc -vz IP 1880` |
| `ipconfig` | `ip a` (o `ifconfig`) |
| `ping IP` (envía 4) | `ping -c 4 IP` |
| `$env:VAR = "x"` y luego el comando | `VAR=x comando` |
| Rutas con `\` (`datos\fich`) | Rutas con `/` (`datos/fich`) |

### 0.7 Las capturas: cuáles, quién y cómo

- **Cómo:** `Windows + Mayús + S` → seleccionar zona. Que se vea **el comando entero y su salida**, y mejor con la **hora** visible (poned `Get-Date` antes del comando, o que se vea el reloj de la barra de tareas).
- **Dónde guardarlas:** carpeta `capturas/` con **estos nombres exactos** (los que espera la memoria).
- **Quién hace cada una** (para no duplicar trabajo; se pasan al que monte la memoria por WhatsApp, Drive, pendrive… la wifi sigue funcionando):

| Captura | Nombre de archivo | La hace |
|---|---|---|
| 1 · Productor funcionando | `01_productor.png` | **Portátil 2** |
| 2 · Flujo de Node-RED | `02_nodered.png` | **Portátil 1** |
| 3 · Topic con el clúster completo | `03_topic_antes.png` | **Portátil 1** |
| 4 · Particiones por consumidor (antes) | `04_consumidores_antes.png` | **Portátil 1** |
| 5 · Resultado de los consumidores | `05_resultado.png` | **Los tres** (una por portátil; se pueden montar juntas) |
| 6 · Topic tras caer el broker | `06_topic_despues.png` | **Portátil 1** |
| 7 · Pipeline tras la caída | `07_pipeline_despues.png` | **Los tres** (P1: Node-RED · P2: productor · P3: consumidor-3) |
| 8 · Particiones tras caer el consumidor | `08_consumidores_despues.png` | **Portátil 1** |

> Esta guía supone que **la memoria la monta el portátil 1** (es el que más capturas hace). Si preferís otro, cambiad a quién se las mandan los otros.

### 0.8 Mapa de la sesión con el switch (quién hace qué y cuándo)

| Paso | **Portátil 1** | **Portátil 2** | **Portátil 3** |
|---|---|---|---|
| **B1** Red | Cable, red privada, pings | Igual | Igual |
| **B2** Kafka *(los tres a la vez)* | Arranca `kafka-1` | Arranca `kafka-2` | Arranca `kafka-3` |
| **B3** Topic | **CREA** el topic · **captura 3** | Solo comprueba | Solo comprueba |
| **B4** Node-RED | Monta el flujo · **captura 2** · exporta | Comprueba que ve el puerto 1880 | Espera |
| **B5** Consumidores | Arranca `consumidor-1` | Arranca `consumidor-2` | Arranca `consumidor-3` |
| **B6** Productor | Mira Node-RED | Arranca `productor` · **captura 1** | Mira su consumidor |
| **B7** Comprobar reparto | **Capturas 4 y 5** | **Captura 5** | **Captura 5** |
| **B8** Cae un broker | **Captura 6** y **7** (Node-RED) | **Captura 7** (productor) | **TIRA `kafka-3`** · **captura 7** (consumidor-3) |
| **B9** Cae un consumidor | **Captura 8** | **TIRA `consumidor-2`** | Mira el reparto |
| **B10** Cierre | Recoge ficheros, verifica, exporta flujo | Para el productor, manda sus datos | Manda sus datos |

---
---

<a id="portatil1"></a>

# 🖥️ PORTÁTIL 1 · `10.0.2.1` · Node-RED + topic + la mayoría de capturas

[⬆️ Volver al menú](#menu)

**Contenedores de este portátil:** `kafka-1`, `nodered`, `consumidor-1` · **Carpeta:** `portatil1`

Tienes **Node-RED**: montas el flujo que recibe los eventos y los publica en Kafka con clave. **Creas el topic.** Haces la mayoría de las capturas (2, 3, 4, 6, 8) y **montas la memoria**.

**Índice de esta sección:** Parte A → [A1](#p1-a1) · [A2](#p1-a2) · [A3](#p1-a3) · [A4](#p1-a4) · [A5](#p1-a5) · [A6](#p1-a6) · [A7](#p1-a7) · [A8](#p1-a8)

Parte B → [B1](#p1-b1) · [B2](#p1-b2) · [B3](#p1-b3) · [B4](#p1-b4) · [B5](#p1-b5) · [B6](#p1-b6) · [B7](#p1-b7) · [B8](#p1-b8) · [B9](#p1-b9) · [B10](#p1-b10)

<a id="p1-parte-a"></a>

## 🅰️ PARTE A · Antes de juntarnos (sin switch)

Cada uno, en su portátil, **por separado y cuanto antes**. Si lo dejáis hecho, el día del switch solo hay que arrancar. Todo esto necesita **Internet** (casa, datos del móvil, wifi del centro…) salvo que se diga lo contrario. **No hace falta cable ni switch.**

<a id="p1-a1"></a>

### A1 · Comprobar que Docker funciona · ~2 min

```powershell
docker --version
```

**Qué hace:** Pregunta a Docker qué versión tiene instalada. Sirve para comprobar que Docker **está instalado**.

**Debe salir:** Una línea como `Docker version 27.3.1, build abc123` (el número exacto da igual).

**Si falla:** `docker : El término 'docker' no se reconoce…` → no está instalado. Instalad **Docker Desktop** (Windows/macOS) o Docker Engine (Linux). Después **cerrad PowerShell y abridlo de nuevo**.

```powershell
docker compose version
```

**Qué hace:** Comprueba que está instalado **Compose**, la parte de Docker que lee el `docker-compose.yml`.

**Debe salir:** `Docker Compose version v2.x.x`.

**Si falla:** Si dice que `compose` no es un comando, vuestro Docker es muy antiguo: actualizad Docker Desktop.

```powershell
docker ps
```

**Qué hace:** Lista los contenedores en marcha. Aquí solo sirve para comprobar que el **motor** de Docker está encendido.

**Debe salir:** Una cabecera `CONTAINER ID   IMAGE   COMMAND   CREATED   STATUS   PORTS   NAMES`, aunque debajo no haya ninguna fila.

**Si falla:** `error during connect` o `Cannot connect to the Docker daemon` → abrid la aplicación **Docker Desktop** y esperad a que ponga *Engine running*. Repetid el comando.

<a id="p1-a2"></a>

### A2 · Entrar en tu carpeta y arreglar el `.env` · ~5 min

**Antes de nada:** copiad la carpeta `evcharge-pipeline` entera a vuestro portátil (pendrive, Drive…). Dentro hay tres carpetas: `portatil1`, `portatil2` y `portatil3`. **Tú solo trabajas en `portatil1`.**

**Dos formas de entrar en la carpeta** (basta una):

- *Con el truco del Explorador* (apartado 0.3): abres `portatil1` en el Explorador → barra de dirección → escribes `powershell` → Enter. Ya estás dentro y **no necesitas el `cd`**.
- *Con `cd`*, escribiendo la ruta de vuestro portátil (la de abajo es solo un ejemplo):

```powershell
cd C:\Users\TuUsuario\Desktop\evcharge-pipeline\portatil1
```

**Qué hace:** `cd` = *change directory*: entra en esa carpeta. **Cambiad la ruta** por la real donde habéis copiado `evcharge-pipeline`. Si ya estáis en `evcharge-pipeline` basta `cd portatil1`.

**Debe salir:** Nada (solo cambia la ruta que aparece al principio de la línea).

**Si falla:** `No se encuentra la ruta` → la ruta está mal escrita. Usad el truco del Explorador.

```powershell
dir
```

**Qué hace:** Lista los archivos y carpetas de donde estás. Sirve para comprobar que estás en la carpeta correcta.

**Debe salir:** En la columna `Name` tienen que salir: `docker-compose.yml`, `.env`, `consumidor` y `nodered`.

**Si falla:** Si no salen, estás en otra carpeta (por ejemplo `evcharge-pipeline`, de arriba): entrad en `portatil1`. Si solo falta `.env`, probad `dir -Force`.

Ahora miramos el contenido del `.env`:

```powershell
Get-Content .env
```

**Qué hace:** Muestra el contenido del archivo `.env` (las variables que usa `docker-compose.yml`).

**Debe salir:** Dos líneas importantes (las que empiezan por `#` son comentarios):

```text
GRUPO=2
CLUSTER_ID=OXyyUlfvRPKzpc-_rFxqnw
```

**Si falla:** Si pone **`GRUPO=1`** (viene así de plantilla) → hay que cambiarlo: siguiente comando. Si ya pone `GRUPO=2`, **saltad el siguiente comando**.

```powershell
notepad .env
```

**Qué hace:** Abre el `.env` en el Bloc de notas. Cambiad **solo** `GRUPO=1` por `GRUPO=2`, **Archivo → Guardar**, cerrad. **No toquéis `CLUSTER_ID`.**

**Debe salir:** Se abre el Bloc de notas. Después, repetid `Get-Content .env` y comprobad que ya pone `GRUPO=2`.

**Si falla:** Si el Bloc de notas pregunta si crear un archivo nuevo, estáis en la carpeta equivocada (volved al comando `dir`).

<a id="p1-a3"></a>

### A3 · Poner la IP fija del cable (`10.0.2.1`) · ~5 min

La IP se guarda en el adaptador **aunque el cable no esté enchufado**. Solo hace falta que el adaptador exista (si usáis un adaptador USB-Ethernet, conectadlo al portátil, sin el cable al switch).

**Es la IP que hay que poner a vuestro portátil: `10.0.2.1`**, máscara `255.255.255.0` y **sin puerta de enlace** (así Internet sigue saliendo por la wifi).

**Windows.** Abrid **🔐 PowerShell como administrador** (apartado 0.3) y ejecutad:

```powershell
Get-NetAdapter
```

**Qué hace:** Lista los adaptadores de red del portátil, para averiguar **cómo se llama el del cable**.

**Debe salir:** Una tabla con las columnas `Name`, `InterfaceDescription`, `Status`… El del cable suele llamarse **`Ethernet`** (el de la wifi es `Wi-Fi`). Con el cable fuera pone `Status: Disconnected`: es normal.

**Si falla:** Si el del cable **no sale**, no hay adaptador (portátil sin puerto): enchufad el adaptador USB-Ethernet. Si se llama distinto (por ejemplo `Ethernet 2`), usad **ese nombre** en los comandos de abajo.

```powershell
netsh interface ip set address name="Ethernet" static 10.0.2.1 255.255.255.0
```

**Qué hace:** Asigna una **IP manual** al adaptador. Desglose: `name="Ethernet"` = el adaptador; `static` = manual (no automática); `10.0.2.1` = nuestra IP; `255.255.255.0` = la máscara. **No ponemos puerta de enlace a propósito.**

**Debe salir:** Normalmente **no imprime nada** (eso es éxito). Si sale «El objeto ya existe», tampoco es un error: esa IP ya estaba guardada.

**Si falla:** «La operación solicitada requiere elevación» → no abristeis PowerShell **como administrador**. «No se encuentra la interfaz» → el nombre del adaptador no es `Ethernet`: usad el de `Get-NetAdapter`.

```powershell
netsh interface ip delete dnsservers name="Ethernet" all
```

**Qué hace:** Borra los servidores DNS **de ese adaptador** (que solo sirve para el pipeline; el DNS de Internet lo da la wifi).

**Debe salir:** Nada, o «No hay ningún servidor DNS configurado», que es justo lo que queremos.

**Cómo comprobar que quedó guardada.** Con el cable desconectado Windows **no** la enseña en `ipconfig`, y eso **no** significa que no esté guardada. Mirad así:

1. Pulsad `Windows + R`, escribid `ncpa.cpl` y Enter (se abren las *Conexiones de red*).
2. Clic derecho en **Ethernet → Propiedades** → doble clic en **Protocolo de Internet versión 4 (TCP/IPv4)**.
3. Tiene que estar marcado **«Usar la siguiente dirección IP»** con **IP `10.0.2.1`**, **máscara `255.255.255.0`**, **puerta de enlace VACÍA** y **DNS vacíos** (si queda algún DNS de otra red, borradlo).

*(Esa misma ventana sirve para ponerla a mano si preferís la interfaz gráfica en vez de los comandos.)*

**Linux** (NetworkManager). Cambiad `enp3s0` por vuestra interfaz (la veis con `nmcli device`):

```bash
sudo nmcli con add type ethernet ifname enp3s0 con-name pipeline ipv4.method manual ipv4.addresses 10.0.2.1/24 ipv4.never-default yes
```

**macOS:** Ajustes → Red → adaptador Ethernet → *Configurar IPv4: manualmente* → IP `10.0.2.1`, máscara `255.255.255.0`, router **vacío**.

<a id="p1-a4"></a>

### A4 · Firewall: abrir los puertos y el ping · ~3 min

Windows bloquea por defecto lo que entra desde otros equipos. Sin esto, los otros portátiles **no podrán** hablar con vuestros contenedores. **🔐 PowerShell como administrador:**

```powershell
New-NetFirewallRule -DisplayName "UD2 pipeline" -Direction Inbound -Protocol TCP -LocalPort 9092,9093,1880 -Action Allow -Profile Any
```

**Qué hace:** Crea una regla de firewall. Desglose: `-Direction Inbound` = conexiones que **entran**; `-Protocol TCP`; `-LocalPort 9092,9093,1880` = los puertos que abrimos; `-Action Allow` = permitir; `-Profile Any` = en cualquier tipo de red. Los puertos: **9092** = Kafka (clientes y entre brokers), **9093** = el cuórum de controladores de Kafka, **1880** = Node-RED (solo se usa en el portátil 1, pero no estorba en los demás).

**Debe salir:** Un bloque de propiedades de la regla (`Name`, `DisplayName: UD2 pipeline`, `Enabled: True`, `Action: Allow`…).

**Si falla:** Si dice que la regla **ya existe**, no pasa nada (la creasteis antes). Si dice «acceso denegado», no es PowerShell de administrador.

```powershell
netsh advfirewall firewall add rule name="UD2 ICMP" protocol=icmpv4:8,any dir=in action=allow
```

**Qué hace:** Permite que los otros portátiles os hagan **ping**. Windows lo bloquea por defecto y sin ping no podréis comprobar la red.

**Debe salir:** `Aceptar.`

```powershell
Get-NetFirewallRule -DisplayName "UD2 pipeline","UD2 ICMP" | Select DisplayName,Enabled,Direction,Action
```

**Qué hace:** Comprueba que las dos reglas existen y están activas.

**Debe salir:** **Dos filas**, las dos con `Enabled: True`, `Direction: Inbound` y `Action: Allow`.

**Si falla:** Si falta alguna fila, repetid el comando de esa regla.

> ℹ️ Cuando arranquéis Kafka por primera vez, Docker Desktop o Windows pueden mostrar un **aviso de firewall**: pulsad **Permitir acceso** (marcad *Redes privadas*; no pasa nada por marcar también las públicas).

**Linux** (solo si usáis ufw): `sudo ufw allow from 10.0.2.0/24`

<a id="p1-a5"></a>

### A5 · Comprobar que Docker lee bien tus IPs · ~2 min

**Dentro de tu carpeta `portatil1`** (comprobadlo con `dir`):

```powershell
docker compose config | Select-String "ADVERTISED_LISTENERS|QUORUM_VOTERS|NODERED_URL|KAFKA_BOOTSTRAP"
```

**Qué hace:** `docker compose config` enseña el `docker-compose.yml` con las variables ya sustituidas (**no arranca nada**). El `|` pasa esa salida al comando siguiente, y `Select-String` se queda **solo con las líneas** que contienen esas palabras.

**Debe salir:** Estas líneas (en cualquier orden) **y ningún aviso `WARN`**:

```text
KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://10.0.2.1:9092
KAFKA_CONTROLLER_QUORUM_VOTERS: 1@10.0.2.1:9093,2@10.0.2.2:9093,3@10.0.2.3:9093
KAFKA_BOOTSTRAP: 10.0.2.1:9092,10.0.2.2:9092,10.0.2.3:9092
```

*(La línea `NODERED_URL` **no** sale aquí: este portátil no tiene productor.)*

**Si sale otra cosa:**

- Avisos `WARN … BROKER_1_HOST is not set`, o brokers en puertos `19092/29092/39092` → estáis en la carpeta **equivocada** (la de arriba, `evcharge-pipeline`) o hay otro `docker-compose.yml` que no es el nuestro. Entrad en `portatil1` y repetid.
- `10.0..2` o IPs vacías → Docker no lee el `.env`: no está junto al `docker-compose.yml` o falta `GRUPO=2` (volved a A2).
- La IP de `KAFKA_ADVERTISED_LISTENERS` **no** acaba en `.1` → estáis en la carpeta de otro portátil.

<a id="p1-a6"></a>

### A6 · Descargar y construir las imágenes · ~10 min (necesita Internet)

Hacedlo **ahora**, para no depender de la wifi del centro el día del switch. **Dentro de `portatil1`:**

```powershell
docker compose pull kafka-1
```

**Qué hace:** **Descarga** la imagen oficial `apache/kafka:4.3.1` (varios cientos de MB). Solo `kafka-1`, que es el servicio de este portátil.

**Debe salir:** Una barra de progreso y al final `Pulled` / `Download complete`.

**Si falla:** Si dice `manifest unknown` o `not found`, ese **tag no existe**: cambiad `apache/kafka:4.3.1` por otra `apache/kafka:4.x` en el `docker-compose.yml` **de los tres portátiles** (los tres brokers deben llevar la **misma** versión) y repetid.

```powershell
docker compose build nodered consumidor-1
```

**Qué hace:** **Construye** dos imágenes propias leyendo sus `Dockerfile`: `nodered` (instala el nodo `node-red-contrib-kafkajs`) y `consumidor-1` (instala `confluent-kafka` para Python). Tarda unos minutos.

**Debe salir:** Al final `Built` (o `naming to … done`) y ningún `ERROR`.

**Si falla:** `ERROR … npm` o `pip` sin conexión → no hay Internet: conectaos a la wifi y repetid.

```powershell
docker images
```

**Qué hace:** Lista las imágenes que tiene vuestro Docker. Comprobación de que todo se descargó y construyó.

**Debe salir:** Una fila `apache/kafka` con tag `4.3.1` y filas cuyo nombre empieza por `portatil1-` (`portatil1-consumidor-1`, `portatil1-nodered`).

<a id="p1-a7"></a>

### A7 · Probar el productor suelto · no es para este portátil

**Este paso es solo del portátil 2.** Aquí no hay nada que hacer: pasad al **A8**.

<a id="p1-a8"></a>

### A8 · Empezar la memoria · opcional

La memoria la monta **el portátil 1** (si lo cambiáis, que lo haga el que elijáis). Sin necesitar red, ya podéis rellenar en `MEMORIA_UD2.md`:

- la **portada** (nombre del grupo, integrantes);
- el **apartado 1** (tema y simulador; ya está redactado: solo hay que cambiar los `[RELLENAR]`);
- el **apartado 2** (tabla de reparto: sustituid `[RELLENAR: N]` por **2**);
- el **apartado 4** (explicación de las direcciones que anuncia cada broker).

Buscad `[RELLENAR` con `Ctrl+F` en VS Code.

### ✅ Checklist de la Parte A (portatil1)

- [ ] `docker --version`, `docker compose version` y `docker ps` funcionan.
- [ ] Estoy en `portatil1` y el `.env` tiene **`GRUPO=2`** y el `CLUSTER_ID` común.
- [ ] La IP **`10.0.2.1`** está guardada en el adaptador del cable, **sin** puerta de enlace.
- [ ] Las reglas de firewall `UD2 pipeline` y `UD2 ICMP` están activas.
- [ ] `docker compose config` muestra mis IPs `10.0.2.x` y **ningún** `WARN`.
- [ ] Imágenes descargadas y construidas (`docker images`).

<a id="p1-parte-b"></a>

## 🅱️ PARTE B · Con los tres portátiles conectados al switch

Ahora sí, los tres juntos, con los portátiles uno al lado del otro. **Seguid el orden**; cuando veáis un 🛑, **esperad** a los demás. Tened a mano el [mapa de la sesión](#cero) (apartado 0.8).

<a id="p1-b1"></a>

### B1 · Red: cable, red privada y pings · todos · ~5 min

> 👤 **Tu papel en este paso:** **igual que los otros dos.** Dejáis vuestro portátil conectado al switch y comprobáis que veis a los otros dos.

**1.** Enchufad el cable de red de vuestro portátil al **switch**. **Los tres al mismo switch.** Mirad que se enciende la lucecita del puerto.

**2.** **Windows:** marcad el cable como red **privada** (si no, Windows bloquea lo que entra). **🔐 PowerShell como administrador:**

```powershell
Set-NetConnectionProfile -InterfaceAlias "Ethernet" -NetworkCategory Private
```

**Qué hace:** Cambia el tipo de red del adaptador `Ethernet` de *Pública* a *Privada*. Windows trata las redes nuevas como públicas y **bloquea** las conexiones entrantes.

**Debe salir:** Nada (éxito silencioso).

**Si falla:** `No MSFT_NetConnectionProfile objects found` → el cable no está enchufado, o el adaptador no se llama `Ethernet` (usad el nombre que visteis en `Get-NetAdapter`).

```powershell
Get-NetConnectionProfile
```

**Qué hace:** Muestra el tipo de cada red conectada. Comprobación del comando anterior.

**Debe salir:** En el bloque cuyo `InterfaceAlias` es `Ethernet`: `NetworkCategory : Private`.

**3.** Comprobad que vuestra IP del cable está activa (PowerShell normal):

```powershell
ipconfig
```

**Qué hace:** Muestra la configuración de red de todos los adaptadores.

**Debe salir:** En el bloque **«Adaptador de Ethernet Ethernet»**: `Dirección IPv4: 10.0.2.1`, `Máscara: 255.255.255.0` y **sin puerta de enlace**. En el bloque **«Wi-Fi»**: una IP y una puerta de enlace (por ahí sale Internet).

**Si falla:** Si en Ethernet sale `169.254.x.x` → la IP manual no se aplicó: repetid el **A3**. Si el bloque Ethernet dice «medios desconectados» → el cable no hace contacto.

**4.** Probad que veis a los otros dos portátiles y que Internet sigue entrando por la wifi:

```powershell
ping 10.0.2.2
ping 10.0.2.3
ping 8.8.8.8
```

**Qué hace:** `ping` envía 4 paquetes de prueba a esa IP y mide si contesta. Los dos primeros son **los otros dos portátiles** (por el cable); `8.8.8.8` es un servidor de Google en Internet (por la wifi).

**Debe salir:** Para cada uno: 4 líneas «Respuesta desde 10.0.2.x: bytes=32 tiempo<1ms…» y al final «Paquetes: enviados = 4, recibidos = 4, perdidos = 0 (0% perdidos)».

**Si falla:** «Tiempo de espera agotado» o «Host de destino inaccesible» → mirad, por este orden: (a) cable y puerto del switch; (b) IP mal escrita en el A3 (`ipconfig` en el otro portátil); (c) firewall del **otro** portátil (A4: regla `UD2 ICMP`); (d) el cable del otro sigue como red «Pública».

**5. (Opcional)** Guardad vuestra configuración de red por si queréis justificar la tabla del apartado 2 de la memoria:

```powershell
ipconfig > ipconfig_portatil1.txt
```

**Qué hace:** Guarda la salida de `ipconfig` en un archivo de texto (`>` redirige la salida a un archivo en vez de a la pantalla).

**Debe salir:** Nada por pantalla; aparece el archivo `ipconfig_portatil1.txt` en la carpeta donde estéis.

> 🛑 **PUNTO DE SINCRONIZACIÓN.** Cuando **vuestros pings a los otros dos respondan en los tres portátiles**, decidlo en voz alta. **No sigáis al B2 hasta que los tres lo tengan.**

<a id="p1-b2"></a>

### B2 · Arrancar el clúster de Kafka · todos a la vez · ~10 min

> 👤 **Tu papel en este paso:** arrancas `kafka-1`, el broker de tu portátil.

Cada broker es **broker y controlador a la vez**. Los controladores necesitan **mayoría (2 de 3)** para ponerse de acuerdo y arrancar, así que **lanzad los tres casi a la vez** (contad en voz alta «3, 2, 1, ¡ya!»). Si hay unos segundos de diferencia no pasa nada: el primero espera a los otros.

**Estad dentro de `portatil1`** (carpeta con `docker-compose.yml`).

```powershell
docker compose up -d kafka-1
```

**Qué hace:** Crea y arranca **solo** el contenedor `kafka-1` (el broker de este portátil) en segundo plano.

**Debe salir:** `Container kafka-1 Started` (o `Created` y luego `Started`).

**Si falla:** `no configuration file provided` → no estáis dentro de `portatil1`. `port is already allocated` → otro programa usa el 9092 en este portátil.

**Esperad 30-60 segundos** y comprobad, **con los otros dos ya arrancados**:

```powershell
docker ps
```

**Qué hace:** Comprueba que `kafka-1` está en marcha.

**Debe salir:** Una fila con `NAMES: kafka-1` y `STATUS: Up …` (que no ponga `Restarting`).

```powershell
docker logs --tail 20 kafka-1
```

**Qué hace:** Enseña las últimas 20 líneas del «diario» del broker.

**Debe salir:** Entre las últimas líneas, algo como `Kafka Server started`.

**Si falla:** Si se repiten errores de conexión a `10.0.2.Y:9093`, **faltan los otros brokers** o hay un firewall en el 9093. Comprobad desde aquí con `Test-NetConnection 10.0.2.2 -Port 9093` (debe salir `TcpTestSucceeded : True`). Si no ayuda: mirad `CLUSTER_ID` (igual en los tres `.env`) y `GRUPO=2`.

```powershell
docker exec kafka-1 /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --status
```

**Qué hace:** Pregunta a Kafka por el estado del **cuórum de controladores** (los tres brokers que votan quién manda). Es el estado de KRaft.

**Debe salir:** Entre otras líneas: `LeaderId: N` (el **controlador activo**) y `CurrentVoters` con los **tres** nodos 1, 2 y 3 (según la versión sale como `[1,2,3]` o como una lista con `id: 1`, `id: 2`, `id: 3`).

**Si falla:** Si `CurrentVoters` tiene menos de 3, algún broker aún no se ha unido. **Apuntad el `LeaderId`**: lo necesitaréis para la pregunta 2 de la prueba del broker.

```powershell
docker exec kafka-1 /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092 | Select-String "10.0.2"
```

**Qué hace:** Pide a Kafka la lista de **brokers del clúster** y `Select-String` se queda solo con las líneas que contienen `10.0.2` (la dirección de cada uno).

**Debe salir:** **Tres** líneas, una por broker:

```text
10.0.2.1:9092 (id: 1 rack: null) -> (
10.0.2.2:9092 (id: 2 rack: null) -> (
10.0.2.3:9092 (id: 3 rack: null) -> (
```

**Si falla:** Si salen menos de 3, falta algún broker. Esperad un poco y repetid.

> 🛑 **PUNTO DE SINCRONIZACIÓN.** Cuando **los tres** veáis las **tres** líneas de brokers, avisad. El **portátil 1** dirá «clúster listo» y pasará al B3.

<a id="p1-b3"></a>

### B3 · Crear el topic · **CAPTURA 3** · ~5 min

> 👤 **Tu papel en este paso:** **creas el topic** (solo tú, una sola vez) y haces la captura 3.

```powershell
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic evcharge-lecturas --partitions 3 --replication-factor 3 --config min.insync.replicas=2
```

**Qué hace:** Crea el topic `evcharge-lecturas`: `--partitions 3` = tres particiones; `--replication-factor 3` = cada partición con **3 copias** (una en cada broker); `--config min.insync.replicas=2` = para confirmar una escritura hacen falta **al menos 2** copias al día.

**Debe salir:** `Created topic evcharge-lecturas.`

**Si falla:** `replication factor: 3 larger than available brokers` → falta algún broker vivo (volved al B2). `Topic ... already exists` → ya está creado: pasad al siguiente comando.

> 🛑 **PUNTO DE SINCRONIZACIÓN.** Decid en voz alta **«topic creado»**. Los otros dos lo comprobarán ahora.

```powershell
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic evcharge-lecturas
```

**Qué hace:** Describe el topic: cuántas particiones tiene y **quién es líder, quiénes tienen réplica y quiénes están en sincronía (ISR)** en cada una (ver columnas en el apartado 0.5).

**Debe salir:** Una línea de cabecera (con `PartitionCount: 3`, `ReplicationFactor: 3` y `min.insync.replicas=2`) y **tres filas** como estas (los números de líder cambiarán). Pueden salir columnas extra vacías (`Elr`, `LastKnownElr`): ignoradlas.

```text
Topic: evcharge-lecturas  PartitionCount: 3  ReplicationFactor: 3  Configs: min.insync.replicas=2,...
	Topic: evcharge-lecturas  Partition: 0  Leader: 2  Replicas: 2,3,1  Isr: 2,3,1
	Topic: evcharge-lecturas  Partition: 1  Leader: 3  Replicas: 3,1,2  Isr: 3,1,2
	Topic: evcharge-lecturas  Partition: 2  Leader: 1  Replicas: 1,2,3  Isr: 1,2,3
```

**Si falla:** `Topic ... does not exist` → el portátil 1 aún no lo ha creado. Si en `Isr` faltan brokers, esperad unos segundos y repetid.

> 📸 **CAPTURA 3** (`03_topic_antes.png`): esta descripción, con las 3 particiones, 3 réplicas y **los tres brokers en `Isr`**. Es el «antes» de la prueba del broker. **La repetiremos justo antes de tirarlo (B8) y nos quedaremos con esa.**

✍️ **Apuntad quién lidera cada partición:** P0 → kafka-__ · P1 → kafka-__ · P2 → kafka-__

<a id="p1-b4"></a>

### B4 · Node-RED: montar el flujo · **CAPTURA 2** · ~30 min

> 👤 **Tu papel en este paso:** **montas el flujo** que recibe los eventos del productor y los publica en Kafka con clave. Los otros dos esperan.

```powershell
docker compose up -d nodered
```

**Qué hace:** Arranca el contenedor `nodered` (Node-RED con el nodo de Kafka ya instalado) en segundo plano, accesible en el puerto 1880.

**Debe salir:** `Container nodered Started`.

```powershell
docker logs --tail 20 nodered
```

**Qué hace:** Últimas 20 líneas del «diario» de Node-RED.

**Debe salir:** Entre ellas `Started flows` y `Server now running at http://127.0.0.1:1880/`.

**Si falla:** Si el contenedor se reinicia en bucle (`docker ps` dice `Restarting`), el nodo de Kafka no pudo conectar: comprobad que los tres Kafka están arriba y esperad; `restart: unless-stopped` lo vuelve a levantar solo.

**Abrid el navegador en `http://localhost:1880`** (el editor de Node-RED). Comprobad que está el nodo de Kafka: menú **☰** (arriba a la derecha) → **Manage palette** → pestaña **Nodes** → tiene que aparecer **`node-red-contrib-kafkajs`**.

**Cómo se maneja el editor:** los nodos se **arrastran** desde la lista de la izquierda al lienzo (hay un buscador arriba: «Filter nodes»). **Doble clic** en un nodo para configurarlo (botón rojo **Done** para cerrar). Para **cablear**, arrastrad desde el puntito gris de la **derecha** de un nodo (su salida) hasta el puntito de la **izquierda** del siguiente (su entrada).

**Montad estos 5 nodos:**

**① `http in`** — Método **`POST`**, URL **`/evento`**. *(Es la «puerta» por la que el productor mete cada evento.)*

**② `function`** — Nombre: `Poner clave y topic`. En la pestaña **Setup** poned **Outputs: `2`** (dos salidas). En la pestaña **On Message** pegad:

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

*Qué hace:* coge el evento (`msg.payload`); si no trae `estacion_id`, contesta error 400; si lo trae, prepara **dos mensajes**: uno para Kafka (con el **topic**, la **clave = `estacion_id`** y el JSON como texto) por la **salida 1**, y una respuesta «202 ok» para el productor por la **salida 2**.

**③ `kafkajs-producer`** — Doble clic → junto a **Client** pulsad el **lápiz** para crear un cliente nuevo (`kafkajs-client`):
   - **Brokers:** `10.0.2.1:9092,10.0.2.2:9092,10.0.2.3:9092` (**los tres**, separados por comas, para que no dependa de uno solo).
   - **Client ID:** `nodered-evcharge`.
   - Pulsad **Add/Update** y volved al nodo. **Topic:** `evcharge-lecturas`. **Dejad vacíos** Key / Partition / Headers (la clave la lleva `msg.key`). Si hay desplegable de **Acks**, elegid **All** (-1); si no lo hay, el valor por defecto de KafkaJS ya es *all*.

**④ `http response`** — sin tocar nada (usa el `statusCode` que le manda la función).

**⑤ `debug`** (opcional pero útil para la captura 7) — sin tocar nada.

**Cableado:** `http in` → `function`; **salida 1** de `function` → `kafkajs-producer` **y** `debug`; **salida 2** de `function` → `http response`. Pulsad el botón rojo **Deploy** (arriba a la derecha).

✅ **Comprobación:** el nodo `kafkajs-producer` **no** tiene triángulo rojo y su estado dice algo como *connected* (puntito verde). Si se queda rojo o en «connecting», mirad que los **tres Kafka están arriba** y el firewall abierto. *(Los nombres exactos de los campos del nodo pueden variar un poco según la versión; lo importante es que el mensaje salga con `topic`, `key` y `payload`.)*

**Prueba a mano** (el productor aún no está). En PowerShell:

```powershell
Invoke-RestMethod -Method Post -Uri http://localhost:1880/evento -ContentType "application/json" -Body '{"estacion_id":"PRUEBA-01","seq":1}'
```

**Qué hace:** Hace de productor: envía **un evento de mentira** (`-Method Post`) a Node-RED, a la dirección `/evento`, avisando de que lo que lleva es JSON (`-ContentType`) y con el contenido de `-Body`.

**Debe salir:** `ok` con valor `True`.

**Si falla:** Error **404** → el `http in` no tiene URL `/evento` o falta **Deploy**. Error **500** → fallo en el nodo `function` (mirad la pestaña *debug* del editor).

Y comprobad que llegó a Kafka **con clave**:

```powershell
docker exec kafka-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic evcharge-lecturas --from-beginning --max-messages 1 --property print.key=true --property print.partition=true --property print.offset=true
```

**Qué hace:** Lee del topic **desde el principio** (`--from-beginning`) **un solo mensaje** (`--max-messages 1`) y lo imprime con su **clave**, **partición** y **offset**.

**Debe salir:** Algo como esto (el evento de prueba, con su clave delante del JSON):

```text
Partition:2	Offset:0	PRUEBA-01	{"estacion_id":"PRUEBA-01","seq":1}
```

**Si falla:** Si la clave sale como **`null`**, el flujo **no está poniendo la clave** y el criterio 1 vale 0: arreglad el nodo `function` antes de seguir. Si no sale nada y se queda esperando, cortad con `Ctrl+C` y repasad el flujo.

> 📸 **CAPTURA 2** (`02_nodered.png`): el **flujo completo** (los 5 nodos cableados, ya desplegado, **sin triángulos rojos**).

> 💾 **Exportad el flujo:** menú **☰ → Export → all flows → JSON → Download** y guardadlo como **`flujo_nodered.json`** (va en el zip). Si no descarga, copiad el JSON de la ventana y pegadlo en un archivo con ese nombre.

> ℹ️ El evento `PRUEBA-01` se queda en el topic. No pasa nada: los consumidores lo leerán como uno más.

> 🛑 **PUNTO DE SINCRONIZACIÓN.** Decid en voz alta **«Node-RED listo y probado»**. Los otros dos esperaban.

<a id="p1-b5"></a>

### B5 · Arrancar los consumidores · todos · ~10 min

> 👤 **Tu papel en este paso:** arrancas `consumidor-1`. Los tres usan **el mismo código** y **el mismo grupo** (`evcharge-group`); solo cambia la variable `NOMBRE`.

**Dentro de `portatil1`:**

```powershell
docker compose up -d consumidor-1
```

**Qué hace:** Crea y arranca el consumidor de este portátil en segundo plano.

**Debe salir:** `Container consumidor-1 Started`.

```powershell
docker logs -f consumidor-1
```

**Qué hace:** **Sigue en directo** el «diario» del consumidor (`-f`). Para salir, `Ctrl+C` (**no** para el contenedor).

**Debe salir:** Primero `arrancado. grupo=evcharge-group …` y después una línea **`>>> ASIGNADAS: [n]`** (n = la partición que Kafka os asigna). Al principio, mientras no están los tres, puede salir `[0, 1, 2]` y luego, al entrar los otros, `<<< REVOCADAS` seguido de otra `>>> ASIGNADAS`. **Es normal que haya un par de rebalanceos al arrancar.**

```text
[consumidor-1] arrancado. grupo=evcharge-group topic=evcharge-lecturas brokers=10.0.2.1:9092,10.0.2.2:9092,10.0.2.3:9092
[consumidor-1] >>> ASIGNADAS: [0]
```

**Si falla:** Si no sale `ASIGNADAS` o salen avisos de Kafka que no paran, el topic no existe aún o no ve a los brokers (`ping`, firewall). Comprobad el B3.

> 🛑 **PUNTO DE SINCRONIZACIÓN.** Esperad a que **los tres** tengáis una línea `>>> ASIGNADAS: [n]` con **una sola partición cada uno**. Cuando sea así, decid «consumidores listos».

<a id="p1-b6"></a>

### B6 · Mirar cómo entran los datos · ~5 min

> 👤 **Tu papel en este paso:** **miras**: el portátil 2 arranca el productor y tú ves cómo llegan los eventos a Node-RED y a tu consumidor.

Cuando el portátil 2 diga «productor arrancado»: en el editor de Node-RED abrid la pestaña **debug** (el icono del bichito, panel derecho): deben ir apareciendo **mensajes** continuamente (cada uno con `topic`, `key` y `payload`). El nodo `kafkajs-producer` debe seguir en verde.

Y en PowerShell, vuestro consumidor:

```powershell
docker logs -f consumidor-1
```

**Qué hace:** Sigue en directo vuestro consumidor. Sale con `Ctrl+C`.

**Debe salir:** Cada ~10 s una línea `RESUMEN`:

```text
[consumidor-1] RESUMEN total=118 alertas=3 huecos=0 por_particion={0: 118} estaciones=4
```

**Si falla:** Si pasa 1 minuto y `total=0` → este consumidor no recibe datos: ver la fila «Un consumidor no recibe nada» en [Si algo no va](#problemas).

*Cómo leer el `RESUMEN`:* `total` = eventos recibidos por este consumidor; `alertas` = anómalos detectados; `huecos` = saltos en el contador `seq` (**debe ser 0**); `por_particion` = de qué partición los recibe; `estaciones` = cuántas estaciones distintas ve (con 12 estaciones y 3 particiones, lo normal es 4).

> 🛑 **PUNTO DE SINCRONIZACIÓN.** Esperad a que **los tres consumidores** tengan `total` mayor que 0 y vayan subiendo. Cuando sea así, decid «datos fluyendo».

<a id="p1-b7"></a>

### B7 · Comprobar que el reparto funciona · **CAPTURAS 4 y 5** · ~10 min

> 👤 **Tu papel en este paso:** haces la **captura 4** y tu parte de la captura 5. Los tres podéis ejecutar los comandos, pero **solo el portátil 1 guarda la captura 4**.

**B7.1 · ¿Reciben datos las 3 particiones?**

```powershell
docker exec kafka-1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic evcharge-lecturas
```

**Qué hace:** Pregunta cuántos eventos lleva **cada partición** (su último *offset*).

**Debe salir:** **Tres líneas** (`evcharge-lecturas:0:…`, `:1:…`, `:2:…`), las tres con número **mayor que 0** y parecidos entre sí.

```text
evcharge-lecturas:0:1234
evcharge-lecturas:1:1198
evcharge-lecturas:2:1245
```

**Si falla:** **Si alguna partición está a 0**, el consumidor de esa partición no recibirá nada y el criterio 3 pierde puntos: cambiad los nombres de las estaciones en `productor.py` (por ejemplo `ESTACION-xx`), reconstruid y relanzad el productor en el portátil 2 (`docker compose build productor` y `docker compose up -d productor`) hasta que las 3 tengan datos. Avisadlo: habría que actualizar la memoria.

Con las claves `CARGA-01…12` y el hash de Kafka, lo esperable es **4 estaciones por partición**, algo así (puede salir distinto según el cliente que use Node-RED; vale igual si las 3 tienen datos):

| Partición | Estaciones |
|---|---|
| 0 | CARGA-04, 05, 06, 09 |
| 1 | CARGA-02, 03, 07, 11 |
| 2 | CARGA-01, 08, 10, 12 |

**B7.2 · ¿Qué consumidor lee qué partición?**

```powershell
docker exec kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group evcharge-group
```

**Qué hace:** Describe el **grupo de consumidores** `evcharge-group`: para cada partición, quién la lee y hasta dónde ha leído.

**Debe salir:** Una fila por partición, con un `CONSUMER-ID`, un `HOST` (la IP de cada portátil) y un **`CLIENT-ID` distinto** (`consumidor-1`, `consumidor-2`, `consumidor-3`):

```text
GROUP           TOPIC              PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  CONSUMER-ID   HOST        CLIENT-ID
evcharge-group  evcharge-lecturas  0          412             415             3    consumidor-2-…  /10.0.2.2  consumidor-2
evcharge-group  evcharge-lecturas  1          398             401             3    consumidor-3-…  /10.0.2.3  consumidor-3
evcharge-group  evcharge-lecturas  2          405             405             0    consumidor-1-…  /10.0.2.1  consumidor-1
```

**Si falla:** Si algún `CLIENT-ID` falta o hay filas sin consumidor (`-`), falta algún consumidor: volved al B5.

*Columnas:* `CURRENT-OFFSET` = hasta dónde ha leído el grupo; `LOG-END-OFFSET` = último evento de la partición; `LAG` = la diferencia (cuántos le faltan por leer; **cerca de 0 = al día**).

> 📸 **CAPTURA 4** (`04_consumidores_antes.png`): esta tabla, con las **3 particiones repartidas entre `consumidor-1`, `consumidor-2` y `consumidor-3`**.

✍️ **Apuntad:** partición 0 → consumidor-__ · partición 1 → consumidor-__ · partición 2 → consumidor-__

**B7.3 · El resultado del trabajo de vuestro consumidor** (guarda, cuenta y avisa). **Dentro de `portatil1`**, porque la carpeta `datos` cuelga de ahí:

```powershell
docker logs --tail 15 consumidor-1
```

**Qué hace:** Últimas 15 líneas del consumidor: los `RESUMEN` (cuenta) y los `ALERTA` (aviso de eventos raros).

**Debe salir:** Líneas `RESUMEN …` y alguna `ALERTA CARGA-05 (p1 o398): estacion en fallo` (o sobretemperatura, caída de tensión…).

```powershell
(Get-Content datos\consumidor-1.jsonl).Count
```

**Qué hace:** Cuenta las **líneas** del archivo donde este consumidor **guarda** cada evento (una línea = un evento).

**Debe salir:** Un número **mayor que 0** que va creciendo.

**Si falla:** `No se encuentra la ruta` → no estáis dentro de `portatil1` o aún no ha recibido nada.

```powershell
Get-Content datos\consumidor-1.jsonl -Tail 2
```

**Qué hace:** Enseña las **2 últimas líneas** guardadas: cada una es un evento con su partición y offset.

**Debe salir:** Dos líneas JSON con `particion`, `offset`, `clave`, `estacion_id`…

```powershell
Get-Content datos\consumidor-1-alertas.jsonl -Tail 3
```

**Qué hace:** Enseña las **3 últimas alertas** guardadas (solo los eventos anómalos, con el campo `motivos`).

**Debe salir:** Líneas JSON con `motivos`.

**Si falla:** Si el archivo está vacío, aún no ha llegado ninguna anomalía (son el ~4-5 % de las lecturas): esperad un minuto.

> 📸 **CAPTURA 5** (`05_resultado.png`): el resultado de **vuestro** consumidor: los `RESUMEN`/`ALERTA` del log y el número de líneas / las últimas líneas del archivo. **Cada portátil hace la suya** y se la pasa al portátil 1 (que puede montar las tres en una imagen).

<a id="p1-b8"></a>

### B8 · Prueba: se cae un broker · **CAPTURAS 6 y 7** · ~20 min

**El productor tiene que seguir corriendo todo el rato.** Se tira **`kafka-3`** (del portátil 3), siempre que lidere al menos una partición.

> 👤 **Tu papel en este paso:** compruebas el «antes», dices cuándo tirar el broker, y haces las **capturas 6 y 7** (Node-RED).

**B8.1 · El «antes» (CAPTURA 3 definitiva).**

```powershell
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic evcharge-lecturas
```

**Qué hace:** Describe el topic **justo antes** de tirar el broker.

**Debe salir:** Tres filas con los tres brokers en `Isr`. **Apuntad quién lidera cada partición.**

> 📸 **CAPTURA 3** (`03_topic_antes.png`): **quedaos con ESTA** (sustituye a la del B3).

**Elección del broker:** mirad la columna `Leader`. Si **`kafka-3` aparece como `Leader` en al menos una partición**, tirad `kafka-3` (así el cambio de líder se ve). Si no lidera ninguna, tirad `kafka-2` (que lo haga el portátil 2 con `docker stop kafka-2`); **no** tiréis `kafka-1`, que es el que usáis para los comandos.

**B8.2 · Quién es el controlador activo** (para la pregunta 2 de la memoria).

```powershell
docker exec kafka-1 /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --status
```

**Qué hace:** Estado del cuórum de controladores (ver B2).

**Debe salir:** `LeaderId: N`. **Apuntadlo.** Si coincide con el broker que vais a tirar, **también cambiará el controlador activo**: repetid este comando después.

> 🛑 **PUNTO DE SINCRONIZACIÓN.** Decid al portátil 3: **«adelante, tira `kafka-3`»**. Esperad a que conteste «parado».

**B8.3 · Después de la caída.** Esperad **15-30 segundos** y describid el topic desde **vuestro** broker (que sigue vivo):

```powershell
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic evcharge-lecturas
```

**Qué hace:** Describe otra vez el topic, ahora con un broker caído.

**Debe salir:** **`3` ha desaparecido de la columna `Isr`** en las tres particiones; las particiones que lideraba `kafka-3` tienen **otro `Leader`** (1 o 2); la columna `Replicas` **no cambia**.

> 📸 **CAPTURA 6** (`06_topic_despues.png`): esta descripción tras la caída.

```powershell
docker exec kafka-1 /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --status
```

**Qué hace:** Mismo estado del cuórum que en B8.2, ahora con un nodo caído.

**Debe salir:** Sigue habiendo `LeaderId` (mayoría 2 de 3 intacta). Comparad con el de antes.

**B8.4 · ¿Sigue el pipeline?** En el editor de Node-RED (`http://localhost:1880`): pestaña **debug** con mensajes **recientes** y nodo `kafkajs-producer` sin errores. Y en PowerShell:

```powershell
Get-Date
docker logs --tail 10 nodered
```

**Qué hace:** `Get-Date` imprime la **hora** (para que salga en la captura). Después, las últimas 10 líneas del «diario» de Node-RED (pueden mostrar un reintento si hubo un instante sin líder).

**Debe salir:** Sin errores que se repitan indefinidamente.

> 📸 **CAPTURA 7a** (`07_pipeline_despues.png`, parte Node-RED): editor con **debug lleno de mensajes recientes** y el nodo sin errores. Los otros dos mandan su trozo (**7b** productor, **7c** consumidor-3) y se monta **una sola imagen** con hora visible.

**B8.5 · ¿Se ha perdido algo? (vista rápida de vuestro consumidor).** La comprobación definitiva es en el B10; esto es el primer vistazo:

```powershell
docker logs consumidor-1 | Select-String "HUECO"
```

**Qué hace:** Busca en **todo** el «diario» del consumidor las líneas que contienen `HUECO` (el consumidor las escribe cuando falta un número en el contador `seq` de una estación).

**Debe salir:** **Nada** (no imprime ninguna línea) = este consumidor no ha visto huecos. Y en el `RESUMEN` más reciente, `huecos=0`.

**B8.6 · Recuperar.** Cuando el portátil 3 diga «`kafka-3` arrancado», esperad unos segundos y repetid el `--describe` de B8.3: `3` vuelve a estar en `Isr` en las tres particiones. *(Captura opcional, queda bien en la memoria.)* Es **normal** que el líder **no vuelva enseguida** a `kafka-3`: Kafka lo reequilibra solo cada pocos minutos.

> 🛑 **PUNTO DE SINCRONIZACIÓN.** **No sigáis al B9 hasta que `kafka-3` esté otra vez en el `Isr` de las tres particiones.**

<a id="p1-b9"></a>

### B9 · Prueba: se cae un consumidor · **CAPTURA 8** · ~10 min

Se tira **`consumidor-2`** (del portátil 2). **El productor sigue corriendo.**

> 👤 **Tu papel en este paso:** compruebas el «antes» y haces la **captura 8** («después»).

**B9.1 · El «antes».** Repetid la captura 4 **justo antes** de tirarlo (la de la memoria debe ser la última antes de la caída):

```powershell
docker exec kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group evcharge-group
```

**Qué hace:** Describe el reparto actual de particiones entre consumidores.

**Debe salir:** Las 3 particiones repartidas entre los 3 consumidores. **Apuntad qué partición lee `consumidor-2` y su `CURRENT-OFFSET`.**

> 📸 **CAPTURA 4** (`04_consumidores_antes.png`): **quedaos con ESTA** (sustituye a la del B7.2).

> 🛑 **PUNTO DE SINCRONIZACIÓN.** Decid al portátil 2: **«adelante, tira `consumidor-2`»**. Esperad a que conteste «parado».

**B9.2 · El «después».** Esperad **unos 15 segundos** y repetid:

```powershell
docker exec kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group evcharge-group
```

**Qué hace:** Describe otra vez el reparto, ahora con un consumidor menos.

**Debe salir:** Solo `consumidor-1` y `consumidor-3`, y **uno de ellos con 2 particiones**. Fijaos en el **`CURRENT-OFFSET` de la partición reasignada**: continúa **donde se quedó**, **no vuelve a 0** (pregunta 2).

**Si falla:** Si todavía sale `consumidor-2` o filas sin consumidor, esperad unos segundos más (el grupo está reequilibrándose).

> 📸 **CAPTURA 8** (`08_consumidores_despues.png`): las particiones asignadas a los **dos consumidores que quedan**.

```powershell
docker logs --tail 10 consumidor-1
```

**Qué hace:** Últimas líneas de vuestro consumidor: verás cómo Kafka le quita y le reasigna particiones.

**Debe salir:** Líneas `<<< REVOCADAS: […]` y `>>> ASIGNADAS: […]` (si le ha tocado la partición extra, con **dos** números).

> 🛑 **PUNTO DE SINCRONIZACIÓN.** Cuando hayáis hecho la captura 8, decid al portátil 2: **«ya podéis arrancar `consumidor-2`»**.

<a id="p1-b10"></a>

### B10 · Cierre: recoger ficheros y verificar · ~15 min

> 👤 **Tu papel en este paso:** **recoges** los ficheros de los otros dos, **verificas** que no se perdió nada, y reúnes todo para la memoria y el zip.

> 🛑 **PUNTO DE SINCRONIZACIÓN.** Esperad a que el portátil 2 diga **«productor parado»** y a que los tres hayáis recuperado `kafka-3` y `consumidor-2`. Dejad ~20 s para que los consumidores se pongan al día.

**B10.1 · Comprobar que están al día.**

```powershell
docker exec kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group evcharge-group
```

**Qué hace:** Describe el reparto otra vez. Con el productor parado, los consumidores terminan de leer lo pendiente.

**Debe salir:** `LAG` **0** (o casi) en las 3 particiones. Es la señal de que ya han leído todo.

**B10.2 · Juntar los ficheros.** Cada portátil tiene en su carpeta `datos` su archivo `consumidor-N.jsonl` (**no** el `-alertas`). El portátil 2 y el 3 os mandan el suyo (WhatsApp, Drive, pendrive…). En la carpeta **`evcharge-pipeline`** (la de arriba):

```powershell
mkdir datos_juntos
```

**Qué hace:** Crea una carpeta nueva `datos_juntos` donde reunir los tres archivos.

**Debe salir:** Una línea que confirma el directorio creado.

```powershell
Copy-Item portatil1\datos\consumidor-1.jsonl datos_juntos
```

**Qué hace:** Copia **vuestro** archivo a la carpeta común. **Los otros dos** (`consumidor-2.jsonl` y `consumidor-3.jsonl`) hay que dejarlos **a mano** dentro de `datos_juntos`.

**Debe salir:** Nada. Comprobad con `dir datos_juntos`: **tres** archivos `consumidor-1.jsonl`, `consumidor-2.jsonl`, `consumidor-3.jsonl`.

**B10.3 · Verificar si se ha perdido algún evento** (pregunta 3 de la prueba del broker). Hace falta Python (o que lo haga quien lo tenga):

```powershell
python herramientas\verificar.py datos_juntos | Tee-Object -FilePath verificacion.txt
```

**Qué hace:** Ejecuta el verificador sobre los tres archivos juntos. Comprueba, **por estación**, si falta algún número del contador `seq` (**hueco = evento perdido**) y cuántos eventos aparecen repetidos. `Tee-Object` lo muestra por pantalla **y** lo guarda en `verificacion.txt`.

**Debe salir:** Una primera línea con el resumen, una línea por estación y al final **`Eventos perdidos (huecos): 0`**:

```text
Lineas leidas: 5230 | eventos distintos: 5200 | duplicados por reproceso: 30
OK     CARGA-01: seq 1..437  recibidos=437  faltan=[]
...
Eventos perdidos (huecos): 0
```

**Si falla:** Si sale algún `FALTAN`, **no es un fallo de la guía**, es un resultado que hay que explicar con vuestras palabras: Node-RED responde «202» al productor **sin esperar** la confirmación de Kafka, así que un evento puede perderse si Kafka tarda en elegir líder más de lo que aguantan los reintentos de KafkaJS. Los **duplicados** son normales: tras tirar `consumidor-2`, los eventos aún no confirmados (el offset se guarda cada 5 s) se vuelven a leer (semántica «al menos una vez»).

**B10.4 · Reunir lo que va en la memoria y en el zip:**

- Las **8 capturas** con sus nombres (apartado 0.7) en `capturas/`. Las de los otros portátiles (1 de productor, 5 y 7 parciales) os las pasan.
- `flujo_nodered.json` (lo exportasteis en el B4).
- La salida de `verificacion.txt` (la línea `Eventos perdidos (huecos): …`).
- Lo que apuntasteis: quién lidera cada partición (antes/después), el `LeaderId` del controlador y cómo tirasteis cada cosa (`docker stop …`).

👉 Seguid en [Memoria y entrega](#entrega).

> ⚠️ **No hagáis `docker compose down` ni borréis nada hasta haber entregado**: si falta una captura, hay que poder repetirla.

[⬆️ Volver al menú](#menu)

---

<a id="portatil2"></a>

# 🖥️ PORTÁTIL 2 · `10.0.2.2` · El productor

[⬆️ Volver al menú](#menu)

**Contenedores de este portátil:** `kafka-2`, `productor`, `consumidor-2` · **Carpeta:** `portatil2`

Tienes el **productor** (el simulador de las 12 estaciones). Haces la captura 1. En la prueba del consumidor eres **el que tira `consumidor-2`**.

**Índice de esta sección:** Parte A → [A1](#p2-a1) · [A2](#p2-a2) · [A3](#p2-a3) · [A4](#p2-a4) · [A5](#p2-a5) · [A6](#p2-a6) · [A7](#p2-a7) · [A8](#p2-a8)

Parte B → [B1](#p2-b1) · [B2](#p2-b2) · [B3](#p2-b3) · [B4](#p2-b4) · [B5](#p2-b5) · [B6](#p2-b6) · [B7](#p2-b7) · [B8](#p2-b8) · [B9](#p2-b9) · [B10](#p2-b10)

<a id="p2-parte-a"></a>

## 🅰️ PARTE A · Antes de juntarnos (sin switch)

Cada uno, en su portátil, **por separado y cuanto antes**. Si lo dejáis hecho, el día del switch solo hay que arrancar. Todo esto necesita **Internet** (casa, datos del móvil, wifi del centro…) salvo que se diga lo contrario. **No hace falta cable ni switch.**

<a id="p2-a1"></a>

### A1 · Comprobar que Docker funciona · ~2 min

```powershell
docker --version
```

**Qué hace:** Pregunta a Docker qué versión tiene instalada. Sirve para comprobar que Docker **está instalado**.

**Debe salir:** Una línea como `Docker version 27.3.1, build abc123` (el número exacto da igual).

**Si falla:** `docker : El término 'docker' no se reconoce…` → no está instalado. Instalad **Docker Desktop** (Windows/macOS) o Docker Engine (Linux). Después **cerrad PowerShell y abridlo de nuevo**.

```powershell
docker compose version
```

**Qué hace:** Comprueba que está instalado **Compose**, la parte de Docker que lee el `docker-compose.yml`.

**Debe salir:** `Docker Compose version v2.x.x`.

**Si falla:** Si dice que `compose` no es un comando, vuestro Docker es muy antiguo: actualizad Docker Desktop.

```powershell
docker ps
```

**Qué hace:** Lista los contenedores en marcha. Aquí solo sirve para comprobar que el **motor** de Docker está encendido.

**Debe salir:** Una cabecera `CONTAINER ID   IMAGE   COMMAND   CREATED   STATUS   PORTS   NAMES`, aunque debajo no haya ninguna fila.

**Si falla:** `error during connect` o `Cannot connect to the Docker daemon` → abrid la aplicación **Docker Desktop** y esperad a que ponga *Engine running*. Repetid el comando.

<a id="p2-a2"></a>

### A2 · Entrar en tu carpeta y arreglar el `.env` · ~5 min

**Antes de nada:** copiad la carpeta `evcharge-pipeline` entera a vuestro portátil (pendrive, Drive…). Dentro hay tres carpetas: `portatil1`, `portatil2` y `portatil3`. **Tú solo trabajas en `portatil2`.**

**Dos formas de entrar en la carpeta** (basta una):

- *Con el truco del Explorador* (apartado 0.3): abres `portatil2` en el Explorador → barra de dirección → escribes `powershell` → Enter. Ya estás dentro y **no necesitas el `cd`**.
- *Con `cd`*, escribiendo la ruta de vuestro portátil (la de abajo es solo un ejemplo):

```powershell
cd C:\Users\TuUsuario\Desktop\evcharge-pipeline\portatil2
```

**Qué hace:** `cd` = *change directory*: entra en esa carpeta. **Cambiad la ruta** por la real donde habéis copiado `evcharge-pipeline`. Si ya estáis en `evcharge-pipeline` basta `cd portatil2`.

**Debe salir:** Nada (solo cambia la ruta que aparece al principio de la línea).

**Si falla:** `No se encuentra la ruta` → la ruta está mal escrita. Usad el truco del Explorador.

```powershell
dir
```

**Qué hace:** Lista los archivos y carpetas de donde estás. Sirve para comprobar que estás en la carpeta correcta.

**Debe salir:** En la columna `Name` tienen que salir: `docker-compose.yml`, `.env`, `consumidor` y `productor`.

**Si falla:** Si no salen, estás en otra carpeta (por ejemplo `evcharge-pipeline`, de arriba): entrad en `portatil2`. Si solo falta `.env`, probad `dir -Force`.

Ahora miramos el contenido del `.env`:

```powershell
Get-Content .env
```

**Qué hace:** Muestra el contenido del archivo `.env` (las variables que usa `docker-compose.yml`).

**Debe salir:** Dos líneas importantes (las que empiezan por `#` son comentarios):

```text
GRUPO=2
CLUSTER_ID=OXyyUlfvRPKzpc-_rFxqnw
```

**Si falla:** Si pone **`GRUPO=1`** (viene así de plantilla) → hay que cambiarlo: siguiente comando. Si ya pone `GRUPO=2`, **saltad el siguiente comando**.

```powershell
notepad .env
```

**Qué hace:** Abre el `.env` en el Bloc de notas. Cambiad **solo** `GRUPO=1` por `GRUPO=2`, **Archivo → Guardar**, cerrad. **No toquéis `CLUSTER_ID`.**

**Debe salir:** Se abre el Bloc de notas. Después, repetid `Get-Content .env` y comprobad que ya pone `GRUPO=2`.

**Si falla:** Si el Bloc de notas pregunta si crear un archivo nuevo, estáis en la carpeta equivocada (volved al comando `dir`).

<a id="p2-a3"></a>

### A3 · Poner la IP fija del cable (`10.0.2.2`) · ~5 min

La IP se guarda en el adaptador **aunque el cable no esté enchufado**. Solo hace falta que el adaptador exista (si usáis un adaptador USB-Ethernet, conectadlo al portátil, sin el cable al switch).

**Es la IP que hay que poner a vuestro portátil: `10.0.2.2`**, máscara `255.255.255.0` y **sin puerta de enlace** (así Internet sigue saliendo por la wifi).

**Windows.** Abrid **🔐 PowerShell como administrador** (apartado 0.3) y ejecutad:

```powershell
Get-NetAdapter
```

**Qué hace:** Lista los adaptadores de red del portátil, para averiguar **cómo se llama el del cable**.

**Debe salir:** Una tabla con las columnas `Name`, `InterfaceDescription`, `Status`… El del cable suele llamarse **`Ethernet`** (el de la wifi es `Wi-Fi`). Con el cable fuera pone `Status: Disconnected`: es normal.

**Si falla:** Si el del cable **no sale**, no hay adaptador (portátil sin puerto): enchufad el adaptador USB-Ethernet. Si se llama distinto (por ejemplo `Ethernet 2`), usad **ese nombre** en los comandos de abajo.

```powershell
netsh interface ip set address name="Ethernet" static 10.0.2.2 255.255.255.0
```

**Qué hace:** Asigna una **IP manual** al adaptador. Desglose: `name="Ethernet"` = el adaptador; `static` = manual (no automática); `10.0.2.2` = nuestra IP; `255.255.255.0` = la máscara. **No ponemos puerta de enlace a propósito.**

**Debe salir:** Normalmente **no imprime nada** (eso es éxito). Si sale «El objeto ya existe», tampoco es un error: esa IP ya estaba guardada.

**Si falla:** «La operación solicitada requiere elevación» → no abristeis PowerShell **como administrador**. «No se encuentra la interfaz» → el nombre del adaptador no es `Ethernet`: usad el de `Get-NetAdapter`.

```powershell
netsh interface ip delete dnsservers name="Ethernet" all
```

**Qué hace:** Borra los servidores DNS **de ese adaptador** (que solo sirve para el pipeline; el DNS de Internet lo da la wifi).

**Debe salir:** Nada, o «No hay ningún servidor DNS configurado», que es justo lo que queremos.

**Cómo comprobar que quedó guardada.** Con el cable desconectado Windows **no** la enseña en `ipconfig`, y eso **no** significa que no esté guardada. Mirad así:

1. Pulsad `Windows + R`, escribid `ncpa.cpl` y Enter (se abren las *Conexiones de red*).
2. Clic derecho en **Ethernet → Propiedades** → doble clic en **Protocolo de Internet versión 4 (TCP/IPv4)**.
3. Tiene que estar marcado **«Usar la siguiente dirección IP»** con **IP `10.0.2.2`**, **máscara `255.255.255.0`**, **puerta de enlace VACÍA** y **DNS vacíos** (si queda algún DNS de otra red, borradlo).

*(Esa misma ventana sirve para ponerla a mano si preferís la interfaz gráfica en vez de los comandos.)*

**Linux** (NetworkManager). Cambiad `enp3s0` por vuestra interfaz (la veis con `nmcli device`):

```bash
sudo nmcli con add type ethernet ifname enp3s0 con-name pipeline ipv4.method manual ipv4.addresses 10.0.2.2/24 ipv4.never-default yes
```

**macOS:** Ajustes → Red → adaptador Ethernet → *Configurar IPv4: manualmente* → IP `10.0.2.2`, máscara `255.255.255.0`, router **vacío**.

<a id="p2-a4"></a>

### A4 · Firewall: abrir los puertos y el ping · ~3 min

Windows bloquea por defecto lo que entra desde otros equipos. Sin esto, los otros portátiles **no podrán** hablar con vuestros contenedores. **🔐 PowerShell como administrador:**

```powershell
New-NetFirewallRule -DisplayName "UD2 pipeline" -Direction Inbound -Protocol TCP -LocalPort 9092,9093,1880 -Action Allow -Profile Any
```

**Qué hace:** Crea una regla de firewall. Desglose: `-Direction Inbound` = conexiones que **entran**; `-Protocol TCP`; `-LocalPort 9092,9093,1880` = los puertos que abrimos; `-Action Allow` = permitir; `-Profile Any` = en cualquier tipo de red. Los puertos: **9092** = Kafka (clientes y entre brokers), **9093** = el cuórum de controladores de Kafka, **1880** = Node-RED (solo se usa en el portátil 1, pero no estorba en los demás).

**Debe salir:** Un bloque de propiedades de la regla (`Name`, `DisplayName: UD2 pipeline`, `Enabled: True`, `Action: Allow`…).

**Si falla:** Si dice que la regla **ya existe**, no pasa nada (la creasteis antes). Si dice «acceso denegado», no es PowerShell de administrador.

```powershell
netsh advfirewall firewall add rule name="UD2 ICMP" protocol=icmpv4:8,any dir=in action=allow
```

**Qué hace:** Permite que los otros portátiles os hagan **ping**. Windows lo bloquea por defecto y sin ping no podréis comprobar la red.

**Debe salir:** `Aceptar.`

```powershell
Get-NetFirewallRule -DisplayName "UD2 pipeline","UD2 ICMP" | Select DisplayName,Enabled,Direction,Action
```

**Qué hace:** Comprueba que las dos reglas existen y están activas.

**Debe salir:** **Dos filas**, las dos con `Enabled: True`, `Direction: Inbound` y `Action: Allow`.

**Si falla:** Si falta alguna fila, repetid el comando de esa regla.

> ℹ️ Cuando arranquéis Kafka por primera vez, Docker Desktop o Windows pueden mostrar un **aviso de firewall**: pulsad **Permitir acceso** (marcad *Redes privadas*; no pasa nada por marcar también las públicas).

**Linux** (solo si usáis ufw): `sudo ufw allow from 10.0.2.0/24`

<a id="p2-a5"></a>

### A5 · Comprobar que Docker lee bien tus IPs · ~2 min

**Dentro de tu carpeta `portatil2`** (comprobadlo con `dir`):

```powershell
docker compose config | Select-String "ADVERTISED_LISTENERS|QUORUM_VOTERS|NODERED_URL|KAFKA_BOOTSTRAP"
```

**Qué hace:** `docker compose config` enseña el `docker-compose.yml` con las variables ya sustituidas (**no arranca nada**). El `|` pasa esa salida al comando siguiente, y `Select-String` se queda **solo con las líneas** que contienen esas palabras.

**Debe salir:** Estas líneas (en cualquier orden) **y ningún aviso `WARN`**:

```text
KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://10.0.2.2:9092
KAFKA_CONTROLLER_QUORUM_VOTERS: 1@10.0.2.1:9093,2@10.0.2.2:9093,3@10.0.2.3:9093
KAFKA_BOOTSTRAP: 10.0.2.1:9092,10.0.2.2:9092,10.0.2.3:9092
NODERED_URL: http://10.0.2.1:1880/evento
```

*(La línea `NODERED_URL` solo sale en el portátil 2, que es el que tiene el productor. Fijaos en que apunta a la IP del **portátil 1**, donde está Node-RED.)*

**Si sale otra cosa:**

- Avisos `WARN … BROKER_1_HOST is not set`, o brokers en puertos `19092/29092/39092` → estáis en la carpeta **equivocada** (la de arriba, `evcharge-pipeline`) o hay otro `docker-compose.yml` que no es el nuestro. Entrad en `portatil2` y repetid.
- `10.0..2` o IPs vacías → Docker no lee el `.env`: no está junto al `docker-compose.yml` o falta `GRUPO=2` (volved a A2).
- La IP de `KAFKA_ADVERTISED_LISTENERS` **no** acaba en `.2` → estáis en la carpeta de otro portátil.

<a id="p2-a6"></a>

### A6 · Descargar y construir las imágenes · ~10 min (necesita Internet)

Hacedlo **ahora**, para no depender de la wifi del centro el día del switch. **Dentro de `portatil2`:**

```powershell
docker compose pull kafka-2
```

**Qué hace:** **Descarga** la imagen oficial `apache/kafka:4.3.1` (varios cientos de MB). Solo `kafka-2`, que es el servicio de este portátil.

**Debe salir:** Una barra de progreso y al final `Pulled` / `Download complete`.

**Si falla:** Si dice `manifest unknown` o `not found`, ese **tag no existe**: cambiad `apache/kafka:4.3.1` por otra `apache/kafka:4.x` en el `docker-compose.yml` **de los tres portátiles** (los tres brokers deben llevar la **misma** versión) y repetid.

```powershell
docker compose build productor consumidor-2
```

**Qué hace:** **Construye** dos imágenes propias: `productor` (Python + `requests`) y `consumidor-2` (Python + `confluent-kafka`). Tarda unos minutos.

**Debe salir:** Al final `Built` (o `naming to … done`) y ningún `ERROR`.

**Si falla:** `ERROR … pip` sin conexión → no hay Internet: conectaos a la wifi y repetid.

```powershell
docker images
```

**Qué hace:** Lista las imágenes que tiene vuestro Docker. Comprobación de que todo se descargó y construyó.

**Debe salir:** Una fila `apache/kafka` con tag `4.3.1` y filas cuyo nombre empieza por `portatil2-` (`portatil2-consumidor-2`, `portatil2-productor`).

<a id="p2-a7"></a>

### A7 · Probar el productor suelto · ~5 min (opcional)

Comprueba que el simulador funciona **sin necesitar Node-RED ni Kafka**. Hace falta Python y Internet. Se hace desde la carpeta **`evcharge-pipeline`** (la de arriba), **no** desde `portatil2`.

> ⚠️ **Esto NO vale como captura 1.** La captura 1 tiene que ser con Node-RED de verdad (paso B6).

```powershell
python --version
```

**Qué hace:** Comprueba que Python está instalado.

**Debe salir:** `Python 3.x.x`.

**Si falla:** Si no lo tenéis, **saltaos este paso entero**: es opcional. El productor se probará directamente en el B6.

**Ventana 1** (PowerShell dentro de `evcharge-pipeline`):

```powershell
python herramientas\receptor_prueba.py
```

**Qué hace:** Arranca un **receptor falso** que acepta los envíos del productor (hace de Node-RED de mentira). **Dejad esta ventana abierta.**

**Debe salir:** `Receptor de prueba escuchando en http://localhost:8080/evento (Ctrl+C para parar)`.

**Ventana 2** (otra PowerShell, también dentro de `evcharge-pipeline`):

```powershell
pip install requests
```

**Qué hace:** Instala la librería `requests` que usa el productor para enviar por HTTP.

**Debe salir:** `Successfully installed requests…` (o «already satisfied» si ya estaba).

```powershell
$env:NODERED_URL = "http://localhost:8080/evento"
$env:INTERVALO_S = "1"
python portatil2\productor\productor.py
```

**Qué hace:** Las dos primeras líneas fijan **variables de entorno solo para esta ventana**: a dónde enviar (el receptor falso) y cada cuántos segundos (1). La tercera arranca el simulador.

**Debe salir:** Primero `[productor] enviando a http://localhost:8080/evento cada 1.0s (12 estaciones)` y, al cabo de unos segundos, líneas como:

```text
[productor] enviados=60 | CARGA-07 seq=5 cargando 62.4kW 41.3C
```

**Si falla:** `ModuleNotFoundError: requests` → falta el `pip install`. `ERROR enviando…` → la Ventana 1 no está abierta.

Paradlo todo con `Ctrl+C` en **las dos ventanas**. *(En Linux/macOS: `NODERED_URL=http://localhost:8080/evento INTERVALO_S=1 python3 portatil2/productor/productor.py`.)*

<a id="p2-a8"></a>

### A8 · Empezar la memoria · opcional

La memoria la monta el **portátil 1**. Vosotros no tenéis que hacer nada ahora. Si queréis adelantar: leed el apartado 1 de `MEMORIA_UD2.md` y avisad a vuestro compañero si veis algo que no cuadre con el simulador.

### ✅ Checklist de la Parte A (portatil2)

- [ ] `docker --version`, `docker compose version` y `docker ps` funcionan.
- [ ] Estoy en `portatil2` y el `.env` tiene **`GRUPO=2`** y el `CLUSTER_ID` común.
- [ ] La IP **`10.0.2.2`** está guardada en el adaptador del cable, **sin** puerta de enlace.
- [ ] Las reglas de firewall `UD2 pipeline` y `UD2 ICMP` están activas.
- [ ] `docker compose config` muestra mis IPs `10.0.2.x` y **ningún** `WARN`.
- [ ] Imágenes descargadas y construidas (`docker images`).

<a id="p2-parte-b"></a>

## 🅱️ PARTE B · Con los tres portátiles conectados al switch

Ahora sí, los tres juntos, con los portátiles uno al lado del otro. **Seguid el orden**; cuando veáis un 🛑, **esperad** a los demás. Tened a mano el [mapa de la sesión](#cero) (apartado 0.8).

<a id="p2-b1"></a>

### B1 · Red: cable, red privada y pings · todos · ~5 min

> 👤 **Tu papel en este paso:** **igual que los otros dos.** Dejáis vuestro portátil conectado al switch y comprobáis que veis a los otros dos.

**1.** Enchufad el cable de red de vuestro portátil al **switch**. **Los tres al mismo switch.** Mirad que se enciende la lucecita del puerto.

**2.** **Windows:** marcad el cable como red **privada** (si no, Windows bloquea lo que entra). **🔐 PowerShell como administrador:**

```powershell
Set-NetConnectionProfile -InterfaceAlias "Ethernet" -NetworkCategory Private
```

**Qué hace:** Cambia el tipo de red del adaptador `Ethernet` de *Pública* a *Privada*. Windows trata las redes nuevas como públicas y **bloquea** las conexiones entrantes.

**Debe salir:** Nada (éxito silencioso).

**Si falla:** `No MSFT_NetConnectionProfile objects found` → el cable no está enchufado, o el adaptador no se llama `Ethernet` (usad el nombre que visteis en `Get-NetAdapter`).

```powershell
Get-NetConnectionProfile
```

**Qué hace:** Muestra el tipo de cada red conectada. Comprobación del comando anterior.

**Debe salir:** En el bloque cuyo `InterfaceAlias` es `Ethernet`: `NetworkCategory : Private`.

**3.** Comprobad que vuestra IP del cable está activa (PowerShell normal):

```powershell
ipconfig
```

**Qué hace:** Muestra la configuración de red de todos los adaptadores.

**Debe salir:** En el bloque **«Adaptador de Ethernet Ethernet»**: `Dirección IPv4: 10.0.2.2`, `Máscara: 255.255.255.0` y **sin puerta de enlace**. En el bloque **«Wi-Fi»**: una IP y una puerta de enlace (por ahí sale Internet).

**Si falla:** Si en Ethernet sale `169.254.x.x` → la IP manual no se aplicó: repetid el **A3**. Si el bloque Ethernet dice «medios desconectados» → el cable no hace contacto.

**4.** Probad que veis a los otros dos portátiles y que Internet sigue entrando por la wifi:

```powershell
ping 10.0.2.1
ping 10.0.2.3
ping 8.8.8.8
```

**Qué hace:** `ping` envía 4 paquetes de prueba a esa IP y mide si contesta. Los dos primeros son **los otros dos portátiles** (por el cable); `8.8.8.8` es un servidor de Google en Internet (por la wifi).

**Debe salir:** Para cada uno: 4 líneas «Respuesta desde 10.0.2.x: bytes=32 tiempo<1ms…» y al final «Paquetes: enviados = 4, recibidos = 4, perdidos = 0 (0% perdidos)».

**Si falla:** «Tiempo de espera agotado» o «Host de destino inaccesible» → mirad, por este orden: (a) cable y puerto del switch; (b) IP mal escrita en el A3 (`ipconfig` en el otro portátil); (c) firewall del **otro** portátil (A4: regla `UD2 ICMP`); (d) el cable del otro sigue como red «Pública».

**5. (Opcional)** Guardad vuestra configuración de red por si queréis justificar la tabla del apartado 2 de la memoria:

```powershell
ipconfig > ipconfig_portatil2.txt
```

**Qué hace:** Guarda la salida de `ipconfig` en un archivo de texto (`>` redirige la salida a un archivo en vez de a la pantalla).

**Debe salir:** Nada por pantalla; aparece el archivo `ipconfig_portatil2.txt` en la carpeta donde estéis.

> 🛑 **PUNTO DE SINCRONIZACIÓN.** Cuando **vuestros pings a los otros dos respondan en los tres portátiles**, decidlo en voz alta. **No sigáis al B2 hasta que los tres lo tengan.**

<a id="p2-b2"></a>

### B2 · Arrancar el clúster de Kafka · todos a la vez · ~10 min

> 👤 **Tu papel en este paso:** arrancas `kafka-2`, el broker de tu portátil.

Cada broker es **broker y controlador a la vez**. Los controladores necesitan **mayoría (2 de 3)** para ponerse de acuerdo y arrancar, así que **lanzad los tres casi a la vez** (contad en voz alta «3, 2, 1, ¡ya!»). Si hay unos segundos de diferencia no pasa nada: el primero espera a los otros.

**Estad dentro de `portatil2`** (carpeta con `docker-compose.yml`).

```powershell
docker compose up -d kafka-2
```

**Qué hace:** Crea y arranca **solo** el contenedor `kafka-2` (el broker de este portátil) en segundo plano.

**Debe salir:** `Container kafka-2 Started` (o `Created` y luego `Started`).

**Si falla:** `no configuration file provided` → no estáis dentro de `portatil2`. `port is already allocated` → otro programa usa el 9092 en este portátil.

**Esperad 30-60 segundos** y comprobad, **con los otros dos ya arrancados**:

```powershell
docker ps
```

**Qué hace:** Comprueba que `kafka-2` está en marcha.

**Debe salir:** Una fila con `NAMES: kafka-2` y `STATUS: Up …` (que no ponga `Restarting`).

```powershell
docker logs --tail 20 kafka-2
```

**Qué hace:** Enseña las últimas 20 líneas del «diario» del broker.

**Debe salir:** Entre las últimas líneas, algo como `Kafka Server started`.

**Si falla:** Si se repiten errores de conexión a `10.0.2.Y:9093`, **faltan los otros brokers** o hay un firewall en el 9093. Comprobad desde aquí con `Test-NetConnection 10.0.2.1 -Port 9093` (debe salir `TcpTestSucceeded : True`). Si no ayuda: mirad `CLUSTER_ID` (igual en los tres `.env`) y `GRUPO=2`.

```powershell
docker exec kafka-2 /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --status
```

**Qué hace:** Pregunta a Kafka por el estado del **cuórum de controladores** (los tres brokers que votan quién manda). Es el estado de KRaft.

**Debe salir:** Entre otras líneas: `LeaderId: N` (el **controlador activo**) y `CurrentVoters` con los **tres** nodos 1, 2 y 3 (según la versión sale como `[1,2,3]` o como una lista con `id: 1`, `id: 2`, `id: 3`).

**Si falla:** Si `CurrentVoters` tiene menos de 3, algún broker aún no se ha unido. **Apuntad el `LeaderId`**: lo necesitaréis para la pregunta 2 de la prueba del broker.

```powershell
docker exec kafka-2 /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092 | Select-String "10.0.2"
```

**Qué hace:** Pide a Kafka la lista de **brokers del clúster** y `Select-String` se queda solo con las líneas que contienen `10.0.2` (la dirección de cada uno).

**Debe salir:** **Tres** líneas, una por broker:

```text
10.0.2.1:9092 (id: 1 rack: null) -> (
10.0.2.2:9092 (id: 2 rack: null) -> (
10.0.2.3:9092 (id: 3 rack: null) -> (
```

**Si falla:** Si salen menos de 3, falta algún broker. Esperad un poco y repetid.

> 🛑 **PUNTO DE SINCRONIZACIÓN.** Cuando **los tres** veáis las **tres** líneas de brokers, avisad. El **portátil 1** dirá «clúster listo» y pasará al B3.

<a id="p2-b3"></a>

### B3 · Comprobar el topic · ~2 min

> 👤 **Tu papel en este paso:** **no creas nada.** Esperas a que el portátil 1 diga «topic creado» y lo compruebas desde tu broker.

```powershell
docker exec kafka-2 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic evcharge-lecturas
```

**Qué hace:** Describe el topic: cuántas particiones tiene y **quién es líder, quiénes tienen réplica y quiénes están en sincronía (ISR)** en cada una (ver columnas en el apartado 0.5).

**Debe salir:** Una línea de cabecera (con `PartitionCount: 3`, `ReplicationFactor: 3` y `min.insync.replicas=2`) y **tres filas** como estas (los números de líder cambiarán). Pueden salir columnas extra vacías (`Elr`, `LastKnownElr`): ignoradlas.

```text
Topic: evcharge-lecturas  PartitionCount: 3  ReplicationFactor: 3  Configs: min.insync.replicas=2,...
	Topic: evcharge-lecturas  Partition: 0  Leader: 2  Replicas: 2,3,1  Isr: 2,3,1
	Topic: evcharge-lecturas  Partition: 1  Leader: 3  Replicas: 3,1,2  Isr: 3,1,2
	Topic: evcharge-lecturas  Partition: 2  Leader: 1  Replicas: 1,2,3  Isr: 1,2,3
```

**Si falla:** `Topic ... does not exist` → el portátil 1 aún no lo ha creado. Si en `Isr` faltan brokers, esperad unos segundos y repetid.

> ✍️ Mirad quién lidera cada partición (`Leader`): lo necesitaréis en el B8. **Solo la captura 3 la hace el portátil 1**, vosotros solo comprobáis.

<a id="p2-b4"></a>

### B4 · Node-RED: esperar y comprobar el puerto · ~5 min

> 👤 **Tu papel en este paso:** **esperas** a que el portátil 1 monte Node-RED y compruebas que tu portátil lo ve (el productor hablará con él).

**No hay nada que montar aquí.** Cuando el portátil 1 diga **«Node-RED listo y probado»**, ejecutad:

```powershell
Test-NetConnection 10.0.2.1 -Port 1880
```

**Qué hace:** Intenta abrir una conexión al **puerto 1880 del portátil 1** (donde está Node-RED) y dice si lo consigue.

**Debe salir:** `TcpTestSucceeded : True`.

**Si falla:** `False` → firewall del portátil 1 (regla `UD2 pipeline`, A4), cable, o Node-RED no está desplegado.

<a id="p2-b5"></a>

### B5 · Arrancar los consumidores · todos · ~10 min

> 👤 **Tu papel en este paso:** arrancas `consumidor-2`. Los tres usan **el mismo código** y **el mismo grupo** (`evcharge-group`); solo cambia la variable `NOMBRE`.

**Dentro de `portatil2`:**

```powershell
docker compose up -d consumidor-2
```

**Qué hace:** Crea y arranca el consumidor de este portátil en segundo plano.

**Debe salir:** `Container consumidor-2 Started`.

```powershell
docker logs -f consumidor-2
```

**Qué hace:** **Sigue en directo** el «diario» del consumidor (`-f`). Para salir, `Ctrl+C` (**no** para el contenedor).

**Debe salir:** Primero `arrancado. grupo=evcharge-group …` y después una línea **`>>> ASIGNADAS: [n]`** (n = la partición que Kafka os asigna). Al principio, mientras no están los tres, puede salir `[0, 1, 2]` y luego, al entrar los otros, `<<< REVOCADAS` seguido de otra `>>> ASIGNADAS`. **Es normal que haya un par de rebalanceos al arrancar.**

```text
[consumidor-2] arrancado. grupo=evcharge-group topic=evcharge-lecturas brokers=10.0.2.1:9092,10.0.2.2:9092,10.0.2.3:9092
[consumidor-2] >>> ASIGNADAS: [0]
```

**Si falla:** Si no sale `ASIGNADAS` o salen avisos de Kafka que no paran, el topic no existe aún o no ve a los brokers (`ping`, firewall). Comprobad el B3.

> 🛑 **PUNTO DE SINCRONIZACIÓN.** Esperad a que **los tres** tengáis una línea `>>> ASIGNADAS: [n]` con **una sola partición cada uno**. Cuando sea así, decid «consumidores listos».

<a id="p2-b6"></a>

### B6 · Arrancar el productor · **CAPTURA 1** · ~5 min

> 👤 **Tu papel en este paso:** **arrancas el productor** (el simulador de las 12 estaciones). Ahora empiezan a fluir los datos.

**Dentro de `portatil2`:**

```powershell
docker compose up -d productor
```

**Qué hace:** Arranca el simulador en segundo plano. Envía cada 2 s una lectura de cada estación a Node-RED (`http://10.0.2.1:1880/evento`).

**Debe salir:** `Container productor Started`.

```powershell
docker logs -f productor
```

**Qué hace:** Sigue en directo lo que escribe el productor. Para salir, `Ctrl+C` (no lo para).

**Debe salir:** Primero `[productor] enviando a http://10.0.2.1:1880/evento cada 2.0s (12 estaciones)` y, **a partir de ~10 s** (solo imprime cada 5 lecturas por estación), líneas como:

```text
[productor] enviados=60 | CARGA-07 seq=5 cargando 62.4kW 41.3C
[productor] enviados=120 | CARGA-02 seq=10 libre 0.0kW 28.1C
```

**Si falla:** `ERROR enviando…` → no llega a Node-RED. Probad `Test-NetConnection 10.0.2.1 -Port 1880` (debe ser `True`) y mirad que Node-RED está **desplegado** (Deploy).

> 📸 **CAPTURA 1** (`01_productor.png`): el log del productor funcionando, con **varias líneas de envío**. Si sale alguna con **`fallo`**, mejor: se ve un evento anómalo.

> ⚠️ **Dejad el productor corriendo hasta el final de las pruebas. No lo reiniciéis** (el contador `seq` volvería a 1 y la verificación final se liaría).

*Cómo leer el `RESUMEN`:* `total` = eventos recibidos por este consumidor; `alertas` = anómalos detectados; `huecos` = saltos en el contador `seq` (**debe ser 0**); `por_particion` = de qué partición los recibe; `estaciones` = cuántas estaciones distintas ve (con 12 estaciones y 3 particiones, lo normal es 4).

> 🛑 **PUNTO DE SINCRONIZACIÓN.** Esperad a que **los tres consumidores** tengan `total` mayor que 0 y vayan subiendo. Cuando sea así, decid «datos fluyendo».

<a id="p2-b7"></a>

### B7 · Comprobar que el reparto funciona · **CAPTURAS 4 y 5** · ~10 min

> 👤 **Tu papel en este paso:** miras lo mismo y haces **tu parte de la captura 5**. Los tres podéis ejecutar los comandos, pero **solo el portátil 1 guarda la captura 4**.

**B7.1 · ¿Reciben datos las 3 particiones?**

```powershell
docker exec kafka-2 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic evcharge-lecturas
```

**Qué hace:** Pregunta cuántos eventos lleva **cada partición** (su último *offset*).

**Debe salir:** **Tres líneas** (`evcharge-lecturas:0:…`, `:1:…`, `:2:…`), las tres con número **mayor que 0** y parecidos entre sí.

```text
evcharge-lecturas:0:1234
evcharge-lecturas:1:1198
evcharge-lecturas:2:1245
```

**Si falla:** **Si alguna partición está a 0**, el consumidor de esa partición no recibirá nada y el criterio 3 pierde puntos: cambiad los nombres de las estaciones en `productor.py` (por ejemplo `ESTACION-xx`), reconstruid y relanzad el productor en el portátil 2 (`docker compose build productor` y `docker compose up -d productor`) hasta que las 3 tengan datos. Avisadlo: habría que actualizar la memoria.

Con las claves `CARGA-01…12` y el hash de Kafka, lo esperable es **4 estaciones por partición**, algo así (puede salir distinto según el cliente que use Node-RED; vale igual si las 3 tienen datos):

| Partición | Estaciones |
|---|---|
| 0 | CARGA-04, 05, 06, 09 |
| 1 | CARGA-02, 03, 07, 11 |
| 2 | CARGA-01, 08, 10, 12 |

**B7.2 · ¿Qué consumidor lee qué partición?**

```powershell
docker exec kafka-2 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group evcharge-group
```

**Qué hace:** Describe el **grupo de consumidores** `evcharge-group`: para cada partición, quién la lee y hasta dónde ha leído.

**Debe salir:** Una fila por partición, con un `CONSUMER-ID`, un `HOST` (la IP de cada portátil) y un **`CLIENT-ID` distinto** (`consumidor-1`, `consumidor-2`, `consumidor-3`):

```text
GROUP           TOPIC              PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  CONSUMER-ID   HOST        CLIENT-ID
evcharge-group  evcharge-lecturas  0          412             415             3    consumidor-2-…  /10.0.2.2  consumidor-2
evcharge-group  evcharge-lecturas  1          398             401             3    consumidor-3-…  /10.0.2.3  consumidor-3
evcharge-group  evcharge-lecturas  2          405             405             0    consumidor-1-…  /10.0.2.1  consumidor-1
```

**Si falla:** Si algún `CLIENT-ID` falta o hay filas sin consumidor (`-`), falta algún consumidor: volved al B5.

*Columnas:* `CURRENT-OFFSET` = hasta dónde ha leído el grupo; `LOG-END-OFFSET` = último evento de la partición; `LAG` = la diferencia (cuántos le faltan por leer; **cerca de 0 = al día**).

> ✍️ Apuntad qué partición lee **vuestro** consumidor (`consumidor-2`). **La captura 4 la hace el portátil 1.**

**B7.3 · El resultado del trabajo de vuestro consumidor** (guarda, cuenta y avisa). **Dentro de `portatil2`**, porque la carpeta `datos` cuelga de ahí:

```powershell
docker logs --tail 15 consumidor-2
```

**Qué hace:** Últimas 15 líneas del consumidor: los `RESUMEN` (cuenta) y los `ALERTA` (aviso de eventos raros).

**Debe salir:** Líneas `RESUMEN …` y alguna `ALERTA CARGA-05 (p1 o398): estacion en fallo` (o sobretemperatura, caída de tensión…).

```powershell
(Get-Content datos\consumidor-2.jsonl).Count
```

**Qué hace:** Cuenta las **líneas** del archivo donde este consumidor **guarda** cada evento (una línea = un evento).

**Debe salir:** Un número **mayor que 0** que va creciendo.

**Si falla:** `No se encuentra la ruta` → no estáis dentro de `portatil2` o aún no ha recibido nada.

```powershell
Get-Content datos\consumidor-2.jsonl -Tail 2
```

**Qué hace:** Enseña las **2 últimas líneas** guardadas: cada una es un evento con su partición y offset.

**Debe salir:** Dos líneas JSON con `particion`, `offset`, `clave`, `estacion_id`…

```powershell
Get-Content datos\consumidor-2-alertas.jsonl -Tail 3
```

**Qué hace:** Enseña las **3 últimas alertas** guardadas (solo los eventos anómalos, con el campo `motivos`).

**Debe salir:** Líneas JSON con `motivos`.

**Si falla:** Si el archivo está vacío, aún no ha llegado ninguna anomalía (son el ~4-5 % de las lecturas): esperad un minuto.

> 📸 **CAPTURA 5** (`05_resultado.png`): el resultado de **vuestro** consumidor: los `RESUMEN`/`ALERTA` del log y el número de líneas / las últimas líneas del archivo. **Cada portátil hace la suya** y se la pasa al portátil 1 (que puede montar las tres en una imagen).

<a id="p2-b8"></a>

### B8 · Prueba: se cae un broker · **CAPTURAS 6 y 7** · ~20 min

**El productor tiene que seguir corriendo todo el rato.** Se tira **`kafka-3`** (del portátil 3), siempre que lidere al menos una partición.

> 👤 **Tu papel en este paso:** esperas a que el portátil 3 tire `kafka-3` y haces la **captura 7** del productor.

Mientras el portátil 1 comprueba el «antes» y el portátil 3 tira el broker, **no hagáis nada**. Cuando el portátil 3 diga «`kafka-3` parado», esperad **20-30 s** y:

```powershell
Get-Date
docker logs --tail 15 productor
```

**Qué hace:** `Get-Date` imprime la hora (para la captura). Después, las últimas 15 líneas del productor.

**Debe salir:** Líneas `enviados=…` con el número **creciendo** después de la hora de la caída. Puede salir algún `ERROR enviando… Reintento en 2 s` justo al caer el broker (mientras se elige líder); es lo normal si **luego sigue enviando sin errores**.

> 📸 **CAPTURA 7b** (`07_pipeline_despues.png`, parte productor): el log con envíos posteriores a la caída y la hora visible. Mandadla al portátil 1.

**¿Se ha perdido algo? (vista rápida):**

```powershell
docker logs consumidor-2 | Select-String "HUECO"
```

**Qué hace:** Busca en todo el «diario» de vuestro consumidor las líneas con `HUECO` (saltos en el contador `seq`).

**Debe salir:** **Nada** = ningún hueco visto por este consumidor. La comprobación definitiva es en el B10.

> 🛑 **PUNTO DE SINCRONIZACIÓN.** Esperad a que el portátil 1 diga que `kafka-3` ha **recuperado el `Isr`**. Hasta entonces, **no sigáis al B9**.

<a id="p2-b9"></a>

### B9 · Prueba: se cae un consumidor · **CAPTURA 8** · ~10 min

Se tira **`consumidor-2`** (del portátil 2). **El productor sigue corriendo.**

> 👤 **Tu papel en este paso:** **TIRAS `consumidor-2`** cuando el portátil 1 te lo diga, y lo recuperas cuando haya hecho la captura 8.

> 🛑 **PUNTO DE SINCRONIZACIÓN.** **Esperad** a que el portátil 1 diga **«adelante»** (tiene que hacer antes la captura 4 definitiva).

```powershell
docker stop consumidor-2
```

**Qué hace:** **Para** el contenedor `consumidor-2`. El consumidor recibe la señal de parada, **se despide del grupo** y Kafka reasigna **al instante** su partición a los que quedan.

**Debe salir:** `consumidor-2`.

**Alternativa:** Para simular un fallo brusco: `docker stop -t 0 consumidor-2`. Kafka tardaría unos **10 s** (`session.timeout.ms`) en darse cuenta. Decid cuál usasteis y apuntadlo para la memoria.

Decid en voz alta **«parado»**.

```powershell
docker ps
```

**Qué hace:** Comprobación: `consumidor-2` ya **no** está en marcha.

**Debe salir:** `consumidor-2` **no** aparece (`kafka-2` y `productor` sí).

> 🛑 **PUNTO DE SINCRONIZACIÓN.** **Esperad** a que el portátil 1 haga la captura 8 y diga **«ya podéis arrancar `consumidor-2`»**.

```powershell
docker start consumidor-2
```

**Qué hace:** Vuelve a arrancar `consumidor-2`. Entra otra vez al grupo y Kafka **reequilibra** de nuevo (otro `REVOCADAS/ASIGNADAS` en los logs). Es normal.

**Debe salir:** `consumidor-2`.

<a id="p2-b10"></a>

### B10 · Cierre: recoger ficheros y verificar · ~15 min

> 👤 **Tu papel en este paso:** **paras el productor** y mandas tu archivo `consumidor-2.jsonl` al portátil 1.

> 🛑 **PUNTO DE SINCRONIZACIÓN.** Cuando hayáis terminado el B9 (con `consumidor-2` ya **arrancado otra vez**), decid al portátil 1: **«paro el productor»**.

```powershell
docker stop productor
```

**Qué hace:** **Para** el simulador (ya no entran más eventos). Los consumidores terminan de leer lo pendiente en unos segundos.

**Debe salir:** `productor`.

Decid **«productor parado»**. Esperad ~20 s y, **dentro de `portatil2`**:

```powershell
dir datos
```

**Qué hace:** Lista la carpeta `datos`, donde `consumidor-2` guarda lo que recibe.

**Debe salir:** Dos archivos: `consumidor-2.jsonl` y `consumidor-2-alertas.jsonl`.

**Mandad al portátil 1 SOLO `datos\consumidor-2.jsonl`** (no el de alertas) por WhatsApp, Drive o pendrive.

Después, mandad también vuestra **captura 1** (productor), **5** (parte de consumidor-2) y **7b** (productor tras la caída), con sus nombres de archivo.

👉 Cuando el portátil 1 tenga todo, seguid en [Memoria y entrega](#entrega).

> ⚠️ **No hagáis `docker compose down` ni borréis nada hasta haber entregado**: si falta una captura, hay que poder repetirla.

[⬆️ Volver al menú](#menu)

---

<a id="portatil3"></a>

# 🖥️ PORTÁTIL 3 · `10.0.2.3` · El broker que se cae

[⬆️ Volver al menú](#menu)

**Contenedores de este portátil:** `kafka-3`, `consumidor-3` · **Carpeta:** `portatil3`

Es el portátil con **menos montaje**. En la prueba del broker eres **el que tira `kafka-3`**. Haces tu parte de las capturas 5 y 7.

**Índice de esta sección:** Parte A → [A1](#p3-a1) · [A2](#p3-a2) · [A3](#p3-a3) · [A4](#p3-a4) · [A5](#p3-a5) · [A6](#p3-a6) · [A7](#p3-a7) · [A8](#p3-a8)

Parte B → [B1](#p3-b1) · [B2](#p3-b2) · [B3](#p3-b3) · [B4](#p3-b4) · [B5](#p3-b5) · [B6](#p3-b6) · [B7](#p3-b7) · [B8](#p3-b8) · [B9](#p3-b9) · [B10](#p3-b10)

<a id="p3-parte-a"></a>

## 🅰️ PARTE A · Antes de juntarnos (sin switch)

Cada uno, en su portátil, **por separado y cuanto antes**. Si lo dejáis hecho, el día del switch solo hay que arrancar. Todo esto necesita **Internet** (casa, datos del móvil, wifi del centro…) salvo que se diga lo contrario. **No hace falta cable ni switch.**

<a id="p3-a1"></a>

### A1 · Comprobar que Docker funciona · ~2 min

```powershell
docker --version
```

**Qué hace:** Pregunta a Docker qué versión tiene instalada. Sirve para comprobar que Docker **está instalado**.

**Debe salir:** Una línea como `Docker version 27.3.1, build abc123` (el número exacto da igual).

**Si falla:** `docker : El término 'docker' no se reconoce…` → no está instalado. Instalad **Docker Desktop** (Windows/macOS) o Docker Engine (Linux). Después **cerrad PowerShell y abridlo de nuevo**.

```powershell
docker compose version
```

**Qué hace:** Comprueba que está instalado **Compose**, la parte de Docker que lee el `docker-compose.yml`.

**Debe salir:** `Docker Compose version v2.x.x`.

**Si falla:** Si dice que `compose` no es un comando, vuestro Docker es muy antiguo: actualizad Docker Desktop.

```powershell
docker ps
```

**Qué hace:** Lista los contenedores en marcha. Aquí solo sirve para comprobar que el **motor** de Docker está encendido.

**Debe salir:** Una cabecera `CONTAINER ID   IMAGE   COMMAND   CREATED   STATUS   PORTS   NAMES`, aunque debajo no haya ninguna fila.

**Si falla:** `error during connect` o `Cannot connect to the Docker daemon` → abrid la aplicación **Docker Desktop** y esperad a que ponga *Engine running*. Repetid el comando.

<a id="p3-a2"></a>

### A2 · Entrar en tu carpeta y arreglar el `.env` · ~5 min

**Antes de nada:** copiad la carpeta `evcharge-pipeline` entera a vuestro portátil (pendrive, Drive…). Dentro hay tres carpetas: `portatil1`, `portatil2` y `portatil3`. **Tú solo trabajas en `portatil3`.**

**Dos formas de entrar en la carpeta** (basta una):

- *Con el truco del Explorador* (apartado 0.3): abres `portatil3` en el Explorador → barra de dirección → escribes `powershell` → Enter. Ya estás dentro y **no necesitas el `cd`**.
- *Con `cd`*, escribiendo la ruta de vuestro portátil (la de abajo es solo un ejemplo):

```powershell
cd C:\Users\TuUsuario\Desktop\evcharge-pipeline\portatil3
```

**Qué hace:** `cd` = *change directory*: entra en esa carpeta. **Cambiad la ruta** por la real donde habéis copiado `evcharge-pipeline`. Si ya estáis en `evcharge-pipeline` basta `cd portatil3`.

**Debe salir:** Nada (solo cambia la ruta que aparece al principio de la línea).

**Si falla:** `No se encuentra la ruta` → la ruta está mal escrita. Usad el truco del Explorador.

```powershell
dir
```

**Qué hace:** Lista los archivos y carpetas de donde estás. Sirve para comprobar que estás en la carpeta correcta.

**Debe salir:** En la columna `Name` tienen que salir: `docker-compose.yml`, `.env`, `consumidor`.

**Si falla:** Si no salen, estás en otra carpeta (por ejemplo `evcharge-pipeline`, de arriba): entrad en `portatil3`. Si solo falta `.env`, probad `dir -Force`.

Ahora miramos el contenido del `.env`:

```powershell
Get-Content .env
```

**Qué hace:** Muestra el contenido del archivo `.env` (las variables que usa `docker-compose.yml`).

**Debe salir:** Dos líneas importantes (las que empiezan por `#` son comentarios):

```text
GRUPO=2
CLUSTER_ID=OXyyUlfvRPKzpc-_rFxqnw
```

**Si falla:** Si pone **`GRUPO=1`** (viene así de plantilla) → hay que cambiarlo: siguiente comando. Si ya pone `GRUPO=2`, **saltad el siguiente comando**.

```powershell
notepad .env
```

**Qué hace:** Abre el `.env` en el Bloc de notas. Cambiad **solo** `GRUPO=1` por `GRUPO=2`, **Archivo → Guardar**, cerrad. **No toquéis `CLUSTER_ID`.**

**Debe salir:** Se abre el Bloc de notas. Después, repetid `Get-Content .env` y comprobad que ya pone `GRUPO=2`.

**Si falla:** Si el Bloc de notas pregunta si crear un archivo nuevo, estáis en la carpeta equivocada (volved al comando `dir`).

<a id="p3-a3"></a>

### A3 · Poner la IP fija del cable (`10.0.2.3`) · ~5 min

La IP se guarda en el adaptador **aunque el cable no esté enchufado**. Solo hace falta que el adaptador exista (si usáis un adaptador USB-Ethernet, conectadlo al portátil, sin el cable al switch).

**Es la IP que hay que poner a vuestro portátil: `10.0.2.3`**, máscara `255.255.255.0` y **sin puerta de enlace** (así Internet sigue saliendo por la wifi).

**Windows.** Abrid **🔐 PowerShell como administrador** (apartado 0.3) y ejecutad:

```powershell
Get-NetAdapter
```

**Qué hace:** Lista los adaptadores de red del portátil, para averiguar **cómo se llama el del cable**.

**Debe salir:** Una tabla con las columnas `Name`, `InterfaceDescription`, `Status`… El del cable suele llamarse **`Ethernet`** (el de la wifi es `Wi-Fi`). Con el cable fuera pone `Status: Disconnected`: es normal.

**Si falla:** Si el del cable **no sale**, no hay adaptador (portátil sin puerto): enchufad el adaptador USB-Ethernet. Si se llama distinto (por ejemplo `Ethernet 2`), usad **ese nombre** en los comandos de abajo.

```powershell
netsh interface ip set address name="Ethernet" static 10.0.2.3 255.255.255.0
```

**Qué hace:** Asigna una **IP manual** al adaptador. Desglose: `name="Ethernet"` = el adaptador; `static` = manual (no automática); `10.0.2.3` = nuestra IP; `255.255.255.0` = la máscara. **No ponemos puerta de enlace a propósito.**

**Debe salir:** Normalmente **no imprime nada** (eso es éxito). Si sale «El objeto ya existe», tampoco es un error: esa IP ya estaba guardada.

**Si falla:** «La operación solicitada requiere elevación» → no abristeis PowerShell **como administrador**. «No se encuentra la interfaz» → el nombre del adaptador no es `Ethernet`: usad el de `Get-NetAdapter`.

```powershell
netsh interface ip delete dnsservers name="Ethernet" all
```

**Qué hace:** Borra los servidores DNS **de ese adaptador** (que solo sirve para el pipeline; el DNS de Internet lo da la wifi).

**Debe salir:** Nada, o «No hay ningún servidor DNS configurado», que es justo lo que queremos.

**Cómo comprobar que quedó guardada.** Con el cable desconectado Windows **no** la enseña en `ipconfig`, y eso **no** significa que no esté guardada. Mirad así:

1. Pulsad `Windows + R`, escribid `ncpa.cpl` y Enter (se abren las *Conexiones de red*).
2. Clic derecho en **Ethernet → Propiedades** → doble clic en **Protocolo de Internet versión 4 (TCP/IPv4)**.
3. Tiene que estar marcado **«Usar la siguiente dirección IP»** con **IP `10.0.2.3`**, **máscara `255.255.255.0`**, **puerta de enlace VACÍA** y **DNS vacíos** (si queda algún DNS de otra red, borradlo).

*(Esa misma ventana sirve para ponerla a mano si preferís la interfaz gráfica en vez de los comandos.)*

**Linux** (NetworkManager). Cambiad `enp3s0` por vuestra interfaz (la veis con `nmcli device`):

```bash
sudo nmcli con add type ethernet ifname enp3s0 con-name pipeline ipv4.method manual ipv4.addresses 10.0.2.3/24 ipv4.never-default yes
```

**macOS:** Ajustes → Red → adaptador Ethernet → *Configurar IPv4: manualmente* → IP `10.0.2.3`, máscara `255.255.255.0`, router **vacío**.

<a id="p3-a4"></a>

### A4 · Firewall: abrir los puertos y el ping · ~3 min

Windows bloquea por defecto lo que entra desde otros equipos. Sin esto, los otros portátiles **no podrán** hablar con vuestros contenedores. **🔐 PowerShell como administrador:**

```powershell
New-NetFirewallRule -DisplayName "UD2 pipeline" -Direction Inbound -Protocol TCP -LocalPort 9092,9093,1880 -Action Allow -Profile Any
```

**Qué hace:** Crea una regla de firewall. Desglose: `-Direction Inbound` = conexiones que **entran**; `-Protocol TCP`; `-LocalPort 9092,9093,1880` = los puertos que abrimos; `-Action Allow` = permitir; `-Profile Any` = en cualquier tipo de red. Los puertos: **9092** = Kafka (clientes y entre brokers), **9093** = el cuórum de controladores de Kafka, **1880** = Node-RED (solo se usa en el portátil 1, pero no estorba en los demás).

**Debe salir:** Un bloque de propiedades de la regla (`Name`, `DisplayName: UD2 pipeline`, `Enabled: True`, `Action: Allow`…).

**Si falla:** Si dice que la regla **ya existe**, no pasa nada (la creasteis antes). Si dice «acceso denegado», no es PowerShell de administrador.

```powershell
netsh advfirewall firewall add rule name="UD2 ICMP" protocol=icmpv4:8,any dir=in action=allow
```

**Qué hace:** Permite que los otros portátiles os hagan **ping**. Windows lo bloquea por defecto y sin ping no podréis comprobar la red.

**Debe salir:** `Aceptar.`

```powershell
Get-NetFirewallRule -DisplayName "UD2 pipeline","UD2 ICMP" | Select DisplayName,Enabled,Direction,Action
```

**Qué hace:** Comprueba que las dos reglas existen y están activas.

**Debe salir:** **Dos filas**, las dos con `Enabled: True`, `Direction: Inbound` y `Action: Allow`.

**Si falla:** Si falta alguna fila, repetid el comando de esa regla.

> ℹ️ Cuando arranquéis Kafka por primera vez, Docker Desktop o Windows pueden mostrar un **aviso de firewall**: pulsad **Permitir acceso** (marcad *Redes privadas*; no pasa nada por marcar también las públicas).

**Linux** (solo si usáis ufw): `sudo ufw allow from 10.0.2.0/24`

<a id="p3-a5"></a>

### A5 · Comprobar que Docker lee bien tus IPs · ~2 min

**Dentro de tu carpeta `portatil3`** (comprobadlo con `dir`):

```powershell
docker compose config | Select-String "ADVERTISED_LISTENERS|QUORUM_VOTERS|NODERED_URL|KAFKA_BOOTSTRAP"
```

**Qué hace:** `docker compose config` enseña el `docker-compose.yml` con las variables ya sustituidas (**no arranca nada**). El `|` pasa esa salida al comando siguiente, y `Select-String` se queda **solo con las líneas** que contienen esas palabras.

**Debe salir:** Estas líneas (en cualquier orden) **y ningún aviso `WARN`**:

```text
KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://10.0.2.3:9092
KAFKA_CONTROLLER_QUORUM_VOTERS: 1@10.0.2.1:9093,2@10.0.2.2:9093,3@10.0.2.3:9093
KAFKA_BOOTSTRAP: 10.0.2.1:9092,10.0.2.2:9092,10.0.2.3:9092
```

*(La línea `NODERED_URL` **no** sale aquí: este portátil no tiene productor.)*

**Si sale otra cosa:**

- Avisos `WARN … BROKER_1_HOST is not set`, o brokers en puertos `19092/29092/39092` → estáis en la carpeta **equivocada** (la de arriba, `evcharge-pipeline`) o hay otro `docker-compose.yml` que no es el nuestro. Entrad en `portatil3` y repetid.
- `10.0..2` o IPs vacías → Docker no lee el `.env`: no está junto al `docker-compose.yml` o falta `GRUPO=2` (volved a A2).
- La IP de `KAFKA_ADVERTISED_LISTENERS` **no** acaba en `.3` → estáis en la carpeta de otro portátil.

<a id="p3-a6"></a>

### A6 · Descargar y construir las imágenes · ~10 min (necesita Internet)

Hacedlo **ahora**, para no depender de la wifi del centro el día del switch. **Dentro de `portatil3`:**

```powershell
docker compose pull kafka-3
```

**Qué hace:** **Descarga** la imagen oficial `apache/kafka:4.3.1` (varios cientos de MB). Solo `kafka-3`, que es el servicio de este portátil.

**Debe salir:** Una barra de progreso y al final `Pulled` / `Download complete`.

**Si falla:** Si dice `manifest unknown` o `not found`, ese **tag no existe**: cambiad `apache/kafka:4.3.1` por otra `apache/kafka:4.x` en el `docker-compose.yml` **de los tres portátiles** (los tres brokers deben llevar la **misma** versión) y repetid.

```powershell
docker compose build consumidor-3
```

**Qué hace:** **Construye** la imagen propia `consumidor-3` (Python + `confluent-kafka`). Tarda un par de minutos.

**Debe salir:** Al final `Built` (o `naming to … done`) y ningún `ERROR`.

**Si falla:** `ERROR … pip` sin conexión → no hay Internet: conectaos a la wifi y repetid.

```powershell
docker images
```

**Qué hace:** Lista las imágenes que tiene vuestro Docker. Comprobación de que todo se descargó y construyó.

**Debe salir:** Una fila `apache/kafka` con tag `4.3.1` y filas cuyo nombre empieza por `portatil3-` (`portatil3-consumidor-3`).

<a id="p3-a7"></a>

### A7 · Probar el productor suelto · no es para este portátil

**Este paso es solo del portátil 2.** Aquí no hay nada que hacer: pasad al **A8**.

<a id="p3-a8"></a>

### A8 · Empezar la memoria · opcional

La memoria la monta el **portátil 1**. Vosotros no tenéis que hacer nada ahora. Si queréis adelantar: leed el apartado 1 de `MEMORIA_UD2.md` y avisad a vuestro compañero si veis algo que no cuadre con el simulador.

### ✅ Checklist de la Parte A (portatil3)

- [ ] `docker --version`, `docker compose version` y `docker ps` funcionan.
- [ ] Estoy en `portatil3` y el `.env` tiene **`GRUPO=2`** y el `CLUSTER_ID` común.
- [ ] La IP **`10.0.2.3`** está guardada en el adaptador del cable, **sin** puerta de enlace.
- [ ] Las reglas de firewall `UD2 pipeline` y `UD2 ICMP` están activas.
- [ ] `docker compose config` muestra mis IPs `10.0.2.x` y **ningún** `WARN`.
- [ ] Imágenes descargadas y construidas (`docker images`).

<a id="p3-parte-b"></a>

## 🅱️ PARTE B · Con los tres portátiles conectados al switch

Ahora sí, los tres juntos, con los portátiles uno al lado del otro. **Seguid el orden**; cuando veáis un 🛑, **esperad** a los demás. Tened a mano el [mapa de la sesión](#cero) (apartado 0.8).

<a id="p3-b1"></a>

### B1 · Red: cable, red privada y pings · todos · ~5 min

> 👤 **Tu papel en este paso:** **igual que los otros dos.** Dejáis vuestro portátil conectado al switch y comprobáis que veis a los otros dos.

**1.** Enchufad el cable de red de vuestro portátil al **switch**. **Los tres al mismo switch.** Mirad que se enciende la lucecita del puerto.

**2.** **Windows:** marcad el cable como red **privada** (si no, Windows bloquea lo que entra). **🔐 PowerShell como administrador:**

```powershell
Set-NetConnectionProfile -InterfaceAlias "Ethernet" -NetworkCategory Private
```

**Qué hace:** Cambia el tipo de red del adaptador `Ethernet` de *Pública* a *Privada*. Windows trata las redes nuevas como públicas y **bloquea** las conexiones entrantes.

**Debe salir:** Nada (éxito silencioso).

**Si falla:** `No MSFT_NetConnectionProfile objects found` → el cable no está enchufado, o el adaptador no se llama `Ethernet` (usad el nombre que visteis en `Get-NetAdapter`).

```powershell
Get-NetConnectionProfile
```

**Qué hace:** Muestra el tipo de cada red conectada. Comprobación del comando anterior.

**Debe salir:** En el bloque cuyo `InterfaceAlias` es `Ethernet`: `NetworkCategory : Private`.

**3.** Comprobad que vuestra IP del cable está activa (PowerShell normal):

```powershell
ipconfig
```

**Qué hace:** Muestra la configuración de red de todos los adaptadores.

**Debe salir:** En el bloque **«Adaptador de Ethernet Ethernet»**: `Dirección IPv4: 10.0.2.3`, `Máscara: 255.255.255.0` y **sin puerta de enlace**. En el bloque **«Wi-Fi»**: una IP y una puerta de enlace (por ahí sale Internet).

**Si falla:** Si en Ethernet sale `169.254.x.x` → la IP manual no se aplicó: repetid el **A3**. Si el bloque Ethernet dice «medios desconectados» → el cable no hace contacto.

**4.** Probad que veis a los otros dos portátiles y que Internet sigue entrando por la wifi:

```powershell
ping 10.0.2.1
ping 10.0.2.2
ping 8.8.8.8
```

**Qué hace:** `ping` envía 4 paquetes de prueba a esa IP y mide si contesta. Los dos primeros son **los otros dos portátiles** (por el cable); `8.8.8.8` es un servidor de Google en Internet (por la wifi).

**Debe salir:** Para cada uno: 4 líneas «Respuesta desde 10.0.2.x: bytes=32 tiempo<1ms…» y al final «Paquetes: enviados = 4, recibidos = 4, perdidos = 0 (0% perdidos)».

**Si falla:** «Tiempo de espera agotado» o «Host de destino inaccesible» → mirad, por este orden: (a) cable y puerto del switch; (b) IP mal escrita en el A3 (`ipconfig` en el otro portátil); (c) firewall del **otro** portátil (A4: regla `UD2 ICMP`); (d) el cable del otro sigue como red «Pública».

**5. (Opcional)** Guardad vuestra configuración de red por si queréis justificar la tabla del apartado 2 de la memoria:

```powershell
ipconfig > ipconfig_portatil3.txt
```

**Qué hace:** Guarda la salida de `ipconfig` en un archivo de texto (`>` redirige la salida a un archivo en vez de a la pantalla).

**Debe salir:** Nada por pantalla; aparece el archivo `ipconfig_portatil3.txt` en la carpeta donde estéis.

> 🛑 **PUNTO DE SINCRONIZACIÓN.** Cuando **vuestros pings a los otros dos respondan en los tres portátiles**, decidlo en voz alta. **No sigáis al B2 hasta que los tres lo tengan.**

<a id="p3-b2"></a>

### B2 · Arrancar el clúster de Kafka · todos a la vez · ~10 min

> 👤 **Tu papel en este paso:** arrancas `kafka-3`, el broker de tu portátil.

Cada broker es **broker y controlador a la vez**. Los controladores necesitan **mayoría (2 de 3)** para ponerse de acuerdo y arrancar, así que **lanzad los tres casi a la vez** (contad en voz alta «3, 2, 1, ¡ya!»). Si hay unos segundos de diferencia no pasa nada: el primero espera a los otros.

**Estad dentro de `portatil3`** (carpeta con `docker-compose.yml`).

```powershell
docker compose up -d kafka-3
```

**Qué hace:** Crea y arranca **solo** el contenedor `kafka-3` (el broker de este portátil) en segundo plano.

**Debe salir:** `Container kafka-3 Started` (o `Created` y luego `Started`).

**Si falla:** `no configuration file provided` → no estáis dentro de `portatil3`. `port is already allocated` → otro programa usa el 9092 en este portátil.

**Esperad 30-60 segundos** y comprobad, **con los otros dos ya arrancados**:

```powershell
docker ps
```

**Qué hace:** Comprueba que `kafka-3` está en marcha.

**Debe salir:** Una fila con `NAMES: kafka-3` y `STATUS: Up …` (que no ponga `Restarting`).

```powershell
docker logs --tail 20 kafka-3
```

**Qué hace:** Enseña las últimas 20 líneas del «diario» del broker.

**Debe salir:** Entre las últimas líneas, algo como `Kafka Server started`.

**Si falla:** Si se repiten errores de conexión a `10.0.2.Y:9093`, **faltan los otros brokers** o hay un firewall en el 9093. Comprobad desde aquí con `Test-NetConnection 10.0.2.1 -Port 9093` (debe salir `TcpTestSucceeded : True`). Si no ayuda: mirad `CLUSTER_ID` (igual en los tres `.env`) y `GRUPO=2`.

```powershell
docker exec kafka-3 /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --status
```

**Qué hace:** Pregunta a Kafka por el estado del **cuórum de controladores** (los tres brokers que votan quién manda). Es el estado de KRaft.

**Debe salir:** Entre otras líneas: `LeaderId: N` (el **controlador activo**) y `CurrentVoters` con los **tres** nodos 1, 2 y 3 (según la versión sale como `[1,2,3]` o como una lista con `id: 1`, `id: 2`, `id: 3`).

**Si falla:** Si `CurrentVoters` tiene menos de 3, algún broker aún no se ha unido. **Apuntad el `LeaderId`**: lo necesitaréis para la pregunta 2 de la prueba del broker.

```powershell
docker exec kafka-3 /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092 | Select-String "10.0.2"
```

**Qué hace:** Pide a Kafka la lista de **brokers del clúster** y `Select-String` se queda solo con las líneas que contienen `10.0.2` (la dirección de cada uno).

**Debe salir:** **Tres** líneas, una por broker:

```text
10.0.2.1:9092 (id: 1 rack: null) -> (
10.0.2.2:9092 (id: 2 rack: null) -> (
10.0.2.3:9092 (id: 3 rack: null) -> (
```

**Si falla:** Si salen menos de 3, falta algún broker. Esperad un poco y repetid.

> 🛑 **PUNTO DE SINCRONIZACIÓN.** Cuando **los tres** veáis las **tres** líneas de brokers, avisad. El **portátil 1** dirá «clúster listo» y pasará al B3.

<a id="p3-b3"></a>

### B3 · Comprobar el topic · ~2 min

> 👤 **Tu papel en este paso:** **no creas nada.** Esperas a que el portátil 1 diga «topic creado» y lo compruebas desde tu broker.

```powershell
docker exec kafka-3 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic evcharge-lecturas
```

**Qué hace:** Describe el topic: cuántas particiones tiene y **quién es líder, quiénes tienen réplica y quiénes están en sincronía (ISR)** en cada una (ver columnas en el apartado 0.5).

**Debe salir:** Una línea de cabecera (con `PartitionCount: 3`, `ReplicationFactor: 3` y `min.insync.replicas=2`) y **tres filas** como estas (los números de líder cambiarán). Pueden salir columnas extra vacías (`Elr`, `LastKnownElr`): ignoradlas.

```text
Topic: evcharge-lecturas  PartitionCount: 3  ReplicationFactor: 3  Configs: min.insync.replicas=2,...
	Topic: evcharge-lecturas  Partition: 0  Leader: 2  Replicas: 2,3,1  Isr: 2,3,1
	Topic: evcharge-lecturas  Partition: 1  Leader: 3  Replicas: 3,1,2  Isr: 3,1,2
	Topic: evcharge-lecturas  Partition: 2  Leader: 1  Replicas: 1,2,3  Isr: 1,2,3
```

**Si falla:** `Topic ... does not exist` → el portátil 1 aún no lo ha creado. Si en `Isr` faltan brokers, esperad unos segundos y repetid.

> ✍️ Mirad quién lidera cada partición (`Leader`): lo necesitaréis en el B8. **Solo la captura 3 la hace el portátil 1**, vosotros solo comprobáis.

<a id="p3-b4"></a>

### B4 · Node-RED: esperar · no tienes nada que hacer

> 👤 **Tu papel en este paso:** **esperas.** El portátil 1 está montando el flujo (puede tardar ~30 min).

**Aprovechad:** si queréis, repasad el apartado 4 de `MEMORIA_UD2.md` (direcciones que anuncia cada broker) o la prueba que os toca: **vosotros sois los que tiráis `kafka-3` en el B8**. Cuando el portátil 1 diga **«Node-RED listo y probado»**, pasad al B5.

<a id="p3-b5"></a>

### B5 · Arrancar los consumidores · todos · ~10 min

> 👤 **Tu papel en este paso:** arrancas `consumidor-3`. Los tres usan **el mismo código** y **el mismo grupo** (`evcharge-group`); solo cambia la variable `NOMBRE`.

**Dentro de `portatil3`:**

```powershell
docker compose up -d consumidor-3
```

**Qué hace:** Crea y arranca el consumidor de este portátil en segundo plano.

**Debe salir:** `Container consumidor-3 Started`.

```powershell
docker logs -f consumidor-3
```

**Qué hace:** **Sigue en directo** el «diario» del consumidor (`-f`). Para salir, `Ctrl+C` (**no** para el contenedor).

**Debe salir:** Primero `arrancado. grupo=evcharge-group …` y después una línea **`>>> ASIGNADAS: [n]`** (n = la partición que Kafka os asigna). Al principio, mientras no están los tres, puede salir `[0, 1, 2]` y luego, al entrar los otros, `<<< REVOCADAS` seguido de otra `>>> ASIGNADAS`. **Es normal que haya un par de rebalanceos al arrancar.**

```text
[consumidor-3] arrancado. grupo=evcharge-group topic=evcharge-lecturas brokers=10.0.2.1:9092,10.0.2.2:9092,10.0.2.3:9092
[consumidor-3] >>> ASIGNADAS: [0]
```

**Si falla:** Si no sale `ASIGNADAS` o salen avisos de Kafka que no paran, el topic no existe aún o no ve a los brokers (`ping`, firewall). Comprobad el B3.

> 🛑 **PUNTO DE SINCRONIZACIÓN.** Esperad a que **los tres** tengáis una línea `>>> ASIGNADAS: [n]` con **una sola partición cada uno**. Cuando sea así, decid «consumidores listos».

<a id="p3-b6"></a>

### B6 · Mirar cómo entran los datos · ~5 min

> 👤 **Tu papel en este paso:** **miras**: el portátil 2 arranca el productor y tú ves cómo llegan los eventos a tu consumidor.

Cuando el portátil 2 diga «productor arrancado», en PowerShell:

```powershell
docker logs -f consumidor-3
```

**Qué hace:** Sigue en directo vuestro consumidor. Sale con `Ctrl+C`.

**Debe salir:** Cada ~10 s una línea `RESUMEN`:

```text
[consumidor-3] RESUMEN total=118 alertas=3 huecos=0 por_particion={2: 118} estaciones=4
```

**Si falla:** Si pasa 1 minuto y `total=0` → este consumidor no recibe datos: ver la fila «Un consumidor no recibe nada» en [Si algo no va](#problemas).

*Cómo leer el `RESUMEN`:* `total` = eventos recibidos por este consumidor; `alertas` = anómalos detectados; `huecos` = saltos en el contador `seq` (**debe ser 0**); `por_particion` = de qué partición los recibe; `estaciones` = cuántas estaciones distintas ve (con 12 estaciones y 3 particiones, lo normal es 4).

> 🛑 **PUNTO DE SINCRONIZACIÓN.** Esperad a que **los tres consumidores** tengan `total` mayor que 0 y vayan subiendo. Cuando sea así, decid «datos fluyendo».

<a id="p3-b7"></a>

### B7 · Comprobar que el reparto funciona · **CAPTURAS 4 y 5** · ~10 min

> 👤 **Tu papel en este paso:** miras lo mismo y haces **tu parte de la captura 5**. Los tres podéis ejecutar los comandos, pero **solo el portátil 1 guarda la captura 4**.

**B7.1 · ¿Reciben datos las 3 particiones?**

```powershell
docker exec kafka-3 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic evcharge-lecturas
```

**Qué hace:** Pregunta cuántos eventos lleva **cada partición** (su último *offset*).

**Debe salir:** **Tres líneas** (`evcharge-lecturas:0:…`, `:1:…`, `:2:…`), las tres con número **mayor que 0** y parecidos entre sí.

```text
evcharge-lecturas:0:1234
evcharge-lecturas:1:1198
evcharge-lecturas:2:1245
```

**Si falla:** **Si alguna partición está a 0**, el consumidor de esa partición no recibirá nada y el criterio 3 pierde puntos: cambiad los nombres de las estaciones en `productor.py` (por ejemplo `ESTACION-xx`), reconstruid y relanzad el productor en el portátil 2 (`docker compose build productor` y `docker compose up -d productor`) hasta que las 3 tengan datos. Avisadlo: habría que actualizar la memoria.

Con las claves `CARGA-01…12` y el hash de Kafka, lo esperable es **4 estaciones por partición**, algo así (puede salir distinto según el cliente que use Node-RED; vale igual si las 3 tienen datos):

| Partición | Estaciones |
|---|---|
| 0 | CARGA-04, 05, 06, 09 |
| 1 | CARGA-02, 03, 07, 11 |
| 2 | CARGA-01, 08, 10, 12 |

**B7.2 · ¿Qué consumidor lee qué partición?**

```powershell
docker exec kafka-3 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group evcharge-group
```

**Qué hace:** Describe el **grupo de consumidores** `evcharge-group`: para cada partición, quién la lee y hasta dónde ha leído.

**Debe salir:** Una fila por partición, con un `CONSUMER-ID`, un `HOST` (la IP de cada portátil) y un **`CLIENT-ID` distinto** (`consumidor-1`, `consumidor-2`, `consumidor-3`):

```text
GROUP           TOPIC              PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  CONSUMER-ID   HOST        CLIENT-ID
evcharge-group  evcharge-lecturas  0          412             415             3    consumidor-2-…  /10.0.2.2  consumidor-2
evcharge-group  evcharge-lecturas  1          398             401             3    consumidor-3-…  /10.0.2.3  consumidor-3
evcharge-group  evcharge-lecturas  2          405             405             0    consumidor-1-…  /10.0.2.1  consumidor-1
```

**Si falla:** Si algún `CLIENT-ID` falta o hay filas sin consumidor (`-`), falta algún consumidor: volved al B5.

*Columnas:* `CURRENT-OFFSET` = hasta dónde ha leído el grupo; `LOG-END-OFFSET` = último evento de la partición; `LAG` = la diferencia (cuántos le faltan por leer; **cerca de 0 = al día**).

> ✍️ Apuntad qué partición lee **vuestro** consumidor (`consumidor-3`). **La captura 4 la hace el portátil 1.**

**B7.3 · El resultado del trabajo de vuestro consumidor** (guarda, cuenta y avisa). **Dentro de `portatil3`**, porque la carpeta `datos` cuelga de ahí:

```powershell
docker logs --tail 15 consumidor-3
```

**Qué hace:** Últimas 15 líneas del consumidor: los `RESUMEN` (cuenta) y los `ALERTA` (aviso de eventos raros).

**Debe salir:** Líneas `RESUMEN …` y alguna `ALERTA CARGA-05 (p1 o398): estacion en fallo` (o sobretemperatura, caída de tensión…).

```powershell
(Get-Content datos\consumidor-3.jsonl).Count
```

**Qué hace:** Cuenta las **líneas** del archivo donde este consumidor **guarda** cada evento (una línea = un evento).

**Debe salir:** Un número **mayor que 0** que va creciendo.

**Si falla:** `No se encuentra la ruta` → no estáis dentro de `portatil3` o aún no ha recibido nada.

```powershell
Get-Content datos\consumidor-3.jsonl -Tail 2
```

**Qué hace:** Enseña las **2 últimas líneas** guardadas: cada una es un evento con su partición y offset.

**Debe salir:** Dos líneas JSON con `particion`, `offset`, `clave`, `estacion_id`…

```powershell
Get-Content datos\consumidor-3-alertas.jsonl -Tail 3
```

**Qué hace:** Enseña las **3 últimas alertas** guardadas (solo los eventos anómalos, con el campo `motivos`).

**Debe salir:** Líneas JSON con `motivos`.

**Si falla:** Si el archivo está vacío, aún no ha llegado ninguna anomalía (son el ~4-5 % de las lecturas): esperad un minuto.

> 📸 **CAPTURA 5** (`05_resultado.png`): el resultado de **vuestro** consumidor: los `RESUMEN`/`ALERTA` del log y el número de líneas / las últimas líneas del archivo. **Cada portátil hace la suya** y se la pasa al portátil 1 (que puede montar las tres en una imagen).

<a id="p3-b8"></a>

### B8 · Prueba: se cae un broker · **CAPTURAS 6 y 7** · ~20 min

**El productor tiene que seguir corriendo todo el rato.** Se tira **`kafka-3`** (del portátil 3), siempre que lidere al menos una partición.

> 👤 **Tu papel en este paso:** **TIRAS `kafka-3`**, dices cuándo está parado, y haces la **captura 7** de tu consumidor.

> 🛑 **PUNTO DE SINCRONIZACIÓN.** **Esperad** a que el portátil 1 diga **«adelante»** (tiene que hacer antes la captura 3 definitiva). **No tiréis nada antes.**

**B8.1 · Tirar el broker.** Con el productor corriendo:

```powershell
docker stop kafka-3
```

**Qué hace:** **Para** el contenedor `kafka-3` de forma ordenada: el broker avisa de que se va y el clúster cambia de líder casi al instante. El contenedor **no se borra**; solo se para.

**Debe salir:** `kafka-3` (el nombre repetido).

**Alternativa:** Si queréis simular un fallo **de verdad** (que el broker desaparezca sin avisar y el clúster tarde unos segundos en notarlo), usad `docker stop -t 0 kafka-3`. Decidid uno de los dos **antes** y apuntadlo para el apartado 6 de la memoria («cómo»).

Decid en voz alta **«parado»**. A partir de ahora, **no uséis `docker exec kafka-3 …`** (está parado): para comandos de Kafka no tenéis broker, los hará el portátil 1.

**B8.2 · ¿Sigue vuestro portátil recibiendo?** Esperad 20-30 s y:

```powershell
docker ps
```

**Qué hace:** Lista contenedores **en marcha**: comprobación de que `kafka-3` ya **no** está.

**Debe salir:** `consumidor-3` sí aparece; `kafka-3` **no**.

```powershell
Get-Date
docker logs --tail 10 consumidor-3
```

**Qué hace:** `Get-Date` imprime la hora (para la captura). Después, las últimas 10 líneas de vuestro consumidor.

**Debe salir:** `RESUMEN` con `total` **creciendo** después de la hora de la caída. Puede salir algún aviso de Kafka al principio (se busca otro coordinador); es normal si **luego sigue recibiendo**. Vuestro consumidor sigue funcionando aunque su broker local esté caído, porque su lista de arranque incluye **los tres** brokers.

> 📸 **CAPTURA 7c** (`07_pipeline_despues.png`, parte consumidor-3): el log con `RESUMEN` posteriores a la caída y la hora visible. Mandadla al portátil 1.

```powershell
docker logs consumidor-3 | Select-String "HUECO"
```

**Qué hace:** Busca en todo el «diario» de vuestro consumidor las líneas con `HUECO` (saltos en el contador `seq`).

**Debe salir:** **Nada** = ningún hueco visto. La comprobación definitiva es en el B10.

**B8.3 · Recuperar.** Cuando el portátil 1 haya hecho **sus capturas 6 y 7**, y **solo entonces**:

```powershell
docker start kafka-3
```

**Qué hace:** **Vuelve a arrancar** el contenedor `kafka-3` que habíamos parado. Conserva sus datos y se pone al día con el clúster.

**Debe salir:** `kafka-3`.

**Si falla:** Esperad ~30 s y avisad al portátil 1: comprobará que `3` vuelve a estar en el `Isr`. Ahora ya podéis usar otra vez `docker exec kafka-3 …`.

> 🛑 **PUNTO DE SINCRONIZACIÓN.** **No sigáis al B9 hasta que `kafka-3` esté otra vez en el `Isr` de las tres particiones** (lo comprueba el portátil 1).

<a id="p3-b9"></a>

### B9 · Prueba: se cae un consumidor · **CAPTURA 8** · ~10 min

Se tira **`consumidor-2`** (del portátil 2). **El productor sigue corriendo.**

> 👤 **Tu papel en este paso:** **miras** cómo reacciona tu consumidor cuando el grupo se reequilibra.

El portátil 1 y el portátil 2 hacen la prueba. Cuando el portátil 2 diga «`consumidor-2` parado», esperad ~15 s y:

```powershell
docker logs --tail 10 consumidor-3
```

**Qué hace:** Últimas líneas de vuestro consumidor: veréis cómo Kafka le quita y le reasigna particiones.

**Debe salir:** `<<< REVOCADAS: […]` y `>>> ASIGNADAS: […]`. Si le ha tocado la partición extra, saldrán **dos** números.

Cuando `consumidor-2` vuelva a arrancar (después de la captura 8) saldrá otro par `REVOCADAS/ASIGNADAS`. Es normal.

<a id="p3-b10"></a>

### B10 · Cierre: recoger ficheros y verificar · ~15 min

> 👤 **Tu papel en este paso:** mandas tu archivo `consumidor-3.jsonl` al portátil 1.

> 🛑 **PUNTO DE SINCRONIZACIÓN.** Esperad a que el portátil 2 diga **«productor parado»** y dejad ~20 s.

```powershell
dir datos
```

**Qué hace:** Lista la carpeta `datos`, donde `consumidor-3` guarda lo que recibe. **Dentro de `portatil3`.**

**Debe salir:** Dos archivos: `consumidor-3.jsonl` y `consumidor-3-alertas.jsonl`.

**Mandad al portátil 1 SOLO `datos\consumidor-3.jsonl`** (no el de alertas) por WhatsApp, Drive o pendrive.

Después, mandad también vuestra **captura 5** (parte de consumidor-3) y **7c** (consumidor-3 tras la caída), con sus nombres de archivo.

👉 Cuando el portátil 1 tenga todo, seguid en [Memoria y entrega](#entrega).

> ⚠️ **No hagáis `docker compose down` ni borréis nada hasta haber entregado**: si falta una captura, hay que poder repetirla.

[⬆️ Volver al menú](#menu)


---

<a id="entrega"></a>

## 📦 Memoria y entrega (la monta el portátil 1; los otros revisan)

1. **Rellenad `MEMORIA_UD2.md`.** Buscad **`[RELLENAR`** con `Ctrl+F` y sustituid cada hueco por vuestros datos reales (nombres, salidas, números de partición). Las explicaciones están escritas **como base: reescribidlas con vuestras palabras y con vuestros datos** (el broker que tirasteis, qué partición cambió de líder, qué `CURRENT-OFFSET` tenía…). **Una respuesta que valdría para cualquier clúster no pasa de 1 punto.**
2. **Guardad las capturas** en `capturas/` con estos nombres exactos: `01_productor.png`, `02_nodered.png`, `03_topic_antes.png`, `04_consumidores_antes.png`, `05_resultado.png`, `06_topic_despues.png`, `07_pipeline_despues.png`, `08_consumidores_despues.png`. Cada captura lleva en la memoria su número y **una línea que diga qué se ve**.
3. **Convertid a PDF.** Opciones: extensión *Markdown PDF* de VS Code (clic derecho → *Markdown PDF: Export (pdf)*), Typora, o `pandoc` con motor HTML (`pandoc MEMORIA_UD2.md -o memoria.pdf --pdf-engine=wkhtmltopdf`). **Revisad que se ven las imágenes y los saltos de página.**
4. **Armad el zip** `UD2_Practica_Apellido1_Apellido2_Apellido3.zip` (el primer apellido de cada miembro) con:
   - la **memoria en PDF**;
   - `portatil1/docker-compose.yml`, `portatil2/docker-compose.yml`, `portatil3/docker-compose.yml` (+ los `.env`, ya con `GRUPO=2`);
   - `productor/productor.py` y `consumidor/consumidor.py` (con sus `Dockerfile`);
   - `flujo_nodered.json`.
5. **Plazo: martes 22 de diciembre de 2026.** **Cada uno de los tres sube el zip a su tarea de Moodle**, aunque ya lo hayan subido los compañeros.

> ⏱️ **Reparto de tiempos orientativo de la sesión con el switch:** B1 5 min · B2 10 · B3 5 · B4 30 · B5 10 · B6 5 · B7 10 · B8 20 · B9 10 · B10 15 → **~2 h** si todo va bien.

---

<a id="problemas"></a>

## 🛠️ Si algo no va

| Síntoma | Causa probable | Qué hacer |
|---|---|---|
| `docker compose config` sale con `WARN … BROKER_1_HOST` o puertos `19092/29092/39092` | Estáis en la carpeta equivocada o hay otro compose que no es el nuestro | `cd portatilX` (la vuestra) y repetid desde ahí |
| `docker compose config` sale con IPs `10.0..2` o vacías | No se lee el `.env` | Que esté junto al `docker-compose.yml` y con `GRUPO=2` |
| `docker exec kafka-N …` da «No such container» | Ese broker está en **otro** portátil | Usad el comando de **vuestra** sección (`kafka-1` en P1, `kafka-2` en P2, `kafka-3` en P3) |
| `ping` entre portátiles falla | Cable/switch, IP mal puesta, firewall o red «Pública» | Repetid A3, A4 y `Set-NetConnectionProfile … Private` (B1) |
| Los brokers no forman clúster / `kafka-metadata-quorum` no muestra 3 votantes | `CLUSTER_ID` distinto entre portátiles, `GRUPO` mal, firewall en 9093, o no se lanzaron juntos | Revisad los `.env`; si **aún no hay datos que conservar**, en cada portátil `docker stop kafka-N`, `docker rm kafka-N` y `docker compose up -d kafka-N` a la vez; probad `Test-NetConnection 10.0.2.X -Port 9093` |
| Un cliente conecta pero se queda colgado («broker not available») | El broker anuncia una dirección inalcanzable | `KAFKA_ADVERTISED_LISTENERS` debe ser `10.0.2.X:9092` de **su** portátil (A5) |
| Node-RED reinicia en bucle | El nodo kafkajs puede caerse si no logra conectar la primera vez | Arrancad antes Kafka; `restart: unless-stopped` lo levanta solo |
| El productor da `ERROR enviando` | Node-RED sin *Deploy*, o IP/firewall del 1880 | Desde el portátil 2: `Test-NetConnection 10.0.2.1 -Port 1880` |
| `cannot create topic: replication factor 3 larger than available brokers` | Falta algún broker | Mirad `docker ps` en los otros portátiles |
| Un consumidor no recibe nada | Su partición no tiene datos (mala distribución de claves) o solo hay 2 miembros en el grupo | B7.1 (`kafka-get-offsets`) y B7.2 (`consumer-groups --describe`) |
| Windows: el contenedor no alcanza `10.0.2.X` de su propio portátil | Docker Desktop/WSL y firewall | Permitid los puertos para **todos** los perfiles de red y reiniciad Docker Desktop |
| Se hizo un `docker compose down` y se pierde el clúster | El `down` borra los contenedores y sus datos | Para las pruebas, solo `docker stop` / `docker start`. Si ya pasó: repetid B2 (con los tres a la vez) y B3 |
| `docker stop` de un contenedor no responde | Está tardando en cerrar (espera hasta 10 s) | Esperad; si no, `docker stop -t 0 NOMBRE` |
