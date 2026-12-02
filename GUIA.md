# Práctica UD2 · Catálogo de historia para una biblioteca escolar

El productor de Python consulta el tema `history` de Open Library por páginas. Envía cada obra a Node-RED, que la publica en Kafka usando su identificador como clave. Tres consumidores del mismo grupo se reparten las particiones y registran el título, las ediciones y cuántas obras ha procesado cada uno.

## 1. Preparad los portátiles

1. Confirmad en el grupo que el tema no se utilizó en clase. Repartid los equipos como indica la tabla.
2. Conectad todos los portátiles **por Ethernet al mismo switch del aula**. Conservad la Wi-Fi del centro para Internet y las descargas de Docker.
3. En Windows, pulsad **Win + R**, ejecutad `ncpa.cpl` y abrid **Ethernet → Propiedades → Protocolo de Internet versión 4 (TCP/IPv4) → Propiedades**. Configurad la IP del cable según la tabla, sustituyendo `N` por vuestro número de grupo. Usad máscara `255.255.255.0` y dejad vacías la puerta de enlace y las DNS en Ethernet. Comprobad el resultado con `ipconfig`.
4. Abrid Docker Desktop en modo de contenedores Linux, copiad esta carpeta a cada portátil y abrid PowerShell dentro de ella. Comprobad que `docker version` muestra **Server**.

| Portátil | IP del cable | Grupo de tres | Grupo de dos |
| --- | --- | --- | --- |
| A | `10.0.N.1` | kafka1, nodered, productor, consumidor1 | kafka1, kafka3, nodered, productor, consumidor1, consumidor3 |
| B | `10.0.N.2` | kafka2, consumidor2 | Igual |
| C | `10.0.N.3` | kafka3, consumidor3 | — |

En **cada equipo** ejecutad `Copy-Item .env.example .env` si todavía no existe y editad `.env` con las direcciones reales. Los tres valores tienen que coincidir en todos los portátiles. En grupo de dos, los campos `BROKER_1_HOST` y `BROKER_3_HOST` llevan la IP de A. Si habíais colocado `kafka3` y `consumidor3` en B, parad esos dos servicios en B con `docker compose stop kafka3 consumidor3` antes de editar el fichero en ambos equipos. El fichero `.env.local` es para una prueba de Docker en un solo equipo.

Solo en **A**, ejecutad `Copy-Item openlibrary.env.example openlibrary.env` y rellenad `OPENLIBRARY_CONTACT` con un correo real de contacto del grupo. Python lo incluye en el `User-Agent` de Open Library. La API requiere que A mantenga acceso a Internet por la Wi-Fi durante las pruebas.

## 2. Arrancad Kafka y verificad la conexión

En cada portátil ejecutad solo el comando que le corresponde. Lanzad los comandos de los equipos seguidos, pues KRaft necesita que al menos dos controladores estén comunicados.

| Portátil | Grupo de tres | Grupo de dos |
| --- | --- | --- |
| A | `docker compose up -d kafka1` | `docker compose up -d kafka1 kafka3` |
| B | `docker compose up -d kafka2` | `docker compose up -d kafka2` |
| C | `docker compose up -d kafka3` | — |

Desde otro portátil, comprobad los dos puertos de cada broker con `Test-NetConnection 10.0.N.1 -Port 19092`, cambiando IP y puerto según corresponda. Los pares son 19092/19093, 29092/29093 y 39092/39093. Tiene que aparecer `TcpTestSucceeded : True`. Si falla, comprobad `docker compose ps`, el cableado, las IP y el firewall. Si el firewall bloquea los puertos, abrid PowerShell como administrador en el equipo afectado y permitid solo los puertos de sus brokers desde la subred del grupo. Ejemplo para A del grupo 7.

```powershell
New-NetFirewallRule -DisplayName 'Kafka UD2 A' -Direction Inbound -Action Allow -Protocol TCP -LocalAddress 10.0.7.1 -LocalPort 19092,19093 -RemoteAddress 10.0.7.0/24
```

En grupo de dos, añadid `39092,39093` a los puertos de A si hay que abrirlos.

En A, cread el topic una vez y revisad su descripción. Si Kafka aún está arrancando, esperad unos segundos y repetid.

```powershell
docker compose exec -T kafka1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19092 --create --if-not-exists --topic biblioteca-historia --partitions 3 --replication-factor 3
docker compose exec -T kafka1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19092 --describe --topic biblioteca-historia
```

Guardad la **captura 3** cuando todas las filas muestren tres miembros en `Isr`. Anotad el líder de cada partición y elegid `kafka2` para la prueba si lidera alguna.

## 3. Arrancad el flujo y los consumidores

- **A** ejecuta `docker compose up -d --build nodered consumidor1` si sois tres o `docker compose up -d --build nodered consumidor1 consumidor3` si sois dos.
- **B** ejecuta `docker compose up -d --build consumidor2`.
- **C**, si existe, ejecuta `docker compose up -d --build consumidor3`.
- En **A**, abrid `http://localhost:1880`. El flujo ya se carga desde `flows.json`. Haced la **captura 2** del editor con el flujo completo. Para exportarlo desde el editor, usad **☰ → Exportar → Flujo actual → Descargar**. El JSON incluido contiene el mismo flujo.
- En **A**, ejecutad `docker compose up -d productor`. Haced la **captura 1** cuando `docker compose logs --tail 30 productor` muestre una página de Open Library y obras con respuestas `HTTP 202`. Copiad también el JSON de una obra del log para el ejemplo de la memoria. El productor consulta como máximo una página cada 30 segundos y deja un segundo entre obras. Si el log muestra errores de conexión, comprobad desde A el acceso a la API por Wi-Fi.
- En **A**, ejecutad el comando siguiente para ver el grupo entero aunque los miembros estén en otros portátiles. Guardad la **captura 4** cuando aparezcan tres filas con una partición asignada a cada miembro.

```powershell
docker compose exec -T kafka1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:19092 --describe --group biblioteca-catalogadores --members --verbose
```

- En cada equipo ejecutad `docker compose logs --tail 12 consumidor1` cambiando el nombre por el de los consumidores de ese equipo. Reunid los resultados para la **captura 5**. Mostrad títulos, ediciones y cómo aumenta `obras_procesadas` en los tres contenedores.

## 4. Provocad la caída de un broker

1. Con el productor y los tres consumidores activos, en B ejecutad `docker compose kill kafka2`. Esto corta el proceso de forma abrupta. Mantened A vivo para usarlo como punto de consulta.
2. En A, repetid el comando que describe el topic hasta que queden dos ISR en cada partición. Guardad la **captura 6** y comparad los líderes con la captura 3.
3. En A, ejecutad `docker compose logs --tail 30 nodered` y `docker compose logs --tail 8 consumidor1`. Reunid también los logs recientes de los otros consumidores en sus equipos. Guardad la **captura 7** con publicaciones confirmadas y lecturas después de la caída. Anotad la hora, algún ID que aparezca tanto publicado como consumido y si hubo errores o un parón breve.
4. Si queréis comprobar exhaustivamente una ventana, anotad las horas de inicio y fin y conservad los logs de todos los contenedores. Comparad los ID de los eventos con HTTP 202 durante esa ventana con los ID consumidos, dejando que el grupo alcance al productor. Registrad aparte las solicitudes sin confirmación y los duplicados. Un par de IDs coincidentes solo demuestra esas lecturas.
5. En B, ejecutad `docker compose start kafka2`. Esperad a que cada partición vuelva a tener tres ISR antes de pasar a la siguiente prueba.

## 5. Provocad la caída de un consumidor

1. En A registrad los offsets confirmados y el reparto actual. Si cambió tras recuperar el clúster, actualizad la captura 4.

```powershell
docker compose exec -T kafka1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:19092 --describe --group biblioteca-catalogadores
```

2. En B ejecutad `docker compose kill consumidor2`. Esperad a que el grupo detecte la caída (la sesión está configurada a 10 segundos) y repetid el comando de miembros del paso 3. Guardad la **captura 8** con dos miembros y tres particiones repartidas. Mirad los offsets de los logs del consumidor que recibió la partición; anotad también los confirmados antes y después.
3. Si queréis volver al estado inicial, ejecutad en B `docker compose start consumidor2`.

## 6. Preparad la entrega

1. Abrid [Plantilla-memoria.docx](Plantilla-memoria.docx) en Word o LibreOffice. Completadla con los datos del grupo, las respuestas sobre vuestro montaje y las ocho capturas numeradas y explicadas. Exportad el documento como `Memoria.pdf` y revisad la legibilidad. [MEMORIA.md](MEMORIA.md) contiene el mismo texto editable en Markdown.
2. En A, con el `.env` definitivo, generad un Docker Compose por portátil. Las IP quedan escritas en los YAML. Para un grupo de dos ejecutad `./preparar-configs.ps1 -Integrantes 2` y para uno de tres `./preparar-configs.ps1 -Integrantes 3`. Si PowerShell bloquea el script, usad `powershell -NoProfile -ExecutionPolicy Bypass -File .\preparar-configs.ps1 -Integrantes 3` (ajustad el número).
3. En el ZIP incluid `Memoria.pdf`, la carpeta `portatiles` con los YAML de los equipos utilizados, `Dockerfile`, `.dockerignore`, `settings.js`, `flows.json`, `productor.py`, `consumidor.js` y `openlibrary.env.example`. El correo se configura localmente en `openlibrary.env`. Los YAML por equipo se pueden usar desde la raíz donde está el código. Ejemplo para A: `docker compose --project-directory . -f portatiles/A/docker-compose.yml up -d` una vez creado el topic siguiendo los pasos anteriores.
4. Llamad al archivo `UD2_Practica_Apellido1_Apellido2_Apellido3.zip` usando el primer apellido de cada miembro. Para dos personas incluid dos apellidos. **Cada miembro** sube el mismo ZIP a su tarea de Moodle antes del **martes 22 de diciembre de 2026**.

Si guardasteis `Memoria.pdf` en la carpeta del proyecto, podéis crear el ZIP desde PowerShell. Cambiad el nombre por vuestros apellidos.

```powershell
Compress-Archive -LiteralPath 'Memoria.pdf','portatiles','Dockerfile','.dockerignore','settings.js','flows.json','productor.py','consumidor.js','openlibrary.env.example' -DestinationPath 'UD2_Practica_Apellido1_Apellido2_Apellido3.zip'
```

Para parar el montaje al terminar, ejecutad `docker compose stop` en cada equipo. Los datos se mantienen para la siguiente sesión.
