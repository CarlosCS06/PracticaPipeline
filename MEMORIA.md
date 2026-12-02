# Práctica UD2 · Catálogo de historia para una biblioteca escolar

**Grupo** [número y nombre]  
**Integrantes** [nombres y apellidos]  
**Tema** Ingesta y catalogación de obras etiquetadas con el tema `history` en Open Library.

## 1. Tema y origen de los datos

Python consulta la API pública y gratuita de Open Library en `https://openlibrary.org/subjects/history.json`. Cada petición solicita una página de hasta 24 obras mediante `limit` y `offset`. El productor convierte cada elemento de `works` en un evento y lo envía por HTTP a Node-RED. Cada evento registra una obra observada en esa consulta del catálogo.

Open Library publica un límite general de **1 petición por segundo** y un límite de **3 por segundo** si la aplicación se identifica con su nombre y un contacto en el `User-Agent`. Nuestro productor se identifica y espera al menos 30 segundos entre inicios de consultas. El máximo nominal es **60 ÷ 30 = 2 peticiones por minuto**, frente a las 60 por minuto del límite general. El número de obras de la página marca cuántos mensajes se envían a Node-RED. Esas publicaciones son internas. [Subjects API](https://openlibrary.org/dev/docs/api/subjects) · [Límites de Open Library](https://openlibrary.org/developers/api#rate-limits)

| Campo | Qué representa |
| --- | --- |
| `id` | UUID de este evento, generado por Python |
| `obra_id` | Identificador estable de la obra, tomado de `works[].key` |
| `titulo` | Título según el catálogo, tomado de `works[].title` |
| `ediciones` | Número de ediciones según el catálogo, tomado de `works[].edition_count` |
| `tema` | Tema solicitado, `history` |
| `consultado_en` | Hora UTC de obtención de la página |

**Evento de ejemplo.** Sustituir el ejemplo por un JSON real de los logs del productor, tal como se envía a Node-RED.

```json
{"id":"7a3d8e60-2163-45ea-9b35-66d784c41140","obra_id":"/works/OL66554W","titulo":"Pride and Prejudice","ediciones":4042,"tema":"history","consultado_en":"2026-11-30T16:30:05+00:00"}
```

[Insertar captura 1]

*Captura 1. El productor consulta una página de Open Library y recibe confirmaciones HTTP 202 al enviar las obras.*

## 2. Reparto del pipeline

| Portátil | IP Ethernet | Contenedores |
| --- | --- | --- |
| A | [IP de A] | kafka1, nodered, productor, consumidor1 |
| B | [IP de B] | kafka2, consumidor2 [y kafka3, consumidor3 si sois dos] |
| C [quitar fila si sois dos] | [IP de C] | kafka3, consumidor3 |

Los equipos usan el mismo switch y el tráfico entre portátiles viaja por las IP Ethernet. La Wi-Fi del centro se usa para la conexión a Internet.

```text
Open Library · tema history
  │ Página HTTPS (hasta 24 obras)
  ▼
Productor Python
  │ POST /eventos
  ▼
Node-RED
  │ Kafka, clave = obra_id
  ▼
biblioteca-historia  [3 particiones, 3 réplicas]
  │ grupo biblioteca-catalogadores
  ├─ consumidor1
  ├─ consumidor2
  └─ consumidor3
```

## 3. Node-RED

El flujo recibe el JSON, valida sus campos y publica en `biblioteca-historia`. La clave es `obra_id`. Los identificadores de distintas obras permiten repartir los eventos entre las particiones. Las observaciones de una misma obra van a la misma partición mientras se conserva el número de particiones. Kafka mantiene el orden dentro de cada partición. Node-RED devuelve HTTP 202 cuando Kafka confirma la publicación.

[Insertar captura 2]

*Captura 2. Flujo completo con entrada HTTP, validación, publicación, respuesta y registro.*

## 4. Clúster de Kafka

Los tres nodos ejecutan el rol de broker y controlador KRaft. Cada broker anuncia su IP Ethernet y su puerto Kafka porque los clientes usan las direcciones anunciadas para llegar al líder de cada partición desde los demás portátiles. Los controladores usan los puertos 19093, 29093 y 39093 para formar el quórum.

| Broker | ID | Dirección anunciada |
| --- | --- | --- |
| kafka1 | 1 | [IP de A]:19092 |
| kafka2 | 2 | [IP de B]:29092 |
| kafka3 | 3 | [IP del equipo de kafka3]:39092 |

[Insertar captura 3]

*Captura 3. Líder, réplicas e ISR de cada partición con los tres brokers disponibles.*

## 5. Consumidores

Los tres contenedores ejecutan el mismo programa con el grupo `biblioteca-catalogadores`. Por cada obra registran el título, las ediciones, el consumidor, la clave, la partición y el offset. Cada proceso incrementa su contador `obras_procesadas` por evento y lo reinicia cuando vuelve a arrancar.

[Insertar captura 4]

*Captura 4. Asignación de las tres particiones a los tres miembros del grupo.*

[Insertar captura 5]

*Captura 5. Los tres consumidores procesan obras y muestran sus títulos, ediciones y contadores.*

[Anotar las asignaciones y seleccionar una obra de ejemplo con su consumidor, título y número de ediciones.]

## 6. Prueba de caída de un broker

[Indicar equipo, broker, hora y comando exacto.]

[Insertar captura 6]

*Captura 6. Estado de líderes, réplicas e ISR tras detener el broker.*

[Insertar captura 7]

*Captura 7. Node-RED confirma publicaciones y los consumidores siguen leyendo después de la caída.*

1. **Cambios de las capturas 3 a 6.** [Escribir los IDs y particiones concretas. La lista de réplicas asignadas se mantiene. El broker caído desaparece del ISR y se elige un nuevo líder para las particiones que lideraba.]
2. **Elección del líder.** [El controlador activo de KRaft selecciona una réplica elegible del ISR que siga disponible. Identificar con las capturas el líder anterior y el nuevo.]
3. **Eventos perdidos.** [Describir qué IDs o intervalo habéis comprobado y el resultado. Relacionarlo con `acks=all`, `min.insync.replicas=2` y la elección de una réplica en sincronía. Si hubo solicitudes sin confirmación, indicar cuántas y explicar que esa respuesta no determina por sí sola si llegaron a Kafka.]
4. **Segundo broker caído.** [Con un controlador de tres se pierde la mayoría del quórum y no se pueden hacer nuevas elecciones de líder. Con una única réplica disponible, tampoco se cumple el mínimo de dos ISR para confirmar escrituras. La lectura podría seguir en particiones cuyo líder siga accesible, según el estado del clúster.]

## 7. Prueba de caída de un consumidor

[Indicar consumidor, equipo, hora y comando exacto. Registrar los offsets observados.]

[Insertar captura 8]

*Captura 8. Dos miembros activos después del rebalanceo, con las tres particiones repartidas.*

1. **Reasignación.** [Comparar las capturas 4 y 8. Indicar quién tenía la partición del consumidor caído y qué miembro la recibe; anotar si se movió alguna otra.]
2. **Punto de lectura.** [Citar una partición y sus offsets. Kafka conserva el offset confirmado por grupo y partición. El nuevo miembro continúa en el siguiente registro indicado por ese offset. Los mensajes procesados antes del corte cuyo offset aún no se había confirmado pueden volver a aparecer.]
