# ms-cleanfresh-kafka-admin

Administrador de Kafka de Clean&Fresh Manager. Spring Boot 4.1.1 / Java 21, puerto **8087**, **sin base de datos**. Usa la API de
administración de Kafka (`Admin`, de `kafka-clients`) para crear, listar, describir, modificar y eliminar tópicos, cambiar sus
configuraciones, aumentar particiones, y listar y describir consumer groups con su *lag*; además da métricas con alerta cuando una cola de
mensajes fallidos (DLT) tiene mensajes o hay particiones sin todas sus réplicas sincronizadas.

Como los demás microservicios, no valida JWT: no es público y se llega a él solo por el BFF (`/api/kafka/**`), que exige el rol **Admin**.
Proyecto individual de **DSY1107 Cloud Native 1** (DuocUC), Spec 044 del repo del frontend (EP5).

## Endpoints

Todos bajo `/api/kafka`. Con Swagger: `http://localhost:8087/swagger-ui.html`.

| Método | Ruta | Descripción |
|---|---|---|
| GET | `/cluster` | Id del clúster, controlador y brokers |
| GET | `/topics?internos=false` | Tópicos con particiones, réplicas, política y retención |
| GET | `/topics/{nombre}` | Líder, réplicas e ISR de cada partición y configuraciones propias |
| POST | `/topics/{nombre}` | Crea un tópico. Cuerpo opcional `{"particiones":3,"replicas":3,"configuracion":{"retention.ms":"3600000"}}`; por defecto 3×3. 409 si existe |
| PUT | `/topics/{nombre}/config` | Modifica configuraciones: `{"configuracion":{"retention.ms":"7200000"}}` |
| DELETE | `/topics/{nombre}/config/{clave}` | Quita la configuración propia de una clave (vuelve al valor por defecto) |
| PUT | `/topics/{nombre}/partitions` | Aumenta las particiones: `{"particiones":6}` (no se pueden reducir: 400) |
| DELETE | `/topics/{nombre}?force=false` | Elimina un tópico; los tópicos base solo con `force=true` (409 sin él) |
| POST | `/topologia/base` | Declara de nuevo los tópicos base de `application.yaml` (crea los que faltan y corrige configuración). Idempotente |
| GET | `/groups` | Consumer groups con su estado y cantidad de miembros |
| GET | `/groups/{id}` | Miembros con sus particiones asignadas, offset confirmado, offset final y lag por partición |
| POST | `/groups/{id}/offsets` | Mueve los offsets sobre un tópico: `{"topico":"orders.events","destino":"earliest\|latest\|offset","offset":0}`. El grupo debe estar sin miembros |
| DELETE | `/groups/{id}` | Elimina un grupo sin miembros activos (409 si tiene) |
| GET | `/metricas` | Mensajes por tópico, lag por grupo y alertas (`hayAlerta`) |

Errores: 400 (configuración, particiones o solicitud inválidas), 404 (tópico o grupo inexistente), 409 (ya existe, tópico base sin `force`, grupo con
miembros) y 503 (Kafka no responde).

## Configuración (variables de entorno)

| Variable | Qué es | Por defecto |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | Brokers, separados por coma | `localhost:9092,localhost:9093,localhost:9094` |
| `KAFKA_ADMIN_TIMEOUT_MS` | Cuánto espera cada operación | `15000` |

La **topología base** (nombres, particiones, réplicas, políticas y retenciones de `orders.events`, `audit.timeline` y los tres DLT) se define en
`src/main/resources/application.yaml` (`kafka-admin.topicos-base`), no en el código.

## Requisitos

- Java 21 (`JAVA_HOME` apuntando a un JDK 21)
- Un clúster Kafka alcanzable (el de `EP5/despliegue/kafka/` del repo del frontend)

## Levantar en local

```powershell
$env:JAVA_HOME = "C:\Program Files\Eclipse Adoptium\jdk-21.0.12.101-hotspot"
$env:PATH = "$env:JAVA_HOME\bin;$env:PATH"
.\mvnw.cmd clean package -DskipTests
java -jar target/ms-cleanfresh-kafka-admin-0.0.1-SNAPSHOT.jar
```

## Probar

```powershell
.\mvnw.cmd test        # 36 pruebas: servicio (con Admin simulado), controlador y propiedades
```

Contra un clúster real: `curl http://localhost:8087/api/kafka/topics`, y `POST /api/kafka/topologia/base` para dejar los tópicos del sistema.

## Docker

```bash
docker build -t cleanfresh/kafka-admin .
docker run -p 8087:8087 -e KAFKA_BOOTSTRAP_SERVERS=<ip>:9092,<ip>:9093,<ip>:9094 cleanfresh/kafka-admin
```

## Arquitectura y decisiones técnicas

Este servicio es parte de un sistema de varios repositorios. La documentación está en el repo del frontend:
[`CLAUDE.md`](https://github.com/frani3/cleanfresh-frontend/blob/main/CLAUDE.md) (contexto, AWS, roles y decisiones), [`EP5/README.md`](https://github.com/frani3/cleanfresh-frontend/blob/main/EP5/README.md) (Kafka) y la
[Spec 044](https://github.com/frani3/cleanfresh-frontend/blob/main/EP5/specs/044-spec-kafka-eventos-y-analitica.md). El [`CLAUDE.md`](CLAUDE.md) de este repo resume lo propio del servicio.
