# ms-cleanfresh-kafka-admin — Contexto para Claude Code

Parte de **Clean&Fresh Manager**, sistema de varios repositorios (DSY1107 Cloud Native 1, DuocUC; Evaluación Parcial N°5 y Evaluación Final).
Este repositorio es el servicio **administrador de Kafka** (Spring Boot 4.1.1, Java 21, Maven), puerto **8087**.

Usa la API `Admin` de `kafka-clients` (4.2.1) para administrar tópicos, sus configuraciones y los consumer groups del clúster. Sin base de datos. Se llega solo por el BFF (`/api/kafka/**`, rol Admin). La topología base (tópicos del sistema) está en `application.yaml`.

## Contexto del sistema

El contexto completo (stack, AWS, Cognito, roles, decisiones técnicas, pendientes y metodología) vive en **un solo lugar**, el
`CLAUDE.md` del repo del frontend, para no mantener copias en cada servicio:

- En línea: https://github.com/frani3/cleanfresh-frontend/blob/main/CLAUDE.md
- En local: `..\cleanfresh-frontend\CLAUDE.md`

Conviene leerlo antes de un cambio que cruce servicios. La documentación de Kafka está en `EP5/README.md` de ese mismo repo, y la
especificación de este servicio es la Spec 044.

## Este servicio

- `README.md`: endpoints, variables de entorno, cómo levantarlo y probarlo, y Docker.
- Los cambios funcionales se documentan como spec o fix en `EP5/specs/` del repo del frontend (con Acceptance Criteria), antes de
  programarlos y se verifican AC por AC.
- No se escriben contraseñas, tokens ni claves en ningún archivo del repositorio.

## Comandos (Windows, PowerShell)

```powershell
# Java 21, necesario en TODAS las terminales
$env:JAVA_HOME = "C:\Program Files\Eclipse Adoptium\jdk-21.0.12.101-hotspot"
$env:PATH = "$env:JAVA_HOME\bin;$env:PATH"

.\mvnw.cmd clean package -DskipTests     # compilar
.\mvnw.cmd test                          # pruebas
java -jar target/ms-cleanfresh-kafka-admin-0.0.1-SNAPSHOT.jar   # levantar (variables de entorno en el README)
```
