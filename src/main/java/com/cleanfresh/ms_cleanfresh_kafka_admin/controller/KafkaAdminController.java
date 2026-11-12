package com.cleanfresh.ms_cleanfresh_kafka_admin.controller;

import com.cleanfresh.ms_cleanfresh_kafka_admin.dto.ClusterInfo;
import com.cleanfresh.ms_cleanfresh_kafka_admin.dto.ConfigRequest;
import com.cleanfresh.ms_cleanfresh_kafka_admin.dto.GrupoDetalle;
import com.cleanfresh.ms_cleanfresh_kafka_admin.dto.GrupoResumen;
import com.cleanfresh.ms_cleanfresh_kafka_admin.dto.Metricas;
import com.cleanfresh.ms_cleanfresh_kafka_admin.dto.ParticionesRequest;
import com.cleanfresh.ms_cleanfresh_kafka_admin.dto.ResetOffsetsRequest;
import com.cleanfresh.ms_cleanfresh_kafka_admin.dto.Resultado;
import com.cleanfresh.ms_cleanfresh_kafka_admin.dto.TopicDetalle;
import com.cleanfresh.ms_cleanfresh_kafka_admin.dto.TopicRequest;
import com.cleanfresh.ms_cleanfresh_kafka_admin.dto.TopicResumen;
import com.cleanfresh.ms_cleanfresh_kafka_admin.service.KafkaAdminService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/api/kafka")
@Tag(name = "Administrador de Kafka", description = "Tópicos, configuraciones, consumer groups y métricas del clúster. Solo se llega por el BFF, con rol Admin.")
public class KafkaAdminController {

    private final KafkaAdminService servicio;

    public KafkaAdminController(KafkaAdminService servicio) {
        this.servicio = servicio;
    }

    @GetMapping("/cluster")
    @Operation(summary = "Datos del clúster: id, controlador y brokers")
    public ClusterInfo cluster() {
        return servicio.cluster();
    }

    // ------------------------------------------------------------ tópicos

    @GetMapping("/topics")
    @Operation(summary = "Lista los tópicos con sus particiones, réplicas, política de limpieza y retención")
    public List<TopicResumen> topicos(@RequestParam(defaultValue = "false") boolean internos) {
        return servicio.topicos(internos);
    }

    @GetMapping("/topics/{nombre}")
    @Operation(summary = "Describe un tópico: líder, réplicas e ISR de cada partición y sus configuraciones propias")
    public TopicDetalle topico(@PathVariable String nombre) {
        return servicio.topico(nombre);
    }

    @PostMapping("/topics/{nombre}")
    @Operation(summary = "Crea un tópico (por defecto 3 particiones y 3 réplicas); 409 si ya existe")
    public Resultado crearTopico(@PathVariable String nombre, @RequestBody(required = false) TopicRequest solicitud) {
        return servicio.crearTopico(nombre, solicitud);
    }

    @PutMapping("/topics/{nombre}/config")
    @Operation(summary = "Modifica configuraciones del tópico (retención, cleanup.policy, min.insync.replicas...); el resto queda igual")
    public Resultado actualizarConfiguracion(@PathVariable String nombre, @RequestBody ConfigRequest solicitud) {
        return servicio.actualizarConfiguracion(nombre, solicitud == null ? null : solicitud.configuracion());
    }

    @DeleteMapping("/topics/{nombre}/config/{clave}")
    @Operation(summary = "Quita la configuración propia de una clave: el tópico vuelve al valor por defecto del broker")
    public Resultado restablecerConfiguracion(@PathVariable String nombre, @PathVariable String clave) {
        return servicio.restablecerConfiguracion(nombre, clave);
    }

    @PutMapping("/topics/{nombre}/partitions")
    @Operation(summary = "Aumenta las particiones de un tópico (Kafka no permite reducirlas)")
    public Resultado aumentarParticiones(@PathVariable String nombre, @RequestBody ParticionesRequest solicitud) {
        return servicio.aumentarParticiones(nombre, solicitud == null ? null : solicitud.particiones());
    }

    @DeleteMapping("/topics/{nombre}")
    @Operation(summary = "Elimina un tópico; los tópicos base del sistema solo con force=true")
    public Resultado eliminarTopico(@PathVariable String nombre, @RequestParam(defaultValue = "false") boolean force) {
        return servicio.eliminarTopico(nombre, force);
    }

    @PostMapping("/topologia/base")
    @Operation(summary = "Declara de nuevo los tópicos base (orders.events, audit.timeline y sus DLT): crea los que faltan y corrige configuraciones. Idempotente")
    public Resultado declararBase() {
        return servicio.declararBase();
    }

    // ------------------------------------------------------------ consumer groups

    @GetMapping("/groups")
    @Operation(summary = "Lista los consumer groups con su estado y cantidad de miembros")
    public List<GrupoResumen> grupos() {
        return servicio.grupos();
    }

    @GetMapping("/groups/{id}")
    @Operation(summary = "Describe un consumer group: miembros y particiones asignadas, offset confirmado, offset final y lag por partición")
    public GrupoDetalle grupo(@PathVariable String id) {
        return servicio.grupo(id);
    }

    @DeleteMapping("/groups/{id}")
    @Operation(summary = "Elimina un consumer group sin miembros activos (409 si tiene)")
    public Resultado eliminarGrupo(@PathVariable String id) {
        return servicio.eliminarGrupo(id);
    }

    @PostMapping("/groups/{id}/offsets")
    @Operation(summary = "Mueve los offsets de un grupo sobre un tópico (earliest, latest u offset). El grupo debe estar sin miembros activos")
    public Resultado resetearOffsets(@PathVariable String id, @RequestBody ResetOffsetsRequest solicitud) {
        return servicio.resetearOffsets(id, solicitud);
    }

    // ------------------------------------------------------------ métricas

    @GetMapping("/metricas")
    @Operation(summary = "Mensajes por tópico, lag por grupo y alertas (DLT con mensajes o particiones sub-replicadas)")
    public Metricas metricas() {
        return servicio.metricas();
    }
}
