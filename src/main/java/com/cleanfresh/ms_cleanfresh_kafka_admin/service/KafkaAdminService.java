package com.cleanfresh.ms_cleanfresh_kafka_admin.service;

import com.cleanfresh.ms_cleanfresh_kafka_admin.config.KafkaAdminProperties;
import com.cleanfresh.ms_cleanfresh_kafka_admin.config.KafkaAdminProperties.TopicoBase;
import com.cleanfresh.ms_cleanfresh_kafka_admin.dto.BrokerInfo;
import com.cleanfresh.ms_cleanfresh_kafka_admin.dto.ClusterInfo;
import com.cleanfresh.ms_cleanfresh_kafka_admin.dto.GrupoDetalle;
import com.cleanfresh.ms_cleanfresh_kafka_admin.dto.GrupoMetrica;
import com.cleanfresh.ms_cleanfresh_kafka_admin.dto.GrupoResumen;
import com.cleanfresh.ms_cleanfresh_kafka_admin.dto.LagInfo;
import com.cleanfresh.ms_cleanfresh_kafka_admin.dto.Metricas;
import com.cleanfresh.ms_cleanfresh_kafka_admin.dto.MiembroInfo;
import com.cleanfresh.ms_cleanfresh_kafka_admin.dto.ParticionInfo;
import com.cleanfresh.ms_cleanfresh_kafka_admin.dto.ResetOffsetsRequest;
import com.cleanfresh.ms_cleanfresh_kafka_admin.dto.Resultado;
import com.cleanfresh.ms_cleanfresh_kafka_admin.dto.TopicDetalle;
import com.cleanfresh.ms_cleanfresh_kafka_admin.dto.TopicRequest;
import com.cleanfresh.ms_cleanfresh_kafka_admin.dto.TopicResumen;
import com.cleanfresh.ms_cleanfresh_kafka_admin.dto.TopicoMetrica;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.ConsumerGroupListing;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicCollection;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * Administración del clúster Kafka con la API {@link Admin}: tópicos (crear, listar, describir, modificar su configuración,
 * aumentar particiones y eliminar), consumer groups (listar, describir con su lag, resetear offsets y eliminar) y métricas.
 * Cada llamada espera como máximo {@code kafka-admin.timeout-ms}; si el clúster no responde, {@link KafkaNoDisponibleException}.
 */
@Service
public class KafkaAdminService {

    private static final Logger log = LoggerFactory.getLogger(KafkaAdminService.class);

    private final Admin admin;
    private final KafkaAdminProperties props;

    public KafkaAdminService(Admin admin, KafkaAdminProperties props) {
        this.admin = admin;
        this.props = props;
    }

    // ------------------------------------------------------------------ clúster

    public ClusterInfo cluster() {
        DescribeClusterResult r = admin.describeCluster();
        String id = esperar(r.clusterId());
        Node controlador = esperar(r.controller());
        List<BrokerInfo> brokers = esperar(r.nodes()).stream()
                .map(n -> new BrokerInfo(n.id(), n.host(), n.port(), n.rack()))
                .sorted(Comparator.comparingInt(BrokerInfo::id))
                .toList();
        return new ClusterInfo(id, controlador == null ? null : controlador.id(), brokers);
    }

    // ------------------------------------------------------------------ tópicos

    public List<TopicResumen> topicos(boolean incluirInternos) {
        Set<String> nombres = esperar(admin.listTopics(new ListTopicsOptions().listInternal(incluirInternos)).names());
        if (nombres.isEmpty()) {
            return List.of();
        }
        Map<String, TopicDescription> descripciones = esperar(admin.describeTopics(nombres).allTopicNames());
        Map<String, Map<String, String>> configuraciones = configuracionesPropias(nombres);
        return descripciones.values().stream()
                .sorted(Comparator.comparing(TopicDescription::name))
                .map(d -> {
                    Map<String, String> cfg = configuraciones.getOrDefault(d.name(), Map.of());
                    int replicas = d.partitions().isEmpty() ? 0 : d.partitions().get(0).replicas().size();
                    return new TopicResumen(d.name(), d.partitions().size(), replicas, d.isInternal(),
                            cfg.getOrDefault("cleanup.policy", "delete"), cfg.get("retention.ms"));
                })
                .toList();
    }

    public TopicDetalle topico(String nombre) {
        TopicDescription d = esperar(admin.describeTopics(List.of(nombre)).allTopicNames()).get(nombre);
        List<ParticionInfo> particiones = d.partitions().stream()
                .sorted(Comparator.comparingInt(TopicPartitionInfo::partition))
                .map(p -> new ParticionInfo(p.partition(), p.leader() == null ? null : p.leader().id(), ids(p.replicas()), ids(p.isr())))
                .toList();
        return new TopicDetalle(d.name(), d.isInternal(), particiones, configuracionesPropias(Set.of(nombre)).getOrDefault(nombre, Map.of()));
    }

    public Resultado crearTopico(String nombre, TopicRequest solicitud) {
        int particiones = solicitud != null && solicitud.particiones() != null ? solicitud.particiones() : props.particionesPorDefecto();
        int replicas = solicitud != null && solicitud.replicas() != null ? solicitud.replicas() : props.replicasPorDefecto();
        if (particiones < 1 || replicas < 1) {
            throw new IllegalArgumentException("particiones y replicas deben ser 1 o más");
        }
        Map<String, String> configuracion = solicitud != null && solicitud.configuracion() != null ? solicitud.configuracion() : Map.of();
        NewTopic nuevo = new NewTopic(nombre, particiones, (short) replicas).configs(configuracion);
        esperar(admin.createTopics(List.of(nuevo)).all());
        log.info("Tópico creado: {} ({} particiones, {} réplicas, config {})", nombre, particiones, replicas, configuracion);
        return new Resultado("tópico creado", List.of(nombre + ": " + particiones + " particiones, " + replicas + " réplicas"));
    }

    /** Cambia (SET) las configuraciones indicadas; el resto queda igual. */
    public Resultado actualizarConfiguracion(String nombre, Map<String, String> configuracion) {
        if (configuracion == null || configuracion.isEmpty()) {
            throw new IllegalArgumentException("Se requiere al menos una configuración (clave y valor)");
        }
        List<AlterConfigOp> operaciones = configuracion.entrySet().stream()
                .map(e -> new AlterConfigOp(new ConfigEntry(e.getKey(), e.getValue()), AlterConfigOp.OpType.SET))
                .toList();
        esperar(admin.incrementalAlterConfigs(Map.of(recurso(nombre), operaciones)).all());
        log.info("Configuración de {} actualizada: {}", nombre, configuracion);
        return new Resultado("configuración actualizada", configuracion.entrySet().stream().map(e -> e.getKey() + "=" + e.getValue()).toList());
    }

    /** Quita la configuración propia de una clave: el tópico vuelve al valor por defecto del broker. */
    public Resultado restablecerConfiguracion(String nombre, String clave) {
        List<AlterConfigOp> operaciones = List.of(new AlterConfigOp(new ConfigEntry(clave, null), AlterConfigOp.OpType.DELETE));
        esperar(admin.incrementalAlterConfigs(Map.of(recurso(nombre), operaciones)).all());
        log.info("Configuración {} de {} restablecida al valor por defecto", clave, nombre);
        return new Resultado("configuración restablecida", List.of(nombre + ": " + clave));
    }

    /** Solo se pueden aumentar las particiones (Kafka no permite reducirlas). */
    public Resultado aumentarParticiones(String nombre, Integer total) {
        if (total == null || total < 1) {
            throw new IllegalArgumentException("Se requiere el nuevo total de particiones");
        }
        int actuales = esperar(admin.describeTopics(List.of(nombre)).allTopicNames()).get(nombre).partitions().size();
        if (total <= actuales) {
            throw new IllegalArgumentException("Solo se pueden aumentar las particiones: " + nombre + " tiene " + actuales + " y se pidió " + total);
        }
        esperar(admin.createPartitions(Map.of(nombre, NewPartitions.increaseTo(total))).all());
        log.info("Particiones de {}: {} -> {}", nombre, actuales, total);
        return new Resultado("particiones aumentadas", List.of(nombre + ": " + actuales + " -> " + total));
    }

    /** Los tópicos de la topología base están protegidos: solo se eliminan con {@code force=true}. */
    public Resultado eliminarTopico(String nombre, boolean forzar) {
        if (props.esBase(nombre) && !forzar) {
            throw new ConflictoException(nombre + " es un tópico base del sistema; para eliminarlo hay que indicar force=true");
        }
        esperar(admin.deleteTopics(TopicCollection.ofTopicNames(List.of(nombre))).all());
        log.warn("Tópico eliminado: {}", nombre);
        return new Resultado("tópico eliminado", List.of(nombre));
    }

    /**
     * Declara de nuevo los tópicos base de application.yaml: crea los que faltan y corrige la configuración de los que existen
     * (y sube sus particiones si eran menos). Es idempotente.
     */
    public Resultado declararBase() {
        Set<String> existentes = esperar(admin.listTopics().names());
        List<String> detalle = new ArrayList<>();
        for (TopicoBase base : props.topicosBase()) {
            Map<String, String> configuracion = base.configuracionComoMapa();
            if (!existentes.contains(base.nombre())) {
                NewTopic nuevo = new NewTopic(base.nombre(), base.particiones(), (short) base.replicas()).configs(configuracion);
                esperar(admin.createTopics(List.of(nuevo)).all());
                detalle.add("creado " + base.nombre());
                continue;
            }
            if (!configuracion.isEmpty()) {
                actualizarConfiguracion(base.nombre(), configuracion);
            }
            int actuales = esperar(admin.describeTopics(List.of(base.nombre())).allTopicNames()).get(base.nombre()).partitions().size();
            if (actuales < base.particiones()) {
                aumentarParticiones(base.nombre(), base.particiones());
                detalle.add("existe " + base.nombre() + ": configuración corregida y particiones " + actuales + " -> " + base.particiones());
            } else {
                detalle.add("existe " + base.nombre() + ": configuración corregida");
            }
        }
        return new Resultado("topología base declarada", detalle);
    }

    // ------------------------------------------------------------------ consumer groups

    public List<GrupoResumen> grupos() {
        Collection<ConsumerGroupListing> listado = esperar(admin.listConsumerGroups().all());
        if (listado.isEmpty()) {
            return List.of();
        }
        List<String> ids = listado.stream().map(ConsumerGroupListing::groupId).toList();
        Map<String, ConsumerGroupDescription> descripciones = esperar(admin.describeConsumerGroups(ids).all());
        return descripciones.values().stream()
                .sorted(Comparator.comparing(ConsumerGroupDescription::groupId))
                .map(d -> new GrupoResumen(d.groupId(), estado(d), d.members().size()))
                .toList();
    }

    public GrupoDetalle grupo(String id) {
        ConsumerGroupDescription d = descripcionDelGrupo(id);
        Map<TopicPartition, OffsetAndMetadata> confirmados = esperar(admin.listConsumerGroupOffsets(id).partitionsToOffsetAndMetadata());
        List<LagInfo> lag = calcularLag(confirmados);
        List<MiembroInfo> miembros = d.members().stream()
                .sorted(Comparator.comparing(MemberDescription::consumerId))
                .map(m -> new MiembroInfo(m.consumerId(), m.clientId(), m.host(),
                        m.assignment().topicPartitions().stream().map(KafkaAdminService::etiqueta).sorted().toList()))
                .toList();
        return new GrupoDetalle(id, estado(d), d.coordinator() == null ? null : d.coordinator().id(), d.partitionAssignor(),
                miembros, lag, lag.stream().mapToLong(LagInfo::lag).sum());
    }

    /** Solo se elimina un grupo sin miembros activos (si no, GroupNotEmptyException: 409). */
    public Resultado eliminarGrupo(String id) {
        esperar(admin.deleteConsumerGroups(List.of(id)).all());
        log.warn("Consumer group eliminado: {}", id);
        return new Resultado("consumer group eliminado", List.of(id));
    }

    /**
     * Mueve los offsets confirmados de un grupo sobre un tópico: al principio (earliest), al final (latest) o a un offset
     * concreto. El grupo debe estar sin miembros activos (detener a sus consumidores antes).
     */
    public Resultado resetearOffsets(String id, ResetOffsetsRequest solicitud) {
        if (solicitud == null || solicitud.topico() == null || solicitud.topico().isBlank() || solicitud.destino() == null) {
            throw new IllegalArgumentException("Se requiere topico y destino (earliest, latest u offset)");
        }
        String destino = solicitud.destino().toLowerCase();
        if (!List.of("earliest", "latest", "offset").contains(destino)) {
            throw new IllegalArgumentException("destino debe ser earliest, latest u offset");
        }
        if (destino.equals("offset") && (solicitud.offset() == null || solicitud.offset() < 0)) {
            throw new IllegalArgumentException("Con destino=offset hay que indicar un offset de 0 o más");
        }
        TopicDescription topico = esperar(admin.describeTopics(List.of(solicitud.topico())).allTopicNames()).get(solicitud.topico());
        Map<TopicPartition, OffsetSpec> consulta = new HashMap<>();
        topico.partitions().forEach(p -> consulta.put(new TopicPartition(topico.name(), p.partition()),
                destino.equals("earliest") ? OffsetSpec.earliest() : OffsetSpec.latest()));
        Map<TopicPartition, ListOffsetsResultInfo> limites = esperar(admin.listOffsets(consulta).all());

        Map<TopicPartition, OffsetAndMetadata> nuevos = new TreeMap<>(Comparator.comparing(TopicPartition::topic).thenComparingInt(TopicPartition::partition));
        limites.forEach((tp, info) -> nuevos.put(tp, new OffsetAndMetadata(destino.equals("offset") ? solicitud.offset() : info.offset())));
        esperar(admin.alterConsumerGroupOffsets(id, nuevos).all());
        log.info("Offsets de {} sobre {} movidos a {}", id, solicitud.topico(), destino);
        List<String> detalle = nuevos.entrySet().stream().map(e -> etiqueta(e.getKey()) + " -> " + e.getValue().offset()).toList();
        return new Resultado("offsets reseteados", detalle);
    }

    // ------------------------------------------------------------------ métricas

    public Metricas metricas() {
        Set<String> nombres = esperar(admin.listTopics().names());
        List<TopicoMetrica> topicos = new ArrayList<>();
        List<String> dltConMensajes = new ArrayList<>();
        int subReplicadasTotal = 0;
        if (!nombres.isEmpty()) {
            Map<String, TopicDescription> descripciones = esperar(admin.describeTopics(nombres).allTopicNames());
            Map<TopicPartition, OffsetSpec> primeros = new HashMap<>();
            Map<TopicPartition, OffsetSpec> ultimos = new HashMap<>();
            descripciones.values().forEach(d -> d.partitions().forEach(p -> {
                TopicPartition tp = new TopicPartition(d.name(), p.partition());
                primeros.put(tp, OffsetSpec.earliest());
                ultimos.put(tp, OffsetSpec.latest());
            }));
            Map<TopicPartition, ListOffsetsResultInfo> inicio = esperar(admin.listOffsets(primeros).all());
            Map<TopicPartition, ListOffsetsResultInfo> fin = esperar(admin.listOffsets(ultimos).all());
            for (TopicDescription d : descripciones.values().stream().sorted(Comparator.comparing(TopicDescription::name)).toList()) {
                long mensajes = 0;
                int subReplicadas = 0;
                for (TopicPartitionInfo p : d.partitions()) {
                    TopicPartition tp = new TopicPartition(d.name(), p.partition());
                    mensajes += fin.get(tp).offset() - inicio.get(tp).offset();
                    if (p.isr().size() < p.replicas().size()) {
                        subReplicadas++;
                    }
                }
                subReplicadasTotal += subReplicadas;
                topicos.add(new TopicoMetrica(d.name(), d.partitions().size(), mensajes, subReplicadas));
                if (d.name().endsWith(".DLT") && mensajes > 0) {
                    dltConMensajes.add(d.name());
                }
            }
        }
        List<GrupoMetrica> grupos = new ArrayList<>();
        for (GrupoResumen g : grupos()) {
            Map<TopicPartition, OffsetAndMetadata> confirmados = esperar(admin.listConsumerGroupOffsets(g.id()).partitionsToOffsetAndMetadata());
            grupos.add(new GrupoMetrica(g.id(), g.estado(), calcularLag(confirmados).stream().mapToLong(LagInfo::lag).sum()));
        }
        boolean alerta = !dltConMensajes.isEmpty() || subReplicadasTotal > 0;
        return new Metricas(topicos, grupos, dltConMensajes, subReplicadasTotal, alerta);
    }

    // ------------------------------------------------------------------ auxiliares

    private ConsumerGroupDescription descripcionDelGrupo(String id) {
        ConsumerGroupDescription d;
        try {
            d = esperar(admin.describeConsumerGroups(List.of(id)).all()).get(id);
        } catch (KafkaNoDisponibleException e) {
            throw e;
        } catch (RuntimeException e) {
            if (e instanceof GroupIdNotFoundException) {
                throw new NoEncontradoException("No existe el consumer group " + id);
            }
            throw e;
        }
        if (d == null || ("Dead".equalsIgnoreCase(estado(d)) && d.members().isEmpty())) {
            throw new NoEncontradoException("No existe el consumer group " + id);
        }
        return d;
    }

    private List<LagInfo> calcularLag(Map<TopicPartition, OffsetAndMetadata> confirmados) {
        if (confirmados.isEmpty()) {
            return List.of();
        }
        Map<TopicPartition, OffsetSpec> consulta = new HashMap<>();
        confirmados.keySet().forEach(tp -> consulta.put(tp, OffsetSpec.latest()));
        Map<TopicPartition, ListOffsetsResultInfo> fin = esperar(admin.listOffsets(consulta).all());
        List<LagInfo> lag = new ArrayList<>();
        confirmados.forEach((tp, om) -> {
            if (om == null) {
                return;
            }
            long finales = fin.get(tp).offset();
            lag.add(new LagInfo(tp.topic(), tp.partition(), om.offset(), finales, Math.max(0, finales - om.offset())));
        });
        lag.sort(Comparator.comparing(LagInfo::topico).thenComparingInt(LagInfo::particion));
        return lag;
    }

    private Map<String, Map<String, String>> configuracionesPropias(Collection<String> nombres) {
        List<ConfigResource> recursos = nombres.stream().map(this::recurso).toList();
        Map<ConfigResource, Config> configuraciones = esperar(admin.describeConfigs(recursos).all());
        Map<String, Map<String, String>> resultado = new LinkedHashMap<>();
        configuraciones.forEach((recurso, config) -> {
            Map<String, String> propias = new TreeMap<>();
            config.entries().stream()
                    .filter(e -> e.source() == ConfigEntry.ConfigSource.DYNAMIC_TOPIC_CONFIG)
                    .forEach(e -> propias.put(e.name(), e.value()));
            resultado.put(recurso.name(), propias);
        });
        return resultado;
    }

    private ConfigResource recurso(String topico) {
        return new ConfigResource(ConfigResource.Type.TOPIC, topico);
    }

    private static String estado(ConsumerGroupDescription d) {
        return d.groupState() == null ? "Unknown" : d.groupState().toString();
    }

    private static List<Integer> ids(List<Node> nodos) {
        return nodos.stream().map(Node::id).sorted().toList();
    }

    private static String etiqueta(TopicPartition tp) {
        return tp.topic() + "-" + tp.partition();
    }

    /** Espera el resultado; los errores de Kafka se relanzan tal cual (el handler los traduce) y el tiempo agotado es 503. */
    private <T> T esperar(KafkaFuture<T> futuro) {
        try {
            return futuro.get(props.timeoutMs(), TimeUnit.MILLISECONDS);
        } catch (ExecutionException e) {
            Throwable causa = e.getCause();
            if (causa instanceof TimeoutException) {
                throw new KafkaNoDisponibleException("Kafka no respondió a tiempo", causa);
            }
            if (causa instanceof RuntimeException r) {
                throw r;
            }
            throw new KafkaNoDisponibleException("Error al hablar con Kafka: " + causa, causa);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new KafkaNoDisponibleException("Interrumpido esperando a Kafka", e);
        } catch (java.util.concurrent.TimeoutException e) {
            throw new KafkaNoDisponibleException("Kafka no respondió en " + props.timeoutMs() + " ms", e);
        }
    }
}
