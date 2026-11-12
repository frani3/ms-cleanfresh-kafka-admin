package com.cleanfresh.ms_cleanfresh_kafka_admin;

import com.cleanfresh.ms_cleanfresh_kafka_admin.config.KafkaAdminProperties;
import com.cleanfresh.ms_cleanfresh_kafka_admin.config.KafkaAdminProperties.TopicoBase;
import com.cleanfresh.ms_cleanfresh_kafka_admin.dto.GrupoDetalle;
import com.cleanfresh.ms_cleanfresh_kafka_admin.dto.Metricas;
import com.cleanfresh.ms_cleanfresh_kafka_admin.dto.ResetOffsetsRequest;
import com.cleanfresh.ms_cleanfresh_kafka_admin.dto.Resultado;
import com.cleanfresh.ms_cleanfresh_kafka_admin.dto.TopicRequest;
import com.cleanfresh.ms_cleanfresh_kafka_admin.service.ConflictoException;
import com.cleanfresh.ms_cleanfresh_kafka_admin.service.KafkaAdminService;
import com.cleanfresh.ms_cleanfresh_kafka_admin.service.KafkaNoDisponibleException;
import com.cleanfresh.ms_cleanfresh_kafka_admin.service.NoEncontradoException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.ConsumerGroupListing;
import org.apache.kafka.clients.admin.CreatePartitionsResult;
import org.apache.kafka.clients.admin.CreateTopicsResult;
import org.apache.kafka.clients.admin.DeleteTopicsResult;
import org.apache.kafka.clients.admin.DescribeConsumerGroupsResult;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.AlterConfigsResult;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsResult;
import org.apache.kafka.clients.admin.ListConsumerGroupsResult;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.ListTopicsResult;
import org.apache.kafka.clients.admin.MemberAssignment;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.GroupState;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicCollection;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class KafkaAdminServiceTests {

    private final Admin admin = mock(Admin.class);
    private final Node nodo = new Node(1, "localhost", 9092);
    private KafkaAdminService servicio;

    @BeforeEach
    void preparar() {
        servicio = new KafkaAdminService(admin, propiedades(List.of(
                new TopicoBase("orders.events", 3, 3, List.of("cleanup.policy=delete", "retention.ms=604800000")),
                new TopicoBase("audit.timeline", 3, 3, List.of("cleanup.policy=compact,delete")))));
    }

    private static KafkaAdminProperties propiedades(List<TopicoBase> base) {
        return new KafkaAdminProperties(List.of("localhost:9092"), 2000, 3, 3, base);
    }

    // ------------------------------------------------------------------ tópicos

    @Test
    @SuppressWarnings("unchecked")
    void crearTopicoSinCuerpoUsaTresParticionesYTresReplicas() {
        CreateTopicsResult resultado = mock(CreateTopicsResult.class);
        when(resultado.all()).thenReturn(KafkaFuture.completedFuture(null));
        when(admin.createTopics(anyCollection())).thenReturn(resultado);

        Resultado r = servicio.crearTopico("pagos.events", null);

        ArgumentCaptor<Collection<NewTopic>> captor = ArgumentCaptor.forClass(Collection.class);
        verify(admin).createTopics(captor.capture());
        NewTopic creado = captor.getValue().iterator().next();
        assertEquals("pagos.events", creado.name());
        assertEquals(3, creado.numPartitions());
        assertEquals(3, creado.replicationFactor());
        assertEquals("tópico creado", r.accion());
    }

    @Test
    @SuppressWarnings("unchecked")
    void crearTopicoConConfiguracionLaEnviaAlClúster() {
        CreateTopicsResult resultado = mock(CreateTopicsResult.class);
        when(resultado.all()).thenReturn(KafkaFuture.completedFuture(null));
        when(admin.createTopics(anyCollection())).thenReturn(resultado);

        servicio.crearTopico("pagos.events", new TopicRequest(6, 2, Map.of("retention.ms", "3600000")));

        ArgumentCaptor<Collection<NewTopic>> captor = ArgumentCaptor.forClass(Collection.class);
        verify(admin).createTopics(captor.capture());
        NewTopic creado = captor.getValue().iterator().next();
        assertEquals(6, creado.numPartitions());
        assertEquals(2, creado.replicationFactor());
        assertEquals(Map.of("retention.ms", "3600000"), creado.configs());
    }

    @Test
    void crearTopicoRechazaParticionesOReplicasInvalidas() {
        assertThrows(IllegalArgumentException.class, () -> servicio.crearTopico("x", new TopicRequest(0, 3, null)));
        assertThrows(IllegalArgumentException.class, () -> servicio.crearTopico("x", new TopicRequest(3, 0, null)));
        verify(admin, never()).createTopics(anyCollection());
    }

    @Test
    void actualizarConfiguracionSinDatosFalla() {
        assertThrows(IllegalArgumentException.class, () -> servicio.actualizarConfiguracion("orders.events", Map.of()));
        assertThrows(IllegalArgumentException.class, () -> servicio.actualizarConfiguracion("orders.events", null));
    }

    @Test
    @SuppressWarnings("unchecked")
    void actualizarConfiguracionUsaSetIncremental() {
        AlterConfigsResult resultado = mock(AlterConfigsResult.class);
        when(resultado.all()).thenReturn(KafkaFuture.completedFuture(null));
        when(admin.incrementalAlterConfigs(anyMap())).thenReturn(resultado);

        servicio.actualizarConfiguracion("orders.events", Map.of("retention.ms", "1000"));

        ArgumentCaptor<Map<ConfigResource, Collection<AlterConfigOp>>> captor = ArgumentCaptor.forClass(Map.class);
        verify(admin).incrementalAlterConfigs(captor.capture());
        Collection<AlterConfigOp> ops = captor.getValue().get(new ConfigResource(ConfigResource.Type.TOPIC, "orders.events"));
        AlterConfigOp op = ops.iterator().next();
        assertEquals(AlterConfigOp.OpType.SET, op.opType());
        assertEquals("retention.ms", op.configEntry().name());
        assertEquals("1000", op.configEntry().value());
    }

    @Test
    @SuppressWarnings("unchecked")
    void restablecerConfiguracionUsaDelete() {
        AlterConfigsResult resultado = mock(AlterConfigsResult.class);
        when(resultado.all()).thenReturn(KafkaFuture.completedFuture(null));
        when(admin.incrementalAlterConfigs(anyMap())).thenReturn(resultado);

        servicio.restablecerConfiguracion("orders.events", "retention.ms");

        ArgumentCaptor<Map<ConfigResource, Collection<AlterConfigOp>>> captor = ArgumentCaptor.forClass(Map.class);
        verify(admin).incrementalAlterConfigs(captor.capture());
        AlterConfigOp op = captor.getValue().values().iterator().next().iterator().next();
        assertEquals(AlterConfigOp.OpType.DELETE, op.opType());
    }

    @Test
    void aumentarParticionesNoPermiteReducirNiIgualar() {
        topicoConParticiones("orders.events", 3);

        assertThrows(IllegalArgumentException.class, () -> servicio.aumentarParticiones("orders.events", 2));
        assertThrows(IllegalArgumentException.class, () -> servicio.aumentarParticiones("orders.events", 3));
        assertThrows(IllegalArgumentException.class, () -> servicio.aumentarParticiones("orders.events", null));
        verify(admin, never()).createPartitions(anyMap());
    }

    @Test
    void aumentarParticionesLlamaAlClusterSiElTotalEsMayor() {
        topicoConParticiones("orders.events", 3);
        CreatePartitionsResult resultado = mock(CreatePartitionsResult.class);
        when(resultado.all()).thenReturn(KafkaFuture.completedFuture(null));
        when(admin.createPartitions(anyMap())).thenReturn(resultado);

        Resultado r = servicio.aumentarParticiones("orders.events", 6);

        assertEquals(List.of("orders.events: 3 -> 6"), r.detalle());
        verify(admin).createPartitions(anyMap());
    }

    @Test
    void eliminarUnTopicoBaseSinForceEsConflicto() {
        assertThrows(ConflictoException.class, () -> servicio.eliminarTopico("orders.events", false));
        verify(admin, never()).deleteTopics(any(TopicCollection.class));
    }

    @Test
    void eliminarUnTopicoBaseConForceOUnoNormalLoElimina() {
        DeleteTopicsResult resultado = mock(DeleteTopicsResult.class);
        when(resultado.all()).thenReturn(KafkaFuture.completedFuture(null));
        when(admin.deleteTopics(any(TopicCollection.class))).thenReturn(resultado);

        servicio.eliminarTopico("orders.events", true);
        servicio.eliminarTopico("prueba", false);

        verify(admin, org.mockito.Mockito.times(2)).deleteTopics(any(TopicCollection.class));
    }

    @Test
    @SuppressWarnings("unchecked")
    void declararBaseCreaLosQueFaltanYCorrigeLosQueExisten() {
        ListTopicsResult listado = mock(ListTopicsResult.class);
        when(listado.names()).thenReturn(KafkaFuture.completedFuture(Set.of("orders.events")));
        when(admin.listTopics()).thenReturn(listado);
        CreateTopicsResult creado = mock(CreateTopicsResult.class);
        when(creado.all()).thenReturn(KafkaFuture.completedFuture(null));
        when(admin.createTopics(anyCollection())).thenReturn(creado);
        AlterConfigsResult alterado = mock(AlterConfigsResult.class);
        when(alterado.all()).thenReturn(KafkaFuture.completedFuture(null));
        when(admin.incrementalAlterConfigs(anyMap())).thenReturn(alterado);
        topicoConParticiones("orders.events", 3);

        Resultado r = servicio.declararBase();

        ArgumentCaptor<Collection<NewTopic>> captor = ArgumentCaptor.forClass(Collection.class);
        verify(admin).createTopics(captor.capture());
        NewTopic nuevo = captor.getValue().iterator().next();
        assertEquals("audit.timeline", nuevo.name());
        // la coma de cleanup.policy=compact,delete no se parte
        assertEquals("compact,delete", nuevo.configs().get("cleanup.policy"));
        verify(admin).incrementalAlterConfigs(anyMap());
        assertEquals(List.of("existe orders.events: configuración corregida", "creado audit.timeline"), r.detalle());
    }

    // ------------------------------------------------------------------ consumer groups

    @Test
    void elLagEsLaDiferenciaEntreElOffsetFinalYElConfirmado() {
        TopicPartition p0 = new TopicPartition("orders.events", 0);
        TopicPartition p1 = new TopicPartition("orders.events", 1);
        grupoActivo("reportes-kpis", GroupState.STABLE, p0, p1);
        ListConsumerGroupOffsetsResult offsets = mock(ListConsumerGroupOffsetsResult.class);
        when(offsets.partitionsToOffsetAndMetadata()).thenReturn(KafkaFuture.completedFuture(
                Map.of(p0, new OffsetAndMetadata(4), p1, new OffsetAndMetadata(10))));
        when(admin.listConsumerGroupOffsets(anyString())).thenReturn(offsets);
        finalesDeOffsets(Map.of(p0, 9L, p1, 10L));

        GrupoDetalle g = servicio.grupo("reportes-kpis");

        assertEquals("STABLE", g.estado().toUpperCase());
        assertEquals(5, g.lagTotal());
        assertEquals(List.of(5L, 0L), g.lag().stream().map(l -> l.lag()).toList());
        assertEquals(1, g.miembros().size());
        assertEquals(List.of("orders.events-0", "orders.events-1"), g.miembros().get(0).asignaciones());
    }

    @Test
    void unGrupoInexistenteEsNoEncontrado() {
        ConsumerGroupDescription muerto = mock(ConsumerGroupDescription.class);
        when(muerto.groupState()).thenReturn(GroupState.DEAD);
        when(muerto.members()).thenReturn(List.of());
        DescribeConsumerGroupsResult describe = mock(DescribeConsumerGroupsResult.class);
        when(describe.all()).thenReturn(KafkaFuture.completedFuture(Map.of("fantasma", muerto)));
        when(admin.describeConsumerGroups(anyCollection())).thenReturn(describe);

        assertThrows(NoEncontradoException.class, () -> servicio.grupo("fantasma"));
    }

    @Test
    void resetearOffsetsValidaLaSolicitud() {
        assertThrows(IllegalArgumentException.class, () -> servicio.resetearOffsets("g", null));
        assertThrows(IllegalArgumentException.class, () -> servicio.resetearOffsets("g", new ResetOffsetsRequest(null, "earliest", null)));
        assertThrows(IllegalArgumentException.class, () -> servicio.resetearOffsets("g", new ResetOffsetsRequest("orders.events", "mañana", null)));
        assertThrows(IllegalArgumentException.class, () -> servicio.resetearOffsets("g", new ResetOffsetsRequest("orders.events", "offset", null)));
        assertThrows(IllegalArgumentException.class, () -> servicio.resetearOffsets("g", new ResetOffsetsRequest("orders.events", "offset", -3L)));
        verify(admin, never()).alterConsumerGroupOffsets(anyString(), anyMap());
    }

    // ------------------------------------------------------------------ métricas y errores

    @Test
    void lasMetricasAvisanDeUnDltConMensajesYDeParticionesSubReplicadas() {
        ListTopicsResult listado = mock(ListTopicsResult.class);
        when(listado.names()).thenReturn(KafkaFuture.completedFuture(Set.of("orders.events", "orders.events.reportes.DLT")));
        when(admin.listTopics()).thenReturn(listado);
        TopicPartitionInfo sana = new TopicPartitionInfo(0, nodo, List.of(nodo), List.of(nodo));
        Node otro = new Node(2, "localhost", 9093);
        TopicPartitionInfo cojea = new TopicPartitionInfo(0, nodo, List.of(nodo, otro), List.of(nodo));
        DescribeTopicsResult describe = mock(DescribeTopicsResult.class);
        when(describe.allTopicNames()).thenReturn(KafkaFuture.completedFuture(Map.of(
                "orders.events", new TopicDescription("orders.events", false, List.of(cojea)),
                "orders.events.reportes.DLT", new TopicDescription("orders.events.reportes.DLT", false, List.of(sana)))));
        when(admin.describeTopics(anyCollection())).thenReturn(describe);
        TopicPartition ordenes = new TopicPartition("orders.events", 0);
        TopicPartition dlt = new TopicPartition("orders.events.reportes.DLT", 0);
        ListOffsetsResult inicio = offsets(Map.of(ordenes, 0L, dlt, 0L));
        ListOffsetsResult fin = offsets(Map.of(ordenes, 7L, dlt, 2L));
        when(admin.listOffsets(anyMap())).thenReturn(inicio, fin);
        ListConsumerGroupsResult sinGrupos = mock(ListConsumerGroupsResult.class);
        when(sinGrupos.all()).thenReturn(KafkaFuture.completedFuture(List.<ConsumerGroupListing>of()));
        when(admin.listConsumerGroups()).thenReturn(sinGrupos);

        Metricas m = servicio.metricas();

        assertTrue(m.hayAlerta());
        assertEquals(List.of("orders.events.reportes.DLT"), m.dltConMensajes());
        assertEquals(1, m.particionesSubReplicadas());
        assertEquals(7, m.topicos().stream().filter(t -> t.nombre().equals("orders.events")).findFirst().orElseThrow().mensajes());
    }

    @Test
    void sinProblemasLasMetricasNoAlertan() {
        ListTopicsResult listado = mock(ListTopicsResult.class);
        when(listado.names()).thenReturn(KafkaFuture.completedFuture(Set.of()));
        when(admin.listTopics()).thenReturn(listado);
        ListConsumerGroupsResult sinGrupos = mock(ListConsumerGroupsResult.class);
        when(sinGrupos.all()).thenReturn(KafkaFuture.completedFuture(List.<ConsumerGroupListing>of()));
        when(admin.listConsumerGroups()).thenReturn(sinGrupos);

        assertFalse(servicio.metricas().hayAlerta());
    }

    @Test
    void unTimeoutDeKafkaSeTraduceAKafkaNoDisponible() {
        KafkaFutureImpl<Set<String>> falla = new KafkaFutureImpl<>();
        falla.completeExceptionally(new TimeoutException("sin brokers"));
        ListTopicsResult listado = mock(ListTopicsResult.class);
        when(listado.names()).thenReturn(falla);
        when(admin.listTopics()).thenReturn(listado);

        assertThrows(KafkaNoDisponibleException.class, () -> servicio.declararBase());
    }

    @Test
    void losErroresDeLaSolicitudSeRelanzanTalCualParaQueElHandlerLosTraduzca() {
        KafkaFutureImpl<Void> falla = new KafkaFutureImpl<>();
        falla.completeExceptionally(new org.apache.kafka.common.errors.TopicExistsException("ya existe"));
        CreateTopicsResult resultado = mock(CreateTopicsResult.class);
        when(resultado.all()).thenReturn(falla);
        when(admin.createTopics(anyCollection())).thenReturn(resultado);

        assertThrows(org.apache.kafka.common.errors.TopicExistsException.class, () -> servicio.crearTopico("orders.events", null));
    }

    // ------------------------------------------------------------------ auxiliares

    private void topicoConParticiones(String nombre, int cantidad) {
        List<TopicPartitionInfo> particiones = new java.util.ArrayList<>();
        for (int i = 0; i < cantidad; i++) {
            particiones.add(new TopicPartitionInfo(i, nodo, List.of(nodo), List.of(nodo)));
        }
        DescribeTopicsResult describe = mock(DescribeTopicsResult.class);
        when(describe.allTopicNames()).thenReturn(KafkaFuture.completedFuture(Map.of(nombre, new TopicDescription(nombre, false, particiones))));
        when(admin.describeTopics(anyCollection())).thenReturn(describe);
    }

    private void grupoActivo(String id, GroupState estado, TopicPartition... asignadas) {
        MemberAssignment asignacion = new MemberAssignment(Set.of(asignadas));
        MemberDescription miembro = new MemberDescription("consumidor-1", "reportes-0", "/127.0.0.1", asignacion);
        ConsumerGroupDescription d = mock(ConsumerGroupDescription.class);
        when(d.groupId()).thenReturn(id);
        when(d.groupState()).thenReturn(estado);
        when(d.members()).thenReturn(List.of(miembro));
        when(d.partitionAssignor()).thenReturn("range");
        when(d.coordinator()).thenReturn(nodo);
        DescribeConsumerGroupsResult describe = mock(DescribeConsumerGroupsResult.class);
        when(describe.all()).thenReturn(KafkaFuture.completedFuture(Map.of(id, d)));
        when(admin.describeConsumerGroups(anyCollection())).thenReturn(describe);
    }

    private void finalesDeOffsets(Map<TopicPartition, Long> finales) {
        ListOffsetsResult resultado = offsets(finales);
        when(admin.listOffsets(anyMap())).thenReturn(resultado);
    }

    private static ListOffsetsResult offsets(Map<TopicPartition, Long> valores) {
        Map<TopicPartition, ListOffsetsResultInfo> info = new java.util.HashMap<>();
        valores.forEach((tp, v) -> info.put(tp, new ListOffsetsResultInfo(v, 0L, java.util.Optional.empty())));
        ListOffsetsResult r = mock(ListOffsetsResult.class);
        when(r.all()).thenReturn(KafkaFuture.completedFuture(info));
        return r;
    }
}
