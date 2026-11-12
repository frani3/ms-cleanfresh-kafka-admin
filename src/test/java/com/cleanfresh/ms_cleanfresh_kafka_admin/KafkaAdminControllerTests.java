package com.cleanfresh.ms_cleanfresh_kafka_admin;

import com.cleanfresh.ms_cleanfresh_kafka_admin.controller.ErroresHandler;
import com.cleanfresh.ms_cleanfresh_kafka_admin.controller.KafkaAdminController;
import com.cleanfresh.ms_cleanfresh_kafka_admin.dto.Resultado;
import com.cleanfresh.ms_cleanfresh_kafka_admin.dto.TopicRequest;
import com.cleanfresh.ms_cleanfresh_kafka_admin.dto.TopicResumen;
import com.cleanfresh.ms_cleanfresh_kafka_admin.service.ConflictoException;
import com.cleanfresh.ms_cleanfresh_kafka_admin.service.KafkaAdminService;
import com.cleanfresh.ms_cleanfresh_kafka_admin.service.KafkaNoDisponibleException;
import com.cleanfresh.ms_cleanfresh_kafka_admin.service.NoEncontradoException;
import org.apache.kafka.common.errors.GroupNotEmptyException;
import org.apache.kafka.common.errors.InvalidConfigurationException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.util.List;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class KafkaAdminControllerTests {

    private final KafkaAdminService servicio = mock(KafkaAdminService.class);
    private MockMvc mvc;

    @BeforeEach
    void preparar() {
        mvc = MockMvcBuilders.standaloneSetup(new KafkaAdminController(servicio)).setControllerAdvice(new ErroresHandler()).build();
    }

    @Test
    void listaLosTopicos() throws Exception {
        when(servicio.topicos(false)).thenReturn(List.of(new TopicResumen("orders.events", 3, 3, false, "delete", "604800000")));

        mvc.perform(get("/api/kafka/topics"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].nombre").value("orders.events"))
                .andExpect(jsonPath("$[0].particiones").value(3))
                .andExpect(jsonPath("$[0].replicas").value(3));
    }

    @Test
    void crearTopicoSinCuerpoLlamaAlServicioConNull() throws Exception {
        when(servicio.crearTopico("pagos.events", null)).thenReturn(new Resultado("tópico creado", List.of("pagos.events")));

        mvc.perform(post("/api/kafka/topics/pagos.events"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.accion").value("tópico creado"));
    }

    @Test
    void crearTopicoConCuerpo() throws Exception {
        when(servicio.crearTopico(eq("pagos.events"), any(TopicRequest.class))).thenReturn(new Resultado("tópico creado", List.of()));

        mvc.perform(post("/api/kafka/topics/pagos.events").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"particiones\":6,\"replicas\":3,\"configuracion\":{\"retention.ms\":\"1000\"}}"))
                .andExpect(status().isOk());
        verify(servicio).crearTopico(eq("pagos.events"), any(TopicRequest.class));
    }

    @Test
    void unTopicoQueYaExisteEsConflicto() throws Exception {
        when(servicio.crearTopico(eq("orders.events"), any())).thenThrow(new TopicExistsException("ya existe"));

        mvc.perform(post("/api/kafka/topics/orders.events"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.detail").value("El tópico ya existe"));
    }

    @Test
    void unTopicoInexistenteEs404() throws Exception {
        when(servicio.topico("fantasma")).thenThrow(new UnknownTopicOrPartitionException());

        mvc.perform(get("/api/kafka/topics/fantasma")).andExpect(status().isNotFound());
    }

    @Test
    void unaConfiguracionInvalidaEs400() throws Exception {
        when(servicio.actualizarConfiguracion(eq("orders.events"), any())).thenThrow(new InvalidConfigurationException("valor inválido"));

        mvc.perform(put("/api/kafka/topics/orders.events/config").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"configuracion\":{\"cleanup.policy\":\"nada\"}}"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void unaSolicitudInvalidaDelServicioEs400() throws Exception {
        when(servicio.aumentarParticiones(eq("orders.events"), any())).thenThrow(new IllegalArgumentException("solo se pueden aumentar"));

        mvc.perform(put("/api/kafka/topics/orders.events/partitions").contentType(MediaType.APPLICATION_JSON).content("{\"particiones\":1}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.detail").value("Solicitud inválida: solo se pueden aumentar"));
    }

    @Test
    void eliminarUnTopicoBaseSinForceEsConflicto() throws Exception {
        when(servicio.eliminarTopico("orders.events", false)).thenThrow(new ConflictoException("es un tópico base"));

        mvc.perform(delete("/api/kafka/topics/orders.events"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.detail").value("es un tópico base"));
    }

    @Test
    void forceSeLeePorQueryParam() throws Exception {
        when(servicio.eliminarTopico("orders.events", true)).thenReturn(new Resultado("tópico eliminado", List.of("orders.events")));

        mvc.perform(delete("/api/kafka/topics/orders.events").param("force", "true")).andExpect(status().isOk());
    }

    @Test
    void unGrupoConMiembrosNoSeElimina() throws Exception {
        when(servicio.eliminarGrupo("reportes-kpis")).thenThrow(new GroupNotEmptyException("activo"));

        mvc.perform(delete("/api/kafka/groups/reportes-kpis")).andExpect(status().isConflict());
    }

    @Test
    void unGrupoInexistenteEs404() throws Exception {
        when(servicio.grupo("fantasma")).thenThrow(new NoEncontradoException("No existe el consumer group fantasma"));

        mvc.perform(get("/api/kafka/groups/fantasma"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.detail").value("No existe el consumer group fantasma"));
    }

    @Test
    void siKafkaNoRespondeEs503() throws Exception {
        when(servicio.cluster()).thenThrow(new KafkaNoDisponibleException("sin brokers", null));

        mvc.perform(get("/api/kafka/cluster"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.detail").value("No se pudo conectar con el clúster de Kafka"));
    }
}
