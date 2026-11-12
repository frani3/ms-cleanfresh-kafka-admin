package com.cleanfresh.ms_cleanfresh_kafka_admin;

import com.cleanfresh.ms_cleanfresh_kafka_admin.config.KafkaAdminProperties;
import com.cleanfresh.ms_cleanfresh_kafka_admin.config.KafkaAdminProperties.TopicoBase;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class KafkaAdminPropertiesTests {

    @Test
    void laConfiguracionDelTopicoSeLeeComoClaveValorSinPartirLasComasDelValor() {
        TopicoBase t = new TopicoBase("audit.timeline", 3, 3, List.of("cleanup.policy=compact,delete", "retention.ms=2592000000"));

        assertEquals(Map.of("cleanup.policy", "compact,delete", "retention.ms", "2592000000"), t.configuracionComoMapa());
    }

    @Test
    void unaConfiguracionSinIgualEsInvalida() {
        TopicoBase t = new TopicoBase("x", 3, 3, List.of("sin-igual"));

        assertThrows(IllegalArgumentException.class, t::configuracionComoMapa);
    }

    @Test
    void sinBootstrapServersNoArranca() {
        assertThrows(IllegalArgumentException.class, () -> new KafkaAdminProperties(List.of(), 1000, 3, 3, List.of()));
        assertThrows(IllegalArgumentException.class, () -> new KafkaAdminProperties(null, 1000, 3, 3, List.of()));
    }

    @Test
    void losValoresNoPositivosTomanSusDefectos() {
        KafkaAdminProperties p = new KafkaAdminProperties(List.of("localhost:9092"), 0, 0, 0, null);

        assertEquals(15000, p.timeoutMs());
        assertEquals(3, p.particionesPorDefecto());
        assertEquals(3, p.replicasPorDefecto());
        assertTrue(p.topicosBase().isEmpty());
    }

    @Test
    void esBaseReconoceLosTopicosDeLaTopologia() {
        KafkaAdminProperties p = new KafkaAdminProperties(List.of("localhost:9092"), 1000, 3, 3,
                List.of(new TopicoBase("orders.events", 3, 3, List.of())));

        assertTrue(p.esBase("orders.events"));
        assertFalse(p.esBase("otro"));
    }
}
