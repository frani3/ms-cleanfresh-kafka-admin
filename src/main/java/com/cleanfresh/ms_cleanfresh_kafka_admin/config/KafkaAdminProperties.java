package com.cleanfresh.ms_cleanfresh_kafka_admin.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Conexión al clúster Kafka y topología base (los tópicos del sistema con su política, retención, particiones y
 * réplicas). Todo viene de application.yaml: los nombres y parámetros no están repartidos en el código.
 */
@ConfigurationProperties(prefix = "kafka-admin")
public record KafkaAdminProperties(List<String> bootstrapServers, long timeoutMs, int particionesPorDefecto,
                                   int replicasPorDefecto, List<TopicoBase> topicosBase) {

    public KafkaAdminProperties {
        if (bootstrapServers == null || bootstrapServers.isEmpty()) {
            throw new IllegalArgumentException("kafka-admin.bootstrap-servers es obligatorio");
        }
        timeoutMs = timeoutMs <= 0 ? 15000 : timeoutMs;
        particionesPorDefecto = particionesPorDefecto <= 0 ? 3 : particionesPorDefecto;
        replicasPorDefecto = replicasPorDefecto <= 0 ? 3 : replicasPorDefecto;
        topicosBase = topicosBase == null ? List.of() : topicosBase;
    }

    /** Un tópico del sistema. {@code configuracion} son pares clave=valor (p. ej. cleanup.policy=compact,delete). */
    public record TopicoBase(String nombre, int particiones, int replicas, List<String> configuracion) {

        public TopicoBase {
            configuracion = configuracion == null ? List.of() : configuracion;
        }

        public Map<String, String> configuracionComoMapa() {
            Map<String, String> mapa = new LinkedHashMap<>();
            for (String par : configuracion) {
                int i = par.indexOf('=');
                if (i <= 0) {
                    throw new IllegalArgumentException("Configuración inválida en " + nombre + ": '" + par + "' (se esperaba clave=valor)");
                }
                mapa.put(par.substring(0, i).trim(), par.substring(i + 1).trim());
            }
            return mapa;
        }
    }

    public boolean esBase(String nombre) {
        return topicosBase.stream().anyMatch(t -> t.nombre().equals(nombre));
    }
}
