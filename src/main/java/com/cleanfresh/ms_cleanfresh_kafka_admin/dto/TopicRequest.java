package com.cleanfresh.ms_cleanfresh_kafka_admin.dto;

import java.util.Map;

/** Todos los campos son opcionales: sin ellos se usan 3 particiones, 3 réplicas y la configuración del broker. */
public record TopicRequest(Integer particiones, Integer replicas, Map<String, String> configuracion) {
}
