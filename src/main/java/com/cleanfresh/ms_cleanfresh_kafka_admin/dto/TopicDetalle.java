package com.cleanfresh.ms_cleanfresh_kafka_admin.dto;

import java.util.List;
import java.util.Map;

/** {@code configuracion} son las configuraciones propias del tópico (las que difieren del valor por defecto del broker). */
public record TopicDetalle(String nombre, boolean interno, List<ParticionInfo> particiones, Map<String, String> configuracion) {
}
