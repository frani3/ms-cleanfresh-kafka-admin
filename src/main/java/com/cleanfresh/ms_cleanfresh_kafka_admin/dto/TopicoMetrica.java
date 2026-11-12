package com.cleanfresh.ms_cleanfresh_kafka_admin.dto;

public record TopicoMetrica(String nombre, int particiones, long mensajes, int particionesSubReplicadas) {
}
