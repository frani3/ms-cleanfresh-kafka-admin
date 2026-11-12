package com.cleanfresh.ms_cleanfresh_kafka_admin.dto;

public record TopicResumen(String nombre, int particiones, int replicas, boolean interno, String politica, String retencionMs) {
}
