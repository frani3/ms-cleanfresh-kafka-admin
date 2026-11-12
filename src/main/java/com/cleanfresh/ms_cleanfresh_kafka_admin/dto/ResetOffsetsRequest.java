package com.cleanfresh.ms_cleanfresh_kafka_admin.dto;

/** {@code destino}: earliest, latest o offset (en ese caso {@code offset} es obligatorio). */
public record ResetOffsetsRequest(String topico, String destino, Long offset) {
}
