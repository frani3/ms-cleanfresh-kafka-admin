package com.cleanfresh.ms_cleanfresh_kafka_admin.dto;

import java.util.List;

/**
 * {@code hayAlerta} es verdadero si algún tópico DLT tiene mensajes (algo no se pudo procesar) o hay particiones con menos
 * réplicas sincronizadas que las definidas (un broker caído o atrasado).
 */
public record Metricas(List<TopicoMetrica> topicos, List<GrupoMetrica> grupos, List<String> dltConMensajes,
                       int particionesSubReplicadas, boolean hayAlerta) {
}
