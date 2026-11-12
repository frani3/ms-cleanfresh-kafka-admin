package com.cleanfresh.ms_cleanfresh_kafka_admin.dto;

import java.util.List;

public record GrupoDetalle(String id, String estado, Integer coordinador, String asignador, List<MiembroInfo> miembros,
                           List<LagInfo> lag, long lagTotal) {
}
