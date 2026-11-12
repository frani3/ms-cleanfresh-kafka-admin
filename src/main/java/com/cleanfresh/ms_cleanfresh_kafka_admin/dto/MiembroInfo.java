package com.cleanfresh.ms_cleanfresh_kafka_admin.dto;

import java.util.List;

public record MiembroInfo(String memberId, String clientId, String host, List<String> asignaciones) {
}
