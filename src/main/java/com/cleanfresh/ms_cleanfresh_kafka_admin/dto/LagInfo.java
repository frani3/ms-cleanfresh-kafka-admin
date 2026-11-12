package com.cleanfresh.ms_cleanfresh_kafka_admin.dto;

public record LagInfo(String topico, int particion, long offsetConfirmado, long offsetFinal, long lag) {
}
