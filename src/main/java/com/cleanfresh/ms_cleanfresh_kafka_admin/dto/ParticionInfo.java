package com.cleanfresh.ms_cleanfresh_kafka_admin.dto;

import java.util.List;

public record ParticionInfo(int particion, Integer lider, List<Integer> replicas, List<Integer> isr) {
}
