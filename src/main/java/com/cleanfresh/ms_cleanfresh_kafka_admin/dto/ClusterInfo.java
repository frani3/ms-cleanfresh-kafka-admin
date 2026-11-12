package com.cleanfresh.ms_cleanfresh_kafka_admin.dto;

import java.util.List;

public record ClusterInfo(String clusterId, Integer controlador, List<BrokerInfo> brokers) {
}
