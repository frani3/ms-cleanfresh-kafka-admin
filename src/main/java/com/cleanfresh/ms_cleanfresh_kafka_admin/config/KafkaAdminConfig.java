package com.cleanfresh.ms_cleanfresh_kafka_admin.config;

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.Admin;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class KafkaAdminConfig {

    /** Cliente de administración compartido; Spring lo cierra al apagar el servicio. */
    @Bean(destroyMethod = "close")
    public Admin kafkaAdmin(KafkaAdminProperties props) {
        Map<String, Object> config = new HashMap<>();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, String.join(",", props.bootstrapServers()));
        config.put(CommonClientConfigs.CLIENT_ID_CONFIG, "ms-cleanfresh-kafka-admin");
        config.put(CommonClientConfigs.REQUEST_TIMEOUT_MS_CONFIG, (int) props.timeoutMs());
        config.put(CommonClientConfigs.DEFAULT_API_TIMEOUT_MS_CONFIG, (int) props.timeoutMs());
        return Admin.create(config);
    }
}
