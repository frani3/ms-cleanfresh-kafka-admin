package com.cleanfresh.ms_cleanfresh_kafka_admin;

import com.cleanfresh.ms_cleanfresh_kafka_admin.config.KafkaAdminProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

@SpringBootApplication
@EnableConfigurationProperties(KafkaAdminProperties.class)
public class MsCleanfreshKafkaAdminApplication {

	public static void main(String[] args) {
		SpringApplication.run(MsCleanfreshKafkaAdminApplication.class, args);
	}

}
