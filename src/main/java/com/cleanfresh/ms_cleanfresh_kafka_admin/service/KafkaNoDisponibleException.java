package com.cleanfresh.ms_cleanfresh_kafka_admin.service;

/** Kafka no respondió (clúster caído o sin brokers alcanzables): 503. */
public class KafkaNoDisponibleException extends RuntimeException {

    public KafkaNoDisponibleException(String mensaje, Throwable causa) {
        super(mensaje, causa);
    }
}
