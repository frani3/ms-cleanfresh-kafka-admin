package com.cleanfresh.ms_cleanfresh_kafka_admin.controller;

import com.cleanfresh.ms_cleanfresh_kafka_admin.service.ConflictoException;
import com.cleanfresh.ms_cleanfresh_kafka_admin.service.KafkaNoDisponibleException;
import com.cleanfresh.ms_cleanfresh_kafka_admin.service.NoEncontradoException;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.GroupNotEmptyException;
import org.apache.kafka.common.errors.InvalidConfigurationException;
import org.apache.kafka.common.errors.InvalidPartitionsException;
import org.apache.kafka.common.errors.InvalidReplicationFactorException;
import org.apache.kafka.common.errors.InvalidRequestException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

/**
 * Traduce los errores de Kafka a respuestas claras: lo que el clúster rechaza por culpa de la solicitud sale con un código 4xx
 * (tópico existente 409, inexistente 404, configuración o particiones inválidas 400) y, si no responde, 503.
 */
@RestControllerAdvice
public class ErroresHandler {

    private static final Logger log = LoggerFactory.getLogger(ErroresHandler.class);

    @ExceptionHandler(TopicExistsException.class)
    public ProblemDetail yaExiste(TopicExistsException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, "El tópico ya existe");
    }

    @ExceptionHandler({UnknownTopicOrPartitionException.class, GroupIdNotFoundException.class, NoEncontradoException.class})
    public ProblemDetail noExiste(RuntimeException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND,
                e instanceof NoEncontradoException ? e.getMessage() : "No existe en Kafka");
    }

    @ExceptionHandler({InvalidTopicException.class, InvalidConfigurationException.class, InvalidPartitionsException.class,
            InvalidReplicationFactorException.class, InvalidRequestException.class, IllegalArgumentException.class})
    public ProblemDetail solicitudInvalida(RuntimeException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, "Solicitud inválida: " + e.getMessage());
    }

    @ExceptionHandler({GroupNotEmptyException.class, ConflictoException.class})
    public ProblemDetail conflicto(RuntimeException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT,
                e instanceof ConflictoException ? e.getMessage()
                        : "El consumer group tiene miembros activos: hay que detener a sus consumidores");
    }

    @ExceptionHandler(KafkaNoDisponibleException.class)
    public ProblemDetail kafkaCaido(KafkaNoDisponibleException e) {
        log.error("No se pudo hablar con Kafka: {}", e.getMessage());
        return ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE, "No se pudo conectar con el clúster de Kafka");
    }
}
