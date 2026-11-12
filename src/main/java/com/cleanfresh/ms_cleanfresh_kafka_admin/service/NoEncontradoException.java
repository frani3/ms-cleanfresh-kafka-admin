package com.cleanfresh.ms_cleanfresh_kafka_admin.service;

/** No existe lo pedido (p. ej. un consumer group): 404. */
public class NoEncontradoException extends RuntimeException {

    public NoEncontradoException(String mensaje) {
        super(mensaje);
    }
}
