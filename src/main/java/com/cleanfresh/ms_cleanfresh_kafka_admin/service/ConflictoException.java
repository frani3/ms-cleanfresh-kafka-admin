package com.cleanfresh.ms_cleanfresh_kafka_admin.service;

/** La operación choca con el estado actual (p. ej. eliminar un tópico base sin force): 409. */
public class ConflictoException extends RuntimeException {

    public ConflictoException(String mensaje) {
        super(mensaje);
    }
}
