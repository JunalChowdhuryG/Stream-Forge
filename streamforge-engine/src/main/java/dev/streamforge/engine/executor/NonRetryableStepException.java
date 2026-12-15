package dev.streamforge.engine.executor;

/** Fallo determinista de un paso (calidad bajo el umbral, demasiadas filas rechazadas...): reintentar no lo arregla. */
public class NonRetryableStepException extends RuntimeException {
    public NonRetryableStepException(String message) {
        super(message);
    }
}