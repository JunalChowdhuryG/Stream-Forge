package dev.streamforge.engine.executor;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

@DisplayName("RowCondition - condicion del transform filter")
class RowConditionTest {

    private static Map<String, Object> row(String status, Object amount) {
        Map<String, Object> r = new HashMap<>();
        r.put("status", status);
        r.put("total_amount", amount);
        return r;
    }

    @Test
    @DisplayName("la condicion del pipeline de ejemplo excluye cancelados y montos en cero")
    void condicionDelEjemplo() {
        RowCondition c = RowCondition.parse("status != 'CANCELLED' AND total_amount > 0");
        assertTrue(c.test(row("PAID", new BigDecimal("120.50"))));
        assertFalse(c.test(row("CANCELLED", new BigDecimal("999.00"))));
        assertFalse(c.test(row("PAID", BigDecimal.ZERO)));
    }

    @Test
    @DisplayName("OR combina alternativas y AND tiene prioridad")
    void orYPrioridad() {
        RowCondition c = RowCondition.parse("status = 'PAID' OR status = 'SHIPPED' AND total_amount >= 100");
        assertTrue(c.test(row("PAID", 5)));
        assertTrue(c.test(row("SHIPPED", 150)));
        assertFalse(c.test(row("SHIPPED", 50)));
    }

    @Test
    @DisplayName("un campo nulo nunca cumple la comparacion")
    void nulos() {
        RowCondition c = RowCondition.parse("status != 'CANCELLED'");
        assertFalse(c.test(row(null, 10)));
    }

    @Test
    @DisplayName("condiciones no soportadas fallan con mensaje claro")
    void noSoportadas() {
        assertThrows(IllegalArgumentException.class, () -> RowCondition.parse("status LIKE 'A%'"));
        assertThrows(IllegalArgumentException.class, () -> RowCondition.parse(" "));
        assertThrows(IllegalArgumentException.class, () -> RowCondition.parse("total_amount > abc"));
    }
}