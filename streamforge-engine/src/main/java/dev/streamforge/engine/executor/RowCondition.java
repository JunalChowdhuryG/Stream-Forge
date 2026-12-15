package dev.streamforge.engine.executor;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Condicion de filtro minima para el transform "filter".
 * Soporta comparaciones campo OPERADOR literal unidas con AND / OR (AND tiene prioridad).
 *   operadores: =  ==  !=  <>  >  >=  <  <=
 *   literales:  'texto'  o  numeros (12, 0.5)
 * Ejemplo: status != 'CANCELLED' AND total_amount > 0
 * Limitaciones: sin parentesis y sin las palabras AND / OR dentro de un texto entre comillas.
 * Si el campo es nulo, la comparacion es falsa (como en SQL).
 */
public final class RowCondition {

    private static final Pattern TERM =
            Pattern.compile("^\\s*([A-Za-z_][A-Za-z0-9_]*)\\s*(!=|<>|>=|<=|==|=|>|<)\\s*(.+?)\\s*$");

    private record Term(String field, String op, Object literal) {}

    private final List<List<Term>> orOfAnds;

    private RowCondition(List<List<Term>> orOfAnds) {
        this.orOfAnds = orOfAnds;
    }

    public static RowCondition parse(String expression) {
        if (expression == null || expression.isBlank()) {
            throw new IllegalArgumentException("La condicion del filtro esta vacia");
        }
        List<List<Term>> ors = new ArrayList<>();
        for (String orPart : expression.split("(?i)\\s+OR\\s+")) {
            List<Term> ands = new ArrayList<>();
            for (String andPart : orPart.split("(?i)\\s+AND\\s+")) {
                ands.add(parseTerm(andPart, expression));
            }
            ors.add(ands);
        }
        return new RowCondition(ors);
    }

    private static Term parseTerm(String text, String whole) {
        Matcher m = TERM.matcher(text);
        if (!m.matches()) {
            throw new IllegalArgumentException(
                    "Condicion no soportada: '" + text.trim() + "' (en: " + whole + ")");
        }
        String raw = m.group(3);
        Object literal;
        if (raw.length() >= 2 && raw.startsWith("'") && raw.endsWith("'")) {
            literal = raw.substring(1, raw.length() - 1).replace("''", "'");
        } else {
            try {
                literal = new BigDecimal(raw);
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException(
                        "Literal no soportado: " + raw + " (use 'texto' o un numero)");
            }
        }
        return new Term(m.group(1), m.group(2), literal);
    }

    public boolean test(Map<String, Object> row) {
        for (List<Term> ands : orOfAnds) {
            boolean all = true;
            for (Term t : ands) {
                if (!matches(t, row)) { all = false; break; }
            }
            if (all) return true;
        }
        return false;
    }

    private static boolean matches(Term t, Map<String, Object> row) {
        Object value = row.get(t.field());
        if (value == null) return false;
        int c;
        if (t.literal() instanceof BigDecimal lit) {
            BigDecimal number;
            try {
                number = new BigDecimal(value.toString());
            } catch (NumberFormatException e) {
                return false;
            }
            c = number.compareTo(lit);
        } else {
            c = value.toString().compareTo((String) t.literal());
        }
        return switch (t.op()) {
            case "=", "==" -> c == 0;
            case "!=", "<>" -> c != 0;
            case ">" -> c > 0;
            case ">=" -> c >= 0;
            case "<" -> c < 0;
            case "<=" -> c <= 0;
            default -> false;
        };
    }
}