package dev.streamforge.engine.execution;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.util.Map;

/**
 * Registra cada ejecucion en la tabla pipeline_executions.
 * Los checkpoints y el linaje la referencian con una clave foranea, asi que la fila
 * debe existir ANTES de que el primer paso guarde su checkpoint.
 */
@Repository
public class PipelineExecutionRepository {

    private final JdbcTemplate jdbc;
    private final ObjectMapper mapper;

    public PipelineExecutionRepository(JdbcTemplate jdbc, ObjectMapper mapper) {
        this.jdbc = jdbc;
        this.mapper = mapper;
    }

    /** Crea la ejecucion; si ya existe (reanudacion) la deja de nuevo en RUNNING. */
    public void start(String executionId, String pipelineId, Map<String, String> parameters) {
        jdbc.update("""
                INSERT INTO pipeline_executions (id, pipeline_id, state, triggered_by, started_at, parameters)
                VALUES (?::uuid, ?, 'RUNNING', 'api', NOW(), ?::jsonb)
                ON CONFLICT (id) DO UPDATE SET
                    state = 'RUNNING', started_at = NOW(), finished_at = NULL, error_message = NULL
                """, executionId, pipelineId, toJson(parameters));
    }

    public void finish(String executionId, String state, String errorMessage) {
        jdbc.update("""
                UPDATE pipeline_executions
                   SET state = ?, finished_at = NOW(), error_message = ?
                 WHERE id = ?::uuid
                """, state, errorMessage, executionId);
    }

    private String toJson(Map<String, String> parameters) {
        try {
            return mapper.writeValueAsString(parameters == null ? Map.of() : parameters);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("No se pudo serializar los parametros de la ejecucion", e);
        }
    }
}