package dev.streamforge.engine.config;

import dev.streamforge.connectors.csv.CsvConnector;
import dev.streamforge.connectors.json.JsonConnector;
import dev.streamforge.connectors.kafka.KafkaConnector;
import dev.streamforge.connectors.postgres.PostgresConnector;
import dev.streamforge.connectors.registry.ConnectorRegistry;
import dev.streamforge.core.checkpoint.CheckpointManager;
import dev.streamforge.core.dag.DAGBuilder;
import dev.streamforge.core.dag.TopologicalSorter;
import dev.streamforge.core.lineage.LineageRepository;
import dev.streamforge.core.metrics.StreamForgeMetrics;
import dev.streamforge.core.model.PipelineDefinition;
import dev.streamforge.engine.executor.PipelineExecutor;
import dev.streamforge.engine.executor.StepExecutor;
import dev.streamforge.quality.engine.QualityRuleEngine;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import javax.sql.DataSource;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

/**
 * Conecta las piezas del motor como beans de Spring: conectores, motor de calidad,
 * ejecutores y el registro de pipelines cargado desde los YAML de la carpeta pipelines/.
 * Es el mismo cableado que hacen a mano los tests de integracion.
 */
@Configuration
public class ExecutionConfig {

    private static final Logger log = LoggerFactory.getLogger(ExecutionConfig.class);

    @Bean
    public ConnectorRegistry connectorRegistry(DataSource dataSource) {
        ConnectorRegistry registry = new ConnectorRegistry();
        registry.register(new CsvConnector());
        registry.register(new JsonConnector());
        registry.register(new KafkaConnector());
        registry.register(new PostgresConnector(dataSource));
        return registry;
    }

    @Bean
    public QualityRuleEngine qualityRuleEngine() {
        return new QualityRuleEngine();
    }

    @Bean
    public StepExecutor stepExecutor(ConnectorRegistry registry,
                                     CheckpointManager checkpointManager,
                                     QualityRuleEngine qualityEngine,
                                     StreamForgeMetrics metrics,
                                     @Value("${streamforge.execution.retryMaxAttempts:5}") int retryMaxAttempts,
                                     @Value("${streamforge.execution.retryInitialDelayMs:1000}") long retryInitialDelayMs,
                                     @Value("${streamforge.execution.retryMaxDelayMs:30000}") long retryMaxDelayMs,
                                     @Value("${streamforge.quality.reportOutputDir:reports/quality}") String reportDir,
                                     @Value("${streamforge.quality.failOnThresholdBreached:true}") boolean failOnBreach) {
        StepExecutor executor = new StepExecutor(registry, checkpointManager, qualityEngine, metrics,
                retryMaxAttempts, retryInitialDelayMs, retryMaxDelayMs);
        executor.setQualityReportDir(reportDir);
        executor.setFailOnQualityBreach(failOnBreach);
        return executor;
    }

    @Bean
    public PipelineExecutor pipelineExecutor(StepExecutor stepExecutor,
                                             LineageRepository lineageRepository,
                                             CheckpointManager checkpointManager,
                                             StreamForgeMetrics metrics,
                                             @Value("${streamforge.execution.maxConcurrentSteps:20}") int maxConcurrentSteps) {
        return new PipelineExecutor(new DAGBuilder(), new TopologicalSorter(),
                stepExecutor, lineageRepository, checkpointManager, metrics, maxConcurrentSteps);
    }

    /** Pipelines disponibles, por id. Busca la carpeta en: streamforge.pipelinesDir, ./pipelines o ../pipelines. */
    @Bean
    public Map<String, PipelineDefinition> pipelineRegistry(
            @Value("${streamforge.pipelinesDir:}") String configuredDir) throws IOException {
        List<Path> candidates = new ArrayList<>();
        if (!configuredDir.isBlank()) candidates.add(Path.of(configuredDir));
        candidates.add(Path.of("pipelines"));
        candidates.add(Path.of("..", "pipelines"));

        Map<String, PipelineDefinition> registry = new LinkedHashMap<>();
        Path dir = candidates.stream().filter(Files::isDirectory).findFirst().orElse(null);
        if (dir == null) {
            log.warn("No se encontro la carpeta de pipelines (probadas: {}). No hay pipelines cargados.", candidates);
            return registry;
        }
        try (Stream<Path> files = Files.list(dir)) {
            for (Path file : files.filter(p -> p.toString().endsWith(".yml") || p.toString().endsWith(".yaml"))
                                  .sorted().toList()) {
                PipelineDefinition definition = PipelineDefinition.fromYaml(file);
                registry.put(definition.getId(), definition);
                log.info("Pipeline cargado: id={} (archivo {})", definition.getId(), file.getFileName());
            }
        }
        return registry;
    }
}