package dev.streamforge.engine.executor;

import dev.streamforge.connectors.csv.CsvConnector;
import dev.streamforge.connectors.registry.ConnectorRegistry;
import dev.streamforge.core.checkpoint.CheckpointManager;
import dev.streamforge.core.dag.DAGBuilder;
import dev.streamforge.core.dag.TopologicalSorter;
import dev.streamforge.core.lineage.LineageRepository;
import dev.streamforge.core.metrics.StreamForgeMetrics;
import dev.streamforge.core.model.PipelineDefinition;
import dev.streamforge.core.model.StepDefinition;
import dev.streamforge.core.model.StepType;
import dev.streamforge.core.model.execution.ExecutionContext;
import dev.streamforge.quality.engine.QualityRuleEngine;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

@DisplayName("Reanudacion: solo se saltan los pasos cuya salida nadie necesita")
class PipelineExecutorResumeTest {

    @TempDir
    Path tmp;

    private PipelineExecutor executor;
    private Path input;

    @BeforeEach
    void setUp() throws IOException {
        ConnectorRegistry registry = new ConnectorRegistry();
        registry.register(new CsvConnector());
        CheckpointManager checkpoints = CheckpointManager.inMemory();
        StepExecutor steps = new StepExecutor(registry, checkpoints, new QualityRuleEngine(),
                StreamForgeMetrics.NOOP, 1, 10L, 10L);
        executor = new PipelineExecutor(new DAGBuilder(), new TopologicalSorter(), steps,
                LineageRepository.NOOP, checkpoints, StreamForgeMetrics.NOOP, 4);
        input = tmp.resolve("in.csv");
        Files.writeString(input, "id,total_amount,status\n1,150,PAID\n2,20,PAID\n3,300,CANCELLED\n");
    }

    /** Ruta imposible de escribir: su "carpeta" padre es un archivo. */
    private String unwritablePath() throws IOException {
        Path blocker = tmp.resolve("blocker.txt");
        if (!Files.exists(blocker)) Files.writeString(blocker, "no es una carpeta");
        return blocker.resolve("out.csv").toString();
    }

    private static StepDefinition step(PipelineDefinition p, String id) {
        return p.getSteps().stream().filter(s -> s.getId().equals(id)).findFirst().orElseThrow();
    }

    private PipelineDefinition chain(String sinkPath) {
        PipelineDefinition p = new PipelineDefinition();
        p.setId("chain");
        StepDefinition read = new StepDefinition();
        read.setId("read"); read.setType(StepType.SOURCE); read.setConnector("csv");
        read.setConfig(Map.of("path", input.toString(), "dataset", "raw")); read.setOutput("raw");

        StepDefinition filter = new StepDefinition();
        filter.setId("filter"); filter.setType(StepType.TRANSFORM); filter.setTransform("filter");
        filter.setDependsOn(List.of("read")); filter.setInput("raw");
        filter.setConfig(Map.of("condition", "status != 'CANCELLED' AND total_amount > 100")); filter.setOutput("kept");

        StepDefinition write = new StepDefinition();
        write.setId("write"); write.setType(StepType.SINK); write.setConnector("csv");
        write.setDependsOn(List.of("filter")); write.setInput("kept");
        write.setConfig(Map.of("path", sinkPath));

        p.setSteps(List.of(read, filter, write));
        return p;
    }

    private PipelineDefinition branches(int n) throws IOException {
        PipelineDefinition p = new PipelineDefinition();
        p.setId("branches");
        List<StepDefinition> steps = new ArrayList<>();
        for (int b = 0; b < n; b++) {
            StepDefinition read = new StepDefinition();
            read.setId("read-" + b); read.setType(StepType.SOURCE); read.setConnector("csv");
            read.setConfig(Map.of("path", input.toString(), "dataset", "raw_" + b)); read.setOutput("raw_" + b);
            StepDefinition write = new StepDefinition();
            write.setId("write-" + b); write.setType(StepType.SINK); write.setConnector("csv");
            write.setDependsOn(List.of("read-" + b)); write.setInput("raw_" + b);
            write.setConfig(Map.of("path", tmp.resolve("branch-" + b + ".csv").toString()));
            steps.add(read); steps.add(write);
        }
        p.setSteps(steps);
        return p;
    }

    private PipelineExecutor.PipelineExecutionResult run(PipelineDefinition p, String executionId) {
        return executor.execute(p, new ExecutionContext(executionId, p, Map.of()));
    }

    private static long skipped(PipelineExecutor.PipelineExecutionResult r) {
        return r.stepResults().stream().filter(s -> s.wasSkipped()).count();
    }

    @Test
    @DisplayName("cadena lineal que falla al final: la reanudacion completa y vuelve a calcular los pasos previos")
    void cadenaLineal_reanudaYCompleta() throws IOException {
        Path out = tmp.resolve("chain-out.csv");
        PipelineDefinition p = chain(unwritablePath());

        assertEquals(dev.streamforge.core.fsm.PipelineState.FAILED, run(p, "exec-chain").finalState());

        step(p, "write").setConfig(Map.of("path", out.toString()));
        var resumed = run(p, "exec-chain");

        assertTrue(resumed.isSuccess(), "debe completar: " + resumed.errorMessage());
        assertEquals(0, skipped(resumed), "en una cadena lineal el paso final necesita todas las salidas previas");
        assertEquals(2, Files.readAllLines(out).size(), "cabecera + 1 fila (PAID y monto > 100)");
    }

    @Test
    @DisplayName("ramas independientes: solo se vuelve a ejecutar la rama que fallo")
    void ramasIndependientes_saltaLasTerminadas() throws IOException {
        PipelineDefinition p = branches(4);
        StepDefinition bad = step(p, "write-2");
        bad.setConfig(Map.of("path", unwritablePath()));

        assertFalse(run(p, "exec-branches").isSuccess());

        bad.setConfig(Map.of("path", tmp.resolve("branch-2.csv").toString()));
        var resumed = run(p, "exec-branches");

        assertTrue(resumed.isSuccess(), "debe completar: " + resumed.errorMessage());
        assertEquals(6, skipped(resumed), "8 pasos en total; solo read-2 y write-2 se ejecutan");
        for (int b = 0; b < 4; b++) {
            assertTrue(Files.exists(tmp.resolve("branch-" + b + ".csv")), "falta la salida de la rama " + b);
        }
    }

    @Test
    @DisplayName("si todo ya termino, volver a ejecutar con el mismo id no ejecuta nada")
    void todoTerminado_seSaltaTodo() throws IOException {
        PipelineDefinition p = branches(2);
        assertTrue(run(p, "exec-done").isSuccess());

        var again = run(p, "exec-done");

        assertTrue(again.isSuccess());
        assertEquals(4, skipped(again));
    }
}
