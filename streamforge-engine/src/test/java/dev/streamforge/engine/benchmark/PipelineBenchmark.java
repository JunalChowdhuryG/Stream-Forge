package dev.streamforge.engine.benchmark;

import dev.streamforge.connectors.api.ConnectorConfig;
import dev.streamforge.connectors.csv.CsvConnector;
import dev.streamforge.connectors.registry.ConnectorRegistry;
import dev.streamforge.core.checkpoint.CheckpointManager;
import dev.streamforge.core.dag.DAGBuilder;
import dev.streamforge.core.dag.TopologicalSorter;
import dev.streamforge.core.lineage.LineageRepository;
import dev.streamforge.core.metrics.StreamForgeMetrics;
import dev.streamforge.core.model.DataBatch;
import dev.streamforge.core.model.PipelineDefinition;
import dev.streamforge.core.model.StepDefinition;
import dev.streamforge.core.model.StepType;
import dev.streamforge.core.model.execution.ExecutionContext;
import dev.streamforge.engine.executor.PipelineExecutor;
import dev.streamforge.engine.executor.StepExecutor;
import dev.streamforge.quality.engine.QualityRuleEngine;
import dev.streamforge.quality.model.FieldQualityResult;
import dev.streamforge.quality.model.QualityReport;
import dev.streamforge.quality.model.QualityRule;
import dev.streamforge.quality.model.RuleType;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Mediciones de StreamForge sin Docker (conector CSV, checkpoints en memoria).
 * NO se ejecuta en el CI (el nombre no coincide con los includes de surefire). Para correrlo:
 *
 *   mvn test -pl streamforge-engine -Dtest=PipelineBenchmark
 *   mvn test -pl streamforge-engine -Dtest=PipelineBenchmark -Dbench.sizes=100000,1000000
 *
 * Imprime tablas en Markdown y las guarda en streamforge-engine/target/benchmark-report.md.
 */
class PipelineBenchmark {

    @TempDir
    Path tmp;

    private final StringBuilder report = new StringBuilder();

    private record Rig(PipelineExecutor executor, CheckpointManager checkpoints) {}

    @Test
    @DisplayName("Benchmark de StreamForge")
    void run() throws Exception {
        line("# Resultados de StreamForge");
        line("");
        line("- Fecha: " + java.time.LocalDateTime.now().withNano(0));
        line("- Java " + System.getProperty("java.version") + " | " + System.getProperty("os.name")
                + " | " + Runtime.getRuntime().availableProcessors() + " hilos | heap maximo "
                + Runtime.getRuntime().maxMemory() / (1024 * 1024) + " MiB");
        line("- Conector CSV, checkpoints en memoria, sin linaje ni metricas (no requiere Docker)");
        line("- Cada medida es la mediana de 3 ejecuciones tras una de calentamiento");
        line("");

        int[] sizes = Arrays.stream(System.getProperty("bench.sizes", "100000,500000").split(","))
                .mapToInt(s -> Integer.parseInt(s.trim())).toArray();

        warmup();
        throughput(sizes);
        overheads(sizes[0]);
        parallelism(sizes[0]);
        resume(sizes[0]);
        qualityAccuracy(100_000);
        dagSort();

        Path out = Path.of("target", "benchmark-report.md");
        Files.createDirectories(out.getParent());
        Files.writeString(out, report.toString());
        System.out.println("\n>>> Reporte guardado en " + out.toAbsolutePath());
    }

    // ------------------------------------------------------------------ 1. throughput
    private void throughput(int[] sizes) throws IOException {
        line("## 1. Throughput CSV -> CSV");
        line("");
        line("| Filas | Tiempo (ms) | Filas leidas por segundo |");
        line("|---|---|---|");
        for (int rows : sizes) {
            Path in = dataset(rows, "tp-" + rows + ".csv", false);
            long ms = median(3, () -> runOnce(rig(4), csvPipeline("tp", in, tmp.resolve("tp-out.csv"), false, null)));
            line("| " + fmt(rows) + " | " + ms + " | " + fmt(rows * 1000L / Math.max(ms, 1)) + " |");
        }
        line("");
    }

    // ------------------------------------------------------------------ 2. costo de filtro y calidad
    private void overheads(int rows) throws IOException {
        Path in = dataset(rows, "ov.csv", false);
        long base = median(3, () -> runOnce(rig(4), csvPipeline("base", in, tmp.resolve("ov-a.csv"), false, null)));
        long filt = median(3, () -> runOnce(rig(4), csvPipeline("filt", in, tmp.resolve("ov-b.csv"), true, null)));
        long qual = median(3, () -> runOnce(rig(4), csvPipeline("qual", in, tmp.resolve("ov-c.csv"), false, qualityConfig())));
        line("## 2. Costo del filtro y de la calidad (" + fmt(rows) + " filas)");
        line("");
        line("| Pipeline | Tiempo (ms) | Sobrecarga frente al base |");
        line("|---|---|---|");
        line("| Base: leer y escribir | " + base + " | - |");
        line("| Con filtro (status y monto) | " + filt + " | " + pct(filt, base) + " |");
        line("| Con 4 reglas de calidad + reporte HTML | " + qual + " | " + pct(qual, base) + " |");
        line("");
    }

    // ------------------------------------------------------------------ 3. paralelismo del DAG
    private void parallelism(int rows) throws IOException {
        Path in = dataset(rows, "par.csv", false);
        int branches = 8;
        line("## 3. Paralelismo del DAG (" + branches + " ramas independientes de " + fmt(rows) + " filas)");
        line("");
        line("| Hilos maximos | Tiempo (ms) | Aceleracion |");
        line("|---|---|---|");
        long serial = 0;
        for (int threads : new int[] {1, 2, 4, 8}) {
            long ms = median(3, () -> runOnce(rig(threads), branchesPipeline(branches, in)));
            if (threads == 1) serial = ms;
            line("| " + threads + " | " + ms + " | " + String.format("%.2fx", (double) serial / Math.max(ms, 1)) + " |");
        }
        line("");
    }

    // ------------------------------------------------------------------ 4. reanudacion
    private void resume(int rows) throws IOException {
        Path in = dataset(rows, "res.csv", false);
        Path blocker = tmp.resolve("blocker.txt");
        Files.writeString(blocker, "no es una carpeta");
        int branches = 8, bad = 3;

        PipelineDefinition pipeline = branchesPipeline(branches, in);
        StepDefinition badSink = pipeline.getSteps().stream()
                .filter(s -> s.getId().equals("write-" + bad)).findFirst().orElseThrow();
        Map<String, Object> badConfig = Map.of("path", blocker.resolve("out.csv").toString());   // el padre es un archivo: falla
        Map<String, Object> goodConfig = Map.of("path", tmp.resolve("branch-" + bad + ".csv").toString());

        // Una sola medicion de ~100-300 ms es ruido: se repite 5 veces (falla + reanuda) y se toma la mediana.
        List<Long> failTimes = new ArrayList<>(), resumeTimes = new ArrayList<>();
        long skipped = 0;
        String failedState = "", resumedState = "";
        int total = 0;
        for (int i = 0; i < 5; i++) {
            Rig rig = rig(8);
            String executionId = "bench-resume-" + UUID.randomUUID();

            badSink.setConfig(badConfig);
            long t0 = System.nanoTime();
            var failed = rig.executor().execute(pipeline, new ExecutionContext(executionId, pipeline, Map.of()));
            failTimes.add((System.nanoTime() - t0) / 1_000_000);
            failedState = failed.finalState().toString();

            badSink.setConfig(goodConfig);
            long t1 = System.nanoTime();
            var resumed = rig.executor().execute(pipeline, new ExecutionContext(executionId, pipeline, Map.of()));
            resumeTimes.add((System.nanoTime() - t1) / 1_000_000);
            skipped = resumed.stepResults().stream().filter(r -> r.wasSkipped()).count();
            resumedState = resumed.finalState().toString();
            total = resumed.stepResults().size();
        }
        long failMs = medianOf(failTimes), resumeMs = medianOf(resumeTimes);
        long scratch = median(5, () -> runOnce(rig(8), branchesPipeline(branches, in)));

        line("## 4. Reanudacion desde checkpoint (" + branches + " ramas de " + fmt(rows) + " filas, falla una sola; mediana de 5)");
        line("");
        line("| Medida | Valor |");
        line("|---|---|");
        line("| Primera ejecucion (falla la escritura de una rama) | " + failMs + " ms, estado " + failedState + " |");
        line("| Reanudacion con el mismo executionId | " + resumeMs + " ms, estado " + resumedState
                + ", pasos saltados: " + skipped + " de " + total + " |");
        line("| Ejecucion completa desde cero | " + scratch + " ms |");
        line("| Tiempo de la reanudacion frente a empezar de cero | " + pct(resumeMs, scratch) + " |");
        line("");
        line("> Un paso se salta solo si ningun paso pendiente necesita su salida (los checkpoints no guardan datos).");
        line("> En una cadena lineal que falla al final no hay ahorro; en ramas independientes si.");
        line("");
    }

    // ------------------------------------------------------------------ 5. precision de calidad
    private void qualityAccuracy(int rows) throws IOException {
        Path csv = tmp.resolve("acc.csv");
        int outOfRange = 0, badEmail = 0;
        try (BufferedWriter w = Files.newBufferedWriter(csv)) {
            w.write("id,customer_id,total_amount,status,email\n");
            for (int i = 0; i < rows; i++) {
                boolean range = i % 100 == 0;       // exactamente 1 % fuera de rango
                boolean mail = i % 50 == 0;         // exactamente 2 % con correo mal formado
                if (range) outOfRange++;
                if (mail) badEmail++;
                w.write(i + "," + (i % 1000) + "," + (range ? "5000" : String.valueOf(10 + i % 900)) + ",PAID,"
                        + (mail ? "usuario" + i + "-sin-arroba" : "user" + i + "@example.com") + "\n");
            }
        }
        var connector = new CsvConnector();
        ConnectorConfig cfg = new ConnectorConfig("csv", Map.of("path", csv.toString(), "dataset", "acc"));
        DataBatch batch = connector.read(cfg, new ExecutionContext("acc", new PipelineDefinition(), Map.of()));

        List<QualityRule> rules = List.of(
                new QualityRule("total_amount", RuleType.RANGE, Map.of("min", 0, "max", 1000)),
                new QualityRule("email", RuleType.REGEX, Map.of("pattern", "^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$")));
        QualityReport r = new QualityRuleEngine().evaluate(batch, rules, 0.5, "acc", "acc");

        line("## 5. Precision de las reglas de calidad (" + fmt(rows) + " filas con anomalias inyectadas)");
        line("");
        line("| Regla | Inyectadas | Detectadas | Resultado |");
        line("|---|---|---|---|");
        for (FieldQualityResult f : r.getFieldResults()) {
            long injected = f.getRuleType() == RuleType.RANGE ? outOfRange : badEmail;
            line("| " + f.getRuleType() + " sobre " + f.getFieldName() + " | " + injected + " | " + f.getFailed()
                    + " | " + (injected == f.getFailed() ? "exacto" : "DIFIERE") + " |");
        }
        line("");
    }

    // ------------------------------------------------------------------ 6. ordenamiento topologico
    private void dagSort() {
        line("## 6. Construccion y ordenamiento topologico del DAG");
        line("");
        line("| Pasos | Construir + ordenar (ms) |");
        line("|---|---|");
        for (int n : new int[] {1_000, 10_000}) {
            PipelineDefinition p = layeredPipeline(n, 10);
            DAGBuilder builder = new DAGBuilder();
            TopologicalSorter sorter = new TopologicalSorter();
            for (int i = 0; i < 3; i++) sorter.sort(builder.build(p));     // calentamiento
            long ms = median(7, () -> {
                var result = sorter.sort(builder.build(p));
                assertTrue(result.getTotalNodes() == n);
            });
            line("| " + fmt(n) + " | " + ms + " |");
        }
        line("");
    }

    // ------------------------------------------------------------------ utilidades
    private void warmup() throws IOException {
        Path in = dataset(20_000, "warm.csv", false);
        for (int i = 0; i < 2; i++) runOnce(rig(4), csvPipeline("warm", in, tmp.resolve("warm-out.csv"), true, qualityConfig()));
    }

    private Rig rig(int maxConcurrent) {
        ConnectorRegistry registry = new ConnectorRegistry();
        registry.register(new CsvConnector());
        CheckpointManager cm = CheckpointManager.inMemory();
        StepExecutor steps = new StepExecutor(registry, cm, new QualityRuleEngine(),
                StreamForgeMetrics.NOOP, 1, 10L, 10L);
        steps.setFailOnQualityBreach(false);
        steps.setQualityReportDir(tmp.resolve("reports").toString());
        return new Rig(new PipelineExecutor(new DAGBuilder(), new TopologicalSorter(), steps,
                LineageRepository.NOOP, cm, StreamForgeMetrics.NOOP, maxConcurrent), cm);
    }

    private void runOnce(Rig rig, PipelineDefinition pipeline) {
        var result = rig.executor().execute(pipeline,
                new ExecutionContext("bench-" + UUID.randomUUID(), pipeline, Map.of()));
        assertTrue(result.isSuccess(), "El pipeline debe completar: " + result.errorMessage());
    }

    /** Dataset sintetico: id, customer_id, total_amount, status, email. */
    private Path dataset(int rows, String name, boolean unused) throws IOException {
        Path p = tmp.resolve(name);
        String[] statuses = {"PAID", "SHIPPED", "CANCELLED"};
        try (BufferedWriter w = Files.newBufferedWriter(p)) {
            w.write("id,customer_id,total_amount,status,email\n");
            for (int i = 0; i < rows; i++) {
                w.write(i + "," + (i % 1000) + "," + (10 + i % 900) + "," + statuses[i % 3]
                        + ",user" + i + "@example.com\n");
            }
        }
        return p;
    }

    private PipelineDefinition csvPipeline(String id, Path in, Path out, boolean filter,
                                           StepDefinition.QualityConfig quality) {
        PipelineDefinition pipeline = new PipelineDefinition();
        pipeline.setId(id);
        List<StepDefinition> steps = new ArrayList<>();

        StepDefinition read = new StepDefinition();
        read.setId("read");
        read.setType(StepType.SOURCE);
        read.setConnector("csv");
        read.setConfig(Map.of("path", in.toString(), "dataset", "raw"));
        read.setOutput("raw");
        steps.add(read);
        String last = "read", lastOutput = "raw";

        if (filter) {
            StepDefinition f = new StepDefinition();
            f.setId("filter");
            f.setType(StepType.TRANSFORM);
            f.setTransform("filter");
            f.setDependsOn(List.of(last));
            f.setInput(lastOutput);
            f.setConfig(Map.of("condition", "status != 'CANCELLED' AND total_amount > 100"));
            f.setOutput("kept");
            steps.add(f);
            last = "filter";
            lastOutput = "kept";
        }

        StepDefinition write = new StepDefinition();
        write.setId("write");
        write.setType(StepType.SINK);
        write.setConnector("csv");
        write.setDependsOn(List.of(last));
        write.setInput(lastOutput);
        write.setConfig(Map.of("path", out.toString()));
        if (quality != null) write.setQuality(quality);
        steps.add(write);

        pipeline.setSteps(steps);
        return pipeline;
    }

    private PipelineDefinition branchesPipeline(int branches, Path in) {
        PipelineDefinition pipeline = new PipelineDefinition();
        pipeline.setId("branches");
        List<StepDefinition> steps = new ArrayList<>();
        for (int b = 0; b < branches; b++) {
            StepDefinition read = new StepDefinition();
            read.setId("read-" + b);
            read.setType(StepType.SOURCE);
            read.setConnector("csv");
            read.setConfig(Map.of("path", in.toString(), "dataset", "raw_" + b));
            read.setOutput("raw_" + b);
            steps.add(read);

            StepDefinition write = new StepDefinition();
            write.setId("write-" + b);
            write.setType(StepType.SINK);
            write.setConnector("csv");
            write.setDependsOn(List.of("read-" + b));
            write.setInput("raw_" + b);
            write.setConfig(Map.of("path", tmp.resolve("branch-" + b + ".csv").toString()));
            steps.add(write);
        }
        pipeline.setSteps(steps);
        return pipeline;
    }

    /** n pasos en capas de ancho "width"; cada paso depende de uno de la capa anterior. */
    private PipelineDefinition layeredPipeline(int n, int width) {
        PipelineDefinition pipeline = new PipelineDefinition();
        pipeline.setId("layered-" + n);
        List<StepDefinition> steps = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            StepDefinition s = new StepDefinition();
            s.setId("s" + i);
            s.setType(StepType.TRANSFORM);
            s.setTransform("filter");
            if (i >= width) s.setDependsOn(List.of("s" + (i - width)));
            steps.add(s);
        }
        pipeline.setSteps(steps);
        return pipeline;
    }

    private StepDefinition.QualityConfig qualityConfig() {
        StepDefinition.QualityConfig q = new StepDefinition.QualityConfig();
        q.setThreshold(0.5);
        q.setRules(List.of(
                Map.of("field", "id", "checks", List.of(Map.of("type", "NOT_NULL"), Map.of("type", "UNIQUE"))),
                Map.of("field", "total_amount", "checks", List.of(Map.of("type", "RANGE", "min", 0, "max", 1000))),
                Map.of("field", "email", "checks", List.of(Map.of("type", "REGEX", "pattern", "^[^@\\s]+@[^@\\s]+$")))));
        return q;
    }

    private static long medianOf(List<Long> values) {
        List<Long> sorted = new ArrayList<>(values);
        Collections.sort(sorted);
        return sorted.get(sorted.size() / 2);
    }

    private long median(int times, Runnable r) {
        List<Long> t = new ArrayList<>();
        for (int i = 0; i < times; i++) {
            long s = System.nanoTime();
            r.run();
            t.add((System.nanoTime() - s) / 1_000_000);
        }
        Collections.sort(t);
        return t.get(t.size() / 2);
    }

    private static String pct(long value, long base) {
        double d = base == 0 ? 0 : 100.0 * (value - base) / base;
        return String.format("%+.1f %%", d);
    }

    private static String fmt(long n) {
        return String.format("%,d", n).replace(',', ' ');
    }

    private void line(String s) {
        report.append(s).append('\n');
        System.out.println(s);
    }
}