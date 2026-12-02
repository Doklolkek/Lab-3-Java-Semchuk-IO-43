package ua.kpi.comsys.streams;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

@DisplayName("TelemetryStreamAnalyzer")
class TelemetryStreamAnalyzerTest {

    private TelemetryStreamAnalyzer analyzer;

    @BeforeEach
    void setUp() {
        analyzer = new TelemetryStreamAnalyzer();
    }

    private static SensorMetric metric(String deviceId, String type, double value) {
        return new SensorMetric(deviceId, type, value, Instant.now());
    }

    // ---------- findFirstAnomaly ----------

    @Nested
    @DisplayName("findFirstAnomaly")
    class FindFirstAnomalyTests {

        @Test
        @DisplayName("знаходить першу аномальну метрику")
        void findsFirstAnomaly() {
            Stream<SensorMetric> stream = Stream.of(
                    metric("dev-1", "temp", 10.0),
                    metric("dev-2", "temp", 99.0),
                    metric("dev-1", "temp", 80.0),
                    metric("dev-1", "temp", 90.0)
            );

            Optional<SensorMetric> result = analyzer.findFirstAnomaly(stream, "dev-1", 50.0);

            assertTrue(result.isPresent());
            assertEquals(80.0, result.get().value());
            assertEquals("dev-1", result.get().deviceId());
        }

        @Test
        @DisplayName("повертає empty, якщо аномалій немає")
        void returnsEmptyWhenNoAnomaly() {
            Stream<SensorMetric> stream = Stream.of(
                    metric("dev-1", "temp", 10.0),
                    metric("dev-1", "temp", 20.0)
            );

            Optional<SensorMetric> result = analyzer.findFirstAnomaly(stream, "dev-1", 100.0);
            assertTrue(result.isEmpty());
        }

        @Test
        @Timeout(2)
        @DisplayName("працює з нескінченним стрімом без зависання")
        void worksWithInfiniteStream() {
            AtomicInteger counter = new AtomicInteger(0);
            Stream<SensorMetric> infinite = Stream.generate(() -> {
                int i = counter.getAndIncrement();
                // аномалія з'явиться на 5-му елементі для dev-X
                double value = (i == 5) ? 100.0 : 1.0;
                return metric("dev-X", "temp", value);
            });

            Optional<SensorMetric> result = analyzer.findFirstAnomaly(infinite, "dev-X", 50.0);

            assertTrue(result.isPresent());
            assertEquals(100.0, result.get().value());
        }

        @Test
        @DisplayName("кидає IllegalArgumentException при null stream")
        void throwsOnNullStream() {
            assertThrows(IllegalArgumentException.class,
                    () -> analyzer.findFirstAnomaly(null, "dev-1", 10.0));
        }

        @Test
        @DisplayName("кидає IllegalArgumentException при null targetDeviceId")
        void throwsOnNullDeviceId() {
            assertThrows(IllegalArgumentException.class,
                    () -> analyzer.findFirstAnomaly(Stream.of(), null, 10.0));
        }
    }

    // ---------- streamActiveMetrics ----------

    @Nested
    @DisplayName("streamActiveMetrics")
    class StreamActiveMetricsTests {

        @Test
        @DisplayName("пропускає стабільні метрики і бере обмежену кількість")
        void dropsStableThenTakesLimited() {
            Stream<SensorMetric> stream = Stream.of(
                    metric("d", "t", 1.0),
                    metric("d", "t", 2.0),
                    metric("d", "t", 10.0),
                    metric("d", "t", 11.0),
                    metric("d", "t", 12.0),
                    metric("d", "t", 13.0)
            );

            List<SensorMetric> result = analyzer.streamActiveMetrics(stream, 5.0, 2);

            assertEquals(2, result.size());
            assertEquals(10.0, result.get(0).value());
            assertEquals(11.0, result.get(1).value());
        }

        @Test
        @DisplayName("повертає порожній список, якщо всі метрики стабільні")
        void emptyWhenAllStable() {
            Stream<SensorMetric> stream = Stream.of(
                    metric("d", "t", 1.0),
                    metric("d", "t", 2.0)
            );

            List<SensorMetric> result = analyzer.streamActiveMetrics(stream, 100.0, 5);
            assertTrue(result.isEmpty());
        }

        @Test
        @Timeout(2)
        @DisplayName("працює з нескінченним стрімом (dropWhile + limit)")
        void worksWithInfiniteStream() {
            AtomicInteger counter = new AtomicInteger(0);
            Stream<SensorMetric> infinite = Stream.generate(() -> {
                int i = counter.getAndIncrement();
                // перші 3 — «стабільні», далі — активні
                double value = (i < 3) ? 1.0 : 50.0 + i;
                return metric("d", "t", value);
            });

            List<SensorMetric> result = analyzer.streamActiveMetrics(infinite, 10.0, 3);

            assertEquals(3, result.size());
            assertTrue(result.get(0).value() > 10.0);
        }

        @Test
        @DisplayName("кидає IllegalArgumentException при null stream")
        void throwsOnNullStream() {
            assertThrows(IllegalArgumentException.class,
                    () -> analyzer.streamActiveMetrics(null, 5.0, 3));
        }

        @ParameterizedTest
        @ValueSource(ints = {0, -1, -10})
        @DisplayName("кидає IllegalArgumentException при maxCount <= 0")
        void throwsOnInvalidMaxCount(int maxCount) {
            assertThrows(IllegalArgumentException.class,
                    () -> analyzer.streamActiveMetrics(Stream.of(), 5.0, maxCount));
        }
    }

    // ---------- calculateMovingAverages ----------

    @Nested
    @DisplayName("calculateMovingAverages")
    class MovingAverageTests {

        @Test
        @DisplayName("обчислює ковзне середнє для скінченного стріму")
        void calculatesOnFiniteStream() {
            // значення: 2, 4, 6, 8  →  середні при window=2: (2+4)/2=3, (4+6)/2=5, (6+8)/2=7
            Stream<SensorMetric> stream = Stream.of(
                    metric("d", "temp", 2.0),
                    metric("d", "temp", 4.0),
                    metric("d", "temp", 6.0),
                    metric("d", "temp", 8.0)
            );

            List<Double> result = analyzer.calculateMovingAverages(stream, "temp", 2, 10);

            assertEquals(3, result.size());
            assertEquals(3.0, result.get(0), 1e-9);
            assertEquals(5.0, result.get(1), 1e-9);
            assertEquals(7.0, result.get(2), 1e-9);
        }

        @Test
        @DisplayName("фільтрує лише потрібний metricType")
        void filtersByMetricType() {
            Stream<SensorMetric> stream = Stream.of(
                    metric("d", "temp", 10.0),
                    metric("d", "humidity", 99.0),
                    metric("d", "temp", 20.0),
                    metric("d", "temp", 30.0)
            );

            List<Double> result = analyzer.calculateMovingAverages(stream, "temp", 2, 10);

            // temp: 10, 20, 30 → середні: 15, 25
            assertEquals(2, result.size());
            assertEquals(15.0, result.get(0), 1e-9);
            assertEquals(25.0, result.get(1), 1e-9);
        }

        @Test
        @DisplayName("обмежує кількість результатів через outputLimit")
        void respectsOutputLimit() {
            Stream<SensorMetric> stream = Stream.of(
                    metric("d", "temp", 1.0),
                    metric("d", "temp", 2.0),
                    metric("d", "temp", 3.0),
                    metric("d", "temp", 4.0),
                    metric("d", "temp", 5.0)
            );

            List<Double> result = analyzer.calculateMovingAverages(stream, "temp", 2, 2);
            assertEquals(2, result.size());
        }

        @Test
        @Timeout(2)
        @DisplayName("працює з нескінченним стрімом без зависання")
        void worksWithInfiniteStream() {
            AtomicInteger counter = new AtomicInteger(0);
            Stream<SensorMetric> infinite = Stream.generate(() ->
                    metric("d", "temp", counter.getAndIncrement() + 1.0)
            );

            List<Double> result = analyzer.calculateMovingAverages(infinite, "temp", 3, 5);

            assertEquals(5, result.size());
            // вікно [1,2,3] → 2.0; [2,3,4] → 3.0; [3,4,5] → 4.0; ...
            assertEquals(2.0, result.get(0), 1e-9);
            assertEquals(3.0, result.get(1), 1e-9);
            assertEquals(4.0, result.get(2), 1e-9);
        }

        @Test
        @DisplayName("кидає IllegalArgumentException при null stream")
        void throwsOnNullStream() {
            assertThrows(IllegalArgumentException.class,
                    () -> analyzer.calculateMovingAverages(null, "temp", 3, 5));
        }

        @Test
        @DisplayName("кидає IllegalArgumentException при null metricType")
        void throwsOnNullMetricType() {
            assertThrows(IllegalArgumentException.class,
                    () -> analyzer.calculateMovingAverages(Stream.of(), null, 3, 5));
        }

        @ParameterizedTest
        @ValueSource(ints = {0, -1})
        @DisplayName("кидає IllegalArgumentException при windowSize <= 0")
        void throwsOnInvalidWindowSize(int windowSize) {
            assertThrows(IllegalArgumentException.class,
                    () -> analyzer.calculateMovingAverages(Stream.of(), "temp", windowSize, 5));
        }

        @ParameterizedTest
        @ValueSource(ints = {0, -1})
        @DisplayName("кидає IllegalArgumentException при outputLimit <= 0")
        void throwsOnInvalidOutputLimit(int outputLimit) {
            assertThrows(IllegalArgumentException.class,
                    () -> analyzer.calculateMovingAverages(Stream.of(), "temp", 3, outputLimit));
        }
    }
}
