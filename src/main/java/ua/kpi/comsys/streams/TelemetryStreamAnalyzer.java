package ua.kpi.comsys.streams;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.stream.Gatherer;
import java.util.stream.Stream;

/**
 * Сервіс аналітики телеметрії IoT-пристроїв.
 * Працює з потенційно нескінченними потоками метрик
 * за допомогою операцій Stream API та кастомного Gatherer.
 */
public class TelemetryStreamAnalyzer {

    /**
     * Знаходить першу аномальну метрику для вказаного пристрою.
     * Аномалією вважається значення value &gt; criticalThreshold.
     *
     * @param stream             потік метрик (може бути нескінченним)
     * @param targetDeviceId     ідентифікатор пристрою
     * @param criticalThreshold  поріг аномалії
     * @return Optional з першою аномальною метрикою або empty
     * @throws IllegalArgumentException якщо stream або targetDeviceId == null
     */
    public Optional<SensorMetric> findFirstAnomaly(
            Stream<SensorMetric> stream,
            String targetDeviceId,
            double criticalThreshold
    ) {
        if (stream == null) {
            throw new IllegalArgumentException("stream cannot be null");
        }
        if (targetDeviceId == null) {
            throw new IllegalArgumentException("targetDeviceId cannot be null");
        }

        return stream
                .filter(m -> targetDeviceId.equals(m.deviceId()))
                .filter(m -> m.value() > criticalThreshold)
                .findFirst();
    }

    /**
     * Пропускає стабільні метрики на початку потоку
     * (value &lt;= normalThreshold) і бере не більше maxCount наступних.
     *
     * @param stream           потік метрик
     * @param normalThreshold  поріг «нормального» значення
     * @param maxCount         максимальна кількість метрик після dropWhile
     * @return список активних метрик
     * @throws IllegalArgumentException якщо stream == null або maxCount &lt;= 0
     */
    public List<SensorMetric> streamActiveMetrics(
            Stream<SensorMetric> stream,
            double normalThreshold,
            int maxCount
    ) {
        if (stream == null) {
            throw new IllegalArgumentException("stream cannot be null");
        }
        if (maxCount <= 0) {
            throw new IllegalArgumentException("maxCount must be greater than 0");
        }

        return stream
                .dropWhile(m -> m.value() <= normalThreshold)
                .limit(maxCount)
                .toList();
    }

    /**
     * Обчислює ковзне середнє для метрик заданого типу
     * за допомогою кастомного Gatherer.
     * <p>
     * Gatherer зберігає вікно останніх windowSize значень metricType
     * і для кожного нового значення (коли вікно заповнене)
     * видає середнє арифметичне. Кількість результатів обмежена outputLimit.
     *
     * @param stream       потік метрик (може бути нескінченним)
     * @param metricType   тип метрики для аналізу
     * @param windowSize   розмір вікна ковзного середнього
     * @param outputLimit  максимальна кількість середніх у результаті
     * @return список ковзних середніх
     * @throws IllegalArgumentException при null або некоректних параметрах
     */
    public List<Double> calculateMovingAverages(
            Stream<SensorMetric> stream,
            String metricType,
            int windowSize,
            int outputLimit
    ) {
        if (stream == null) {
            throw new IllegalArgumentException("stream cannot be null");
        }
        if (metricType == null) {
            throw new IllegalArgumentException("metricType cannot be null");
        }
        if (windowSize <= 0) {
            throw new IllegalArgumentException("windowSize must be greater than 0");
        }
        if (outputLimit <= 0) {
            throw new IllegalArgumentException("outputLimit must be greater than 0");
        }

        return stream
                .filter(m -> metricType.equals(m.metricType()))
                .gather(movingAverageGatherer(windowSize))
                .limit(outputLimit)
                .toList();
    }

    /**
     * Кастомний послідовний Gatherer для ковзного середнього.
     * Стан - список останніх windowSize значень.
     */
    private static Gatherer<SensorMetric, ArrayList<Double>, Double> movingAverageGatherer(int windowSize) {
        return Gatherer.ofSequential(
                // ініціалізатор стану
                ArrayList<Double>::new,
                // integrator: обробка кожного елемента
                (window, metric, downstream) -> {
                    window.add(metric.value());
                    if (window.size() > windowSize) {
                        window.remove(0);
                    }
                    if (window.size() == windowSize) {
                        double sum = 0.0;
                        for (double v : window) {
                            sum += v;
                        }
                        double average = sum / windowSize;
                        return downstream.push(average);
                    }
                    // вікно ще не заповнене - продовжуємо без видачі
                    return true;
                }
        );
    }
}
