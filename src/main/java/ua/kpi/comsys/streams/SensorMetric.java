package ua.kpi.comsys.streams;

import java.time.Instant;

/**
 * Метрика з IoT-пристрою.
 *
 * @param deviceId   ідентифікатор пристрою
 * @param metricType тип метрики (наприклад, "temperature", "humidity")
 * @param value      числове значення
 * @param timestamp  час вимірювання
 */
public record SensorMetric(
        String deviceId,
        String metricType,
        double value,
        Instant timestamp
) {
}
