# Лабораторна робота №3
**Технології розробки на платформі Java**  
КПІ ім. Ігоря Сікорського

## Автор
- **Студент:** Семчук Тарас  
- **Група:** ІО-43  
- **Номер залікової книжки:** 4315  

## Розрахунок варіанта
```
V = N mod 3 = 4315 mod 3 = 1
```

**Варіант V=1 - Телеметрія IoT-пристроїв у реальному часі**

## Опис проєкту
Реалізовано сервіс `TelemetryStreamAnalyzer` для аналізу потенційно нескінченних потоків метрик з IoT-пристроїв.

- `SensorMetric` - record з полями deviceId, metricType, value, timestamp
- `findFirstAnomaly` - пошук першої аномалії через `filter` + `findFirst` → `Optional`
- `streamActiveMetrics` - `dropWhile` (стабільні значення) + `limit`
- `calculateMovingAverages` - кастомний **Gatherer** для ковзного середнього з обмеженням `outputLimit`

У тестах використовуються нескінченні стріми (`Stream.generate`) та `@Timeout(2)`, щоб підтвердити відсутність зависань.

Пакет: `ua.kpi.comsys.streams`

## Структура проєкту
```
├── build.gradle.kts
├── settings.gradle.kts
├── gradle/
│   └── libs.versions.toml
├── src/
│   ├── main/java/ua/kpi/comsys/streams/
│   │   ├── SensorMetric.java
│   │   └── TelemetryStreamAnalyzer.java
│   └── test/java/ua/kpi/comsys/streams/
│       └── TelemetryStreamAnalyzerTest.java
└── README.md
```

## Вимоги до середовища
- JDK 25+ (потрібен API `java.util.stream.Gatherer`)
- Gradle Wrapper (входить у проєкт)

## Запуск тестів

**Windows (PowerShell):**
```powershell
.\gradlew test
.\gradlew build
```

**Linux / macOS:**
```bash
./gradlew test
./gradlew build
```

## Покриття тестами
- Валідація аргументів (null, некоректні числа)
- Звичайні (скінченні) сценарії для всіх методів
- Нескінченні стріми + `@Timeout(2)` для `findFirstAnomaly`, `streamActiveMetrics`, `calculateMovingAverages`
- Фільтрація за metricType та обмеження outputLimit у Gatherer
