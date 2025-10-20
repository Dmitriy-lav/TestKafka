using KafkaEventProcessor.Data;
using KafkaEventProcessor.Models;
using KafkaEventProcessor.Services;

var builder = WebApplication.CreateBuilder(args);

// Конфигурация
builder.Configuration.AddEnvironmentVariables();

// Логирование
builder.Services.AddLogging(logging =>
{
    logging.ClearProviders();
    logging.AddConsole();
    logging.AddDebug();
    logging.SetMinimumLevel(LogLevel.Information);
});

// Сервисы
builder.Services.AddSingleton<EventObservable>();
builder.Services.AddSingleton<EventObserver>();

// Выбор хранилища данных
var storageType = builder.Configuration["STORAGE_TYPE"]?.ToLower() ?? "postgres";
if (storageType == "file")
{
    builder.Services.AddSingleton<IDataStorage, FileDataStorage>();
}
else
{
    builder.Services.AddSingleton<IDataStorage, PostgresDataStorage>();
}

// Фоновые сервисы
builder.Services.AddHostedService<KafkaConsumer>();
builder.Services.AddHostedService<DataSaverService>();

var app = builder.Build();

// 🔥 КРИТИЧЕСКИ ВАЖНО: Подписываем Observer на Observable
var eventObservable = app.Services.GetRequiredService<EventObservable>();
var eventObserver = app.Services.GetRequiredService<EventObserver>();
eventObservable.Subscribe(eventObserver);
Console.WriteLine("✅ EventObserver ПОДПИСАН на EventObservable");

// Diagnostic endpoints
app.MapGet("/", () => "Kafka Event Processor is running!");
app.MapGet("/health", () => "Healthy");

app.MapGet("/debug", async (EventObserver eventObserver, IDataStorage storage, IConfiguration config) =>
{
    var result = new List<string>();

    result.Add("=== ДИАГНОСТИКА ===");
    result.Add("✅ EventObserver и EventObservable подключены");

    // Принудительное сохранение
    eventObserver.SaveAccumulatedData();
    result.Add("✅ Принудительное сохранение выполнено");

    // Проверка подключения к PostgreSQL
    try
    {
        using var connection = new Npgsql.NpgsqlConnection(
            config["POSTGRES_CONNECTION_STRING"] ?? "Host=localhost;Database=eventdb;Username=postgres;Password=password");
        await connection.OpenAsync();
        result.Add("✅ Подключение к PostgreSQL: УСПЕХ");

        // Проверяем данные в таблице
        using var cmd = new Npgsql.NpgsqlCommand("SELECT COUNT(*) FROM user_event_stats", connection);
        var count = await cmd.ExecuteScalarAsync();
        result.Add($"✅ Данные в таблице: {count} записей");
    }
    catch (Exception ex)
    {
        result.Add($"❌ Подключение к PostgreSQL: ОШИБКА - {ex.Message}");
    }

    return string.Join("\n", result);
});

app.MapGet("/test-save", async (IDataStorage storage) =>
{
    try
    {
        var testData = new List<UserEventStat>
        {
            new UserEventStat { UserId = 999, EventType = "test", Count = 5 },
            new UserEventStat { UserId = 888, EventType = "test2", Count = 3 }
        };

        await storage.SaveUserEventStatsAsync(testData);
        return "✅ ТЕСТОВЫЕ ДАННЫЕ СОХРАНЕНЫ";
    }
    catch (Exception ex)
    {
        return $"❌ ОШИБКА СОХРАНЕНИЯ: {ex.Message}";
    }
});

app.Run();