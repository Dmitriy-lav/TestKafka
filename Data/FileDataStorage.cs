using KafkaEventProcessor.Models;
using System.Text.Json;

namespace KafkaEventProcessor.Data
{
    public class FileDataStorage : IDataStorage
    {
        private readonly string _filePath;
        private readonly ILogger<FileDataStorage> _logger;
        private readonly object _fileLock = new object();

        public FileDataStorage(IConfiguration configuration, ILogger<FileDataStorage> logger)
        {
            _filePath = configuration["STATS_FILE_PATH"] ?? "user_event_stats.json";
            _logger = logger;
        }

        public async Task SaveUserEventStatsAsync(List<UserEventStat> stats)
        {
            if (!stats.Any()) return;

            try
            {
                var allStats = await LoadExistingStatsAsync();

                foreach (var stat in stats)
                {
                    var existing = allStats.FirstOrDefault(s =>
                        s.UserId == stat.UserId && s.EventType == stat.EventType);

                    if (existing != null)
                    {
                        existing.Count += stat.Count;
                    }
                    else
                    {
                        allStats.Add(stat);
                    }
                }

                var options = new JsonSerializerOptions { WriteIndented = true };
                var json = JsonSerializer.Serialize(allStats, options);

                lock (_fileLock)
                {
                    File.WriteAllText(_filePath, json);
                }

                _logger.LogDebug("Сохранено {Count} записей в файл {FilePath}", stats.Count, _filePath);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Ошибка сохранения данных в файл");
                throw;
            }
        }

        private async Task<List<UserEventStat>> LoadExistingStatsAsync()
        {
            try
            {
                if (!File.Exists(_filePath))
                    return new List<UserEventStat>();

                lock (_fileLock)
                {
                    var json = File.ReadAllText(_filePath);
                    return JsonSerializer.Deserialize<List<UserEventStat>>(json)
                        ?? new List<UserEventStat>();
                }
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Ошибка загрузки существующих данных из файла");
                return new List<UserEventStat>();
            }
        }
    }
}