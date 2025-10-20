using KafkaEventProcessor.Models;
using KafkaEventProcessor.Data;

namespace KafkaEventProcessor.Services
{
    public class EventObserver : IObserver<KafkaEvent>
    {
        private readonly IDataStorage _dataStorage;
        private readonly ILogger<EventObserver> _logger;
        private readonly Dictionary<(int, string), int> _eventCounts = new();

        public EventObserver(IDataStorage dataStorage, ILogger<EventObserver> logger)
        {
            _dataStorage = dataStorage;
            _logger = logger;
        }

        public void OnNext(KafkaEvent value)
        {
            try
            {
                _logger.LogInformation("ОБРАБОТКА СОБЫТИЯ: UserId={UserId}, EventType={EventType}",
                    value.UserId, value.EventType);

                if (IsEventTypeAllowed(value.EventType))
                {
                    var key = (value.UserId, value.EventType);

                    lock (_eventCounts)
                    {
                        if (_eventCounts.ContainsKey(key))
                        {
                            _eventCounts[key]++;
                            _logger.LogDebug("УВЕЛИЧЕН СЧЕТЧИК: {Key} = {Count}", key, _eventCounts[key]);
                        }
                        else
                        {
                            _eventCounts[key] = 1;
                            _logger.LogDebug("СОЗДАН СЧЕТЧИК: {Key} = 1", key);
                        }
                    }

                    _logger.LogInformation("БРАБОТАНО СОБЫТИЕ: UserId={UserId}, EventType={EventType}",
                        value.UserId, value.EventType);
                }
                else
                {
                    _logger.LogWarning("СОБЫТИЕ ПРОПУЩЕНО (ФИЛЬТРАЦИЯ): UserId={UserId}, EventType={EventType}",
                        value.UserId, value.EventType);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "ОШИБКА ПРИ ОБРАБОТКЕ СОБЫТИЯ");
            }
        }

        public void OnError(Exception error)
        {
            _logger.LogError(error, "ПРОИЗОШЛА ОШИБКА В НАБЛЮДАТЕЛЕ");
        }

        public void OnCompleted()
        {
            _logger.LogInformation("Наблюдатель завершил работу");
            SaveAccumulatedData();
        }

        public void SaveAccumulatedData()
        {
            _logger.LogInformation("=== НАЧАЛО СОХРАНЕНИЯ ДАННЫХ ===");

            try
            {
                List<UserEventStat> stats;

                lock (_eventCounts)
                {
                    stats = _eventCounts.Select(kvp => new UserEventStat
                    {
                        UserId = kvp.Key.Item1,
                        EventType = kvp.Key.Item2,
                        Count = kvp.Value
                    }).ToList();

                    _logger.LogInformation("НАКОПЛЕННЫЕ ДАННЫЕ: {Count} записей", stats.Count);

                    foreach (var stat in stats)
                    {
                        _logger.LogInformation(" - UserId={UserId}, EventType={EventType}, Count={Count}",
                            stat.UserId, stat.EventType, stat.Count);
                    }
                }

                if (stats.Any())
                {
                    _logger.LogInformation("ВЫЗОВ DATASTORAGE.SaveUserEventStatsAsync...");
                    _dataStorage.SaveUserEventStatsAsync(stats).Wait();
                    _logger.LogInformation("ДАННЫЕ УСПЕШНО ПЕРЕДАНЫ В DATASTORAGE");

                    // Очищаем накопленные данные после сохранения
                    lock (_eventCounts)
                    {
                        _eventCounts.Clear();
                    }
                }
                else
                {
                    _logger.LogInformation("НЕТ ДАННЫХ ДЛЯ СОХРАНЕНИЯ");
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "ОШИБКА ПРИ СОХРАНЕНИИ НАКОПЛЕННЫХ ДАННЫХ");
            }

            _logger.LogInformation("=== ЗАВЕРШЕНИЕ СОХРАНЕНИЯ ДАННЫХ ===");
        }

        private static bool IsEventTypeAllowed(string eventType)
        {
            var allowedTypes = new[] { "click", "hover", "view" };
            var isAllowed = !string.IsNullOrEmpty(eventType) && allowedTypes.Contains(eventType);

            return isAllowed;
        }
    }
}