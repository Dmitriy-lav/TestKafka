namespace KafkaEventProcessor.Services
{
    public class DataSaverService : BackgroundService
    {
        private readonly EventObserver _eventObserver;
        private readonly ILogger<DataSaverService> _logger;
        private readonly TimeSpan _saveInterval = TimeSpan.FromSeconds(30);

        public DataSaverService(EventObserver eventObserver, ILogger<DataSaverService> logger)
        {
            _eventObserver = eventObserver;
            _logger = logger;
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            _logger.LogInformation("Сервис периодического сохранения данных запущен");

            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    await Task.Delay(_saveInterval, stoppingToken);
                    _eventObserver.SaveAccumulatedData();
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Ошибка при периодическом сохранении данных");
                }
            }

            _eventObserver.SaveAccumulatedData();
            _logger.LogInformation("Сервис периодического сохранения данных остановлен");
        }
    }
}