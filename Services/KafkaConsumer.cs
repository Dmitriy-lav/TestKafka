using Confluent.Kafka;
using KafkaEventProcessor.Models;
using System.Text.Json;

namespace KafkaEventProcessor.Services
{
    public class KafkaConsumer : BackgroundService
    {
        private readonly IConsumer<Ignore, string> _consumer;
        private readonly EventObservable _eventObservable;
        private readonly ILogger<KafkaConsumer> _logger;
        private readonly string _topic;
        private readonly IConfiguration _configuration;

        public KafkaConsumer(IConfiguration configuration, EventObservable eventObservable, ILogger<KafkaConsumer> logger)
        {
            _configuration = configuration;
            _eventObservable = eventObservable;
            _logger = logger;

            var config = new ConsumerConfig
            {
                BootstrapServers = configuration["KAFKA_BOOTSTRAP_SERVERS"] ?? "localhost:9092",
                GroupId = configuration["KAFKA_GROUP_ID"] ?? $"event-processor-{Guid.NewGuid()}",
                AutoOffsetReset = AutoOffsetReset.Earliest,
                EnableAutoCommit = false,
                SocketTimeoutMs = 30000,
                SessionTimeoutMs = 30000,
                MaxPollIntervalMs = 300000,
            };

            _consumer = new ConsumerBuilder<Ignore, string>(config)
                .SetErrorHandler((_, e) =>
                {
                    if (e.IsFatal)
                        logger.LogError("❌ FATAL Kafka Error: {Reason} (code: {Code})", e.Reason, e.Code);
                    else
                        logger.LogWarning("⚠️ Kafka Warning: {Reason} (code: {Code})", e.Reason, e.Code);
                })
                .Build();

            _topic = configuration["KAFKA_TOPIC"] ?? "user-events";
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            _logger.LogInformation("=== ЗАПУСК KAFKA CONSUMER ===");

            // Ждем готовности Kafka
            await WaitForKafkaReady(stoppingToken);

            try
            {
                _consumer.Subscribe(_topic);
                _logger.LogInformation("✅ УСПЕШНО ПОДПИСАЛИСЬ НА ТОПИК: {Topic}", _topic);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "❌ ОШИБКА ПОДПИСКИ НА ТОПИК: {Topic}", _topic);
                return;
            }

            _logger.LogInformation("=== НАЧИНАЕМ ЧТЕНИЕ СООБЩЕНИЙ ===");

            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    var consumeResult = _consumer.Consume(TimeSpan.FromSeconds(5));

                    if (consumeResult?.Message?.Value != null)
                    {
                        _logger.LogInformation("📨 ПОЛУЧЕНО СООБЩЕНИЕ. Offset: {Offset}", consumeResult.Offset);
                        await ProcessMessageAsync(consumeResult.Message.Value);
                        _consumer.Commit(consumeResult);
                    }
                }
                catch (ConsumeException ex)
                {
                    if (ex.Error.IsFatal)
                    {
                        _logger.LogError(ex, "❌ FATAL ОШИБКА KAFKA: {Reason}", ex.Error.Reason);
                        await Task.Delay(10000, stoppingToken);
                    }
                    else
                    {
                        _logger.LogWarning("⚠️ ОШИБКА KAFKA: {Reason}", ex.Error.Reason);
                    }
                }
                catch (KafkaException ex)
                {
                    _logger.LogError(ex, "❌ ОШИБКА ПОДКЛЮЧЕНИЯ KAFKA");
                    await Task.Delay(10000, stoppingToken);
                }
                catch (OperationCanceledException)
                {
                    _logger.LogInformation("ОПЕРАЦИЯ ОТМЕНЕНА");
                    break;
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "❌ НЕОЖИДАННАЯ ОШИБКА");
                    await Task.Delay(5000, stoppingToken);
                }
            }
        }

        private async Task WaitForKafkaReady(CancellationToken stoppingToken)
        {
            _logger.LogInformation("Ожидание готовности Kafka...");

            for (int i = 0; i < 60; i++)
            {
                try
                {
                    using var adminClient = new AdminClientBuilder(new AdminClientConfig
                    {
                        BootstrapServers = _configuration["KAFKA_BOOTSTRAP_SERVERS"] ?? "localhost:9092",
                        SocketTimeoutMs = 10000
                    }).Build();

                    var metadata = adminClient.GetMetadata(TimeSpan.FromSeconds(10));
                    _logger.LogInformation("✅ Kafka готова. Брокеры: {BrokerCount}", metadata.Brokers.Count);
                    return;
                }
                catch (KafkaException ex)
                {
                    _logger.LogWarning("Kafka еще не готова, попытка {Attempt}/60: {Error}", i + 1, ex.Message);
                    if (i >= 59)
                    {
                        _logger.LogError("Kafka не стала готова за отведенное время");
                        throw;
                    }
                    await Task.Delay(10000, stoppingToken);
                }
            }
        }

        private async Task ProcessMessageAsync(string message)
        {
            try
            {
                var kafkaEvent = JsonSerializer.Deserialize<KafkaEvent>(message, new JsonSerializerOptions
                {
                    PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
                    PropertyNameCaseInsensitive = true
                });

                if (kafkaEvent != null)
                {
                    _logger.LogInformation("🎯 KafkaConsumer: Вызов NotifyObservers для UserId={UserId}", kafkaEvent.UserId);
                    _eventObservable.NotifyObservers(kafkaEvent);
                    _logger.LogInformation("✅ KafkaConsumer: NotifyObservers завершен для UserId={UserId}", kafkaEvent.UserId);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "❌ Ошибка обработки сообщения");
            }
        }

        public override void Dispose()
        {
            _logger.LogInformation("ОСТАНАВЛИВАЕМ KAFKA CONSUMER");
            _consumer?.Close();
            _consumer?.Dispose();
            base.Dispose();
        }
    }
}