using System;
using System.Collections.Generic;
using System.Text.Json;
using System.Threading.Tasks;
using Confluent.Kafka;

namespace TestProducer
{
    // Определяем явный класс для события
    public class TestEvent
    {
        public int UserId { get; set; }
        public string EventType { get; set; } = string.Empty;
        public DateTime Timestamp { get; set; }
        public Dictionary<string, string> Data { get; set; } = new Dictionary<string, string>();
    }

    class Program
    {
        static async Task Main(string[] args)
        {
            var config = new ProducerConfig
            {
                BootstrapServers = "localhost:9092",
                Acks = Acks.All,
                MessageTimeoutMs = 5000,
                RequestTimeoutMs = 3000
            };

            // Заменяем using var на традиционный using блок
            using (var producer = new ProducerBuilder<Null, string>(config).Build())
            {
                // Используем явно типизированный список
                var events = new List<TestEvent>
                {
                    new TestEvent {
                        UserId = 123,
                        EventType = "click",
                        Timestamp = DateTime.UtcNow,
                        Data = new Dictionary<string, string> { ["buttonId"] = "submit" }
                    },
                    new TestEvent {
                        UserId = 456,
                        EventType = "hover",
                        Timestamp = DateTime.UtcNow,
                        Data = new Dictionary<string, string> { ["elementId"] = "menu" }
                    },
                    new TestEvent {
                        UserId = 123,
                        EventType = "click",
                        Timestamp = DateTime.UtcNow,
                        Data = new Dictionary<string, string> { ["buttonId"] = "cancel" }
                    },
                    new TestEvent {
                        UserId = 789,
                        EventType = "view",
                        Timestamp = DateTime.UtcNow,
                        Data = new Dictionary<string, string> { ["page"] = "home" }
                    }
                };

                var options = new JsonSerializerOptions
                {
                    PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
                    WriteIndented = false
                };

                foreach (var evt in events)
                {
                    try
                    {
                        var json = JsonSerializer.Serialize(evt, options);

                        var message = new Message<Null, string>
                        {
                            Value = json
                        };

                        var deliveryResult = await producer.ProduceAsync("user-events", message);

                        Console.WriteLine($"Отправлено событие: UserId={evt.UserId}");
                        Console.WriteLine($"Topic: {deliveryResult.Topic}, Partition: {deliveryResult.Partition}, Offset: {deliveryResult.Offset}");
                        Console.WriteLine($"Message: {json}");
                        
                        Console.WriteLine();

                        await Task.Delay(1000);
                    }
                    catch (ProduceException<Null, string> ex)
                    {
                        Console.WriteLine($"Ошибка отправки: {ex.Error.Reason}");
                    }
                    catch (Exception ex)
                    {
                        Console.WriteLine($"Неожиданная ошибка: {ex.Message}");
                    }
                }

                Console.WriteLine("Все события отправлены!");
            } // Конец using блока для producer
        }
    }
}