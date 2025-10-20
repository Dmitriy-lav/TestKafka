using System.Text.Json;

namespace KafkaEventProcessor.Models
{
    public class KafkaEvent
    {
        public int UserId { get; set; }
        public string EventType { get; set; } = string.Empty;
        public DateTime Timestamp { get; set; }
        public JsonElement Data { get; set; }
    }
}