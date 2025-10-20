using KafkaEventProcessor.Models;

namespace KafkaEventProcessor.Data
{
    public interface IDataStorage
    {
        Task SaveUserEventStatsAsync(List<UserEventStat> stats);
    }
}