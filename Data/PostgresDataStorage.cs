using KafkaEventProcessor.Models;
using Npgsql;
using System.Text.Json;

namespace KafkaEventProcessor.Data
{
    public class PostgresDataStorage : IDataStorage
    {
        private readonly string _connectionString;
        private readonly ILogger<PostgresDataStorage> _logger;

        public PostgresDataStorage(IConfiguration configuration, ILogger<PostgresDataStorage> logger)
        {
            _connectionString = configuration["POSTGRES_CONNECTION_STRING"]
                ?? "Host=localhost;Database=eventdb;Username=postgres;Password=password";
            _logger = logger;

            InitializeDatabase();
        }

        private void InitializeDatabase()
        {
            try
            {
                using var connection = new NpgsqlConnection(_connectionString);
                connection.Open();

                var createTableSql = @"
                    CREATE TABLE IF NOT EXISTS user_event_stats (
                    user_id INT NOT NULL,
                    event_type VARCHAR(50) NOT NULL,
                    count INT NOT NULL,
                    last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    PRIMARY KEY (user_id, event_type)
                    );";

                using var command = new NpgsqlCommand(createTableSql, connection);
                command.ExecuteNonQuery();

                _logger.LogInformation("БАЗА ДАННЫХ ИНИЦИАЛИЗИРОВАНА");
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "ОШИБКА ИНИЦИАЛИЗАЦИИ БАЗЫ ДАННЫХ");
                throw;
            }
        }

        public async Task SaveUserEventStatsAsync(List<UserEventStat> stats)
        {
            _logger.LogInformation("НАЧАЛО СОХРАНЕНИЯ: {Count} записей", stats.Count);

            if (!stats.Any())
            {
                _logger.LogWarning("НЕТ ДАННЫХ ДЛЯ СОХРАНЕНИЯ");
                return;
            }

            try
            {
                using var connection = new NpgsqlConnection(_connectionString);
                await connection.OpenAsync();
                _logger.LogInformation("ПОДКЛЮЧЕНИЕ К POSTGRESQL УСТАНОВЛЕНО");

                var sql = @"
                    INSERT INTO user_event_stats (user_id, event_type, count) 
                    VALUES (@userId, @eventType, @count)
                    ON CONFLICT (user_id, event_type) 
                    DO UPDATE SET 
                        count = user_event_stats.count + EXCLUDED.count,
                        last_updated = CURRENT_TIMESTAMP";

                int savedCount = 0;
                foreach (var stat in stats)
                {
                    using var command = new NpgsqlCommand(sql, connection);
                    command.Parameters.AddWithValue("userId", stat.UserId);
                    command.Parameters.AddWithValue("eventType", stat.EventType);
                    command.Parameters.AddWithValue("count", stat.Count);

                    var rowsAffected = await command.ExecuteNonQueryAsync();
                    savedCount += rowsAffected;

                    _logger.LogDebug("СОХРАНЕНО: UserId={UserId}, EventType={EventType}, Count={Count}",
                        stat.UserId, stat.EventType, stat.Count);
                }

                _logger.LogInformation("УСПЕШНО СОХРАНЕНО: {SavedCount} записей в PostgreSQL", savedCount);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "ОШИБКА СОХРАНЕНИЯ В POSTGRESQL");
                throw;
            }
        }
    }
}