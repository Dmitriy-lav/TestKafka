@echo off
echo ===================================================
echo    ЗАПУСК KAFKA EVENT PROCESSOR SYSTEM
echo ===================================================
echo.

echo 1. Останавливаем предыдущие контейнеры...
docker compose down

echo.
echo 2. Запускаем инфраструктуру (Kafka, PostgreSQL)...
docker compose up -d

echo.
echo 3. Ожидаем запуска сервисов...
timeout /t 10 /nobreak

echo.
echo 4. Создаем топик Kafka...
docker compose exec kafka kafka-topics --create --topic user-events --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1 2>nul

echo.
echo 5. Проверяем состояние сервисов...
echo --- Kafka ---
docker compose ps kafka
echo --- PostgreSQL ---
docker compose ps postgres

echo.
echo 6. Запускаем основное приложение...
echo ОТКРОЙТЕ Visual Studio И НАЖМИТЕ F5 для запуска KafkaEventProcessor
echo.

echo 7. Запускаем тестовый продюсер...
start cmd /k "cd TestProducer && dotnet run"

echo.
echo ===================================================
echo    СИСТЕМА ЗАПУЩЕНА!
echo ===================================================
echo.
echo Что делать дальше:
echo 1. В открывшемся окне командной строки вы увидите отправку событий
echo 2. В Visual Studio в консоли KafkaEventProcessor увидите обработку
echo 3. Для проверки данных выполните:
echo    docker compose exec postgres psql -U postgres -d eventdb -c "SELECT * FROM user_event_stats;"
echo.
pause