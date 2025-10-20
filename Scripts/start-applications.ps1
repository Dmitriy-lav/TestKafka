Write-Host "===================================================" -ForegroundColor Green
Write-Host "   ЗАПУСК KAFKA EVENT PROCESSOR SYSTEM" -ForegroundColor Green
Write-Host "===================================================" -ForegroundColor Green
Write-Host ""

Write-Host "1. Останавливаем предыдущие контейнеры..." -ForegroundColor Yellow
docker compose down

Write-Host ""
Write-Host "2. Запускаем инфраструктуру (Kafka, PostgreSQL)..." -ForegroundColor Yellow
docker compose up -d

Write-Host ""
Write-Host "3. Ожидаем запуска сервисов..." -ForegroundColor Yellow
Start-Sleep -Seconds 10

Write-Host ""
Write-Host "4. Создаем топик Kafka..." -ForegroundColor Yellow
docker compose exec kafka kafka-topics --create --topic user-events --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1

Write-Host ""
Write-Host "5. Проверяем состояние сервисов..." -ForegroundColor Yellow
Write-Host "--- Kafka ---" -ForegroundColor Cyan
docker compose ps kafka
Write-Host "--- PostgreSQL ---" -ForegroundColor Cyan
docker compose ps postgres

Write-Host ""
Write-Host "6. Запускаем основное приложение..." -ForegroundColor Yellow
Write-Host "ОТКРОЙТЕ Visual Studio И НАЖМИТЕ F5 для запуска KafkaEventProcessor" -ForegroundColor Magenta

Write-Host ""
Write-Host "7. Запускаем тестовый продюсер..." -ForegroundColor Yellow
Start-Process -FilePath "cmd.exe" -ArgumentList "/k", "cd TestProducer\bin\Release && dotnet run"

Write-Host ""
Write-Host "===================================================" -ForegroundColor Green
Write-Host "   СИСТЕМА ЗАПУЩЕНА!" -ForegroundColor Green
Write-Host "===================================================" -ForegroundColor Green
Write-Host ""
Write-Host "Что делать дальше:" -ForegroundColor Cyan
Write-Host "1. В открывшемся окне командной строки вы увидите отправку событий" -ForegroundColor White
Write-Host "2. В Visual Studio в консоли KafkaEventProcessor увидите обработку" -ForegroundColor White
Write-Host "3. Для проверки данных выполните:" -ForegroundColor White
Write-Host "   docker compose exec postgres psql -U postgres -d eventdb -c `"SELECT * FROM user_event_stats;`"" -ForegroundColor White
Write-Host ""
Read-Host "Нажмите Enter для завершения"