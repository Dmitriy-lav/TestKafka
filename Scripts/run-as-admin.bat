@echo off
echo Запрос прав администратора для запуска Docker...
echo.

:: Проверяем, запущено ли уже с правами администратора
net session >nul 2>&1
if %errorLevel% == 0 (
    echo ✓ Уже запущено с правами администратора
    goto :start_app
)

echo Запуск с правами администратора...
powershell -Command "Start-Process cmd -ArgumentList '/c %~dp0start-applications.bat' -Verb RunAs"
exit

:start_app
call start-applications.bat