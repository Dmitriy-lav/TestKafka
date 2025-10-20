@echo off
title KAFKA EVENT PROCESSOR - AUTO SETUP

echo ===============================================
echo    ПОЛНАЯ НАСТРОЙКА СИСТЕМЫ
echo ===============================================
echo.

echo 1. Проверка Docker...
docker --version >nul 2>&1
if errorlevel 1 (
    echo ❌ Docker не установлен или не запущен
    echo Установите Docker Desktop и запустите его
    pause
    exit /b 1
)
echo ✓ Docker доступен

echo.
echo 2. Проверка прав администратора...
net session >nul 2>&1
if errorlevel 1 (
    echo ⚠️  Запуск без прав администратора
    echo Это может вызвать проблемы с сетевыми подключениями
) else (
    echo ✓ Запущено с правами администратора
)

echo.
echo 3. Запуск системы...
call start-applications.bat