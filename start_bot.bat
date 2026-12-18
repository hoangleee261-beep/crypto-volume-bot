@echo off
chcp 65001 >nul
cd /d "%~dp0"
echo Dang khoi dong Crypto Volume Spike Bot...
.\venv\Scripts\python.exe bot.py
pause
