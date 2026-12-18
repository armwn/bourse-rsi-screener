@echo off
chcp 65001 >nul
cd /d "%~dp0"
call "%~dp0venv\Scripts\activate.bat"
python screener.py %*
if errorlevel 1 pause
