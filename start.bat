@echo off
chcp 65001 >nul
cd /d "%~dp0"

echo ==============================================
echo   QQ 志愿活动监控与极速抢报系统 启动中...
echo ==============================================

if not exist ".venv\Scripts\python.exe" (
    echo [1/3] 首次运行，正在创建本地 Python 虚拟环境...
    python -m venv .venv
    if errorlevel 1 (
        echo [错误] 未检测到 Python，请先确认 Python 3.11+ 已加入环境变量。
        pause
        exit /b 1
    )
)

echo [2/3] 检查依赖包...
".venv\Scripts\python.exe" -m pip install -q -r requirements.txt

echo [3/3] 启动本地服务并打开 Web 控制台 (http://127.0.0.1:8765)...
start "" "http://127.0.0.1:8765"
".venv\Scripts\python.exe" -m uvicorn app.main:app --host 127.0.0.1 --port 8765

pause
