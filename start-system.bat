@echo off
echo ========================================================
echo   Starting Distributed Job Queue & Task Processing System
echo   KLE Technological University - Team 11
echo ========================================================

echo 1. Ensuring PostgreSQL container is running...
docker-compose up -d postgres

echo 2. Starting Services in separate terminal windows...
start "Distributed Job System - API Server" cmd /k "cd apps\api && node dist\server.js"
timeout /t 3 /nobreak >nul

start "Distributed Job System - Worker 1" cmd /k "cd apps\worker && set WORKER_ID=worker-001&& set WORKER_NAME=Worker-001&& node dist\worker.js"
start "Distributed Job System - Worker 2" cmd /k "cd apps\worker && set WORKER_ID=worker-002&& set WORKER_NAME=Worker-002&& node dist\worker.js"
timeout /t 2 /nobreak >nul

start "Distributed Job System - Web Dashboard" cmd /k "cd apps\web && npx vite --port 5173"

echo 3. Opening Dashboard in Browser...
timeout /t 2 /nobreak >nul
start http://localhost:5173

echo ========================================================
echo   All services launched successfully!
echo   - API: http://localhost:3001
echo   - Web Dashboard: http://localhost:5173
echo   - Worker 1 & Worker 2 are actively polling
echo ========================================================
pause
