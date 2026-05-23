@echo off
:: ============================================================
:: setup_docker.bat
:: Prepara los archivos Docker del proyecto Saber Pro Cauca
:: Ejecutar UNA SOLA VEZ desde la carpeta raiz del proyecto
:: ============================================================

echo.
echo ============================================
echo  PREPARACION DOCKER - SABER PRO CAUCA
echo ============================================
echo.

:: 1. Crear carpeta docker/ si no existe
if not exist "docker" mkdir docker
echo [OK] Carpeta docker/ verificada

:: 2. Crear carpeta dags/ si no existe
if not exist "dags" mkdir dags
echo [OK] Carpeta dags/ verificada

:: 3. Renombrar _env a .env (si existe _env)
if exist "docker\_env" (
    rename "docker\_env" ".env"
    echo [OK] _env renombrado a .env
) else (
    if exist "docker\.env" (
        echo [OK] .env ya existe
    ) else (
        echo [!!] No se encontro _env ni .env en docker/
    )
)

:: 4. Renombrar dockerfile a Dockerfile (si existe dockerfile)
if exist "docker\dockerfile" (
    rename "docker\dockerfile" "Dockerfile"
    echo [OK] dockerfile renombrado a Dockerfile
) else (
    if exist "docker\Dockerfile" (
        echo [OK] Dockerfile ya existe
    ) else (
        echo [!!] No se encontro dockerfile en docker/
    )
)

echo.
echo ============================================
echo  ESTRUCTURA VERIFICADA
echo ============================================
echo.
echo  Archivos en docker/:
dir docker\ /b 2>nul

echo.
echo  Archivos en dags/:
dir dags\ /b 2>nul

echo.
echo ============================================
echo  SIGUIENTES PASOS:
echo ============================================
echo  1. Copia dag_saberpro_cauca.py a la carpeta dags/
echo  2. Abre Docker Desktop y espera a que este activo
echo  3. Abre una terminal en la carpeta docker/
echo  4. Ejecuta: docker compose up -d --build
echo  5. Verifica con: docker ps
echo  6. Abre: http://localhost:8091
echo     Usuario: admin   Contrasena: admin

echo.7. docker compose up -d
pause8. docker compose down
