@echo off
setlocal
cd /d "%~dp0.."

echo ==================================================
echo ISSE-02 - MinIO storage setup
echo ==================================================

if not exist .env (
    if exist .env.example (
        copy .env.example .env >nul
        echo Created .env from .env.example.
        echo Edit .env and set your own MINIO_ROOT_USER and MINIO_ROOT_PASSWORD,
        echo then run this script again.
     )else (
        echo ERROR: .env is missing and .env.example was not found.
        exit /b 1
     )
    exit /b 1
)

if not exist .venv\Scripts\python.exe (
    echo Creating project virtual environment .venv ...
    python -m venv .venv
    if errorlevel 1 exit /b 1
)

call .venv\Scripts\activate.bat
if errorlevel 1 exit /b 1

echo Installing MinIO helper dependency ...
python -m pip install -r requirements-minio.txt
if errorlevel 1 exit /b 1

echo Starting MinIO with Docker Compose ...
docker compose up -d minio
if errorlevel 1 exit /b 1

echo Creating the required buckets ...
python scripts\init_minio_buckets.py
if errorlevel 1 exit /b 1

echo Verifying write/read/delete permissions ...
python scripts\verify_minio.py
if errorlevel 1 exit /b 1

echo.
echo SUCCESS: MinIO storage is initialized and verified.
echo The .venv folder is local and must not be committed.
exit /b 0
