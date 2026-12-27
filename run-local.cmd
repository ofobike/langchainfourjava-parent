@echo off
rem ============================================================
rem langchain4j-service local startup script (Windows)
rem
rem Usage:
rem   IDEA: select run configuration "ChatServiceApplication (local 18080)"
rem         (defined in .run/ChatServiceApplication-local.run.xml)
rem   CLI : run-local.cmd [port]     default port 18080
rem
rem Required env vars:
rem   TOKENRHYTHM_API_KEY  LLM / Embedding API key
rem   EMBEDDING_DIMENSION  vector dimension (default 1024 here;
rem                        qwen3.7-text-embedding-flash outputs 1024)
rem Optional env vars (application.yml has local defaults):
rem   MYSQL_HOST / MYSQL_PORT / MYSQL_DATABASE / MYSQL_USERNAME / MYSQL_PASSWORD
rem   DB_URL / DB_USERNAME / DB_PASSWORD
rem   REDIS_HOST
rem ============================================================
setlocal
cd /d "%~dp0"

if not defined EMBEDDING_DIMENSION set "EMBEDDING_DIMENSION=1024"

if not defined TOKENRHYTHM_API_KEY (
  echo [ERROR] TOKENRHYTHM_API_KEY is not set.
  echo         Set it in system env vars or IDEA Run Configuration env vars.
  exit /b 1
)

set "APP_PORT=%~1"
if not defined APP_PORT set "APP_PORT=18080"

echo [1/2] Building modules with mvn -DskipTests package ...
call mvn -q -DskipTests package
if errorlevel 1 (
  echo [ERROR] Maven build failed.
  exit /b 1
)

echo [2/2] Starting langchain4j-service on port %APP_PORT% ...
echo       Chat: "http://localhost:%APP_PORT%/api/chat?conversationId=test&message=hello"
echo       RAG : POST "http://localhost:%APP_PORT%/api/rag/documents"
java -jar "langchain4j-service\target\langchain4j-service-1.0-SNAPSHOT.jar" --server.port=%APP_PORT%
endlocal
