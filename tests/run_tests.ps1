param(
    [string]$Pattern = "test*.py"
)

$root = Split-Path -Parent $PSScriptRoot

docker compose -f (Join-Path $root "docker-compose.yaml") run --rm --no-deps `
    -v "${root}:/repo" `
    -w /repo `
    -e PYTHONDONTWRITEBYTECODE=1 `
    -e TEST_DATABASE_URL=postgresql://postgres:postgres@postgres:5432/retail_dwh `
    -e TEST_READER_DATABASE_URL=postgresql://web_reader:web_reader@postgres:5432/retail_dwh `
    -e TEST_AIRFLOW_URL=http://airflow-webserver:8080 `
    -e TEST_DATA_DIR=/repo/Source_Generator/data `
    monitor python -m unittest discover -s tests -p $Pattern -v

exit $LASTEXITCODE
