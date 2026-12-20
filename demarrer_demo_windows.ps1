# Relance les services natifs déjà installés pour la démonstration locale.
$ErrorActionPreference = 'Stop'
$KafkaBase = Join-Path $env:TEMP 'bigdata-partie4-kafka'
$MinioBase = Join-Path $env:TEMP 'bigdata-minio'
$SparkBase = Join-Path $env:TEMP 'bigdata-spark-cluster'
$KafkaClasspath = Join-Path $KafkaBase 'kafka_2.13-3.7.2\libs\*'
$KafkaConfig = Join-Path $KafkaBase 'server.properties'
$MinioExe = Join-Path $MinioBase 'bin\minio.exe'
$SparkRoot = python -c "import pyspark,pathlib; print(pathlib.Path(pyspark.__file__).parent)"
$Java = (Get-Command java).Source

function Test-LocalPort([int]$Port) {
    $client = [Net.Sockets.TcpClient]::new()
    try {
        return $client.ConnectAsync('127.0.0.1', $Port).Wait(700) -and $client.Connected
    } catch { return $false } finally { $client.Dispose() }
}

function Start-LocalService($Exe, $Arguments, $LogBase) {
    $proc = Start-Process -FilePath $Exe -ArgumentList $Arguments -WindowStyle Hidden -PassThru `
        -RedirectStandardOutput "$LogBase.out.log" -RedirectStandardError "$LogBase.err.log"
    $proc.Id | Set-Content "$LogBase.pid"
}

if (!(Test-Path $KafkaConfig) -or !(Test-Path $MinioExe)) {
    throw 'Les installations Kafka et MinIO de la démonstration ne sont plus disponibles dans TEMP.'
}
if (!(Test-LocalPort 9094)) {
    $KafkaLogConfig = (Join-Path $KafkaBase 'kafka_2.13-3.7.2\config\log4j.properties').Replace('\','/')
    Start-LocalService $Java @('-Xmx512m', "-Dlog4j.configuration=file:$KafkaLogConfig", '-cp', "`"$KafkaClasspath`"", 'kafka.Kafka', "`"$KafkaConfig`"") (Join-Path $KafkaBase 'demo-broker')
}
if (!(Test-LocalPort 9000)) {
    $env:MINIO_ROOT_USER = 'minioadmin'
    $env:MINIO_ROOT_PASSWORD = 'minioadmin'
    $MinioData = Join-Path $MinioBase 'data'
    Start-LocalService $MinioExe @('server', "`"$MinioData`"", '--address', '127.0.0.1:9000', '--console-address', '127.0.0.1:9001') (Join-Path $MinioBase 'demo-server')
}

New-Item -ItemType Directory -Force -Path $SparkBase | Out-Null
$env:SPARK_HOME = $SparkRoot
$env:SPARK_SCALA_VERSION = '2.13'
$env:SPARK_LOCAL_IP = '127.0.0.1'
$env:SPARK_PUBLIC_DNS = '127.0.0.1'
$env:HADOOP_HOME = 'C:\hadoop'
$env:PATH = 'C:\hadoop\bin;' + $env:PATH
$common = @('-Xmx512m', '-cp', "`"$(Join-Path $SparkRoot 'jars\*')`"")
if (!(Test-LocalPort 7077)) {
    Start-LocalService $Java ($common + @('org.apache.spark.deploy.master.Master', '--host', '127.0.0.1', '--port', '7077', '--webui-port', '8080')) (Join-Path $SparkBase 'demo-master')
}
for ($i = 1; $i -le 2; $i++) {
    $webPort = 8080 + $i
    if (!(Test-LocalPort $webPort)) {
        $work = Join-Path $SparkBase "worker-$i"
        New-Item -ItemType Directory -Force -Path $work | Out-Null
        Start-LocalService $Java ($common + @('org.apache.spark.deploy.worker.Worker', '--host', '127.0.0.1', '--cores', '2', '--memory', '2G', '--webui-port', "$webPort", '--work-dir', "`"$work`"", 'spark://127.0.0.1:7077')) (Join-Path $SparkBase "demo-worker-$i")
    }
}

for ($attempt = 0; $attempt -lt 30; $attempt++) {
    try {
        $master = Invoke-RestMethod 'http://127.0.0.1:8080/json/' -TimeoutSec 3
        $alive = @($master.workers | Where-Object state -eq 'ALIVE').Count
        $minio = Invoke-WebRequest 'http://127.0.0.1:9000/minio/health/live' -UseBasicParsing -TimeoutSec 3
        if ($alive -eq 2 -and $minio.StatusCode -eq 200 -and (Test-LocalPort 9094)) {
            Write-Output 'Kafka : 127.0.0.1:9094'
            Write-Output 'MinIO : http://127.0.0.1:9001'
            Write-Output 'Spark Master : http://127.0.0.1:8080 (2 Workers actifs)'
            exit 0
        }
    } catch { }
    Start-Sleep -Seconds 2
}
throw 'Un service n’a pas démarré. Consulter les journaux demo-*.err.log dans TEMP.'
