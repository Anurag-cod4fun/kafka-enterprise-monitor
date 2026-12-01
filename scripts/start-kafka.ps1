$ErrorActionPreference = 'Stop'
$kafkaHome = 'C:\Dev\kafka_2.13-3.9.1'
$zookeeperConfig = Join-Path $kafkaHome 'config\zookeeper.properties'
$serverConfig = Join-Path $kafkaHome 'config\server.properties'

if (-not (Test-Path $kafkaHome)) { throw "Kafka installation not found at $kafkaHome" }

function Test-Port([int]$port) {
  return Test-NetConnection -ComputerName localhost -Port $port -InformationLevel Quiet -WarningAction SilentlyContinue
}

if (-not (Test-Port 2181)) {
  Start-Process -FilePath 'cmd.exe' -ArgumentList '/c', 'bin\windows\zookeeper-server-start.bat config\zookeeper.properties' -WorkingDirectory $kafkaHome
  Write-Host 'ZooKeeper startup requested on port 2181.'
} else {
  Write-Host 'ZooKeeper is already listening on port 2181.'
}

if (-not (Test-Port 9092)) {
  $brokerCommand = 'set KAFKA_HEAP_OPTS=-Xmx1G -Xms1G && bin\windows\kafka-server-start.bat config\server.properties'
  Start-Process -FilePath 'cmd.exe' -ArgumentList '/c', $brokerCommand -WorkingDirectory $kafkaHome
  Write-Host 'Kafka startup requested on port 9092.'
} else {
  Write-Host 'Kafka is already listening on port 9092.'
}
