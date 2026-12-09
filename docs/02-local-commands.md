# Local commands

## Start infrastructure

```bash
docker compose up -d
docker compose ps
```

Kafka UI: http://localhost:8080

## Build

```bash
dotnet restore src/OrderApi/OrderApi.csproj
dotnet restore src/OrderConsumer/OrderConsumer.csproj
dotnet build src/OrderApi/OrderApi.csproj
dotnet build src/OrderConsumer/OrderConsumer.csproj
```

## Start consumer first

```bash
dotnet run --project src/OrderConsumer
```

## Start API in another terminal

```bash
dotnet run --project src/OrderApi --urls http://localhost:5000
```

## Create a sample order

```bash
curl -X POST http://localhost:5000/api/orders \
  -H "Content-Type: application/json" \
  -d '{"customerName":"Rahul","amount":5000}'
```

## Stop containers

```bash
docker compose down
```

To remove the local Kafka data volume too (destructive):

```bash
docker compose down -v
```
