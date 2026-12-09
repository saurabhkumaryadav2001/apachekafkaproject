using System.Text.Json;
using Confluent.Kafka;
using Microsoft.Extensions.Options;
using Shared.Events;

namespace OrderConsumer.Workers;

public sealed class OrderCreatedConsumer : BackgroundService
{
    private readonly KafkaConsumerOptions _options;
    private readonly ILogger<OrderCreatedConsumer> _logger;

    public OrderCreatedConsumer(
        IOptions<KafkaConsumerOptions> options,
        ILogger<OrderCreatedConsumer> logger)
    {
        _options = options.Value;
        _logger = logger;
    }

    protected override Task ExecuteAsync(CancellationToken stoppingToken)
    {
        return Task.Run(() => Consume(stoppingToken), CancellationToken.None);
    }

    private void Consume(CancellationToken stoppingToken)
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = _options.BootstrapServers,
            GroupId = _options.GroupId,
            ClientId = "order-consumer",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,
            AllowAutoCreateTopics = true
        };

        using var consumer = new ConsumerBuilder<string, string>(config).Build();
        consumer.Subscribe(_options.Topic);

        _logger.LogInformation(
            "Listening to topic {Topic} with consumer group {GroupId}",
            _options.Topic, _options.GroupId);

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    var result = consumer.Consume(stoppingToken);
                    var order = JsonSerializer.Deserialize<OrderCreated>(result.Message.Value);

                    if (order is null)
                    {
                        _logger.LogWarning("Invalid OrderCreated event at {Position}", result.TopicPartitionOffset);
                        consumer.Commit(result);
                        continue;
                    }

                    _logger.LogInformation(
                        "Received OrderCreated: EventId={EventId}, OrderId={OrderId}, Customer={Customer}, Amount={Amount}, Position={Position}",
                        order.EventId, order.OrderId, order.CustomerName, order.Amount, result.TopicPartitionOffset);

                    // Demo processing succeeded; commit only after processing.
                    // Production handlers should also be idempotent.
                    consumer.Commit(result);
                }
                catch (ConsumeException exception)
                {
                    _logger.LogError(exception, "Kafka consume error: {Reason}", exception.Error.Reason);
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            _logger.LogInformation("Kafka consumer is stopping.");
        }
        finally
        {
            consumer.Close();
        }
    }
}
