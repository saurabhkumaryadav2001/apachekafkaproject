using System.Text.Json;
using Confluent.Kafka;
using Microsoft.Extensions.Options;
using Shared.Events;

namespace OrderApi.Kafka;

public sealed class OrderEventProducer : IDisposable
{
    private readonly IProducer<string, string> _producer;
    private readonly string _topic;
    private readonly ILogger<OrderEventProducer> _logger;

    public OrderEventProducer(
        IOptions<KafkaOptions> options,
        ILogger<OrderEventProducer> logger)
    {
        _logger = logger;
        _topic = options.Value.Topic;

        var config = new ProducerConfig
        {
            BootstrapServers = options.Value.BootstrapServers,
            ClientId = "order-api",
            Acks = Acks.All,
            EnableIdempotence = true,
            MessageTimeoutMs = 10000
        };

        _producer = new ProducerBuilder<string, string>(config).Build();
    }

    public async Task PublishAsync(OrderCreated order, CancellationToken cancellationToken)
    {
        var payload = JsonSerializer.Serialize(order);
        var message = new Message<string, string>
        {
            Key = order.OrderId.ToString(),
            Value = payload
        };

        var result = await _producer.ProduceAsync(_topic, message, cancellationToken);

        _logger.LogInformation(
            "Published event {EventId} for order {OrderId} to {Topic}, partition {Partition}, offset {Offset}",
            order.EventId, order.OrderId, result.Topic, result.Partition.Value, result.Offset.Value);
    }

    public void Dispose()
    {
        _producer.Flush(TimeSpan.FromSeconds(5));
        _producer.Dispose();
    }
}
