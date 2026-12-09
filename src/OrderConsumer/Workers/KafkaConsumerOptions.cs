namespace OrderConsumer.Workers;

public sealed class KafkaConsumerOptions
{
    public string BootstrapServers { get; set; } = "localhost:9092";
    public string Topic { get; set; } = "orders.created";
    public string GroupId { get; set; } = "order-created-workers";
}
