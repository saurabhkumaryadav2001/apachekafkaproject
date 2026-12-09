using OrderConsumer.Workers;

var builder = Host.CreateApplicationBuilder(args);

builder.Services.Configure<KafkaConsumerOptions>(builder.Configuration.GetSection("Kafka"));
builder.Services.AddHostedService<OrderCreatedConsumer>();

await builder.Build().RunAsync();
