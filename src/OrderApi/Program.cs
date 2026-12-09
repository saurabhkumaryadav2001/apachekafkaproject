using System.Collections.Concurrent;
using Microsoft.OpenApi.Models;
using Shared.Events;
using OrderApi.Kafka;

var builder = WebApplication.CreateBuilder(args);

builder.Services.Configure<KafkaOptions>(builder.Configuration.GetSection("Kafka"));
builder.Services.AddSingleton<OrderEventProducer>();
builder.Services.AddSingleton<ConcurrentDictionary<Guid, OrderCreated>>();

builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen(options =>
{
    options.SwaggerDoc("v1", new OpenApiInfo
    {
        Title = "Order API",
        Version = "v1",
        Description = "Creates demo orders and publishes OrderCreated events to Apache Kafka."
    });
});

var app = builder.Build();

if (app.Environment.IsDevelopment())
{
    app.UseSwagger();
    app.UseSwaggerUI();
}

app.MapGet("/", () => Results.Ok(new
{
    Service = "Order API",
    Message = "POST /api/orders to create an order and publish an event."
}));

app.MapPost("/api/orders", async (
    CreateOrderRequest request,
    ConcurrentDictionary<Guid, OrderCreated> orders,
    OrderEventProducer producer,
    ILogger<Program> logger,
    CancellationToken cancellationToken) =>
{
    if (string.IsNullOrWhiteSpace(request.CustomerName))
    {
        return Results.ValidationProblem(new Dictionary<string, string[]>
        {
            ["customerName"] = ["Customer name is required."]
        });
    }

    if (request.Amount <= 0)
    {
        return Results.ValidationProblem(new Dictionary<string, string[]>
        {
            ["amount"] = ["Amount must be greater than zero."]
        });
    }

    var order = new OrderCreated(
        EventId: Guid.NewGuid(),
        OrderId: Guid.NewGuid(),
        CustomerName: request.CustomerName.Trim(),
        Amount: request.Amount,
        CreatedAtUtc: DateTime.UtcNow);

    // In-memory persistence keeps this first Kafka example small.
    orders[order.OrderId] = order;

    try
    {
        await producer.PublishAsync(order, cancellationToken);
    }
    catch (Exception exception)
    {
        // A production app should use a SQL transactional outbox instead.
        orders.TryRemove(order.OrderId, out _);
        logger.LogError(exception, "Could not publish OrderCreated event for {OrderId}", order.OrderId);

        return Results.Problem(
            title: "Order event could not be published",
            detail: "Kafka may be unavailable. Start the broker and retry.",
            statusCode: StatusCodes.Status503ServiceUnavailable);
    }

    return Results.Accepted($"/api/orders/{order.OrderId}", new
    {
        order.OrderId,
        order.CustomerName,
        order.Amount,
        order.CreatedAtUtc,
        EventPublished = true
    });
})
.WithName("CreateOrder")
.WithSummary("Create an order and publish an OrderCreated event");

app.MapGet("/api/orders/{orderId:guid}", (
    Guid orderId,
    ConcurrentDictionary<Guid, OrderCreated> orders) =>
{
    return orders.TryGetValue(orderId, out var order)
        ? Results.Ok(order)
        : Results.NotFound();
})
.WithName("GetOrder")
.WithSummary("Get an order from the demo in-memory store");

app.Run();

public sealed record CreateOrderRequest(string CustomerName, decimal Amount);
