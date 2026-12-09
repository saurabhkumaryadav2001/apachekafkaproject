namespace Shared.Events;

/// <summary>
/// Integration event published after an order is accepted.
/// </summary>
public sealed record OrderCreated(
    Guid EventId,
    Guid OrderId,
    string CustomerName,
    decimal Amount,
    DateTime CreatedAtUtc);
