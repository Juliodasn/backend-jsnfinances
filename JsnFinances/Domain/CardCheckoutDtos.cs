using System.Text.Json.Serialization;

namespace JsnFinances.Api.Domain;

public sealed record CreateCardCheckoutRequest(
    [property: JsonPropertyName("plan_code")] string PlanCode,
    [property: JsonPropertyName("payer_email")] string? PayerEmail = null);

public sealed record CardCheckoutDto(
    [property: JsonPropertyName("id")] Guid Id,
    [property: JsonPropertyName("plan_code")] string PlanCode,
    [property: JsonPropertyName("amount")] decimal Amount,
    [property: JsonPropertyName("currency")] string Currency,
    [property: JsonPropertyName("checkout_url")] string? CheckoutUrl,
    [property: JsonPropertyName("payment_status")] string PaymentStatus,
    [property: JsonPropertyName("access_until")] DateTimeOffset? AccessUntil);
