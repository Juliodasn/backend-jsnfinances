using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using JsnFinances.Api.Domain;

namespace JsnFinances.Api.Billing;

public sealed class MercadoPagoClient
{
    private readonly HttpClient _httpClient;
    private readonly IConfiguration _configuration;

    public MercadoPagoClient(HttpClient httpClient, IConfiguration configuration)
    {
        _httpClient = httpClient;
        _configuration = configuration;
    }

    public async Task<MercadoPagoCreatePixPaymentResult> CreatePixPaymentAsync(
        BillingPlanDto plan,
        Guid userId,
        Guid internalChargeId,
        string payerEmail)
    {
        EnsureConfigured();

        var notificationUrl = _configuration["Billing:MercadoPago:NotificationUrl"];
        var expirationMinutes = int.TryParse(_configuration["Billing:PixExpirationMinutes"], out var configuredMinutes)
            ? Math.Clamp(configuredMinutes, 10, 1440)
            : 60;
        var expiresAt = DateTimeOffset.UtcNow.AddMinutes(expirationMinutes);

        var payload = new Dictionary<string, object?>
        {
            ["transaction_amount"] = plan.Valor,
            ["description"] = $"JSN Finances - {plan.Nome}",
            ["payment_method_id"] = "pix",
            ["external_reference"] = internalChargeId.ToString(),
            ["date_of_expiration"] = expiresAt.ToString("yyyy-MM-dd'T'HH:mm:ss.fffK"),
            ["payer"] = new { email = payerEmail },
            ["metadata"] = new Dictionary<string, object?>
            {
                ["user_id"] = userId.ToString(),
                ["plan_code"] = plan.Code,
                ["internal_charge_id"] = internalChargeId.ToString()
            }
        };

        if (!string.IsNullOrWhiteSpace(notificationUrl))
        {
            payload["notification_url"] = notificationUrl;
        }

        using var request = new HttpRequestMessage(HttpMethod.Post, "v1/payments")
        {
            Content = new StringContent(JsonSerializer.Serialize(payload), Encoding.UTF8, "application/json")
        };
        request.Headers.TryAddWithoutValidation("X-Idempotency-Key", internalChargeId.ToString());
        AddAuthorization(request);

        using var response = await _httpClient.SendAsync(request);
        var json = await response.Content.ReadAsStringAsync();

        if (!response.IsSuccessStatusCode)
        {
            throw new InvalidOperationException($"Mercado Pago retornou erro ao criar PIX: {(int)response.StatusCode} - {json}");
        }

        using var document = JsonDocument.Parse(json);
        var root = document.RootElement;
        var id = GetString(root, "id");
        var status = NormalizePaymentStatus(GetString(root, "status"));
        var externalReference = GetString(root, "external_reference") ?? internalChargeId.ToString();
        var dateOfExpiration = GetDateTimeOffset(root, "date_of_expiration") ?? expiresAt;
        var paidAt = GetDateTimeOffset(root, "date_approved");
        var transactionData = root.TryGetProperty("point_of_interaction", out var poi)
            && poi.TryGetProperty("transaction_data", out var data)
                ? data
                : default;
        var qrCode = transactionData.ValueKind == JsonValueKind.Object ? GetString(transactionData, "qr_code") : null;
        var qrCodeBase64 = transactionData.ValueKind == JsonValueKind.Object ? GetString(transactionData, "qr_code_base64") : null;
        var ticketUrl = transactionData.ValueKind == JsonValueKind.Object ? GetString(transactionData, "ticket_url") : null;

        if (string.IsNullOrWhiteSpace(id))
        {
            throw new InvalidOperationException("Mercado Pago não retornou o id da cobrança PIX.");
        }

        return new MercadoPagoCreatePixPaymentResult(
            id,
            status,
            externalReference,
            qrCode,
            qrCodeBase64,
            ticketUrl,
            dateOfExpiration,
            paidAt,
            json);
    }

    public async Task<MercadoPagoCardPreference> CreateCardPreferenceAsync(
        BillingPlanDto plan, Guid userId, Guid checkoutId, string payerEmail)
    {
        EnsureConfigured();
        if (!Uri.TryCreate(_configuration["Billing:CheckoutReturnUrl"], UriKind.Absolute, out var returnUri)
            || returnUri.Scheme != Uri.UriSchemeHttps || returnUri.IsLoopback)
        {
            throw new InvalidOperationException("Configure Billing:CheckoutReturnUrl com a URL HTTPS pública de /assinatura/retorno.");
        }

        var returnUrl = new UriBuilder(returnUri) { Fragment = string.Empty };
        returnUrl.Query = string.IsNullOrEmpty(returnUri.Query)
            ? $"card_checkout_id={checkoutId}"
            : $"{returnUri.Query.TrimStart('?')}&card_checkout_id={checkoutId}";
        var payload = new Dictionary<string, object?>
        {
            ["items"] = new[] { new { id = plan.Code, title = $"JSN Finances - {plan.Nome}",
                quantity = 1, currency_id = plan.Moeda, unit_price = plan.Valor } },
            ["payer"] = new { email = payerEmail },
            ["external_reference"] = $"card:{checkoutId}",
            ["metadata"] = new { user_id = userId.ToString(), plan_code = plan.Code },
            ["back_urls"] = new { success = returnUrl.Uri.AbsoluteUri, pending = returnUrl.Uri.AbsoluteUri,
                failure = returnUrl.Uri.AbsoluteUri },
            ["auto_return"] = "approved",
            ["payment_methods"] = new
            {
                excluded_payment_types = new[] { "ticket", "bank_transfer", "atm", "debit_card", "prepaid_card", "account_money" }
                    .Select(id => new { id }).ToArray(),
                installments = 1
            }
        };
        var notificationUrl = _configuration["Billing:MercadoPago:NotificationUrl"];
        if (!string.IsNullOrWhiteSpace(notificationUrl)) payload["notification_url"] = notificationUrl;

        using var request = new HttpRequestMessage(HttpMethod.Post, "checkout/preferences")
        {
            Content = new StringContent(JsonSerializer.Serialize(payload), Encoding.UTF8, "application/json")
        };
        AddAuthorization(request);
        using var response = await _httpClient.SendAsync(request);
        var json = await response.Content.ReadAsStringAsync();
        if (!response.IsSuccessStatusCode)
        {
            // O payload do provedor pode conter dados pessoais. Não o devolvemos ao navegador.
            throw new InvalidOperationException($"Não foi possível abrir o pagamento com cartão no Mercado Pago (HTTP {(int)response.StatusCode}). Verifique as credenciais e a configuração do checkout.");
        }

        using var document = JsonDocument.Parse(json);
        var root = document.RootElement;
        var sandbox = _configuration.GetValue<bool>("Billing:MercadoPago:UseSandbox");
        var checkoutUrl = GetString(root, sandbox ? "sandbox_init_point" : "init_point");
        var id = GetString(root, "id");
        if (string.IsNullOrWhiteSpace(id) || !Uri.TryCreate(checkoutUrl, UriKind.Absolute, out var checkoutUri)
            || checkoutUri.Scheme != Uri.UriSchemeHttps)
        {
            throw new InvalidOperationException("O Mercado Pago não retornou um link válido para o pagamento com cartão.");
        }
        return new MercadoPagoCardPreference(id, checkoutUri.AbsoluteUri);
    }

    public async Task<MercadoPagoPaymentResult?> FindCardPaymentAsync(Guid checkoutId)
    {
        EnsureConfigured();
        using var request = new HttpRequestMessage(HttpMethod.Get,
            $"v1/payments/search?external_reference={Uri.EscapeDataString($"card:{checkoutId}")}&sort=date_created&criteria=desc&limit=50");
        AddAuthorization(request);
        using var response = await _httpClient.SendAsync(request);
        if (!response.IsSuccessStatusCode)
            throw new InvalidOperationException("Não foi possível consultar o pagamento com cartão no Mercado Pago. Tente atualizar o status novamente.");

        using var document = JsonDocument.Parse(await response.Content.ReadAsStringAsync());
        var payments = document.RootElement.GetProperty("results").EnumerateArray()
            .Where(item => GetString(item, "external_reference") == $"card:{checkoutId}")
            .Select(ReadPayment).ToList();
        return payments.FirstOrDefault(payment => payment.Status == "approved") ?? payments.FirstOrDefault();
    }

    public async Task<MercadoPagoPaymentResult> GetPaymentAsync(string providerPaymentId)
    {
        EnsureConfigured();

        using var request = new HttpRequestMessage(HttpMethod.Get, $"v1/payments/{Uri.EscapeDataString(providerPaymentId)}");
        AddAuthorization(request);

        using var response = await _httpClient.SendAsync(request);
        var json = await response.Content.ReadAsStringAsync();

        if (!response.IsSuccessStatusCode)
        {
            throw new InvalidOperationException($"Mercado Pago retornou erro ao consultar pagamento: {(int)response.StatusCode} - {json}");
        }

        using var document = JsonDocument.Parse(json);
        return ReadPayment(document.RootElement);
    }

    private static MercadoPagoPaymentResult ReadPayment(JsonElement root)
    {
        var id = GetString(root, "id") ?? throw new InvalidOperationException("Pagamento sem identificador no Mercado Pago.");
        var status = NormalizePaymentStatus(GetString(root, "status"));
        var externalReference = GetString(root, "external_reference");
        var amount = GetDecimal(root, "transaction_amount") ?? GetDecimal(root, "total_paid_amount");
        var currency = GetString(root, "currency_id");
        var paidAt = GetDateTimeOffset(root, "date_approved") ?? GetDateTimeOffset(root, "date_created");

        return new MercadoPagoPaymentResult(
            id,
            status,
            externalReference,
            amount,
            currency,
            paidAt,
            root.GetRawText(),
            GetString(root, "payment_type_id"));
    }

    private void AddAuthorization(HttpRequestMessage request)
    {
        var token = _configuration["Billing:MercadoPago:AccessToken"];
        request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);
    }

    private void EnsureConfigured()
    {
        var token = _configuration["Billing:MercadoPago:AccessToken"];
        if (string.IsNullOrWhiteSpace(token) || token.Contains("SEU_ACCESS_TOKEN", StringComparison.OrdinalIgnoreCase))
        {
            throw new InvalidOperationException("Configure Billing:MercadoPago:AccessToken com seu Access Token do Mercado Pago.");
        }
    }

    private static string? GetString(JsonElement root, string propertyName)
        => root.ValueKind == JsonValueKind.Object && root.TryGetProperty(propertyName, out var property) && property.ValueKind != JsonValueKind.Null
            ? property.ToString()
            : null;

    private static decimal? GetDecimal(JsonElement root, string propertyName)
    {
        if (!root.TryGetProperty(propertyName, out var property) || property.ValueKind == JsonValueKind.Null) return null;
        if (property.ValueKind == JsonValueKind.Number && property.TryGetDecimal(out var value)) return value;
        return decimal.TryParse(property.ToString(), System.Globalization.NumberStyles.Number, System.Globalization.CultureInfo.InvariantCulture, out var parsed)
            ? parsed
            : null;
    }

    private static DateTimeOffset? GetDateTimeOffset(JsonElement root, string propertyName)
    {
        if (!root.TryGetProperty(propertyName, out var property) || property.ValueKind == JsonValueKind.Null) return null;
        return DateTimeOffset.TryParse(property.ToString(), out var value) ? value : null;
    }

    private static string NormalizePaymentStatus(string? status)
    {
        var normalized = (status ?? string.Empty).Trim().ToLowerInvariant();
        return normalized switch
        {
            "approved" => "approved",
            "pending" or "pending_payment" or "in_process" or "authorized" => "pending",
            "cancelled" or "canceled" or "cancel" => "canceled",
            "rejected" => "rejected",
            "expired" => "expired",
            _ => string.IsNullOrWhiteSpace(normalized) ? "pending" : normalized
        };
    }
}

public sealed record MercadoPagoCreatePixPaymentResult(
    string Id,
    string Status,
    string ExternalReference,
    string? QrCode,
    string? QrCodeBase64,
    string? TicketUrl,
    DateTimeOffset? ExpiresAt,
    DateTimeOffset? PaidAt,
    string RawPayload);

public sealed record MercadoPagoPaymentResult(
    string Id,
    string? Status,
    string? ExternalReference,
    decimal? Amount,
    string? Currency,
    DateTimeOffset? PaidAt,
    string RawPayload,
    string? PaymentType = null);

public sealed record MercadoPagoCardPreference(string Id, string CheckoutUrl);
