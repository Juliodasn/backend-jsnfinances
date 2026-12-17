using JsnFinances.Api.Billing;
using JsnFinances.Api.Domain;
using Npgsql;
using NpgsqlTypes;

namespace JsnFinances.Api.Data;

public sealed partial class JsnFinancesDb
{
    private static async Task EnsureCardBillingSchemaAsync(NpgsqlConnection connection)
    {
        using var stream = typeof(JsnFinancesDb).Assembly.GetManifestResourceStream("BillingCardSchema")
            ?? throw new InvalidOperationException("Migração de pagamento com cartão não encontrada.");
        using var reader = new StreamReader(stream);
        await using var command = connection.CreateCommand();
        command.CommandTimeout = 90;
        command.CommandText = await reader.ReadToEndAsync();
        await command.ExecuteNonQueryAsync();
    }

    public async Task CreateCardCheckoutAsync(Guid id, Guid userId, BillingPlanDto plan)
    {
        await using var connection = await _dataSource.OpenConnectionAsync();
        await using var command = connection.CreateCommand();
        command.CommandText = """
            insert into public.billing_card_checkouts (id, user_id, plan_code, amount, currency)
            values (@id, @userId, @planCode, @amount, @currency)
            """;
        Add(command, "id", id);
        Add(command, "userId", userId);
        Add(command, "planCode", plan.Code);
        Add(command, "amount", plan.Valor);
        Add(command, "currency", plan.Moeda);
        await command.ExecuteNonQueryAsync();
    }

    public async Task SaveCardPreferenceAsync(Guid id, Guid userId, MercadoPagoCardPreference preference)
    {
        await using var connection = await _dataSource.OpenConnectionAsync();
        await using var command = connection.CreateCommand();
        command.CommandText = """
            update public.billing_card_checkouts
            set preference_id = @preferenceId, checkout_url = @url, updated_at = now()
            where id = @id and user_id = @userId
            """;
        Add(command, "id", id);
        Add(command, "userId", userId);
        Add(command, "preferenceId", preference.Id);
        Add(command, "url", preference.CheckoutUrl);
        await command.ExecuteNonQueryAsync();
    }

    public async Task<CardCheckoutDto?> GetCardCheckoutAsync(Guid userId, Guid id)
    {
        await using var connection = await _dataSource.OpenConnectionAsync();
        await using var command = connection.CreateCommand();
        command.CommandText = """
            select id, plan_code, amount, currency, checkout_url, payment_status, access_until
            from public.billing_card_checkouts where id = @id and user_id = @userId
            """;
        Add(command, "id", id);
        Add(command, "userId", userId);
        await using var reader = await command.ExecuteReaderAsync();
        return await reader.ReadAsync()
            ? new CardCheckoutDto(reader.GetGuid(0), reader.GetString(1), reader.GetDecimal(2), reader.GetString(3),
                reader.IsDBNull(4) ? null : reader.GetString(4), reader.GetString(5),
                reader.IsDBNull(6) ? null : reader.GetFieldValue<DateTimeOffset>(6))
            : null;
    }

    // Retorna o usuário para invalidar o cache. A referência vem da consulta autenticada ao provedor.
    public async Task<Guid?> ApplyCardPaymentAsync(MercadoPagoPaymentResult payment)
    {
        const string prefix = "card:";
        if (payment.ExternalReference?.StartsWith(prefix, StringComparison.Ordinal) != true
            || !Guid.TryParse(payment.ExternalReference[prefix.Length..], out var checkoutId)) return null;

        await using var connection = await _dataSource.OpenConnectionAsync();
        await using var transaction = await connection.BeginTransactionAsync();
        Guid userId;
        string planCode;
        decimal amount;
        string currency;
        bool alreadyApplied;
        await using (var lookup = connection.CreateCommand())
        {
            lookup.Transaction = transaction;
            lookup.CommandText = """
                select user_id, plan_code, amount, currency, access_until
                from public.billing_card_checkouts where id = @id for update
                """;
            Add(lookup, "id", checkoutId);
            await using var reader = await lookup.ExecuteReaderAsync();
            if (!await reader.ReadAsync()) return null;
            userId = reader.GetGuid(0);
            planCode = reader.GetString(1);
            amount = reader.GetDecimal(2);
            currency = reader.GetString(3);
            alreadyApplied = !reader.IsDBNull(4);
        }

        if (payment.Amount != amount || !string.Equals(payment.Currency, currency, StringComparison.OrdinalIgnoreCase)
            || payment.PaymentType != "credit_card")
            throw new InvalidOperationException("O pagamento recebido não corresponde ao valor, moeda ou cartão do checkout.");

        // Webhook e consulta da tela podem chegar ao mesmo tempo. O lock e a transação
        // garantem que esta compra conceda o período uma única vez.
        if (alreadyApplied)
        {
            await transaction.CommitAsync();
            return userId;
        }

        var approved = payment.Status == "approved";
        DateTimeOffset? accessUntil = null;
        var paidAt = payment.PaidAt ?? DateTimeOffset.UtcNow;
        if (approved)
        {
            await using var grant = connection.CreateCommand();
            grant.Transaction = transaction;
            grant.CommandText = """
                insert into public.user_subscriptions
                    (id_usuario, status, plan_code, provider, current_period_end, last_synced_at, provider_raw_payload)
                values (@userId, 'active', @planCode, 'mercadopago',
                    @paidAt + (@days * interval '1 day'), now(), cast(@raw as jsonb))
                on conflict (id_usuario) do update set
                    status = 'active', plan_code = excluded.plan_code, provider = 'mercadopago',
                    current_period_end = greatest(coalesce(public.user_subscriptions.current_period_end, @paidAt), @paidAt)
                        + (@days * interval '1 day'),
                    last_synced_at = now(), atualizado_em = now(), provider_raw_payload = excluded.provider_raw_payload
                returning current_period_end
                """;
            Add(grant, "userId", userId);
            Add(grant, "planCode", planCode);
            Add(grant, "paidAt", paidAt, NpgsqlDbType.TimestampTz);
            Add(grant, "days", planCode == "anual" ? 365 : 30);
            Add(grant, "raw", payment.RawPayload);
            var end = (DateTime)(await grant.ExecuteScalarAsync()
                ?? throw new InvalidOperationException("Não foi possível calcular a validade da assinatura."));
            accessUntil = new DateTimeOffset(DateTime.SpecifyKind(end, DateTimeKind.Utc));

            await using var record = connection.CreateCommand();
            record.Transaction = transaction;
            record.CommandText = """
                insert into public.payments
                    (id_usuario, provider, provider_payment_id, status, amount, currency, paid_at, raw_payload)
                values (@userId, 'mercadopago', @paymentId, 'approved', @amount, @currency, @paidAt, cast(@raw as jsonb))
                """;
            Add(record, "userId", userId);
            Add(record, "paymentId", payment.Id);
            Add(record, "amount", amount);
            Add(record, "currency", currency);
            Add(record, "paidAt", paidAt, NpgsqlDbType.TimestampTz);
            Add(record, "raw", payment.RawPayload);
            await record.ExecuteNonQueryAsync();
        }

        await using var update = connection.CreateCommand();
        update.Transaction = transaction;
        update.CommandText = """
            update public.billing_card_checkouts
            set payment_id = @paymentId, payment_status = @status, paid_at = @paidAt,
                access_until = @accessUntil, raw_payload = cast(@raw as jsonb), updated_at = now()
            where id = @id
            """;
        Add(update, "id", checkoutId);
        Add(update, "paymentId", payment.Id);
        Add(update, "status", payment.Status ?? "pending");
        Add(update, "paidAt", approved ? paidAt : null, NpgsqlDbType.TimestampTz);
        Add(update, "accessUntil", accessUntil, NpgsqlDbType.TimestampTz);
        Add(update, "raw", payment.RawPayload);
        await update.ExecuteNonQueryAsync();
        await transaction.CommitAsync();
        return userId;
    }
}
