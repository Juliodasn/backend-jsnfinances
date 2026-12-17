# JsnFinances.Api

Backend ASP.NET Core para o JSN Finances, conectado ao Supabase PostgreSQL.

## Arquitetura definitiva

- Supabase Auth fica no frontend somente para login, cadastro e recuperação de senha.
- O frontend envia `Authorization: Bearer <access_token>` para a API .NET.
- O backend valida o JWT do Supabase usando `Supabase:JwtSecret`.
- O backend extrai o usuário pela claim `sub` e usa esse UUID em todas as consultas.
- O frontend não acessa tabelas do Supabase diretamente.

## O que fica no backend

- CRUD de entradas e saídas.
- CRUD de categorias com normalização de tipo.
- Renomear categoria atualizando entradas/saídas automaticamente.
- CRUD de metas.
- Regra de guardar valor na meta sem ultrapassar o valor objetivo.
- Parcelamento de despesas.
- Orçamento mensal por categoria.
- Contas/carteiras e transferências.
- Perfil e preferências do usuário.
- Filtro global persistido.
- Resumo de relatórios.
- Insights simples por regra de negócio.
- Paginação real de tabelas grandes.

## Como configurar

1. No Supabase, copie a connection string PostgreSQL.
2. Configure `ConnectionStrings__SupabasePostgres` por variável de ambiente ou .NET User Secrets.
3. No Supabase, copie o JWT Secret em `Project Settings > API > JWT Settings`.
4. Configure `Supabase__JwtSecret` por variável de ambiente ou .NET User Secrets.
5. Execute no Supabase o script:
   `Frontend/src/database/supabase-arquitetura-definitiva.sql`.
6. Em produção, mantenha `Schema__InitializeOnStartup=false` para a API não bloquear o primeiro acesso enquanto verifica o banco.
7. Rode a API:

```bash
dotnet restore
dotnet run --project CODEX/back/JsnFinances/JsnFinances/JsnFinances.API.csproj
```

## Segurança

A API não usa mais id de usuário enviado manualmente pelo frontend.
O usuário é identificado exclusivamente pelo JWT assinado do Supabase.

## Portal Admin Seguro

Foi adicionado um portal interno em `/admin`, protegido no backend por `/api/admin/*`.

Configuração:

```json
"Admin": {
  "AllowedEmails": [
    "juleo745@gmail.com"
  ],
  "RequireVerifiedEmail": true
}
```

Script obrigatório no Supabase:

```txt
CODEX/front/src/database/supabase-admin-portal.sql
```

Os endpoints admin retornam `403 Forbidden` para qualquer conta fora da lista permitida, mesmo que a pessoa tente acessar a rota pelo DevTools ou chamar a API manualmente.


## Render / produção

Use variáveis de ambiente para todos os segredos. Não grave senha do banco, JWT Secret ou Access Token do Mercado Pago nos arquivos `appsettings*.json`.

Variáveis principais:

```text
ConnectionStrings__SupabasePostgres
Supabase__JwtSecret
Billing__MercadoPago__AccessToken
Billing__MercadoPago__WebhookSecret
Billing__MercadoPago__RequireWebhookSignature
Schema__InitializeOnStartup=false
ASPNETCORE_ENVIRONMENT=Production
```

Configure `/api/health` como Health Check Path do serviço.

## Assinatura com cartão de crédito (Checkout Pro)

A tela `/assinatura` oferece PIX e cartão de crédito. O cartão é preenchido na página
do Mercado Pago, em uma compra avulsa à vista, sem renovação automática. Os valores
são consultados em `billing_plans` pelo backend. Mensal libera 30 dias e anual, 365.

Antes de publicar, execute no SQL Editor do Supabase o arquivo
[`Data/Sql/billing-card-checkouts.sql`](Data/Sql/billing-card-checkouts.sql).
Ele depende das tabelas de billing já existentes. Em ambientes com
`Schema__InitializeOnStartup=true`, a mesma migração é carregada do assembly e
executada na inicialização. Em produção, mantenha a inicialização desabilitada e
aplique o SQL explicitamente antes de subir a nova versão.

Configure no serviço do backend, sem gravar credenciais no repositório:

```text
Billing__MercadoPago__AccessToken=<access token da aplicação Mercado Pago>
Billing__CheckoutReturnUrl=https://www.jsnfinances.com.br/assinatura/retorno
Billing__MercadoPago__NotificationUrl=https://<domínio público da API>/api/billing/webhook/mercadopago
Billing__MercadoPago__WebhookSecret=<assinatura secreta configurada no painel Mercado Pago>
Billing__MercadoPago__RequireWebhookSignature=true
Billing__MercadoPago__UseSandbox=false
```

Ative notificações de **pagamentos** no painel do Mercado Pago. A URL de retorno
precisa ser HTTPS pública, servir o Angular também em acesso direto à rota e manter
os parâmetros de consulta. Para homologação, use contas e credenciais de teste
compatíveis e `UseSandbox=true`; o backend escolherá `sandbox_init_point`. Este
fluxo não exige Public Key nem MercadoPago.js no frontend.

Endpoints autenticados pelo JWT do usuário:

- `POST /api/billing/card`: recebe `plan_code` (`mensal` ou `anual`) e `payer_email`
  opcional; retorna `id`, `checkout_url`, valor, moeda e status.
- `GET /api/billing/card/{id}`: verifica que o checkout pertence ao usuário e
  consulta o pagamento no Mercado Pago. Permite recuperar a confirmação mesmo
  quando a notificação ainda não chegou.

O retorno do provedor inclui `card_checkout_id`. A tela usa esse identificador para
consultar o backend; `status=approved` na URL jamais libera acesso. O backend
confere referência, valor, moeda e tipo de pagamento. Apenas `approved` concede
acesso; um cartão apenas autorizado ou em análise permanece pendente. A concessão,
o registro em `payments` e a atualização do checkout são transacionais. Notificações
repetidas ou consultas simultâneas não concedem o mesmo período novamente. A
confirmação invalida o cache de acesso do usuário.

Referências oficiais: [criar preferência](https://www.mercadopago.com.br/developers/pt/reference/online-payments/checkout-pro-preferences/create-preference/post),
[URLs de retorno](https://www.mercadopago.com.br/developers/en/docs/checkout-pro-preferences/configure-back-urls)
e [consulta de pagamentos](https://www.mercadopago.com.br/developers/pt/reference/online-payments/checkout-pro-preferences/search-payments/get).
