-- Execute no Supabase antes de publicar o backend quando Schema__InitializeOnStartup=false.
begin;

create table if not exists public.billing_card_checkouts (
    id uuid primary key,
    user_id uuid not null references auth.users(id) on delete cascade,
    plan_code text not null references public.billing_plans(code),
    amount numeric(12,2) not null check (amount > 0),
    currency text not null default 'BRL',
    preference_id text unique,
    checkout_url text,
    payment_id text unique,
    payment_status text not null default 'pending',
    paid_at timestamptz,
    access_until timestamptz,
    raw_payload jsonb not null default '{}'::jsonb,
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now()
);

create index if not exists ix_billing_card_checkouts_user
    on public.billing_card_checkouts (user_id, created_at desc);

-- Escritas apenas pelo backend. Não criar policies de escrita para anon/authenticated.
alter table public.billing_card_checkouts enable row level security;

commit;
