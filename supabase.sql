-- Goldinho MCP v1.2.0 — fila persistente no Supabase.
-- Rode no SQL Editor do seu projeto Supabase (uma vez).
-- Depois, no Render (serviço goldinho-mcp → Environment), defina:
--   SUPABASE_URL          = https://<seu-projeto>.supabase.co
--   SUPABASE_SERVICE_KEY  = chave service_role (Settings → API)
-- e salve (o serviço reinicia e passa a usar o Supabase).

create table if not exists public.goldinho_requests (
    id             text primary key,
    tipo           text not null,
    descricao      text not null default '',
    formato        text not null default '',
    referencia_url text not null default '',
    params         jsonb not null default '{}'::jsonb,
    hash           text not null default '',
    status         text not null default 'pendente',
    motivo         text,
    tentativas     integer not null default 0,
    mime           text,
    storage_path   text,
    created_at     double precision not null,
    updated_at     double precision,
    completed_at   double precision,
    expires_at     double precision
);

create index if not exists goldinho_requests_hash_idx   on public.goldinho_requests (hash);
create index if not exists goldinho_requests_status_idx on public.goldinho_requests (status, created_at);

create table if not exists public.goldinho_clients (
    client_id     text primary key,
    client_secret text not null,
    redirect_uris jsonb not null default '[]'::jsonb
);

-- Bucket privado para os arquivos gerados (imagens, vídeos, áudios).
insert into storage.buckets (id, name, public)
values ('goldinho-mcp', 'goldinho-mcp', false)
on conflict (id) do nothing;

-- O servidor acessa tudo com a service_role key (que ignora RLS),
-- então não é preciso criar policies.
