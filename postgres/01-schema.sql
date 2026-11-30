-- Chat schema. Run once by the postgres image entrypoint, when the data directory is first initialised.
create table if not exists chat_message (
    id         bigserial primary key,
    author     text        not null,
    text       text        not null,
    via_node   text        not null,
    created_at timestamptz not null default now()
);
