-- 039_promo_entry_removals.sql
--
-- Historico de remocao de clientes da grade do sorteio PROMOCIONAL:
-- quem removeu, quando e o motivo (obrigatorio), com um retrato do cliente
-- removido. Sem FKs de proposito: a auditoria sobrevive mesmo que o sorteio
-- promocional ou o usuario sejam apagados. Idempotente.

CREATE TABLE IF NOT EXISTS public.promo_draw_entry_removals (
  id                 bigserial   PRIMARY KEY,
  promo_draw_id      bigint      NOT NULL,
  entry_id           bigint      NULL,
  n                  integer     NOT NULL,
  user_id            integer     NULL,
  customer_name      text        NOT NULL,
  email              text        NULL,
  phone              text        NULL,
  cpf                text        NULL,
  notes              text        NULL,
  reason             text        NOT NULL,
  removed_by_user_id integer     NULL,
  removed_by_name    text        NULL,
  removed_by_email   text        NULL,
  created_at         timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT promo_entry_removals_reason_not_blank CHECK (length(btrim(reason)) > 0)
);

CREATE INDEX IF NOT EXISTS idx_promo_entry_removals_draw
  ON public.promo_draw_entry_removals (promo_draw_id, created_at DESC);
