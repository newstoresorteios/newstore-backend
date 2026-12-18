-- 038_draw_number_removals.sql
--
-- Historico de remocao de numeros atribuidos a participantes
-- (Cadastro de Clientes -> "Remover numero"). Registra quem removeu, quando,
-- o motivo (obrigatorio) e o estorno no saldo, quando houve.
--
-- Sem FK em users/draws/payments de proposito: o registro de auditoria deve
-- sobreviver mesmo que o usuario, o sorteio ou o pagamento sejam apagados.
-- Idempotente.

CREATE TABLE IF NOT EXISTS public.draw_number_removals (
  id                   bigserial   PRIMARY KEY,
  draw_id              integer     NOT NULL,
  user_id              integer     NOT NULL,
  n                    integer     NOT NULL,
  payment_id           text        NULL,
  payment_provider     text        NULL,
  kind                 text        NOT NULL,
  reason               text        NOT NULL,
  refund_cents         integer     NOT NULL DEFAULT 0,
  balance_before_cents integer     NULL,
  balance_after_cents  integer     NULL,
  ledger_entry_id      uuid        NULL,
  removed_by_user_id   integer     NULL,
  removed_by_name      text        NULL,
  removed_by_email     text        NULL,
  created_at           timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT draw_number_removals_reason_not_blank CHECK (length(btrim(reason)) > 0),
  CONSTRAINT draw_number_removals_refund_nonneg CHECK (refund_cents >= 0),
  CONSTRAINT draw_number_removals_kind_check CHECK (kind IN ('courtesy', 'admin_credit', 'purchase'))
);

CREATE INDEX IF NOT EXISTS idx_draw_number_removals_draw_user
  ON public.draw_number_removals (draw_id, user_id);

CREATE INDEX IF NOT EXISTS idx_draw_number_removals_user_created
  ON public.draw_number_removals (user_id, created_at DESC);
