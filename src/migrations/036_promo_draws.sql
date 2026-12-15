-- 036_promo_draws.sql
--
-- Sorteio PROMOCIONAL: grade exclusiva de um grupo de clientes, preenchida
-- manualmente pelo admin (nao ha compra/reserva/pagamento). Fica fora de
-- public.draws / public.numbers de proposito, para nao interferir nas
-- constraints de "um sorteio aberto por tipo", nos limites de sorteios
-- abertos, no ciclo de vida (drawLifecycle) nem nas automacoes de
-- e-mail/push dos sorteios normais.
--
-- Idempotente: pode ser reexecutada sem efeito colateral.

CREATE TABLE IF NOT EXISTS public.promo_draws (
  id           bigserial PRIMARY KEY,
  name         text        NOT NULL,
  prize        text        NULL,
  description  text        NULL,
  number_count integer     NOT NULL DEFAULT 100,
  status       text        NOT NULL DEFAULT 'draft',
  created_at   timestamptz NOT NULL DEFAULT now(),
  updated_at   timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT promo_draws_name_not_blank CHECK (length(btrim(name)) > 0),
  CONSTRAINT promo_draws_number_count_range CHECK (number_count BETWEEN 1 AND 1000),
  CONSTRAINT promo_draws_status_check CHECK (status IN ('draft', 'active', 'closed', 'cancelled'))
);

CREATE INDEX IF NOT EXISTS idx_promo_draws_status
  ON public.promo_draws (status);

CREATE TABLE IF NOT EXISTS public.promo_draw_entries (
  id            bigserial PRIMARY KEY,
  promo_draw_id bigint      NOT NULL REFERENCES public.promo_draws (id) ON DELETE CASCADE,
  n             integer     NOT NULL,
  customer_name text        NOT NULL,
  email         text        NULL,
  phone         text        NULL,
  cpf           text        NULL,
  notes         text        NULL,
  created_at    timestamptz NOT NULL DEFAULT now(),
  updated_at    timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT promo_draw_entries_n_nonneg CHECK (n >= 0),
  CONSTRAINT promo_draw_entries_name_not_blank CHECK (length(btrim(customer_name)) > 0),
  CONSTRAINT promo_draw_entries_cpf_format CHECK (cpf IS NULL OR cpf ~ '^[0-9]{11}$'),
  CONSTRAINT uq_promo_draw_entries_number UNIQUE (promo_draw_id, n)
);

CREATE INDEX IF NOT EXISTS idx_promo_draw_entries_draw
  ON public.promo_draw_entries (promo_draw_id);
