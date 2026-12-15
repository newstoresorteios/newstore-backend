-- 037_promo_entries_user_link.sql
--
-- Vincula (opcionalmente) cada cliente da grade promocional ao cadastro real
-- em public.users, para o admin escolher o cliente pela busca enquanto digita
-- em vez de redigitar os dados. Entradas sem vinculo continuam validas.
--
-- ON DELETE SET NULL: apagar o usuario nao apaga o lugar na grade.
-- Idempotente.

ALTER TABLE public.promo_draw_entries
  ADD COLUMN IF NOT EXISTS user_id bigint NULL;

DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM pg_constraint WHERE conname = 'promo_draw_entries_user_fk'
  ) THEN
    ALTER TABLE public.promo_draw_entries
      ADD CONSTRAINT promo_draw_entries_user_fk
      FOREIGN KEY (user_id) REFERENCES public.users (id) ON DELETE SET NULL;
  END IF;
END $$;

CREATE INDEX IF NOT EXISTS idx_promo_draw_entries_user
  ON public.promo_draw_entries (user_id)
  WHERE user_id IS NOT NULL;
