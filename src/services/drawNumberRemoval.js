// Remocao de numero atribuido a um participante (painel admin -> Cadastro de Clientes).
//
// Fluxo (sempre dentro da transacao do chamador):
//   1. valida sorteio ABERTO e usuario
//   2. localiza o pagamento aprovado do usuario que contem o numero
//   3. se o pagamento gerou saldo (CREDIT_PURCHASE no ledger), estorna a fatia
//      do numero no saldo do cliente (debito no coupon_balance_history);
//      cortesia / sem credito -> so libera o numero
//   4. tira o numero do pagamento e da reserva, e o devolve a grade (available)
//   5. registra em draw_number_removals: quem, quando, motivo, valor estornado

export const REMOVAL_EVENT_TYPE = "ADMIN_NUMBER_REMOVAL";
const APPROVED = ["approved", "paid", "pago"];
const COURTESY_PROVIDERS = new Set(["admin_assign_no_coupon", "manual"]);

export class RemovalError extends Error {
  constructor(code, { status = 400, details = null } = {}) {
    super(code);
    this.name = "RemovalError";
    this.code = code;
    this.status = status;
    this.details = details;
  }
}

export const REMOVAL_ERROR_MESSAGES = {
  invalid_user_id: "Cliente inválido.",
  invalid_draw_id: "Informe um sorteio válido.",
  invalid_number: "Número inválido.",
  reason_required: "Informe o motivo da remoção.",
  reason_too_long: "O motivo é muito longo (máx. 500 caracteres).",
  user_not_found: "Cliente não encontrado.",
  draw_not_found: "Sorteio não encontrado.",
  draw_not_open: "Só é possível remover números de um sorteio em andamento.",
  number_not_assigned: "Esse número não está atribuído a este cliente neste sorteio.",
  ambiguous_assignment: "O número aparece em mais de um pagamento deste cliente. Remoção bloqueada para revisão manual.",
  number_row_missing: "O número não existe na grade deste sorteio.",
  insufficient_balance:
    "O cliente não tem saldo suficiente para o estorno (ele já usou o crédito). Ajuste o saldo antes de remover.",
  coupon_expired: "O saldo do cliente está expirado e não pode receber o estorno. Resolva antes de remover.",
  server_error: "Não foi possível remover o número.",
};

const clean = (v) => String(v ?? "").trim();

export function normalizeRemovalInput(body = {}, params = {}) {
  const userId = Number(params.userId);
  if (!Number.isInteger(userId) || userId <= 0) throw new RemovalError("invalid_user_id");
  const drawId = Number(body.draw_id);
  if (!Number.isInteger(drawId) || drawId <= 0) throw new RemovalError("invalid_draw_id");
  const n = Number(body.n);
  if (body.n === undefined || body.n === null || body.n === "" || !Number.isInteger(n) || n < 0) {
    throw new RemovalError("invalid_number");
  }
  const reason = clean(body.reason);
  if (reason.length < 3) throw new RemovalError("reason_required");
  if (reason.length > 500) throw new RemovalError("reason_too_long");
  return { userId, drawId, n, reason };
}

/** Fatia de 1 numero num pagamento com `qty` numeros (o ultimo leva o resto). */
export function shareOf(totalCents, qty) {
  const total = Math.max(0, Math.trunc(Number(totalCents) || 0));
  const q = Math.max(1, Math.trunc(Number(qty) || 1));
  return q === 1 ? total : Math.floor(total / q);
}

export function classifyAssignment({ provider }) {
  const p = clean(provider).toLowerCase();
  if (COURTESY_PROVIDERS.has(p)) return "courtesy";
  if (p === "admin_assign") return "admin_credit";
  return "purchase";
}

const KIND_LABEL = { courtesy: "Cortesia (sem crédito)", admin_credit: "Atribuído pelo admin", purchase: "Compra" };
export const kindLabel = (kind) => KIND_LABEL[kind] || kind;

/** Credito restante (centavos) ainda "em aberto" para o pagamento no ledger. */
async function creditRemaining(client, paymentId) {
  const { rows } = await client.query(
    `SELECT
        COALESCE(SUM(delta_cents) FILTER (WHERE event_type = 'CREDIT_PURCHASE'), 0)::int AS credited,
        COALESCE(SUM(delta_cents) FILTER (WHERE event_type = $2), 0)::int AS reversed,
        COUNT(*) FILTER (WHERE event_type = 'CREDIT_PURCHASE')::int AS credit_rows
       FROM public.coupon_balance_history
      WHERE payment_id = $1`,
    [paymentId, REMOVAL_EVENT_TYPE]
  );
  const r = rows[0] || {};
  return {
    hadCredit: Number(r.credit_rows || 0) > 0,
    remaining: Math.max(0, Number(r.credited || 0) + Number(r.reversed || 0)), // reversed e negativo
  };
}

/** Numeros do cliente no sorteio, com origem e estorno estimado (somente leitura). */
export async function listUserDrawNumbers(client, { userId, drawId }) {
  const draw = await client.query(`SELECT id, status FROM public.draws WHERE id = $1`, [drawId]);
  if (!draw.rows.length) throw new RemovalError("draw_not_found", { status: 404 });

  const pays = await client.query(
    `SELECT id, numbers, amount_cents, provider, created_at
       FROM public.payments
      WHERE draw_id = $1 AND user_id = $2
        AND lower(status) = ANY($3::text[])
        AND COALESCE(array_length(numbers, 1), 0) > 0
      ORDER BY created_at ASC`,
    [drawId, userId, APPROVED]
  );

  const items = [];
  for (const p of pays.rows) {
    const qty = (p.numbers || []).length;
    const credit = await creditRemaining(client, p.id);
    const kind = classifyAssignment({ provider: p.provider, hadCredit: credit.hadCredit });
    const refund = credit.hadCredit ? shareOf(credit.remaining, qty) : 0;
    for (const n of p.numbers) {
      items.push({
        n: Number(n),
        payment_id: p.id,
        provider: p.provider || null,
        kind,
        kind_label: kindLabel(kind),
        refund_cents: refund,
        assigned_at: p.created_at,
      });
    }
  }
  items.sort((a, b) => a.n - b.n);

  const removals = await client.query(
    `SELECT id, n, kind, reason, refund_cents, removed_by_name, removed_by_email, created_at
       FROM public.draw_number_removals
      WHERE draw_id = $1 AND user_id = $2
      ORDER BY created_at DESC
      LIMIT 50`,
    [drawId, userId]
  );

  return {
    draw: { id: Number(draw.rows[0].id), status: draw.rows[0].status },
    numbers: items,
    removals: removals.rows.map((r) => ({ ...r, id: Number(r.id), kind_label: kindLabel(r.kind) })),
  };
}

/**
 * Remove o numero. `client` deve estar dentro de BEGIN/COMMIT (o chamador decide).
 * Lanca RemovalError (a transacao deve ser revertida pelo chamador).
 */
export async function removeAssignedNumber(client, { userId, drawId, n, reason, admin = {} }) {
  const draw = await client.query(`SELECT id, status FROM public.draws WHERE id = $1 FOR UPDATE`, [drawId]);
  if (!draw.rows.length) throw new RemovalError("draw_not_found", { status: 404 });
  if (String(draw.rows[0].status).toLowerCase() !== "open") {
    throw new RemovalError("draw_not_open", { status: 409, details: { status: draw.rows[0].status } });
  }

  const user = await client.query(
    `SELECT id, COALESCE(coupon_value_cents, 0)::int AS balance_cents, coupon_expires_at
       FROM public.users WHERE id = $1 FOR UPDATE`,
    [userId]
  );
  if (!user.rows.length) throw new RemovalError("user_not_found", { status: 404 });
  const balanceBefore = Number(user.rows[0].balance_cents);

  const pays = await client.query(
    `SELECT id, numbers, amount_cents, provider
       FROM public.payments
      WHERE draw_id = $1 AND user_id = $2
        AND lower(status) = ANY($3::text[])
        AND $4::int4 = ANY(numbers)
      ORDER BY created_at ASC
      FOR UPDATE`,
    [drawId, userId, APPROVED, n]
  );
  if (!pays.rows.length) throw new RemovalError("number_not_assigned", { status: 404 });
  if (pays.rows.length > 1) throw new RemovalError("ambiguous_assignment", { status: 409 });

  const pay = pays.rows[0];
  const qty = (pay.numbers || []).length;
  const credit = await creditRemaining(client, pay.id);
  const kind = classifyAssignment({ provider: pay.provider, hadCredit: credit.hadCredit });
  const refund = credit.hadCredit ? shareOf(credit.remaining, qty) : 0;

  // --- estorno no saldo (so se o pagamento gerou credito) ---
  let balanceAfter = balanceBefore;
  let ledgerId = null;
  if (refund > 0) {
    const expiresAt = user.rows[0].coupon_expires_at;
    if (expiresAt && new Date(expiresAt).getTime() < Date.now()) {
      throw new RemovalError("coupon_expired", { status: 409, details: { expires_at: expiresAt } });
    }
    if (refund > balanceBefore) {
      throw new RemovalError("insufficient_balance", {
        status: 409,
        details: { balance_cents: balanceBefore, refund_cents: refund },
      });
    }
    balanceAfter = balanceBefore - refund;
    await client.query(
      `UPDATE public.users SET coupon_value_cents = $2, coupon_updated_at = now() WHERE id = $1`,
      [userId, balanceAfter]
    );
    const meta = JSON.stringify({
      source: "adminUsers.removeNumber",
      reason,
      number: n,
      draw_id: drawId,
      payment_id: pay.id,
      removed_by_user_id: admin.id ?? null,
    });
    const led = await client.query(
      `INSERT INTO public.coupon_balance_history
         (user_id, payment_id, delta_cents, balance_before_cents, balance_after_cents,
          event_type, channel, status, draw_id, meta, event_occurred_at)
       VALUES ($1, $2, $3, $4, $5, $6, 'ADMIN', 'removed', $7, $8::jsonb, now())
       RETURNING id`,
      [userId, pay.id, -refund, balanceBefore, balanceAfter, REMOVAL_EVENT_TYPE, drawId, meta]
    );
    ledgerId = led.rows[0]?.id ?? null;
  }

  // --- tira o numero do pagamento e da reserva ---
  const newAmount = qty <= 1 ? Number(pay.amount_cents || 0) : Number(pay.amount_cents || 0) - shareOf(pay.amount_cents, qty);
  await client.query(
    `UPDATE public.payments
        SET numbers = array_remove(numbers, $2::int4),
            amount_cents = $3,
            status = CASE WHEN cardinality(array_remove(numbers, $2::int4)) = 0 THEN 'cancelled' ELSE status END
      WHERE id = $1`,
    [pay.id, n, newAmount]
  );
  await client.query(
    `UPDATE public.reservations
        SET numbers = array_remove(numbers, $3::int4),
            status = CASE WHEN cardinality(array_remove(numbers, $3::int4)) = 0 THEN 'expired' ELSE status END
      WHERE payment_id = $1 AND draw_id = $2 AND $3::int4 = ANY(numbers)`,
    [pay.id, drawId, n]
  );

  // --- devolve o numero a grade ---
  const freed = await client.query(
    `UPDATE public.numbers
        SET status = 'available', reservation_id = NULL
      WHERE draw_id = $1 AND n = $2
      RETURNING n`,
    [drawId, n]
  );
  if (!freed.rowCount) throw new RemovalError("number_row_missing", { status: 409 });

  // --- historico: quem, quando, motivo ---
  const hist = await client.query(
    `INSERT INTO public.draw_number_removals
       (draw_id, user_id, n, payment_id, payment_provider, kind, reason, refund_cents,
        balance_before_cents, balance_after_cents, ledger_entry_id,
        removed_by_user_id, removed_by_name, removed_by_email)
     VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
     RETURNING id, created_at`,
    [
      drawId, userId, n, pay.id, pay.provider || null, kind, reason, refund,
      balanceBefore, balanceAfter, ledgerId,
      admin.id ?? null, admin.name ?? null, admin.email ?? null,
    ]
  );

  return {
    removal_id: Number(hist.rows[0].id),
    removed_at: hist.rows[0].created_at,
    n,
    draw_id: drawId,
    user_id: userId,
    kind,
    kind_label: kindLabel(kind),
    refund_cents: refund,
    balance_before_cents: balanceBefore,
    balance_after_cents: balanceAfter,
  };
}
