import test from "node:test";
import assert from "node:assert/strict";

const {
  RemovalError,
  normalizeRemovalInput,
  shareOf,
  classifyAssignment,
  removeAssignedNumber,
  listUserDrawNumbers,
} = await import("../src/services/drawNumberRemoval.js");

/** Cliente fake: interpreta por trecho de SQL e guarda as escritas. */
function fakeClient({
  drawStatus = "open",
  balance = 5000,
  expiresAt = null,
  payment = { id: "adminassign:157:540:1", numbers: [88, 91], amount_cents: 11000, provider: "admin_assign_no_coupon" },
  credited = 0, // total creditado no ledger para o pagamento
  reversed = 0, // soma (negativa) de estornos anteriores
  numberRowExists = true,
} = {}) {
  const writes = [];
  const state = { balance };
  return {
    writes,
    state,
    async query(sql, params = []) {
      const s = sql.replace(/\s+/g, " ").trim();
      if (s.startsWith("SELECT id, status FROM public.draws")) {
        return { rows: drawStatus === null ? [] : [{ id: params[0], status: drawStatus }] };
      }
      if (s.includes("FROM public.users WHERE id = $1 FOR UPDATE")) {
        return { rows: [{ id: params[0], balance_cents: state.balance, coupon_expires_at: expiresAt }] };
      }
      if (s.includes("FROM public.payments") && s.includes("FOR UPDATE")) {
        const has = payment && payment.numbers.includes(params[3]);
        return { rows: has ? [payment] : [] };
      }
      if (s.includes("FROM public.coupon_balance_history") && s.includes("credit_rows")) {
        return { rows: [{ credited, reversed, credit_rows: credited > 0 ? 1 : 0 }] };
      }
      if (s.startsWith("UPDATE public.users SET coupon_value_cents")) {
        state.balance = params[1];
        writes.push(["users", params]);
        return { rows: [] };
      }
      if (s.startsWith("INSERT INTO public.coupon_balance_history")) {
        writes.push(["ledger", params]);
        return { rows: [{ id: "led-1" }] };
      }
      if (s.startsWith("UPDATE public.payments")) {
        writes.push(["payments", params]);
        return { rows: [] };
      }
      if (s.startsWith("UPDATE public.reservations")) {
        writes.push(["reservations", params]);
        return { rows: [] };
      }
      if (s.startsWith("UPDATE public.numbers")) {
        writes.push(["numbers", params]);
        return { rowCount: numberRowExists ? 1 : 0, rows: numberRowExists ? [{ n: params[1] }] : [] };
      }
      if (s.startsWith("INSERT INTO public.draw_number_removals")) {
        writes.push(["removal", params]);
        return { rows: [{ id: 1, created_at: "2026-12-18T13:00:00Z" }] };
      }
      throw new Error(`sql inesperado: ${s}`);
    },
  };
}

const ADMIN = { id: 1, name: "Felipe", email: "f@x.com" };
const BASE = { userId: 540, drawId: 157, n: 91, reason: "atribuido por engano", admin: ADMIN };

test("normalizeRemovalInput exige motivo, sorteio e numero validos", () => {
  assert.deepEqual(normalizeRemovalInput({ draw_id: 157, n: 91, reason: " erro " }, { userId: "540" }), {
    userId: 540, drawId: 157, n: 91, reason: "erro",
  });
  assert.throws(() => normalizeRemovalInput({ draw_id: 157, n: 91, reason: "" }, { userId: 540 }), { code: "reason_required" });
  assert.throws(() => normalizeRemovalInput({ draw_id: 157, n: 91, reason: "ab" }, { userId: 540 }), { code: "reason_required" });
  assert.throws(() => normalizeRemovalInput({ draw_id: 0, n: 91, reason: "erro" }, { userId: 540 }), { code: "invalid_draw_id" });
  assert.throws(() => normalizeRemovalInput({ draw_id: 157, n: -1, reason: "erro" }, { userId: 540 }), { code: "invalid_number" });
  assert.throws(() => normalizeRemovalInput({ draw_id: 157, reason: "erro" }, { userId: 540 }), { code: "invalid_number" });
  assert.throws(() => normalizeRemovalInput({ draw_id: 157, n: 1, reason: "erro" }, { userId: "x" }), { code: "invalid_user_id" });
});

test("shareOf divide o pagamento por numero e o ultimo leva o total", () => {
  assert.equal(shareOf(11000, 2), 5500);
  assert.equal(shareOf(11000, 1), 11000);
  assert.equal(shareOf(100, 3), 33);
  assert.equal(shareOf(0, 2), 0);
});

test("classifyAssignment", () => {
  assert.equal(classifyAssignment({ provider: "admin_assign_no_coupon" }), "courtesy");
  assert.equal(classifyAssignment({ provider: "manual" }), "courtesy");
  assert.equal(classifyAssignment({ provider: "admin_assign" }), "admin_credit");
  assert.equal(classifyAssignment({ provider: "pix" }), "purchase");
});

test("cortesia (caso do cliente 540, numero 91): so libera o numero, sem tocar no saldo", async () => {
  const c = fakeClient();
  const out = await removeAssignedNumber(c, BASE);
  assert.equal(out.kind, "courtesy");
  assert.equal(out.refund_cents, 0);
  assert.equal(c.state.balance, 5000);
  const names = c.writes.map((w) => w[0]);
  assert.deepEqual(names, ["payments", "reservations", "numbers", "removal"]);
  assert.ok(!names.includes("ledger") && !names.includes("users"));
  // pagamento: tira o 91 e reduz a fatia de 1 numero
  assert.deepEqual(c.writes[0][1], ["adminassign:157:540:1", 91, 5500]);
  // numero volta para a grade
  assert.deepEqual(c.writes[2][1], [157, 91]);
  // historico: quem, motivo, tipo
  const r = c.writes[3][1];
  assert.equal(r[2], 91);
  assert.equal(r[5], "courtesy");
  assert.equal(r[6], "atribuido por engano");
  assert.equal(r[11], 1);
  assert.equal(r[12], "Felipe");
});

test("numero que gerou saldo: estorna a fatia no saldo e registra no ledger e no historico", async () => {
  const c = fakeClient({
    balance: 20000,
    payment: { id: "adminassign:157:540:2", numbers: [10, 11], amount_cents: 11000, provider: "admin_assign" },
    credited: 11000,
  });
  const out = await removeAssignedNumber(c, { ...BASE, n: 11 });
  assert.equal(out.kind, "admin_credit");
  assert.equal(out.refund_cents, 5500);
  assert.equal(out.balance_before_cents, 20000);
  assert.equal(out.balance_after_cents, 14500);
  assert.equal(c.state.balance, 14500);
  const ledger = c.writes.find((w) => w[0] === "ledger")[1];
  assert.equal(ledger[2], -5500); // delta
  assert.equal(ledger[5], "ADMIN_NUMBER_REMOVAL");
  assert.match(ledger[7], /atribuido por engano/);
  const removal = c.writes.find((w) => w[0] === "removal")[1];
  assert.equal(removal[7], 5500);
  assert.equal(removal[10], "led-1");
});

test("segunda remocao do mesmo pagamento considera o estorno anterior (o ultimo leva o resto)", async () => {
  // pagamento de 3 numeros (100 cents), 1 ja removido (33 estornados), restam 2 numeros e 67 de credito
  const c = fakeClient({
    balance: 1000,
    payment: { id: "p1", numbers: [1, 2], amount_cents: 67, provider: "admin_assign" },
    credited: 100,
    reversed: -33,
  });
  const out = await removeAssignedNumber(c, { ...BASE, n: 1 });
  assert.equal(out.refund_cents, 33); // floor(67 / 2)
  const out2 = await removeAssignedNumber(
    fakeClient({
      balance: 1000,
      payment: { id: "p1", numbers: [2], amount_cents: 34, provider: "admin_assign" },
      credited: 100,
      reversed: -66,
    }),
    { ...BASE, n: 2 }
  );
  assert.equal(out2.refund_cents, 34); // o ultimo numero leva o restante
});

test("pagamento que fica sem numeros e cancelado (statement unico no UPDATE)", async () => {
  const c = fakeClient({ payment: { id: "p9", numbers: [91], amount_cents: 5500, provider: "admin_assign_no_coupon" } });
  await removeAssignedNumber(c, BASE);
  const payUpdate = c.writes.find((w) => w[0] === "payments")[1];
  assert.deepEqual(payUpdate, ["p9", 91, 5500]); // valor original preservado para auditoria
});

test("recusa: saldo insuficiente, cupom expirado, sorteio fechado, numero de outro cliente, linha ausente", async () => {
  const credited = { payment: { id: "p2", numbers: [5], amount_cents: 5500, provider: "pix" }, credited: 5500 };

  let c = fakeClient({ ...credited, balance: 100 });
  await assert.rejects(removeAssignedNumber(c, { ...BASE, n: 5 }), (e) => e instanceof RemovalError && e.code === "insufficient_balance" && e.status === 409);
  assert.equal(c.writes.length, 0);

  c = fakeClient({ ...credited, balance: 9999, expiresAt: "2020-01-01T00:00:00Z" });
  await assert.rejects(removeAssignedNumber(c, { ...BASE, n: 5 }), { code: "coupon_expired" });
  assert.equal(c.writes.length, 0);

  c = fakeClient({ drawStatus: "closed" });
  await assert.rejects(removeAssignedNumber(c, BASE), { code: "draw_not_open" });
  assert.equal(c.writes.length, 0);

  c = fakeClient({ drawStatus: null });
  await assert.rejects(removeAssignedNumber(c, BASE), { code: "draw_not_found" });

  c = fakeClient();
  await assert.rejects(removeAssignedNumber(c, { ...BASE, n: 77 }), { code: "number_not_assigned" });
  assert.equal(c.writes.length, 0);

  c = fakeClient({ numberRowExists: false });
  await assert.rejects(removeAssignedNumber(c, BASE), { code: "number_row_missing" });
});

test("compra real sem credito no ledger: so libera (refund 0) e marca como compra", async () => {
  const c = fakeClient({ payment: { id: "pix1", numbers: [7], amount_cents: 5500, provider: "pix" }, credited: 0 });
  const out = await removeAssignedNumber(c, { ...BASE, n: 7 });
  assert.equal(out.kind, "purchase");
  assert.equal(out.refund_cents, 0);
  assert.ok(!c.writes.some((w) => w[0] === "ledger"));
});

test("listUserDrawNumbers lista numeros com origem e estorno estimado", async () => {
  const client = {
    async query(sql, params) {
      const s = sql.replace(/\s+/g, " ").trim();
      if (s.startsWith("SELECT id, status FROM public.draws")) return { rows: [{ id: 157, status: "open" }] };
      if (s.includes("FROM public.payments")) {
        return { rows: [
          { id: "a", numbers: [88, 91], amount_cents: 11000, provider: "admin_assign_no_coupon", created_at: "t1" },
          { id: "b", numbers: [3], amount_cents: 5500, provider: "admin_assign", created_at: "t2" },
        ] };
      }
      if (s.includes("credit_rows")) {
        return { rows: params[0] === "b" ? [{ credited: 5500, reversed: 0, credit_rows: 1 }] : [{ credited: 0, reversed: 0, credit_rows: 0 }] };
      }
      if (s.includes("FROM public.draw_number_removals")) {
        return { rows: [{ id: "9", n: 5, kind: "courtesy", reason: "erro", refund_cents: 0, removed_by_name: "Felipe", removed_by_email: "f@x.com", created_at: "t3" }] };
      }
      throw new Error(`sql inesperado: ${s}`);
    },
  };
  const out = await listUserDrawNumbers(client, { userId: 540, drawId: 157 });
  assert.deepEqual(out.numbers.map((x) => [x.n, x.kind, x.refund_cents]), [
    [3, "admin_credit", 5500],
    [88, "courtesy", 0],
    [91, "courtesy", 0],
  ]);
  assert.equal(out.removals[0].id, 9);
  assert.equal(out.removals[0].kind_label, "Cortesia (sem crédito)");
});

test("migration 038 e idempotente e sem FKs (auditoria sobrevive)", async () => {
  const { readFile } = await import("node:fs/promises");
  const sql = await readFile(new URL("../src/migrations/038_draw_number_removals.sql", import.meta.url), "utf8");
  assert.match(sql, /CREATE TABLE IF NOT EXISTS public\.draw_number_removals/);
  assert.match(sql, /reason\s+text\s+NOT NULL/);
  assert.doesNotMatch(sql, /REFERENCES/);
  assert.doesNotMatch(sql, /ALTER TABLE/);
});
