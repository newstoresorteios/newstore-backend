import test from "node:test";
import assert from "node:assert/strict";

// config/auth.js exige JWT_SECRET no import (import DINAMICO, ver adminDashboard.test.js).
process.env.JWT_SECRET = process.env.JWT_SECRET || "test-secret-promo-draws";

const {
  PromoValidationError,
  normalizeDrawInput,
  normalizeEntryInput,
  initialsFromName,
  firstFreeNumber,
  formatPublicPromoDraw,
} = await import("../src/services/promoDraws.js");
const { createPromoLandingHandler } = await import("../src/routes/promo_draws.js");
const { createPromoAdminHandlers } = await import("../src/routes/admin_promo_draws.js");

function responseRecorder() {
  return {
    statusCode: 200,
    body: null,
    headers: {},
    status(code) { this.statusCode = code; return this; },
    json(body) { this.body = body; return this; },
    set(k, v) { this.headers[k] = v; return this; },
  };
}

test("normalizeDrawInput aplica defaults e valida", () => {
  const out = normalizeDrawInput({ name: "  Clientes VIP " });
  assert.deepEqual(out, { name: "Clientes VIP", number_count: 100, status: "draft" });
  assert.throws(() => normalizeDrawInput({ name: "" }), { code: "name_required" });
  assert.throws(() => normalizeDrawInput({ name: "x", number_count: 0 }), { code: "invalid_number_count" });
  assert.throws(() => normalizeDrawInput({ name: "x", number_count: 1001 }), { code: "invalid_number_count" });
  assert.throws(() => normalizeDrawInput({ name: "x", status: "open" }), { code: "invalid_status" });
  assert.deepEqual(normalizeDrawInput({ status: "active" }, { partial: true }), { status: "active" });
});

test("normalizeEntryInput normaliza e valida contato", () => {
  const out = normalizeEntryInput({
    n: "7", customer_name: " Maria Lima ", email: " MARIA@Mail.com ",
    phone: "(11) 91234-5678", cpf: "123.456.789-09", notes: "  ",
  });
  assert.equal(out.n, 7);
  assert.equal(out.customer_name, "Maria Lima");
  assert.equal(out.email, "maria@mail.com");
  assert.equal(out.phone, "(11) 91234-5678");
  assert.equal(out.cpf, "12345678909");
  assert.equal(out.notes, null);
  assert.throws(() => normalizeEntryInput({ customer_name: "A", email: "x" }), { code: "invalid_email" });
  assert.throws(() => normalizeEntryInput({ customer_name: "A", phone: "123" }), { code: "invalid_phone" });
  assert.throws(() => normalizeEntryInput({ customer_name: "A", cpf: "123" }), { code: "invalid_cpf" });
  assert.throws(() => normalizeEntryInput({ customer_name: "A", n: -1 }), { code: "invalid_number" });
  assert.throws(() => normalizeEntryInput({}), (e) => e instanceof PromoValidationError && e.code === "customer_name_required");
  assert.deepEqual(normalizeEntryInput({ email: "" }, { partial: true }), { email: null });
});

test("initialsFromName usa primeira e ultima inicial", () => {
  assert.equal(initialsFromName("maria lima"), "ML");
  assert.equal(initialsFromName("  joão  da  Silva "), "JS");
  assert.equal(initialsFromName("Felipe"), "F");
  assert.equal(initialsFromName(""), "");
});

test("firstFreeNumber acha o menor livre ou null", () => {
  assert.equal(firstFreeNumber([0, 1, 3], 5), 2);
  assert.equal(firstFreeNumber([], 5), 0);
  assert.equal(firstFreeNumber([0, 1], 2), null);
});

test("formatPublicPromoDraw nao vaza dados pessoais", () => {
  const draw = { id: "3", name: "Promo", prize: "Relógio", description: null, number_count: 4 };
  const out = formatPublicPromoDraw(draw, [
    { n: 1, customer_name: "Maria Lima", email: "m@x.com", phone: "11999999999" },
  ]);
  assert.equal(out.taken_count, 1);
  assert.deepEqual(out.numbers[1], { n: 1, status: "taken", initials: "ML" });
  assert.deepEqual(out.numbers[0], { n: 0, status: "free", initials: null });
  assert.equal(JSON.stringify(out).includes("m@x.com"), false);
  assert.equal(JSON.stringify(out).includes("11999999999"), false);
});

test("landing publica lista so ativos e tolera migration pendente", async () => {
  const calls = [];
  const handler = createPromoLandingHandler({
    async query(sql, params) {
      calls.push(sql.replace(/\s+/g, " "));
      if (sql.includes("FROM public.promo_draws")) {
        return { rows: [{ id: 1, name: "Promo", prize: null, description: null, number_count: 3 }] };
      }
      return { rows: [{ promo_draw_id: 1, n: 2, customer_name: "Ana Souza" }] };
    },
  });
  const res = responseRecorder();
  await handler({}, res);
  assert.match(calls[0], /status = 'active'/);
  assert.equal(res.body.draws[0].numbers[2].initials, "AS");

  const pending = createPromoLandingHandler({
    async query() { const e = new Error("no table"); e.code = "42P01"; throw e; },
  });
  const res2 = responseRecorder();
  await pending({}, res2);
  assert.deepEqual(res2.body, { ok: true, draws: [] });
});

function adminHarness({ numberCount = 3, taken = [] } = {}) {
  const inserted = [];
  const client = {
    async query(sql, params = []) {
      const s = sql.replace(/\s+/g, " ").trim();
      if (["BEGIN", "COMMIT", "ROLLBACK"].includes(s)) return { rows: [] };
      if (s.includes("FROM public.promo_draws") && s.includes("FOR UPDATE")) {
        return { rows: [{ id: 1, number_count: numberCount }] };
      }
      if (s.startsWith("SELECT n FROM public.promo_draw_entries")) {
        return { rows: taken.map((n) => ({ n })) };
      }
      if (s.startsWith("INSERT INTO public.promo_draw_entries")) {
        if (taken.includes(params[1])) { const e = new Error("dup"); e.code = "23505"; throw e; }
        inserted.push(params);
        return { rows: [{ id: 9, promo_draw_id: params[0], n: params[1], customer_name: params[2] }] };
      }
      throw new Error(`unexpected sql: ${s}`);
    },
    release() {},
  };
  const handlers = createPromoAdminHandlers({
    query: async () => ({ rows: [], rowCount: 0 }),
    getPool: async () => ({ connect: async () => client }),
  });
  return { handlers, inserted };
}

test("addEntry sem numero atribui o primeiro livre", async () => {
  const { handlers, inserted } = adminHarness({ taken: [0, 1] });
  const res = responseRecorder();
  await handlers.addEntry({ params: { id: "1" }, body: { customer_name: "Ana" } }, res);
  assert.equal(res.statusCode, 201);
  assert.equal(inserted[0][1], 2);
});

test("addEntry recusa grade cheia, numero fora da grade e numero ocupado", async () => {
  let h = adminHarness({ numberCount: 2, taken: [0, 1] });
  let res = responseRecorder();
  await h.handlers.addEntry({ params: { id: "1" }, body: { customer_name: "Ana" } }, res);
  assert.equal(res.statusCode, 409);
  assert.equal(res.body.error, "grid_full");

  h = adminHarness({ numberCount: 3 });
  res = responseRecorder();
  await h.handlers.addEntry({ params: { id: "1" }, body: { customer_name: "Ana", n: 3 } }, res);
  assert.equal(res.statusCode, 400);
  assert.equal(res.body.error, "number_out_of_range");

  h = adminHarness({ numberCount: 3, taken: [1] });
  res = responseRecorder();
  await h.handlers.addEntry({ params: { id: "1" }, body: { customer_name: "Ana", n: 1 } }, res);
  assert.equal(res.statusCode, 409);
  assert.equal(res.body.error, "number_taken");
});

test("addEntry valida nome do cliente", async () => {
  const { handlers } = adminHarness();
  const res = responseRecorder();
  await handlers.addEntry({ params: { id: "1" }, body: {} }, res);
  assert.equal(res.statusCode, 400);
  assert.equal(res.body.error, "customer_name_required");
});

test("migration 036 e idempotente e isolada de draws/numbers", async () => {
  const { readFile } = await import("node:fs/promises");
  const sql = await readFile(new URL("../src/migrations/036_promo_draws.sql", import.meta.url), "utf8");
  assert.match(sql, /CREATE TABLE IF NOT EXISTS public\.promo_draws/);
  assert.match(sql, /CREATE TABLE IF NOT EXISTS public\.promo_draw_entries/);
  assert.match(sql, /UNIQUE \(promo_draw_id, n\)/);
  assert.doesNotMatch(sql, /ALTER TABLE public\.(draws|numbers|users)/);
});
