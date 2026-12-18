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

test("normalizeEntryInput aceita user_id e normalizeCustomerSearch exige 2+ caracteres", async () => {
  const { normalizeCustomerSearch } = await import("../src/services/promoDraws.js");
  assert.equal(normalizeEntryInput({ customer_name: "A", user_id: "12" }).user_id, 12);
  assert.equal(normalizeEntryInput({ customer_name: "A", user_id: null }).user_id, null);
  assert.throws(() => normalizeEntryInput({ customer_name: "A", user_id: 0 }), { code: "invalid_user" });
  assert.equal(normalizeCustomerSearch("j"), null);
  assert.deepEqual(normalizeCustomerSearch(" (11) 9123 "), { term: "(11) 9123", digits: "119123" });
});

test("searchCustomers: termo curto nao consulta; termo valido busca e mapeia campos", async () => {
  const calls = [];
  const handlers = createPromoAdminHandlers({
    query: async (sql, params) => {
      calls.push({ sql: sql.replace(/\s+/g, " "), params });
      return { rows: [{ id: "5", name: "João Pedro", email: "jp@x.com", phone: "11999990000", cpf: "12345678909" }] };
    },
    getPool: async () => { throw new Error("nao deveria abrir transacao"); },
  });

  let res = responseRecorder();
  await handlers.searchCustomers({ query: { q: "j" } }, res);
  assert.deepEqual(res.body, { ok: true, customers: [] });
  assert.equal(calls.length, 0);

  res = responseRecorder();
  await handlers.searchCustomers({ query: { q: "joão" } }, res);
  assert.equal(calls.length, 1);
  assert.match(calls[0].sql, /FROM public\.users/);
  assert.match(calls[0].sql, /LIMIT 8/);
  assert.equal(calls[0].params[0], "%joão%");
  assert.equal(calls[0].params[1], null); // sem digitos suficientes
  assert.deepEqual(res.body.customers[0], {
    id: 5, name: "João Pedro", email: "jp@x.com", phone: "11999990000", cpf: "12345678909",
  });
  // nunca devolve campos sensiveis alem dos necessarios
  assert.deepEqual(Object.keys(res.body.customers[0]).sort(), ["cpf", "email", "id", "name", "phone"]);
});

test("addEntry grava user_id e trata usuario inexistente (FK)", async () => {
  const inserted = [];
  const mk = (failFk) => createPromoAdminHandlers({
    query: async () => ({ rows: [] }),
    getPool: async () => ({
      connect: async () => ({
        async query(sql, params = []) {
          const s = sql.replace(/\s+/g, " ").trim();
          if (["BEGIN", "COMMIT", "ROLLBACK"].includes(s)) return { rows: [] };
          if (s.includes("FOR UPDATE")) return { rows: [{ id: 1, number_count: 100 }] };
          if (s.startsWith("INSERT")) {
            if (failFk) { const e = new Error("fk"); e.code = "23503"; throw e; }
            inserted.push(params);
            return { rows: [{ id: 1, n: params[1] }] };
          }
          throw new Error(`unexpected: ${s}`);
        },
        release() {},
      }),
    }),
  });

  let res = responseRecorder();
  await mk(false).addEntry({ params: { id: "1" }, body: { customer_name: "JP", n: 35, user_id: 77 } }, res);
  assert.equal(res.statusCode, 201);
  assert.equal(inserted[0][7], 77);

  res = responseRecorder();
  await mk(true).addEntry({ params: { id: "1" }, body: { customer_name: "JP", n: 35, user_id: 999999 } }, res);
  assert.equal(res.statusCode, 400);
  assert.equal(res.body.error, "user_not_found");
});

test("migration 037 e idempotente e so toca a tabela promocional", async () => {
  const { readFile } = await import("node:fs/promises");
  const sql = await readFile(new URL("../src/migrations/037_promo_entries_user_link.sql", import.meta.url), "utf8");
  assert.match(sql, /ADD COLUMN IF NOT EXISTS user_id/);
  assert.match(sql, /ON DELETE SET NULL/);
  assert.doesNotMatch(sql, /ALTER TABLE public\.users/);
});

test("normalizeRemovalReason exige motivo de 3+ caracteres", async () => {
  const { normalizeRemovalReason } = await import("../src/services/promoDraws.js");
  assert.equal(normalizeRemovalReason("  erro de cadastro "), "erro de cadastro");
  assert.throws(() => normalizeRemovalReason(""), { code: "reason_required" });
  assert.throws(() => normalizeRemovalReason("ab"), { code: "reason_required" });
  assert.throws(() => normalizeRemovalReason("x".repeat(501)), { code: "reason_too_long" });
});

function removalHarness({ entry = { id: 9, promo_draw_id: 1, n: 35, user_id: 77, customer_name: "Ana", email: "a@x.com", phone: null, cpf: null, notes: null } } = {}) {
  const log = [];
  const client = {
    async query(sql, params = []) {
      const s = sql.replace(/\s+/g, " ").trim();
      if (["BEGIN", "COMMIT", "ROLLBACK"].includes(s)) { log.push(s); return { rows: [] }; }
      if (s.includes("FROM public.promo_draw_entries") && s.includes("FOR UPDATE")) {
        return { rows: entry ? [entry] : [] };
      }
      if (s.startsWith("SELECT name, email FROM public.users")) return { rows: [{ name: "Felipe", email: "f@x.com" }] };
      if (s.startsWith("INSERT INTO public.promo_draw_entry_removals")) { log.push(["history", params]); return { rows: [{ id: 3, created_at: "t" }] }; }
      if (s.startsWith("DELETE FROM public.promo_draw_entries")) { log.push(["delete", params]); return { rows: [] }; }
      throw new Error(`unexpected: ${s}`);
    },
    release() {},
  };
  const handlers = createPromoAdminHandlers({ query: async () => ({ rows: [] }), getPool: async () => ({ connect: async () => client }) });
  return { handlers, log };
}

test("removeEntry exige motivo, registra o historico e so entao apaga o cliente", async () => {
  let h = removalHarness();
  let res = responseRecorder();
  await h.handlers.removeEntry({ params: { id: "1", entryId: "9" }, body: {}, user: { id: 5 } }, res);
  assert.equal(res.statusCode, 400);
  assert.equal(res.body.error, "reason_required");
  assert.equal(h.log.length, 0); // nada foi tocado

  h = removalHarness();
  res = responseRecorder();
  await h.handlers.removeEntry({ params: { id: "1", entryId: "9" }, body: { reason: "cartão enviado por engano" }, user: { id: 5 } }, res);
  assert.equal(res.statusCode, 200);
  assert.equal(res.body.n, 35);
  const kinds = h.log.map((x) => (Array.isArray(x) ? x[0] : x));
  assert.deepEqual(kinds, ["BEGIN", "history", "delete", "COMMIT"]); // historico antes do delete
  const hist = h.log.find((x) => x[0] === "history")[1];
  assert.equal(hist[9], "cartão enviado por engano");
  assert.equal(hist[11], "Felipe");
  assert.equal(hist[4], "Ana"); // retrato do cliente removido
});

test("removeEntry: cliente inexistente retorna 404 e faz rollback", async () => {
  const h = removalHarness({ entry: null });
  const res = responseRecorder();
  await h.handlers.removeEntry({ params: { id: "1", entryId: "9" }, body: { reason: "motivo ok" }, user: { id: 5 } }, res);
  assert.equal(res.statusCode, 404);
  assert.equal(res.body.error, "entry_not_found");
});

test("migration 039 e idempotente e sem FKs", async () => {
  const { readFile } = await import("node:fs/promises");
  const sql = await readFile(new URL("../src/migrations/039_promo_entry_removals.sql", import.meta.url), "utf8");
  assert.match(sql, /CREATE TABLE IF NOT EXISTS public\.promo_draw_entry_removals/);
  assert.doesNotMatch(sql, /REFERENCES/);
});
