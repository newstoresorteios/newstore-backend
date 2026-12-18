// Sorteio PROMOCIONAL — rotas ADMIN (CRUD do sorteio + clientes da grade).
import { Router } from "express";
import { getPool, query } from "../db.js";
import { requireAuth, requireAdmin } from "../middleware/auth.js";
import {
  PROMO_ERROR_MESSAGES,
  PromoValidationError,
  firstFreeNumber,
  normalizeDrawInput,
  normalizeCustomerSearch,
  normalizeEntryInput,
  normalizeRemovalReason,
} from "../services/promoDraws.js";

const router = Router();
router.use(requireAuth, requireAdmin);

const DRAW_COLUMNS = "id, name, prize, description, number_count, status, created_at, updated_at";
const ENTRY_COLUMNS =
  "id, promo_draw_id, n, user_id, customer_name, email, phone, cpf, notes, created_at, updated_at";

function sendError(res, status, code) {
  return res.status(status).json({
    ok: false,
    error: code,
    message: PROMO_ERROR_MESSAGES[code] || PROMO_ERROR_MESSAGES.server_error,
  });
}

function parseId(value) {
  const id = Number(value);
  return Number.isInteger(id) && id > 0 ? id : null;
}

function handleFailure(res, error, label) {
  if (error instanceof PromoValidationError) return sendError(res, 400, error.code);
  if (error?.code === "23505") return sendError(res, 409, "number_taken");
  if (error?.code === "23503") return sendError(res, 400, "user_not_found");
  if (error?.code === "42P01") {
    return res.status(503).json({
      ok: false,
      error: "promo_migration_pending",
      message: "Migration 036_promo_draws.sql ainda não foi aplicada.",
    });
  }
  console.error(`[admin_promo_draws] ${label} failed`, error?.code || null, error?.message || error);
  return sendError(res, 500, "server_error");
}

function buildUpdate(fields, startIndex = 1) {
  const keys = Object.keys(fields);
  const sets = keys.map((key, i) => `${key} = $${startIndex + i}`);
  return { sets, values: keys.map((key) => fields[key]) };
}

export function createPromoAdminHandlers({ query: runQuery = query, getPool: poolOf = getPool } = {}) {
  async function withTransaction(fn) {
    const pool = await poolOf();
    const client = await pool.connect();
    try {
      await client.query("BEGIN");
      const result = await fn(client);
      await client.query("COMMIT");
      return result;
    } catch (error) {
      await client.query("ROLLBACK").catch(() => {});
      throw error;
    } finally {
      client.release();
    }
  }

  // Busca de clientes cadastrados (autocomplete). Nome, e-mail, telefone ou CPF.
  const searchCustomers = async (req, res) => {
    const search = normalizeCustomerSearch(req.query.q);
    if (!search) return res.json({ ok: true, customers: [] });
    try {
      const like = `%${search.term}%`;
      const digitsLike = search.digits.length >= 3 ? `%${search.digits}%` : null;
      const { rows } = await runQuery(
        `SELECT id, name, email, phone, cpf
           FROM public.users
          WHERE name ILIKE $1
             OR email ILIKE $1
             OR ($2::text IS NOT NULL AND (
                  regexp_replace(COALESCE(phone, ''), '\\D', '', 'g') LIKE $2
                  OR cpf LIKE $2))
          ORDER BY (name ILIKE $3) DESC, name ASC
          LIMIT 8`,
        [like, digitsLike, `${search.term}%`]
      );
      return res.json({
        ok: true,
        customers: rows.map((r) => ({
          id: Number(r.id),
          name: r.name || "",
          email: r.email || "",
          phone: r.phone || "",
          cpf: r.cpf || "",
        })),
      });
    } catch (error) {
      return handleFailure(res, error, "search_customers");
    }
  };

  const listDraws = async (_req, res) => {
    try {
      const { rows } = await runQuery(
        `SELECT d.id, d.name, d.prize, d.description, d.number_count, d.status,
                d.created_at, d.updated_at,
                COUNT(e.id)::int AS taken_count
           FROM public.promo_draws d
           LEFT JOIN public.promo_draw_entries e ON e.promo_draw_id = d.id
          GROUP BY d.id
          ORDER BY d.id DESC`
      );
      return res.json({ ok: true, draws: rows });
    } catch (error) {
      return handleFailure(res, error, "list");
    }
  };

  const getDraw = async (req, res) => {
    const id = parseId(req.params.id);
    if (!id) return sendError(res, 400, "invalid_id");
    try {
      const drawResult = await runQuery(
        `SELECT ${DRAW_COLUMNS} FROM public.promo_draws WHERE id = $1`,
        [id]
      );
      if (!drawResult.rows?.length) return sendError(res, 404, "draw_not_found");
      const entries = await runQuery(
        `SELECT ${ENTRY_COLUMNS} FROM public.promo_draw_entries
          WHERE promo_draw_id = $1 ORDER BY n ASC`,
        [id]
      );
      // Histórico de remoções: tolera a migration 039 ainda não aplicada.
      let removals = [];
      try {
        const rem = await runQuery(
          `SELECT id, n, customer_name, email, phone, reason, removed_by_name, removed_by_email, created_at
             FROM public.promo_draw_entry_removals
            WHERE promo_draw_id = $1
            ORDER BY created_at DESC
            LIMIT 50`,
          [id]
        );
        removals = rem.rows || [];
      } catch (e) {
        if (e?.code !== "42P01") throw e;
      }
      return res.json({ ok: true, draw: drawResult.rows[0], entries: entries.rows || [], removals });
    } catch (error) {
      return handleFailure(res, error, "get");
    }
  };

  const createDraw = async (req, res) => {
    try {
      const data = normalizeDrawInput(req.body || {});
      const { rows } = await runQuery(
        `INSERT INTO public.promo_draws (name, prize, description, number_count, status)
         VALUES ($1, $2, $3, $4, $5)
         RETURNING ${DRAW_COLUMNS}`,
        [data.name, data.prize ?? null, data.description ?? null, data.number_count, data.status]
      );
      return res.status(201).json({ ok: true, draw: rows[0] });
    } catch (error) {
      return handleFailure(res, error, "create");
    }
  };

  const updateDraw = async (req, res) => {
    const id = parseId(req.params.id);
    if (!id) return sendError(res, 400, "invalid_id");
    try {
      const data = normalizeDrawInput(req.body || {}, { partial: true });
      if (!Object.keys(data).length) return sendError(res, 400, "invalid_status");

      const draw = await withTransaction(async (client) => {
        const current = await client.query(
          `SELECT ${DRAW_COLUMNS} FROM public.promo_draws WHERE id = $1 FOR UPDATE`,
          [id]
        );
        if (!current.rows?.length) return null;

        if (data.number_count !== undefined) {
          const max = await client.query(
            `SELECT COALESCE(MAX(n), -1)::int AS max_n
               FROM public.promo_draw_entries WHERE promo_draw_id = $1`,
            [id]
          );
          if (Number(max.rows[0].max_n) >= data.number_count) {
            throw new PromoValidationError("number_count_below_used");
          }
        }

        const { sets, values } = buildUpdate(data);
        const updated = await client.query(
          `UPDATE public.promo_draws
              SET ${sets.join(", ")}, updated_at = now()
            WHERE id = $${values.length + 1}
        RETURNING ${DRAW_COLUMNS}`,
          [...values, id]
        );
        return updated.rows[0];
      });

      if (!draw) return sendError(res, 404, "draw_not_found");
      return res.json({ ok: true, draw });
    } catch (error) {
      return handleFailure(res, error, "update");
    }
  };

  const deleteDraw = async (req, res) => {
    const id = parseId(req.params.id);
    if (!id) return sendError(res, 400, "invalid_id");
    try {
      const { rowCount } = await runQuery(`DELETE FROM public.promo_draws WHERE id = $1`, [id]);
      if (!rowCount) return sendError(res, 404, "draw_not_found");
      return res.json({ ok: true });
    } catch (error) {
      return handleFailure(res, error, "delete");
    }
  };

  const addEntry = async (req, res) => {
    const drawId = parseId(req.params.id);
    if (!drawId) return sendError(res, 400, "invalid_id");
    try {
      const data = normalizeEntryInput(req.body || {});

      const entry = await withTransaction(async (client) => {
        // Trava a linha do sorteio: serializa atribuicoes concorrentes.
        const draw = await client.query(
          `SELECT id, number_count FROM public.promo_draws WHERE id = $1 FOR UPDATE`,
          [drawId]
        );
        if (!draw.rows?.length) return { error: [404, "draw_not_found"] };
        const numberCount = Number(draw.rows[0].number_count);

        let n = data.n;
        if (n === undefined) {
          const taken = await client.query(
            `SELECT n FROM public.promo_draw_entries WHERE promo_draw_id = $1`,
            [drawId]
          );
          n = firstFreeNumber(taken.rows.map((r) => r.n), numberCount);
          if (n === null) return { error: [409, "grid_full"] };
        } else if (n >= numberCount) {
          return { error: [400, "number_out_of_range"] };
        }

        const inserted = await client.query(
          `INSERT INTO public.promo_draw_entries
             (promo_draw_id, n, customer_name, email, phone, cpf, notes, user_id)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
           RETURNING ${ENTRY_COLUMNS}`,
          [drawId, n, data.customer_name, data.email ?? null, data.phone ?? null, data.cpf ?? null, data.notes ?? null, data.user_id ?? null]
        );
        return { entry: inserted.rows[0] };
      });

      if (entry.error) return sendError(res, entry.error[0], entry.error[1]);
      return res.status(201).json({ ok: true, entry: entry.entry });
    } catch (error) {
      return handleFailure(res, error, "add_entry");
    }
  };

  const updateEntry = async (req, res) => {
    const drawId = parseId(req.params.id);
    const entryId = parseId(req.params.entryId);
    if (!drawId || !entryId) return sendError(res, 400, "invalid_id");
    try {
      const data = normalizeEntryInput(req.body || {}, { partial: true });
      if (!Object.keys(data).length) return sendError(res, 400, "invalid_number");

      const result = await withTransaction(async (client) => {
        const draw = await client.query(
          `SELECT id, number_count FROM public.promo_draws WHERE id = $1 FOR UPDATE`,
          [drawId]
        );
        if (!draw.rows?.length) return { error: [404, "draw_not_found"] };
        if (data.n !== undefined && data.n >= Number(draw.rows[0].number_count)) {
          return { error: [400, "number_out_of_range"] };
        }

        const { sets, values } = buildUpdate(data);
        const updated = await client.query(
          `UPDATE public.promo_draw_entries
              SET ${sets.join(", ")}, updated_at = now()
            WHERE id = $${values.length + 1} AND promo_draw_id = $${values.length + 2}
        RETURNING ${ENTRY_COLUMNS}`,
          [...values, entryId, drawId]
        );
        if (!updated.rows?.length) return { error: [404, "entry_not_found"] };
        return { entry: updated.rows[0] };
      });

      if (result.error) return sendError(res, result.error[0], result.error[1]);
      return res.json({ ok: true, entry: result.entry });
    } catch (error) {
      return handleFailure(res, error, "update_entry");
    }
  };

  // Remove o cliente da grade com motivo obrigatório; guarda quem/quando/por quê.
  const removeEntry = async (req, res) => {
    const drawId = parseId(req.params.id);
    const entryId = parseId(req.params.entryId);
    if (!drawId || !entryId) return sendError(res, 400, "invalid_id");
    try {
      const reason = normalizeRemovalReason(req.body?.reason);

      const result = await withTransaction(async (client) => {
        const found = await client.query(
          `SELECT ${ENTRY_COLUMNS} FROM public.promo_draw_entries
            WHERE id = $1 AND promo_draw_id = $2 FOR UPDATE`,
          [entryId, drawId]
        );
        if (!found.rows?.length) return null;
        const entry = found.rows[0];

        const adminId = req.user?.id ?? null;
        const adminRow = adminId
          ? (await client.query(`SELECT name, email FROM public.users WHERE id = $1`, [adminId])).rows?.[0]
          : null;

        const hist = await client.query(
          `INSERT INTO public.promo_draw_entry_removals
             (promo_draw_id, entry_id, n, user_id, customer_name, email, phone, cpf, notes,
              reason, removed_by_user_id, removed_by_name, removed_by_email)
           VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
           RETURNING id, created_at`,
          [
            drawId, entry.id, entry.n, entry.user_id ?? null, entry.customer_name,
            entry.email ?? null, entry.phone ?? null, entry.cpf ?? null, entry.notes ?? null,
            reason, adminId, adminRow?.name ?? null, adminRow?.email ?? null,
          ]
        );
        await client.query(`DELETE FROM public.promo_draw_entries WHERE id = $1`, [entryId]);
        return { removal_id: Number(hist.rows[0].id), removed_at: hist.rows[0].created_at, n: entry.n, customer_name: entry.customer_name };
      });

      if (!result) return sendError(res, 404, "entry_not_found");
      return res.json({ ok: true, ...result });
    } catch (error) {
      return handleFailure(res, error, "remove_entry");
    }
  };

  return { searchCustomers, listDraws, getDraw, createDraw, updateDraw, deleteDraw, addEntry, updateEntry, removeEntry };
}

const handlers = createPromoAdminHandlers();

router.get("/customers/search", handlers.searchCustomers);
router.get("/", handlers.listDraws);
router.post("/", handlers.createDraw);
router.get("/:id", handlers.getDraw);
router.patch("/:id", handlers.updateDraw);
router.delete("/:id", handlers.deleteDraw);
router.post("/:id/entries", handlers.addEntry);
router.patch("/:id/entries/:entryId", handlers.updateEntry);
router.post("/:id/entries/:entryId/remove", handlers.removeEntry);

export default router;
