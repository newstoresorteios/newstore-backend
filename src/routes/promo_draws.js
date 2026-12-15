// Sorteio PROMOCIONAL — rota PUBLICA (somente leitura).
// A grade e preenchida manualmente pelo admin; aqui so se expoe iniciais.
import { Router } from "express";
import { query } from "../db.js";
import { formatPublicPromoDraw } from "../services/promoDraws.js";

const router = Router();

// 42P01 = undefined_table: migration 036 ainda nao aplicada. Nao derruba a
// landing dos sorteios normais; apenas nao ha promocional para mostrar.
const isMissingTable = (error) => error?.code === "42P01";

export function createPromoLandingHandler({ query: runQuery = query } = {}) {
  return async function promoLanding(_req, res) {
    try {
      const drawsResult = await runQuery(
        `SELECT id, name, prize, description, number_count
           FROM public.promo_draws
          WHERE status = 'active'
          ORDER BY id DESC`
      );
      const draws = drawsResult.rows || [];
      if (!draws.length) {
        res.set("Cache-Control", "no-store");
        return res.json({ ok: true, draws: [] });
      }

      const entriesResult = await runQuery(
        `SELECT promo_draw_id, n, customer_name
           FROM public.promo_draw_entries
          WHERE promo_draw_id = ANY($1::bigint[])
          ORDER BY n ASC`,
        [draws.map((d) => d.id)]
      );
      const byDraw = new Map();
      for (const entry of entriesResult.rows || []) {
        const key = String(entry.promo_draw_id);
        if (!byDraw.has(key)) byDraw.set(key, []);
        byDraw.get(key).push(entry);
      }

      res.set("Cache-Control", "no-store");
      return res.json({
        ok: true,
        draws: draws.map((d) => formatPublicPromoDraw(d, byDraw.get(String(d.id)) || [])),
      });
    } catch (error) {
      if (isMissingTable(error)) return res.json({ ok: true, draws: [] });
      console.error("[promo_draws] landing failed", error?.code || null, error?.message || error);
      return res.status(500).json({ ok: false, error: "server_error" });
    }
  };
}

router.get("/landing", createPromoLandingHandler());

export default router;
