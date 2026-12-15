// backend/src/index.js
import "./config/env.js";
import dns from "dns";
try { dns.setDefaultResultOrder("ipv4first"); } catch {}

import express from "express";
import cors from "cors";
import cookieParser from "cookie-parser";

import authRoutes from "./routes/auth.js";
import numbersRoutes from "./routes/numbers.js";
import reservationsRoutes from "./routes/reservations.js";
import paymentsRoutes from "./routes/payments.js";
import paymentsVindiRoutes from "./routes/payments_vindi.js";
import additionalDrawsRoutes from "./routes/additional_draws.js";
import additionalPaymentsRoutes from "./routes/additional_payments.js";
import secondaryDrawsRoutes from "./routes/secondary_draws.js";
import secondaryPaymentsRoutes from "./routes/secondary_payments.js";
import checkoutBatchRoutes from "./routes/checkout_batches.js";
import meRoutes from "./routes/me.js";
import communicationConsentsRoutes from "./routes/communication_consents.js";
import drawsRoutes from "./routes/draws.js";
import drawsExtRoutes from "./routes/draws_ext.js";

// Routers ADMIN específicos (monte ANTES do /api/admin genérico)
import adminDrawsRouter from "./routes/admin_draws.js";
import adminClientsRouter from "./routes/admin_clients.js";
import adminWinnersRouter from "./routes/admin_winners.js";
import adminAdditionalDrawsRouter from "./routes/admin_additional_draws.js";
import promoDrawsRoutes from "./routes/promo_draws.js";
import adminPromoDrawsRouter from "./routes/admin_promo_draws.js";
import adminSecondaryWinnersRouter from "./routes/admin_secondary_winners.js";
import adminDashboardRouter from "./routes/admin_dashboard.js";
import adminBalanceHistoryRouter from "./routes/admin_balance_history.js";
import adminSecondaryDrawsRouter from "./routes/admin_secondary_draws.js";
import adminCaptivesRouter from "./routes/admin_captives.js";
import adminCaptivePreauthRouter from "./routes/admin_captive_preauth.js";
import captivePreauthRouter from "./routes/captive_preauth.js";
import {
  processPendingCaptivePreauthExpirations,
  getCaptivePreauthExpiryScanIntervalMs,
  isCaptivePreauthExpiryScanEnabled,
} from "./services/autopay/captivePreauthService.js";
import adminStoreRouter from "./routes/admin_store.js";
import adminNsCreditsRouter from "./routes/admin_nscredits.js";

// Loja de Premios (publica)
import storeRouter from "./routes/store.js";
import storeCartRouter from "./routes/store_cart.js";
import storeCheckoutRouter from "./routes/store_checkout.js";
import storeRedemptionsRouter from "./routes/store_redemptions.js";

// ✅ Config pública (GET/POST completo) e admin
//    ATENÇÃO: usamos APENAS ESTE router para /api/config para evitar duplicidade.
import configRouter from "./routes/config.js";
import adminConfigRouter from "./routes/admin_config.js";

// Router admin genérico (DEIXAR POR ÚLTIMO entre /api/admin/*)
import adminRoutes from "./routes/admin.js";

import purchaseLimitRouter from "./routes/purchase_limit.js";
import couponsRouter from "./routes/coupons.js";
import trayRouter from "./routes/tray.js";
import integrationsTrayRouter from "./routes/integrations_tray.js";

import adminUsersRouter from "./routes/adminUsers.js";

import autopayRouter from "./routes/autopay.js";
import autopayVindiRouter from "./routes/autopay_vindi.js";

import meDraws from "./routes/me_draws.js";

import autopayRunnerRoute from "./routes/autopay_runner.js";

import adminAnalyticsRouter from "./routes/analytics.js";
import adminNotificationsRouter from "./routes/adminNotifications.js";
import adminPushLogsRouter from "./routes/admin_push_logs.js";
import adminPushRulesRouter from "./routes/admin_push_rules.js";
import brevoWebhooksRouter from "./routes/brevoWebhooks.js";
import trayOrderWebhookRouter from "./routes/trayOrderWebhook.js";
import pushRouter from "./routes/push.js";
import internalNotificationsRouter from "./routes/internalNotifications.js";
import internalPushEventsRouter from "./routes/internal_push_events.js";
import internalEmailEventsRouter from "./routes/internal_email_events.js";

import { autoReconcile } from './middleware/autoReconcile.js';

import { query, getPool } from "./db.js";
import { ensureSchema } from "./seed.js";
import { ensureAppConfig } from "./services/config.js";
import { validateTrayConfigAtStartup } from "./services/trayConfig.js";
import { configureWebPush } from "./services/notifications/pushNotifications.js";

const app = express();
// Importante para rodar atrás de proxy (Render/Nginx/Cloudflare/etc):
// garante req.protocol e x-forwarded-* corretos para webhooks (ex.: Mercado Pago).
app.set("trust proxy", 1);

// Validação de config Tray no boot (sem imprimir segredos)
try { validateTrayConfigAtStartup(); } catch {}
try { configureWebPush(); } catch {}

const PORT = process.env.PORT || 4000;

function startCaptivePreauthExpiryScanner() {
  if (!isCaptivePreauthExpiryScanEnabled()) {
    console.log("[captive-preauth] expired_pending_scan disabled");
    return;
  }

  const intervalMs = getCaptivePreauthExpiryScanIntervalMs();
  const runScan = async () => {
    try {
      await processPendingCaptivePreauthExpirations();
    } catch (e) {
      console.warn("[captive-preauth] expired_pending_scan", {
        expired_count: 0,
        draw_ids: [],
        error: e?.code || e?.message || "scan_failed",
      });
    }
  };

  runScan();
  setInterval(runScan, intervalMs);
  console.log("[captive-preauth] expired_pending_scan scheduled", { interval_ms: intervalMs });
}

// Se não setar CORS_ORIGIN, usamos esta allowlist padrão
const ORIGIN =
  process.env.CORS_ORIGIN ||
  "http://localhost:3000,https://newstore-frontend-ten.vercel.app,https://newstorerj.com.br,https://www.newstorerj.com.br,https://sorteionewstore.com.br,https://www.sorteionewstore.com.br";

// ⚠️ CORS_ORIGIN deve conter SOMENTE origens (sem /api, sem paths)
const ORIGINS = ORIGIN.split(",").map((s) => s.trim()).filter(Boolean);

// Saúde do DB (mantém conexão viva em hosts free)
setInterval(() => {
  query("SELECT 1").catch((e) =>
    console.warn("[health] db ping failed:", e.code || e.message)
  );
}, 60_000);

// ── Middlewares ─────────────────────────────────────────────
const corsOptions = {
  origin: ORIGINS, // array de origens permitidas
  credentials: true,
  methods: ["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
  // Deixe allowedHeaders indefinido para refletir os headers solicitados no preflight
  optionsSuccessStatus: 204,
};

app.use(cors(corsOptions));
app.options("*", cors(corsOptions)); // responde TODOS os preflights
app.use(express.json({ limit: "1mb" }));
app.use(cookieParser());

// Healthcheck
app.get("/health", (_req, res) => {
  res.json({ ok: true, ts: new Date().toISOString() });
});

// Push nunca passa pela reconciliação de pagamentos/reservas.
app.use((req, res, next) => {
  const path = String(req.path || "");
  if (
    path.startsWith("/api/push") ||
    path.startsWith("/api/internal/push") ||
    path.startsWith("/api/internal/email") ||
    path.startsWith("/api/integrations/tray") ||
    path.startsWith("/api/internal/notifications") ||
    path.startsWith("/api/admin/push") ||
    path.startsWith("/api/admin/notifications/push") ||
    path.startsWith("/api/captive-preauth") ||
    path.startsWith("/api/admin/captive-preauth") ||
    path.startsWith("/cativo") ||
    // Loja de Premios nao tem relacao com pagamentos/reservas.
    path.startsWith("/api/store") ||
    path.startsWith("/api/admin/store")
  ) {
    return next();
  }
  return autoReconcile(req, res, next);
});

// ── Rotas públicas/gerais ───────────────────────────────────
app.use("/api/auth", authRoutes);
app.use("/api/push", pushRouter);
app.use("/api/internal/push", internalPushEventsRouter);
app.use("/api/internal/email", internalEmailEventsRouter);
app.use("/api/integrations/tray", integrationsTrayRouter);
app.use("/api/internal/notifications", internalNotificationsRouter);
app.use("/api/numbers", numbersRoutes);
app.use("/api/reservations", reservationsRoutes);

// Pagamentos
app.use("/api/payments", paymentsRoutes);
app.use("/api/payments", paymentsVindiRoutes);
app.use("/api/additional-draws", additionalDrawsRoutes);
app.use("/api/additional-payments", additionalPaymentsRoutes);
app.use("/api/promo-draws", promoDrawsRoutes);
app.use("/api/secondary-draws", secondaryDrawsRoutes);
app.use("/api/secondary-payments", secondaryPaymentsRoutes);
app.use("/api/checkout-batches", checkoutBatchRoutes);
app.use("/api/orders", paymentsRoutes); // aliases
app.use("/api/participations", paymentsRoutes); // aliases

app.use("/api/me", meRoutes);
app.use("/api/me/communication-consents", communicationConsentsRoutes);
app.use("/api/draws", drawsRoutes);
app.use("/api/draws-ext", drawsExtRoutes);

// ── Rotas ADMIN específicas (antes do genérico) ────────────
app.use("/api/admin/draws", adminDrawsRouter);
app.use("/api/admin/clients", adminClientsRouter);
app.use("/api/admin/winners", adminWinnersRouter);
app.use("/api/admin/additional-draws", adminAdditionalDrawsRouter);
app.use("/api/admin/promo-draws", adminPromoDrawsRouter);
app.use("/api/admin/secondary-winners", adminSecondaryWinnersRouter);
app.use("/api/admin/dashboard", adminDashboardRouter);
app.use("/api/admin/balance-history", adminBalanceHistoryRouter);
app.use("/api/admin/secondary-draws", adminSecondaryDrawsRouter);
app.use("/api/admin/captives", adminCaptivesRouter);
app.use("/api/admin/captive-preauth", adminCaptivePreauthRouter);
app.use("/api/admin/store/nscredits", adminNsCreditsRouter);
app.use("/api/admin/store", adminStoreRouter);

// ✅ Config (pública e admin) — rota pública MONTADA UMA ÚNICA VEZ
app.use("/api/config", configRouter);           // GET: preço, banner, max_select | POST: atualiza
app.use("/api/admin/config", adminConfigRouter);

app.use("/api/admin/analytics", adminAnalyticsRouter);
app.use("/api/admin/notifications", adminNotificationsRouter);
app.use("/api/admin/push", adminPushLogsRouter);
app.use("/api/admin/push/rules", adminPushRulesRouter);

app.use("/api/webhooks/brevo", brevoWebhooksRouter);
app.use("/api/webhooks/tray", trayOrderWebhookRouter); // POST /api/webhooks/tray/order — bloqueado por config externa, ver Fase G
app.use("/api/internal/notifications", internalNotificationsRouter);
app.use("/api/captive-preauth", captivePreauthRouter);
app.use("/cativo", captivePreauthRouter);

// ── Router ADMIN genérico (DEIXAR POR ÚLTIMO) ──────────────
app.use("/api/admin", adminRoutes);

// ✅ Limite de compras
app.use("/api/purchase-limit", purchaseLimitRouter);

// Cupons
app.use("/api/coupons", couponsRouter);

// Loja de Premios (catalogo publico — somente PostgreSQL, nunca consulta a Tray)
// O carrinho vem ANTES do catalogo para nao ser capturado por /products/:id.
app.use("/api/store/cart", storeCartRouter);
app.use("/api/store/checkout", storeCheckoutRouter);
app.use("/api/store/redemptions", storeRedemptionsRouter);
app.use("/api/store", storeRouter);

// Tray OAuth callback e health
app.use("/tray", trayRouter);       // /tray/callback/auth
app.use("/api/tray", trayRouter);   // /api/tray/health

app.use("/api/admin/users", adminUsersRouter);

app.use("/api", autopayRouter);
app.use("/api/autopay", autopayVindiRouter);

app.use("/api/me/draws", meDraws);

app.use("/api/admin/autopay", autopayRunnerRoute);

// 404 padrão
app.use((req, res) => {
  res.status(404).json({ error: "not_found", path: req.originalUrl });
});

// Handler de erros global (sempre retorna JSON, nunca HTML)
app.use((err, req, res, next) => {
  // Se já foi enviada resposta, delegar para handler padrão do Express
  if (res.headersSent) {
    return next(err);
  }

  // Log do erro (sem dados sensíveis)
  console.error("[express] erro não tratado:", {
    path: req.originalUrl,
    method: req.method,
    message: err?.message || String(err),
    code: err?.code,
    status: err?.status,
  });

  // Sempre retorna JSON padronizado
  const status = err?.status || err?.statusCode || 500;
  const code = err?.code || "INTERNAL_ERROR";
  const message = err?.message || "Erro interno do servidor";

  res.status(status).json({
    ok: false,
    code,
    error_message: message,
    ...(err?.provider_status && { provider_status: err.provider_status }),
  });
});

// ── Validação de env Vindi no boot (FAIL-FAST) ────────────────
function validateVindiConfig() {
  const errors = [];
  const warnings = [];

  const rawBaseUrl = process.env.VINDI_API_BASE_URL || process.env.VINDI_API_URL;
  const rawApiKey = process.env.VINDI_API_KEY || "";
  const rawPublicBaseUrl = process.env.VINDI_PUBLIC_BASE_URL || process.env.VINDI_PUBLIC_URL;
  const rawPublicKey = process.env.VINDI_PUBLIC_KEY || "";

  const trimmedApiKey = String(rawApiKey).trim();
  const trimmedPublicKey = String(rawPublicKey).trim();

  // Detecta ambiente (produção vs sandbox)
  const isSandbox = process.env.VINDI_SANDBOX === "true" || process.env.NODE_ENV === "development";
  const environment = isSandbox ? "SANDBOX" : "PRODUÇÃO";
  const expectedBaseUrl = isSandbox 
    ? "https://sandbox-app.vindi.com.br/api/v1"
    : "https://app.vindi.com.br/api/v1";

  // Helper para mascarar chaves (primeiros 4 + últimos 4)
  const maskKey = (key) => {
    if (!key || key.length < 8) return "****";
    const first4 = key.substring(0, 4);
    const last4 = key.substring(key.length - 4);
    return `${first4}...${last4}`;
  };

  // Validação 1: VINDI_API_BASE_URL - se existir e não começar com http, logar WARNING e ignorar (usar fallback)
  if (rawBaseUrl) {
    const trimmed = String(rawBaseUrl).trim();
    if (!trimmed.startsWith("http://") && !trimmed.startsWith("https://")) {
      warnings.push(`VINDI_API_BASE_URL inválida (não começa com http): "${maskKey(trimmed)}". Usando fallback: ${expectedBaseUrl}`);
    } else {
      try {
        const url = new URL(trimmed);
        if (url.host !== new URL(expectedBaseUrl).host) {
          warnings.push(`VINDI_API_BASE_URL aponta para ${url.host}, mas esperado é ${new URL(expectedBaseUrl).host} para ${environment.toLowerCase()}`);
        }
      } catch (e) {
        warnings.push(`VINDI_API_BASE_URL inválida (erro ao parsear): ${e.message}. Usando fallback: ${expectedBaseUrl}`);
      }
    }
  }

  // Validação 2: VINDI_API_KEY não pode estar vazia
  if (!trimmedApiKey) {
    errors.push("VINDI_API_KEY não configurada ou vazia. Configure a chave de API privada da Vindi.");
  }

  // Validação 3: VINDI_PUBLIC_KEY não pode estar vazia
  if (!trimmedPublicKey) {
    errors.push("VINDI_PUBLIC_KEY não configurada ou vazia. Configure a chave de API pública da Vindi.");
  }

  // Validação 4: VINDI_API_KEY e VINDI_PUBLIC_KEY não podem ser iguais
  if (trimmedApiKey && trimmedPublicKey && trimmedApiKey === trimmedPublicKey) {
    errors.push("VINDI_API_KEY e VINDI_PUBLIC_KEY são iguais. Elas devem ser diferentes (chave privada vs pública).");
  }

  // Validação 5: VINDI_PUBLIC_BASE_URL - se existir e não começar com http, logar WARNING e ignorar (usar fallback)
  if (rawPublicBaseUrl) {
    const trimmed = String(rawPublicBaseUrl).trim();
    if (!trimmed.startsWith("http://") && !trimmed.startsWith("https://")) {
      warnings.push(`VINDI_PUBLIC_BASE_URL inválida (não começa com http): "${maskKey(trimmed)}". Usando fallback: ${expectedBaseUrl}`);
    } else {
      try {
        const url = new URL(trimmed);
        if (url.host !== new URL(expectedBaseUrl).host) {
          warnings.push(`VINDI_PUBLIC_BASE_URL aponta para ${url.host}, mas esperado é ${new URL(expectedBaseUrl).host} para ${environment.toLowerCase()}`);
        }
      } catch (e) {
        warnings.push(`VINDI_PUBLIC_BASE_URL inválida (erro ao parsear): ${e.message}. Usando fallback: ${expectedBaseUrl}`);
      }
    }
  }

  // Log warnings (não bloqueiam)
  if (warnings.length > 0) {
    console.warn(`[boot] Vindi Config Warnings (${environment}):`);
    warnings.forEach(w => console.warn(`  ⚠️  ${w}`));
  }

  // Se houver erros, interrompe o start do serviço
  if (errors.length > 0) {
    console.error(`[boot] ERRO CRÍTICO: Configuração Vindi inválida (${environment}):`);
    errors.forEach(e => console.error(`  ❌ ${e}`));
    console.error(`[boot] Serviço não será iniciado. Corrija as variáveis de ambiente e tente novamente.`);
    throw new Error(`Configuração Vindi inválida: ${errors.join("; ")}`);
  }

  // Log sucesso (sem expor secrets - mascarar chaves)
  let baseUrlHost = "N/A";
  if (rawBaseUrl) {
    try {
      const trimmed = String(rawBaseUrl).trim();
      if (trimmed.startsWith("http://") || trimmed.startsWith("https://")) {
        baseUrlHost = new URL(trimmed).host;
      } else {
        baseUrlHost = `INVÁLIDA (${maskKey(trimmed)}) - usando fallback`;
      }
    } catch {
      baseUrlHost = "INVÁLIDA - usando fallback";
    }
  } else {
    baseUrlHost = "não configurada (usando fallback)";
  }

  let publicBaseUrlHost = "N/A";
  if (rawPublicBaseUrl) {
    try {
      const trimmed = String(rawPublicBaseUrl).trim();
      if (trimmed.startsWith("http://") || trimmed.startsWith("https://")) {
        publicBaseUrlHost = new URL(trimmed).host;
      } else {
        publicBaseUrlHost = `INVÁLIDA (${maskKey(trimmed)}) - usando fallback`;
      }
    } catch {
      publicBaseUrlHost = "INVÁLIDA - usando fallback";
    }
  } else {
    publicBaseUrlHost = "não configurada (usando fallback)";
  }
  
  console.log(`[boot] ✅ Vindi Config validada (${environment}):`);
  console.log(`  VINDI_API_BASE_URL: ${baseUrlHost}`);
  console.log(`  VINDI_API_KEY: ${maskKey(trimmedApiKey)} (${trimmedApiKey.length} caracteres)`);
  console.log(`  VINDI_PUBLIC_BASE_URL: ${publicBaseUrlHost}`);
  console.log(`  VINDI_PUBLIC_KEY: ${maskKey(trimmedPublicKey)} (${trimmedPublicKey.length} caracteres)`);
}

// ── Bootstrap ───────────────────────────────────────────────
async function bootstrap() {
  try {
    // Validação de env Vindi
    validateVindiConfig();

    const skipBootstrapWrites = process.env.SKIP_BOOTSTRAP_WRITES === "true";
    if (skipBootstrapWrites) {
      console.warn(
        "[bootstrap] SKIP_BOOTSTRAP_WRITES=true: ensureSchema/ensureAppConfig nao serao executados nesta inicializacao local."
      );
    } else {
      await ensureSchema(); // cria o schema base/tabelas
      await ensureAppConfig(); // garante app_config e ticket_price_cents
    }

    const pool = await getPool();
    await pool.query("SELECT 1");
    console.log("[db] warmup ok");
    startCaptivePreauthExpiryScanner();

    app.listen(PORT, () => {
      console.log(`API listening on :${PORT}`);
      console.log(`[cors] origins = ${ORIGINS.join(", ")}`);
    });
  } catch (e) {
    console.error("[bootstrap] falha ao iniciar backend:", e);
    process.exit(1);
  }
}
bootstrap();
