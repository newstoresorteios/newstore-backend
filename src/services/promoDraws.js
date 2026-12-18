// Regras puras do sorteio PROMOCIONAL (grade preenchida manualmente pelo admin).
// Sem acesso a banco aqui: validacao/normalizacao e formatacao publica.

export const PROMO_STATUSES = Object.freeze(["draft", "active", "closed", "cancelled"]);
export const PROMO_MAX_NUMBERS = 1000;
const DEFAULT_NUMBER_COUNT = 100;

export class PromoValidationError extends Error {
  constructor(code, message) {
    super(message || code);
    this.code = code;
  }
}

const clean = (value) => String(value ?? "").trim();

function optionalText(value, max, code) {
  if (value === undefined) return undefined;
  const text = clean(value);
  if (text.length > max) throw new PromoValidationError(code);
  return text === "" ? null : text;
}

export function normalizeDrawInput(body = {}, { partial = false } = {}) {
  const out = {};

  if (body.name !== undefined || !partial) {
    const name = clean(body.name);
    if (!name) throw new PromoValidationError("name_required");
    if (name.length > 255) throw new PromoValidationError("name_too_long");
    out.name = name;
  }

  const prize = optionalText(body.prize, 255, "prize_too_long");
  if (prize !== undefined) out.prize = prize;
  const description = optionalText(body.description, 2000, "description_too_long");
  if (description !== undefined) out.description = description;

  if (body.number_count !== undefined || !partial) {
    const count = Number(body.number_count ?? DEFAULT_NUMBER_COUNT);
    if (!Number.isInteger(count) || count < 1 || count > PROMO_MAX_NUMBERS) {
      throw new PromoValidationError("invalid_number_count");
    }
    out.number_count = count;
  }

  if (body.status !== undefined || !partial) {
    const status = clean(body.status || "draft").toLowerCase();
    if (!PROMO_STATUSES.includes(status)) throw new PromoValidationError("invalid_status");
    out.status = status;
  }

  return out;
}

export function normalizeEntryInput(body = {}, { partial = false } = {}) {
  const out = {};

  if (body.n !== undefined && body.n !== null && body.n !== "") {
    const n = Number(body.n);
    if (!Number.isInteger(n) || n < 0) throw new PromoValidationError("invalid_number");
    out.n = n;
  }

  if (body.customer_name !== undefined || !partial) {
    const name = clean(body.customer_name);
    if (!name) throw new PromoValidationError("customer_name_required");
    if (name.length > 255) throw new PromoValidationError("customer_name_too_long");
    out.customer_name = name;
  }

  if (body.email !== undefined) {
    const email = clean(body.email).toLowerCase();
    if (email && (email.length > 255 || !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email))) {
      throw new PromoValidationError("invalid_email");
    }
    out.email = email || null;
  }

  if (body.phone !== undefined) {
    const phone = clean(body.phone);
    const digits = phone.replace(/\D/g, "");
    if (phone && (phone.length > 40 || digits.length < 8 || digits.length > 15)) {
      throw new PromoValidationError("invalid_phone");
    }
    out.phone = phone || null;
  }

  if (body.cpf !== undefined) {
    const digits = clean(body.cpf).replace(/\D/g, "");
    if (digits && digits.length !== 11) throw new PromoValidationError("invalid_cpf");
    out.cpf = digits || null;
  }

  const notes = optionalText(body.notes, 1000, "notes_too_long");
  if (notes !== undefined) out.notes = notes;

  if (body.user_id !== undefined) {
    if (body.user_id === null || body.user_id === "") {
      out.user_id = null;
    } else {
      const userId = Number(body.user_id);
      if (!Number.isInteger(userId) || userId <= 0) throw new PromoValidationError("invalid_user");
      out.user_id = userId;
    }
  }

  return out;
}

// Motivo obrigatório para remover um cliente da grade (fica no histórico).
export function normalizeRemovalReason(raw) {
  const reason = clean(raw);
  if (reason.length < 3) throw new PromoValidationError("reason_required");
  if (reason.length > 500) throw new PromoValidationError("reason_too_long");
  return reason;
}

// Termo da busca de clientes enquanto o admin digita. Devolve null se curto demais.
export function normalizeCustomerSearch(raw) {
  const term = clean(raw).slice(0, 80);
  if (term.length < 2) return null;
  return { term, digits: term.replace(/\D/g, "") };
}

// Iniciais para a grade publica (nunca expoe nome completo, e-mail ou telefone).
export function initialsFromName(name) {
  const parts = clean(name)
    .split(/\s+/u)
    .filter((p) => /\p{L}/u.test(p));
  if (!parts.length) return "";
  const first = Array.from(parts[0])[0] || "";
  const last = parts.length > 1 ? Array.from(parts[parts.length - 1])[0] || "" : "";
  return (first + last).toLocaleUpperCase("pt-BR");
}

export function firstFreeNumber(takenNumbers, numberCount) {
  const taken = new Set((takenNumbers || []).map(Number));
  for (let n = 0; n < numberCount; n += 1) {
    if (!taken.has(n)) return n;
  }
  return null;
}

export function formatPublicPromoDraw(draw, entries = []) {
  const byNumber = new Map(entries.map((e) => [Number(e.n), e]));
  const numbers = [];
  for (let n = 0; n < Number(draw.number_count); n += 1) {
    const entry = byNumber.get(n);
    numbers.push({
      n,
      status: entry ? "taken" : "free",
      initials: entry ? initialsFromName(entry.customer_name) : null,
    });
  }
  return {
    id: Number(draw.id),
    name: draw.name,
    prize: draw.prize ?? null,
    description: draw.description ?? null,
    number_count: Number(draw.number_count),
    taken_count: entries.length,
    numbers,
  };
}

export const PROMO_ERROR_MESSAGES = {
  name_required: "Informe o nome do sorteio promocional.",
  name_too_long: "O nome do sorteio é muito longo.",
  prize_too_long: "O prêmio é muito longo.",
  description_too_long: "A descrição é muito longa.",
  invalid_number_count: `A quantidade de números deve ficar entre 1 e ${PROMO_MAX_NUMBERS}.`,
  invalid_status: "Status inválido.",
  invalid_number: "Número inválido.",
  number_out_of_range: "Esse número está fora da grade deste sorteio.",
  number_taken: "Esse número já está atribuído a outro cliente.",
  grid_full: "Todos os números da grade já foram atribuídos.",
  customer_name_required: "Informe o nome do cliente.",
  customer_name_too_long: "O nome do cliente é muito longo.",
  invalid_email: "E-mail inválido.",
  invalid_phone: "Telefone inválido.",
  invalid_cpf: "CPF deve ter 11 dígitos.",
  reason_required: "Informe o motivo da remoção (mínimo 3 caracteres).",
  reason_too_long: "O motivo é muito longo (máx. 500 caracteres).",
  invalid_user: "Cadastro de cliente inválido.",
  user_not_found: "Cadastro de cliente não encontrado.",
  notes_too_long: "A observação é muito longa.",
  number_count_below_used: "Existem números atribuídos acima do novo tamanho da grade.",
  draw_not_found: "Sorteio promocional não encontrado.",
  entry_not_found: "Cliente não encontrado neste sorteio.",
  invalid_id: "Identificador inválido.",
  server_error: "Não foi possível concluir a operação.",
};
