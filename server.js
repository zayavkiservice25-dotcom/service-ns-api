// =====================================================
// Модуль отдельного сайта «Реестр платежей» удалён.
// Сохранена общая FT-логика registry_flag для оплаты и обнуления.
// =====================================================

require("dotenv").config();

const SERVICE_NS_BUILD_ID = "SNS-HR-INTERNAL-SIGN-20261022";
console.log("[SNS BUILD]", SERVICE_NS_BUILD_ID);


const express = require("express");
const cors = require("cors");
const path = require("path");
const crypto = require("crypto");
const { Pool } = require("pg");
const app = express();
const nodemailer = require("nodemailer");

// =====================================================
// CORS: поддержка Google Apps Script, Safari и iPad
// =====================================================
const corsOptions = {
  origin: true, // отражает Origin клиента, включая script.google.com/googleusercontent.com
  methods: ["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
  allowedHeaders: ["Content-Type", "Authorization", "X-Requested-With", "Accept"],
  exposedHeaders: ["Content-Type"],
  credentials: false,
  optionsSuccessStatus: 204,
  maxAge: 86400
};

app.use(cors(corsOptions));

// Safari/iPad перед JSON POST может сначала отправлять OPTIONS.
app.options(/.*/, cors(corsOptions));

app.use(express.json({ limit: "20mb", type: ["application/json", "application/*+json"] }));
app.use(express.urlencoded({ extended: true, limit: "20mb" }));
app.use((err, req, res, next) => {
  if (err) {
    console.error("❌ JSON parse error:", err.message);
    return res.status(400).json({ success:false, error:"BAD_JSON", message: err.message });
  }
  next();
});

app.get("/ping", (req, res) => {
  res.set("Cache-Control", "no-store");
  res.json({ ok: true, ts: Date.now(), service: "Service-NS API" });
});

// Проверка доступности API и CORS без обращения к базе данных.
app.get("/api-health", (req, res) => {
  res.set("Cache-Control", "no-store");
  res.json({
    ok: true,
    origin: req.get("origin") || null,
    userAgent: req.get("user-agent") || null,
    ts: Date.now()
  });
});


// 🔥 СТАТИКА (гарантированный путь)
app.use("/public", express.static(process.cwd() + "/public"));

const pool = new Pool({
  connectionString: process.env.DATABASE_URL,
  ssl: process.env.DATABASE_URL?.includes('render.com') 
    ? { rejectUnauthorized: false }  // SSL только для Render
    : false                          // без SSL для локальной БД
});

const MAIL_USER = process.env.MAIL_USER;
const MAIL_PASS = process.env.MAIL_PASS;

const mailTransporter = nodemailer.createTransport({
  service: "gmail",
  auth: {
    user: MAIL_USER,
    pass: MAIL_PASS
  }
});

function normalizeEmail(v) {
  return String(v || "").trim().toLowerCase();
}

function generateTempPassword(length = 8) {
  const chars = "ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz23456789";
  let result = "";
  for (let i = 0; i < length; i++) {
    result += chars.charAt(Math.floor(Math.random() * chars.length));
  }
  return result;
}


// =====================================================
// INIT DB + МИГРАЦИИ
// =====================================================
async function initDb()  {
  await pool.query(`CREATE TABLE IF NOT EXISTS public.supplier_view_settings (
  user_login text PRIMARY KEY,
  hidden_columns jsonb NOT NULL DEFAULT '[]'::jsonb,
  column_widths jsonb NOT NULL DEFAULT '{}'::jsonb,
  updated_at timestamptz NOT NULL DEFAULT now()
);`);
  // sequences
  await pool.query(`CREATE SEQUENCE IF NOT EXISTS ft_id_seq START 1;`);
  await pool.query(`CREATE SEQUENCE IF NOT EXISTS zvk_id_seq START 1;`);

  // FT
  await pool.query(`
    CREATE TABLE IF NOT EXISTS ft (
      id_ft text PRIMARY KEY,
      input_date timestamptz,
      input_name text,
      legal_entity text,
mechanization text,
      "object" text,
      contractor text,
      invoice_no text,
      invoice_date date,
      invoice_pdf text,
      sum_ft numeric,
      source_file_id text
    );
  `);

  await pool.query(`ALTER TABLE public.ft ADD COLUMN IF NOT EXISTS pay_purpose text;`);
  await pool.query(`ALTER TABLE public.ft ADD COLUMN IF NOT EXISTS dds_article text;`);
  await pool.query(`ALTER TABLE public.ft ADD COLUMN IF NOT EXISTS contract_no text;`);
  await pool.query(`ALTER TABLE public.ft ADD COLUMN IF NOT EXISTS contract_date date;`);

  // История примечаний заявки — новые сообщения добавляются, прежние не изменяются.
  await pool.query(`
    CREATE TABLE IF NOT EXISTS lzk.request_note_history (
      id bigserial PRIMARY KEY,
      idzlzk text NOT NULL,
      author_login text NOT NULL,
      note text NOT NULL CHECK (char_length(btrim(note)) BETWEEN 1 AND 4000),
      created_at timestamptz NOT NULL DEFAULT now()
    );
  `);
  await pool.query(`CREATE INDEX IF NOT EXISTS lzk_request_note_history_lookup_idx ON lzk.request_note_history (idzlzk, id);`);

  // Серверные сессии: токен выдаётся один раз после входа.
  await pool.query(`
    CREATE TABLE IF NOT EXISTS public.app_sessions (
      token_hash text PRIMARY KEY,
      user_login text NOT NULL,
      expires_at timestamptz NOT NULL,
      created_at timestamptz NOT NULL DEFAULT now()
    );
  `);
  await pool.query(`CREATE INDEX IF NOT EXISTS app_sessions_expires_idx ON public.app_sessions (expires_at);`);

  // Счета из Панели снабженца ЛЗК (обычные старые FT остаются MANUAL).
  await pool.query(`ALTER TABLE public.ft ADD COLUMN IF NOT EXISTS source_type text DEFAULT 'MANUAL';`);
  await pool.query(`
    CREATE TABLE IF NOT EXISTS public.ft_lzk_basis (
      id bigserial PRIMARY KEY,
      id_ft text NOT NULL REFERENCES public.ft(id_ft),
      id_zlzk text NOT NULL,
      amount numeric(18,2),
      created_at timestamptz DEFAULT now(),
      UNIQUE (id_ft, id_zlzk)
    );
  `);
  // FT BASIS stores references to ZLZK, not paid amounts.
  // Existing databases may have amount NOT NULL from an older schema.
  // DROP NOT NULL is idempotent and preserves all rows/amounts.
  await pool.query(`ALTER TABLE public.ft_lzk_basis ALTER COLUMN amount DROP NOT NULL;`);
  await pool.query(`ALTER TABLE public.ft_lzk_basis ADD COLUMN IF NOT EXISTS qty numeric(20,6);`);
  // Сумма основания рассчитывается как согласованное количество × цена.
  await pool.query(`ALTER TABLE public.ft_lzk_basis ADD COLUMN IF NOT EXISTS unit_price numeric(18,5);`);
  // Первая версия количества сохраняется независимо от последующих корректировок.
  await pool.query(`ALTER TABLE lzk.requests ADD COLUMN IF NOT EXISTS initial_qty numeric(18,6);`);
  await pool.query(`UPDATE lzk.requests SET initial_qty=fact_qty WHERE initial_qty IS NULL;`);
  await pool.query(`
    CREATE TABLE IF NOT EXISTS lzk.request_qty_changes (
      id bigserial PRIMARY KEY,
      idzlzk text NOT NULL,
      idlzk text NOT NULL,
      original_qty numeric(18,6) NOT NULL,
      previous_qty numeric(18,6) NOT NULL,
      proposed_qty numeric(18,6) NOT NULL CHECK (proposed_qty >= 0),
      status text NOT NULL CHECK (status IN ('PENDING','APPROVED','REJECTED')),
      requested_by text NOT NULL,
      requested_at timestamptz NOT NULL DEFAULT now(),
      decided_by text,
      decided_at timestamptz,
      reason text,
      decision_note text
    );
  `);
  await pool.query(`CREATE UNIQUE INDEX IF NOT EXISTS lzk_qty_one_pending_uq
    ON lzk.request_qty_changes (idzlzk) WHERE status='PENDING';`);
  await pool.query(`CREATE INDEX IF NOT EXISTS lzk_qty_history_idx
    ON lzk.request_qty_changes (idzlzk, requested_at DESC);`);

  await pool.query(`CREATE INDEX IF NOT EXISTS ft_lzk_basis_zlzk_idx ON public.ft_lzk_basis (id_zlzk);`);
  await pool.query(`
    CREATE TABLE IF NOT EXISTS public.ft_lzk_basis_history (
      id bigserial PRIMARY KEY,
      id_ft text NOT NULL REFERENCES public.ft(id_ft),
      id_zlzk text NOT NULL,
      action text NOT NULL CHECK (action IN ('ADD', 'REMOVE')),
      changed_by text NOT NULL,
      changed_at timestamptz NOT NULL DEFAULT now()
    );
  `);
  await pool.query(`ALTER TABLE public.ft_lzk_basis_history ADD COLUMN IF NOT EXISTS old_amount numeric(18,2);`);
  await pool.query(`ALTER TABLE public.ft_lzk_basis_history ADD COLUMN IF NOT EXISTS new_amount numeric(18,2);`);
  // История сумм не стирается даже при удалении заявки.
  await pool.query(`ALTER TABLE public.ft_lzk_basis_history DROP CONSTRAINT IF EXISTS ft_lzk_basis_history_action_check;`);
  await pool.query(`ALTER TABLE public.ft_lzk_basis_history ADD CONSTRAINT ft_lzk_basis_history_action_check CHECK (action IN ('ADD','REMOVE','AMOUNT_CHANGE'));`);
  await pool.query(`CREATE INDEX IF NOT EXISTS ft_lzk_basis_history_ft_time_idx
    ON public.ft_lzk_basis_history (id_ft, changed_at DESC, id DESC);`);


  // Один исходный PDF Drive может создать только одну запись FT.
  // Старые строки остаются с NULL и не конфликтуют между собой.
  await pool.query(`ALTER TABLE public.ft ADD COLUMN IF NOT EXISTS source_file_id text;`);
  await pool.query(`
    CREATE UNIQUE INDEX IF NOT EXISTS ft_source_file_id_uq
    ON public.ft (source_file_id)
    WHERE source_file_id IS NOT NULL AND btrim(source_file_id) <> '';
  `);

  // ✅ СИНХРОНИЗИРУЕМ ft_id_seq (чтобы после FT334 пошло FT335)
  await pool.query(`
    SELECT setval(
      'public.ft_id_seq',
      COALESCE((SELECT MAX((regexp_replace(id_ft, '\\D','','g'))::bigint) FROM public.ft), 0)
    );
  `);

  // ZVK (история строк)
  await pool.query(`
    CREATE TABLE IF NOT EXISTS zvk (
      id_zvk text,
      id_ft text,
      zvk_date timestamptz,
      zvk_name text,
      to_pay numeric,
      request_flag text
    );
  `);

  // ✅ технический PK id (bigserial)
  await pool.query(`ALTER TABLE public.zvk ADD COLUMN IF NOT EXISTS id bigserial;`);
  // ЭСК: плановая сумма возврата, которую инициатор может менять в ФТ.
  await pool.query(`ALTER TABLE public.zvk ADD COLUMN IF NOT EXISTS return_amount numeric(18,2) DEFAULT 0;`);
  // Необязательный признак: платеж должен быть возвращён по ЭСК.
  await pool.query(`ALTER TABLE public.zvk ADD COLUMN IF NOT EXISTS esk_return boolean DEFAULT false;`);
  // ДоРеестр: предварительная сумма Гулнур. Не связана с обычным to_pay.
  await pool.query(`ALTER TABLE public.zvk ADD COLUMN IF NOT EXISTS pre_registry_amount numeric(18,2);`);

  // PK public.zvk.id сохраняется: удалять его нельзя, поскольку от него зависят FK денежных пулов.
  // PostgreSQL: только проверка существования и создание при отсутствии.
  await pool.query(`
    DO $$
    BEGIN
      IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'public.zvk'::regclass AND contype = 'p'
      ) THEN
        ALTER TABLE public.zvk ADD CONSTRAINT zvk_pkey PRIMARY KEY (id);
      END IF;
    END $$;
  `);

  // ✅ СИНХРОНИЗИРУЕМ sequence bigserial для zvk.id (исправляет duplicate zvk_pkey)
  await pool.query(`
    SELECT setval(
      pg_get_serial_sequence('public.zvk','id'),
      COALESCE((SELECT MAX(id) FROM public.zvk), 0)
    );
  `);

  // ✅ СИНХРОНИЗИРУЕМ zvk_id_seq (чтобы ZFT продолжался дальше)
  await pool.query(`
    SELECT setval(
      'public.zvk_id_seq',
      COALESCE((SELECT MAX((regexp_replace(id_zvk, '\\D','','g'))::bigint) FROM public.zvk), 0)
    );
  `);

  // ✅ Источник по строке истории (zvk_row_id UNIQUE)
  await pool.query(`
    CREATE TABLE IF NOT EXISTS zvk_status (
      zvk_row_id bigint,
      status_time timestamptz,
      src_d text,
      src_o text
    );
  `);

await pool.query(`
  ALTER TABLE public.zvk_status
  ADD COLUMN IF NOT EXISTS status_comment text;
`);

await pool.query(`
  ALTER TABLE public.zvk_status
  ADD COLUMN IF NOT EXISTS idlzk text;
`);

await pool.query(`
  ALTER TABLE public.zvk_status
  ADD COLUMN IF NOT EXISTS funding_pool_id bigint;
`);

await pool.query(`
  CREATE INDEX IF NOT EXISTS zvk_status_funding_pool_idx
  ON public.zvk_status (funding_pool_id);
`);

// Одна ZFT может расходоваться из нескольких денежных пулов.
await pool.query(`
  CREATE TABLE IF NOT EXISTS public.zvk_funding_pool_allocations (
    id bigserial PRIMARY KEY,
    zvk_row_id bigint NOT NULL,
    funding_pool_id bigint NOT NULL,
    amount numeric(18,2) NOT NULL CHECK (amount >= 0),
    created_by text,
    created_at timestamptz DEFAULT now(),
    updated_at timestamptz DEFAULT now(),
    UNIQUE (zvk_row_id, funding_pool_id)
  );
`);

await pool.query(`
  CREATE INDEX IF NOT EXISTS zvk_funding_alloc_row_idx
  ON public.zvk_funding_pool_allocations (zvk_row_id);
`);

await pool.query(`
  CREATE INDEX IF NOT EXISTS zvk_funding_alloc_pool_idx
  ON public.zvk_funding_pool_allocations (funding_pool_id);
`);

// =====================================================
// Фактическое распределение ZFT по ZLZK.
// Таблица public.zft_zlzk_allocation создаётся ОДИН РАЗ вручную SQL-миграцией.
// Старая ft_lzk_basis НЕ удаляется и используется как legacy fallback.
//
// НОВАЯ СХЕМА: распределение выполняется только по сумме.
// qty оставляем техническим полем для совместимости и сохраняем 0.
// Старый CHECK qty > 0 мешает этой схеме, поэтому разрешаем qty = 0.
// =====================================================
await pool.query(`
  DO $$
  BEGIN
    IF to_regclass('public.zft_zlzk_allocation') IS NOT NULL THEN
      ALTER TABLE public.zft_zlzk_allocation
        DROP CONSTRAINT IF EXISTS zft_zlzk_allocation_qty_check;

      ALTER TABLE public.zft_zlzk_allocation
        ALTER COLUMN qty SET DEFAULT 0;

      ALTER TABLE public.zft_zlzk_allocation
        ADD CONSTRAINT zft_zlzk_allocation_qty_check
        CHECK (qty >= 0);
    END IF;
  END $$;
`);


// Логин инициатора, которому выделена сумма дочернего денежного пула.
// Для старых распределений поле остаётся NULL и ничего не ломает.
await pool.query(`
  ALTER TABLE public.draft_funding_pool
  ADD COLUMN IF NOT EXISTS beneficiary_login text;
`);

await pool.query(`
  CREATE INDEX IF NOT EXISTS draft_funding_pool_beneficiary_login_idx
  ON public.draft_funding_pool (lower(trim(beneficiary_login)))
  WHERE beneficiary_login IS NOT NULL AND trim(beneficiary_login) <> '';
`);

// История переводов свободного остатка между дочерними пулами.
await pool.query(`
  CREATE TABLE IF NOT EXISTS public.draft_funding_pool_transfer (
    id bigserial PRIMARY KEY,
    from_pool_id bigint NOT NULL,
    to_pool_id bigint,
    beneficiary_login text NOT NULL,
    from_legal_entity text,
    from_object_name text,
    to_legal_entity text,
    to_object_name text,
    amount numeric(18,2) NOT NULL CHECK (amount > 0),
    created_by text,
    created_at timestamptz DEFAULT now()
  );
`);

await pool.query(`
  CREATE INDEX IF NOT EXISTS draft_funding_pool_transfer_from_idx
  ON public.draft_funding_pool_transfer (from_pool_id, created_at DESC);
`);

await pool.query(`
  CREATE INDEX IF NOT EXISTS draft_funding_pool_transfer_login_idx
  ON public.draft_funding_pool_transfer (lower(trim(beneficiary_login)), created_at DESC);
`);

await pool.query(`
  ALTER TABLE public.zvk_status
  ADD COLUMN IF NOT EXISTS money_type text;
`);

await pool.query(`
  ALTER TABLE public.zvk_status
  ADD COLUMN IF NOT EXISTS chief_approved text;
`);



  await pool.query(`
    CREATE UNIQUE INDEX IF NOT EXISTS zvk_status_row_uq
    ON zvk_status (zvk_row_id);
  `);


  // ✅ Оплата по строке истории (zvk_row_id PK)
  await pool.query(`
    CREATE TABLE IF NOT EXISTS zvk_pay (
      zvk_row_id bigint PRIMARY KEY,
      registry_flag text,
      aray_paid text,
      aray_pay_time timestamptz,
      aray_paid_by text,
      is_paid text,
      agree_time timestamptz,
      pay_time timestamptz
    );
  `);

  await pool.query(`ALTER TABLE public.zvk_pay ADD COLUMN IF NOT EXISTS aray_paid text;`);
  await pool.query(`ALTER TABLE public.zvk_pay ADD COLUMN IF NOT EXISTS aray_pay_time timestamptz;`);
  await pool.query(`ALTER TABLE public.zvk_pay ADD COLUMN IF NOT EXISTS aray_paid_by text;`);

  // ЭСК: фактический возврат Арай.
  await pool.query(`ALTER TABLE public.zvk_pay ADD COLUMN IF NOT EXISTS returned_amount numeric(18,2) DEFAULT 0;`);
  await pool.query(`ALTER TABLE public.zvk_pay ADD COLUMN IF NOT EXISTS return_status text;`);
  await pool.query(`ALTER TABLE public.zvk_pay ADD COLUMN IF NOT EXISTS return_time timestamptz;`);
  await pool.query(`ALTER TABLE public.zvk_pay ADD COLUMN IF NOT EXISTS return_by text;`);

  // (опционально) согласование по id_zvk
  await pool.query(`
    CREATE TABLE IF NOT EXISTS zvk_agree (
      id_zvk text PRIMARY KEY,
      agree_name text,
      agree_time timestamptz
    );
  `);


  // индексы
  await pool.query(`CREATE INDEX IF NOT EXISTS zvk_idx_ft_date ON zvk (id_ft, zvk_date DESC);`);
  await pool.query(`CREATE INDEX IF NOT EXISTS zvk_idx_zvk_date ON zvk (id_zvk, zvk_date DESC);`);
  await pool.query(`CREATE INDEX IF NOT EXISTS zvk_idx_id ON zvk (id);`);
  await pool.query(`CREATE INDEX IF NOT EXISTS zvk_status_row_idx ON zvk_status (zvk_row_id);`);
  await pool.query(`CREATE INDEX IF NOT EXISTS zvk_pay_row_idx ON zvk_pay (zvk_row_id);`);



  // ✅ VIEW: ИСТОРИЯ
  if (!(await pool.query("SELECT to_regclass('public.ft_zvk_history_v2') AS name")).rows[0].name) {
  await pool.query(`
    CREATE VIEW ft_zvk_history_v2 AS
    SELECT
      f.id_ft,
      f.input_date,
      f.input_name,
     f.legal_entity,
      f."object" AS object,
      f.contractor,

      f.pay_purpose,
      f.dds_article,
      f.contract_no,

      f.invoice_no,
      f.invoice_date,
      f.invoice_pdf,
      f.sum_ft,

      z.id_zvk,
      z.zvk_date,
      z.zvk_name,
      z.to_pay,
      z.esk_return,
      z.request_flag,

      z.id AS zvk_row_id,

s.status_time,
s.src_d,
s.src_o,
s.money_type,
s.status_comment,
s.idlzk,

      p.agree_time,
      p.registry_flag,
      p.pay_time,
      p.is_paid,
      f.mechanization,
      z.return_amount,
      COALESCE(p.returned_amount, 0) AS returned_amount,
      p.return_status,
      p.return_time,
      p.return_by,
      z.pre_registry_amount

    FROM ft f
    LEFT JOIN zvk z ON z.id_ft = f.id_ft

    LEFT JOIN LATERAL (
      SELECT s.*
      FROM zvk_status s
      WHERE s.zvk_row_id = z.id
      ORDER BY s.status_time DESC NULLS LAST
      LIMIT 1
    ) s ON TRUE

    LEFT JOIN zvk_pay p ON p.zvk_row_id = z.id;
  `);

  }

  // ✅ VIEW: ТЕКУЩЕЕ
  if (!(await pool.query("SELECT to_regclass('public.ft_zvk_current_v2') AS name")).rows[0].name) {
  await pool.query(`
    CREATE VIEW ft_zvk_current_v2 AS
    WITH ranked AS (
      SELECT
        v.*,
        ROW_NUMBER() OVER (
          PARTITION BY v.id_ft, v.id_zvk
          ORDER BY v.zvk_date DESC NULLS LAST, v.zvk_row_id DESC
        ) AS rn
      FROM ft_zvk_history_v2 v
    )
    SELECT *
    FROM ranked
    WHERE rn = 1
  `);
  }


  
await pool.query(`
  CREATE TABLE IF NOT EXISTS public.users (
    id bigserial PRIMARY KEY,
    email text UNIQUE NOT NULL,
    password text NOT NULL,
    phone text,
    last_name text,
    first_name text,
    middle_name text,
    organization_name text,
    is_active boolean DEFAULT true,
    created_at timestamptz DEFAULT now()
  );
`);

await pool.query(`
  CREATE SCHEMA IF NOT EXISTS onec;
`);

// =====================================================
// ИНТЕГРАЦИЯ С 1С
// Таблицы заранее создаются при запуске сервера
// =====================================================

// 1. Шапка документа поступления
await pool.query(`
  CREATE TABLE IF NOT EXISTS onec.doc_receipts (
    document_id text PRIMARY KEY,
    base_id text,
    document_number text,
    document_posted boolean,
    document_date timestamptz,

    organization_bin text,
    organization_name text,

    warehouse_id text,
    warehouse_name text,

    counterparty_id text,
    counterparty_bin text,
    counterparty_name text,

    contract_id text,
    contract_name text,

    currency_name text,
    income_kpn text,
    settlement_account text,
    advance_account text,

    vat_enable boolean,
    vat_mode text,

    document_sum numeric(18,2),
    document_commentary text,
    document_author_name text,
    document_type text,

    advance_withheld numeric(18,2),
    guarantee_withheld numeric(18,2),
    penalty_withheld numeric(18,2),
    other_withheld numeric(18,2),

    target_entity text,
action_required text,
is_executed text,
is_managerial text,

    id_dov text,
    dov_name text,
    deleted boolean DEFAULT false,

    created_at timestamptz DEFAULT now(),
    updated_at timestamptz DEFAULT now()
  );
`);

// 2. Товары документа
await pool.query(`
  CREATE TABLE IF NOT EXISTS onec.doc_receipts_items (
    document_id text NOT NULL,
    line_no integer NOT NULL,
    item_id text,

    item_name text,
    quantity numeric(18,6),
    price numeric(18,2),
    amount numeric(18,2),

    vat_percent numeric(10,4),
    vat_amount numeric(18,2),
    amount_with_vat numeric(18,2),

    vat_account text,
    turnover_type text,
    receipt_type_name text,

cost_account_bu text,
cost_account_nu text,

project_id text,
project_name text,

    created_at timestamptz DEFAULT now(),
    updated_at timestamptz DEFAULT now(),

    PRIMARY KEY (document_id, line_no),

    CONSTRAINT doc_items_document_fk
      FOREIGN KEY (document_id)
      REFERENCES onec.doc_receipts(document_id)
      ON DELETE CASCADE
  );
`);

// 3. Услуги документа
await pool.query(`
  CREATE TABLE IF NOT EXISTS onec.doc_receipts_services (
    document_id text NOT NULL,
    line_no integer NOT NULL,
    service_id text,

    service_name text,
    service_content text,

    quantity numeric(18,6),
    price numeric(18,2),
    amount numeric(18,2),

    vat_percent numeric(10,4),
    vat_amount numeric(18,2),
    amount_with_vat numeric(18,2),

    vat_account text,
    turnover_type text,
    receipt_type_name text,

    cost_account_bu text,
    cost_account_nu text,

    project_id text,
    project_name text,

    created_at timestamptz DEFAULT now(),
    updated_at timestamptz DEFAULT now(),

    PRIMARY KEY (document_id, line_no),

    CONSTRAINT doc_services_document_fk
      FOREIGN KEY (document_id)
      REFERENCES onec.doc_receipts(document_id)
      ON DELETE CASCADE
  );
`);

// 4. Контрагенты
await pool.query(`
  CREATE TABLE IF NOT EXISTS onec.ref_counterparties (
    counterparty_id text PRIMARY KEY,
    counterparty_name text,
    individual_or_legal text,
    group_name text,
    counterparty_bin text,
    counterparty_kbe text,
    is_government_institution boolean,
    is_small_retail_outlet boolean,
    residence_country text,
    vat_series text,
    vat_number text,
    vat_date date,
    bank_account text,
    bank_name text,
    counterparty_comment text,
    deleted boolean DEFAULT false,
    created_at timestamptz DEFAULT now(),
    updated_at timestamptz DEFAULT now()
  );
`);

// 5. Склады
await pool.query(`
  CREATE TABLE IF NOT EXISTS onec.ref_warehouses (
    warehouse_id text PRIMARY KEY,
    warehouse_name text,
    warehouse_comment text,
    deleted boolean DEFAULT false,
    created_at timestamptz DEFAULT now(),
    updated_at timestamptz DEFAULT now()
  );
`);

// 6. Товары и услуги
await pool.query(`
  CREATE TABLE IF NOT EXISTS onec.ref_products (
    product_id text PRIMARY KEY,
    product_code text,
    product_name text,
    is_group boolean,
    is_service boolean,
    article text,
    unit text,
    vat_percent numeric(10,4),
    tnvd_code text,
    kpvd_code text,
    nkt_code text,
    product_type text,
    product_group text,
    product_comment text,
    deleted boolean DEFAULT false,
    created_at timestamptz DEFAULT now(),
    updated_at timestamptz DEFAULT now()
  );
`);

// 7. Договоры контрагентов
await pool.query(`
  CREATE TABLE IF NOT EXISTS onec.ref_counterparties_contracts (
    contract_id text PRIMARY KEY,
    contract_number text,
    contract_date date,
    contract_name text,
    contract_type text,
    organization_name text,
    organization_bin text,
    counterparty_id text,
    counterparty_bin text,
    counterparty_name text,
    deleted boolean DEFAULT false,
    created_at timestamptz DEFAULT now(),
    updated_at timestamptz DEFAULT now()
  );
`);

// 8. Проекты
await pool.query(`
  CREATE TABLE IF NOT EXISTS onec.ref_project_groups (
    project_id text PRIMARY KEY,
    project_name text,
    deleted boolean DEFAULT false,
    created_at timestamptz DEFAULT now(),
    updated_at timestamptz DEFAULT now()
  );
`);

// =====================================================
// ДОПОЛНИТЕЛЬНЫЕ ИНДЕКСЫ ДЛЯ ПОИСКА
// =====================================================

await pool.query(`
  CREATE INDEX IF NOT EXISTS doc_receipts_document_date_idx
  ON onec.doc_receipts (document_date);
`);

await pool.query(`
  CREATE INDEX IF NOT EXISTS doc_receipts_counterparty_id_idx
  ON onec.doc_receipts (counterparty_id);
`);

await pool.query(`
  CREATE INDEX IF NOT EXISTS doc_receipts_warehouse_id_idx
  ON onec.doc_receipts (warehouse_id);
`);

await pool.query(`
  CREATE INDEX IF NOT EXISTS doc_receipts_contract_id_idx
  ON onec.doc_receipts (contract_id);
`);

await pool.query(`
  CREATE INDEX IF NOT EXISTS doc_receipts_items_item_id_idx
  ON onec.doc_receipts_items (item_id);
`);

await pool.query(`
  CREATE INDEX IF NOT EXISTS doc_receipts_items_project_id_idx
  ON onec.doc_receipts_items (project_id);
`);

await pool.query(`
  CREATE INDEX IF NOT EXISTS doc_receipts_services_service_id_idx
  ON onec.doc_receipts_services (service_id);
`);

await pool.query(`
  CREATE INDEX IF NOT EXISTS doc_receipts_services_project_id_idx
  ON onec.doc_receipts_services (project_id);
`);

await pool.query(`
  CREATE INDEX IF NOT EXISTS ref_contracts_counterparty_id_idx
  ON onec.ref_counterparties_contracts (counterparty_id);
`);

await pool.query(`
  ALTER TABLE public.users 
  ADD COLUMN IF NOT EXISTS login text;
`);

await pool.query(`
  ALTER TABLE public.users
  ADD COLUMN IF NOT EXISTS role_ft text;
`);

await pool.query(`
  ALTER TABLE public.users
  ADD COLUMN IF NOT EXISTS role_hr text;
`);

await pool.query(`
  CREATE UNIQUE INDEX IF NOT EXISTS users_login_idx 
  ON public.users (lower(trim(login)));
`);

await pool.query(`
  CREATE INDEX IF NOT EXISTS users_email_idx
  ON public.users (lower(trim(email)));
`);









  // =========================
  // REQUEST HEAD
  // =========================
  await pool.query(`
    CREATE TABLE IF NOT EXISTS public.request_head (
      id bigserial PRIMARY KEY,
      request_no bigint,
      request_date date DEFAULT CURRENT_DATE,
      created_by text,
      total_amount numeric(18,2) DEFAULT 0,
      items_count integer DEFAULT 0,
      workflow_stage text DEFAULT 'Главный бухгалтер',
      agree_status text DEFAULT 'На согласовании',
      archive_flag text DEFAULT 'Нет',
      pdf_url text,
      created_at timestamptz DEFAULT now()
    );
  `);



  await pool.query(`
    CREATE SEQUENCE IF NOT EXISTS public.request_no_seq START 1;
  `);

  await pool.query(`
    SELECT setval(
      'public.request_no_seq',
      COALESCE((SELECT MAX(request_no) FROM public.request_head), 0)
    );
  `);

  await pool.query(`
    ALTER TABLE public.request_head
    ALTER COLUMN request_no SET DEFAULT nextval('public.request_no_seq');
  `);

  // =========================
  // REQUEST ITEMS
  // =========================
  await pool.query(`
    CREATE TABLE IF NOT EXISTS public.request_items (
      id bigserial PRIMARY KEY,
      request_id bigint NOT NULL,
      zvk_row_id bigint,
      id_ft text,
      id_zvk text,
      object text,
      input_name text,
      contractor text,
      pay_purpose text,
      dds_article text,
      contract_no text,
      invoice_no text,
      invoice_date date,
      invoice_pdf text,
      src_d text,
      src_o text,
      money_type text,
      idlzk text,
      to_pay numeric(18,2) DEFAULT 0
    );
  `);

  await pool.query(`
    ALTER TABLE public.request_items
    ADD COLUMN IF NOT EXISTS idlzk text;
  `);

  await pool.query(`
    ALTER TABLE public.request_items
    ADD COLUMN IF NOT EXISTS printed_at timestamptz;
  `);

  await pool.query(`
    ALTER TABLE public.request_items
    ADD COLUMN IF NOT EXISTS printed_by text;
  `);

  // Оплачено Арай хранится только в отправленной заявке, не в FT/zvk_pay.
  await pool.query(`ALTER TABLE public.request_items ADD COLUMN IF NOT EXISTS aray_paid text;`);
  await pool.query(`ALTER TABLE public.request_items ADD COLUMN IF NOT EXISTS aray_pay_time timestamptz;`);
  await pool.query(`ALTER TABLE public.request_items ADD COLUMN IF NOT EXISTS aray_paid_by text;`);
  // Фиксируем признак «Возврат ЭСК» в строке созданного Реестра.
  await pool.query(`ALTER TABLE public.request_items ADD COLUMN IF NOT EXISTS money_type text;`);
  await pool.query(`ALTER TABLE public.request_items ADD COLUMN IF NOT EXISTS idzlzk text;`);
  await pool.query(`ALTER TABLE public.request_items ADD COLUMN IF NOT EXISTS esk_return boolean DEFAULT false;`);

  await pool.query(`
    CREATE INDEX IF NOT EXISTS request_items_printed_at_idx
    ON public.request_items (printed_at);
  `);

  await pool.query(`
    CREATE INDEX IF NOT EXISTS request_items_request_id_idx
    ON public.request_items (request_id);
  `);

  await pool.query(`
    CREATE INDEX IF NOT EXISTS request_items_zvk_row_id_idx
    ON public.request_items (zvk_row_id);
  `);


  // =====================================================
  // АВТОСИНХРОНИЗАЦИЯ ФТ -> РЕЕСТР
  // request_items хранит данные заявки отдельной копией. Поэтому без этой
  // синхронизации изменения в ft / zvk / zvk_status оставались только в ФТ.
  // Синхронизируются все бизнес-поля, которые реально существуют в request_items.
  // legal_entity в request_items не создаётся: он читается напрямую из FT/current view.
  // Связь выполняется по стабильному ключу zvk_row_id.
  // =====================================================
  await pool.query(`
    CREATE OR REPLACE FUNCTION public.sync_request_items_from_current(
      p_zvk_row_id bigint DEFAULT NULL,
      p_id_ft text DEFAULT NULL
    )
    RETURNS integer
    LANGUAGE plpgsql
    AS $$
    DECLARE
      v_request_ids bigint[] := ARRAY[]::bigint[];
      v_updated_count integer := 0;
    BEGIN
      WITH changed AS (
        UPDATE public.request_items i
        SET
          id_ft        = cur.id_ft,
          id_zvk       = cur.id_zvk,
          object       = cur.object,
          input_name   = cur.input_name,
          contractor   = cur.contractor,
          pay_purpose  = cur.pay_purpose,
          dds_article  = cur.dds_article,
          contract_no  = cur.contract_no,
          invoice_no   = cur.invoice_no,
          invoice_date = cur.invoice_date,
          invoice_pdf  = cur.invoice_pdf,
          src_d        = cur.src_d,
          src_o        = cur.src_o,
          money_type   = cur.money_type,
          idlzk        = cur.idlzk,
          to_pay       = cur.to_pay,
          esk_return   = COALESCE(cur.esk_return, false)
        FROM public.ft_zvk_current_v2 cur
        WHERE i.zvk_row_id = cur.zvk_row_id
          AND (p_zvk_row_id IS NULL OR cur.zvk_row_id = p_zvk_row_id)
          AND (p_id_ft IS NULL OR cur.id_ft = p_id_ft)
          AND ROW(
            i.id_ft,
            i.id_zvk,
            i.object,
            i.input_name,
            i.contractor,
            i.pay_purpose,
            i.dds_article,
            i.contract_no,
            i.invoice_no,
            i.invoice_date,
            i.invoice_pdf,
            i.src_d,
            i.src_o,
            i.money_type,
            i.idlzk,
            i.to_pay,
            i.esk_return
          ) IS DISTINCT FROM ROW(
            cur.id_ft,
            cur.id_zvk,
            cur.object,
            cur.input_name,
            cur.contractor,
            cur.pay_purpose,
            cur.dds_article,
            cur.contract_no,
            cur.invoice_no,
            cur.invoice_date,
            cur.invoice_pdf,
            cur.src_d,
            cur.src_o,
            cur.money_type,
            cur.idlzk,
            cur.to_pay,
            COALESCE(cur.esk_return, false)
          )
        RETURNING i.request_id
      )
      SELECT
        COALESCE(array_agg(DISTINCT request_id), ARRAY[]::bigint[]),
        COUNT(*)::integer
      INTO v_request_ids, v_updated_count
      FROM changed;

      -- Если изменилось поле «К оплате», синхронизируем также итог шапки.
      IF cardinality(v_request_ids) > 0 THEN
        UPDATE public.request_head h
        SET
          total_amount = totals.total_amount,
          items_count = totals.items_count
        FROM (
          SELECT
            i.request_id,
            COALESCE(SUM(i.to_pay), 0)::numeric(18,2) AS total_amount,
            COUNT(*)::integer AS items_count
          FROM public.request_items i
          WHERE i.request_id = ANY(v_request_ids)
          GROUP BY i.request_id
        ) totals
        WHERE h.id = totals.request_id;
      END IF;

      RETURN v_updated_count;
    END;
    $$;
  `);

  await pool.query(`
    CREATE OR REPLACE FUNCTION public.trg_sync_request_items_by_ft()
    RETURNS trigger
    LANGUAGE plpgsql
    AS $$
    BEGIN
      PERFORM public.sync_request_items_from_current(NULL, NEW.id_ft);
      RETURN NEW;
    END;
    $$;
  `);

  await pool.query(`
    CREATE OR REPLACE FUNCTION public.trg_sync_request_items_by_zvk()
    RETURNS trigger
    LANGUAGE plpgsql
    AS $$
    BEGIN
      PERFORM public.sync_request_items_from_current(NEW.id, NULL);
      RETURN NEW;
    END;
    $$;
  `);

  await pool.query(`
    CREATE OR REPLACE FUNCTION public.trg_sync_request_items_by_status()
    RETURNS trigger
    LANGUAGE plpgsql
    AS $$
    DECLARE
      v_zvk_row_id bigint;
    BEGIN
      IF TG_OP = 'DELETE' THEN
        v_zvk_row_id := OLD.zvk_row_id;
      ELSE
        v_zvk_row_id := NEW.zvk_row_id;
      END IF;

      PERFORM public.sync_request_items_from_current(v_zvk_row_id, NULL);

      IF TG_OP = 'DELETE' THEN
        RETURN OLD;
      END IF;

      RETURN NEW;
    END;
    $$;
  `);

  await pool.query(`
    DROP TRIGGER IF EXISTS ft_sync_request_items_trg ON public.ft;
    CREATE TRIGGER ft_sync_request_items_trg
AFTER UPDATE OF
  input_name,
  legal_entity,
  mechanization,
  "object",
      contractor,
      pay_purpose,
      dds_article,
      contract_no,
      invoice_no,
      invoice_date,
      invoice_pdf
    ON public.ft
    FOR EACH ROW
    EXECUTE FUNCTION public.trg_sync_request_items_by_ft();
  `);

  await pool.query(`
    DROP TRIGGER IF EXISTS zvk_sync_request_items_insert_trg ON public.zvk;
    CREATE TRIGGER zvk_sync_request_items_insert_trg
    AFTER INSERT ON public.zvk
    FOR EACH ROW
    EXECUTE FUNCTION public.trg_sync_request_items_by_zvk();
  `);

  await pool.query(`
    DROP TRIGGER IF EXISTS zvk_sync_request_items_update_trg ON public.zvk;
    CREATE TRIGGER zvk_sync_request_items_update_trg
    AFTER UPDATE OF id_ft, id_zvk, to_pay, esk_return
    ON public.zvk
    FOR EACH ROW
    EXECUTE FUNCTION public.trg_sync_request_items_by_zvk();
  `);

  await pool.query(`
    DROP TRIGGER IF EXISTS zvk_status_sync_request_items_insert_trg ON public.zvk_status;
    CREATE TRIGGER zvk_status_sync_request_items_insert_trg
    AFTER INSERT ON public.zvk_status
    FOR EACH ROW
    EXECUTE FUNCTION public.trg_sync_request_items_by_status();
  `);

  await pool.query(`
    DROP TRIGGER IF EXISTS zvk_status_sync_request_items_update_trg ON public.zvk_status;
    CREATE TRIGGER zvk_status_sync_request_items_update_trg
    AFTER UPDATE OF src_d, src_o, money_type, idlzk
    ON public.zvk_status
    FOR EACH ROW
    EXECUTE FUNCTION public.trg_sync_request_items_by_status();
  `);

  await pool.query(`
    DROP TRIGGER IF EXISTS zvk_status_sync_request_items_delete_trg ON public.zvk_status;
    CREATE TRIGGER zvk_status_sync_request_items_delete_trg
    AFTER DELETE ON public.zvk_status
    FOR EACH ROW
    EXECUTE FUNCTION public.trg_sync_request_items_by_status();
  `);

  // Исправление уже созданных строк. Благодаря IS DISTINCT FROM
  // повторные запуски сервера не переписывают строки без изменений.
  await pool.query(`
    SELECT public.sync_request_items_from_current(NULL, NULL);
  `);

  // =========================
  // REQUEST APPROVE LOG
  // =========================
  await pool.query(`
    CREATE TABLE IF NOT EXISTS public.request_approve_log (
      id bigserial PRIMARY KEY,
      request_id bigint NOT NULL,
      stage_name text NOT NULL,
      approver_login text,
      approver_name text,
      action_type text NOT NULL,
      comment_text text,
      created_at timestamptz DEFAULT now()
    );
  `);

  await pool.query(`
    CREATE INDEX IF NOT EXISTS request_approve_log_request_id_idx
    ON public.request_approve_log (request_id);
  `);

  // =========================
  // REQUEST APPROVAL COLUMNS
  // =========================
await pool.query(`ALTER TABLE public.request_head ADD COLUMN IF NOT EXISTS acc_marat_name text;`);
await pool.query(`ALTER TABLE public.request_head ADD COLUMN IF NOT EXISTS acc_marat_status text;`);
await pool.query(`ALTER TABLE public.request_head ADD COLUMN IF NOT EXISTS acc_marat_time timestamptz;`);
await pool.query(`ALTER TABLE public.request_head ADD COLUMN IF NOT EXISTS acc_marat_comment text;`);

await pool.query(`ALTER TABLE public.request_head ADD COLUMN IF NOT EXISTS acc_zhasulan_name text;`);
await pool.query(`ALTER TABLE public.request_head ADD COLUMN IF NOT EXISTS acc_zhasulan_status text;`);
await pool.query(`ALTER TABLE public.request_head ADD COLUMN IF NOT EXISTS acc_zhasulan_time timestamptz;`);
await pool.query(`ALTER TABLE public.request_head ADD COLUMN IF NOT EXISTS acc_zhasulan_comment text;`);

await pool.query(`ALTER TABLE public.request_head ADD COLUMN IF NOT EXISTS acc_zaitova_name text;`);
await pool.query(`ALTER TABLE public.request_head ADD COLUMN IF NOT EXISTS acc_zaitova_status text;`);
await pool.query(`ALTER TABLE public.request_head ADD COLUMN IF NOT EXISTS acc_zaitova_time timestamptz;`);
await pool.query(`ALTER TABLE public.request_head ADD COLUMN IF NOT EXISTS acc_zaitova_comment text;`);

await pool.query(`ALTER TABLE public.request_head ADD COLUMN IF NOT EXISTS acc_zhas_name text;`);
await pool.query(`ALTER TABLE public.request_head ADD COLUMN IF NOT EXISTS acc_zhas_status text;`);
await pool.query(`ALTER TABLE public.request_head ADD COLUMN IF NOT EXISTS acc_zhas_time timestamptz;`);
await pool.query(`ALTER TABLE public.request_head ADD COLUMN IF NOT EXISTS acc_zhas_comment text;`);


await pool.query(`ALTER TABLE public.request_head ADD COLUMN IF NOT EXISTS acc_ermek_name text;`);
await pool.query(`ALTER TABLE public.request_head ADD COLUMN IF NOT EXISTS acc_ermek_status text;`);
await pool.query(`ALTER TABLE public.request_head ADD COLUMN IF NOT EXISTS acc_ermek_time timestamptz;`);
await pool.query(`ALTER TABLE public.request_head ADD COLUMN IF NOT EXISTS acc_ermek_comment text;`);
await pool.query(`ALTER TABLE public.request_head ADD COLUMN IF NOT EXISTS approve_ermek_name text;`);
await pool.query(`ALTER TABLE public.request_head ADD COLUMN IF NOT EXISTS approve_ermek_status text;`);
await pool.query(`ALTER TABLE public.request_head ADD COLUMN IF NOT EXISTS approve_ermek_time timestamptz;`);
await pool.query(`ALTER TABLE public.request_head ADD COLUMN IF NOT EXISTS approve_ermek_comment text;`);


await pool.query(`
  CREATE TABLE IF NOT EXISTS public.io_history (
    id bigserial PRIMARY KEY,
    created_at timestamptz DEFAULT now(),
    input_date_text text,
    sum_value numeric(18,2),
    object_name text,
    div_in text,
    dds_in text,
    div_out text,
    dds_out text
  );
`);

await pool.query(`
  CREATE INDEX IF NOT EXISTS io_history_created_at_idx
  ON public.io_history (created_at DESC);
`);

await pool.query(`
  ALTER TABLE public.prihod6
  ADD COLUMN IF NOT EXISTS io_history_id bigint;
`);

await pool.query(`
  ALTER TABLE public.perevod7
  ADD COLUMN IF NOT EXISTS io_history_id bigint;
`);

await pool.query(`
  CREATE INDEX IF NOT EXISTS prihod6_io_history_id_idx
  ON public.prihod6 (io_history_id);
`);

await pool.query(`
  CREATE INDEX IF NOT EXISTS perevod7_io_history_id_idx
  ON public.perevod7 (io_history_id);
`);


await pool.query(`
  CREATE TABLE IF NOT EXISTS public.user_role_history (
    id bigserial PRIMARY KEY,
    login text NOT NULL,
    old_role_ft text,
    new_role_ft text,
    old_role_hr text,
    new_role_hr text,
    changed_at timestamptz DEFAULT now()
  );
`);

await pool.query(`
  CREATE TABLE IF NOT EXISTS public.notifications (
    id bigserial PRIMARY KEY,
    user_login text NOT NULL,
    type text NOT NULL,              -- request / registry
    title text NOT NULL,
    message text,
    entity_id bigint,
    entity_page text,                -- request_card / registry_card
    is_read boolean DEFAULT false,
    created_at timestamptz DEFAULT now()
  );
`);

await pool.query(`
  CREATE INDEX IF NOT EXISTS notifications_user_login_idx
  ON public.notifications (lower(trim(user_login)), is_read, created_at DESC);
`);

await pool.query(`
  CREATE INDEX IF NOT EXISTS user_role_history_login_idx
  ON public.user_role_history (lower(trim(login)));
`);

// =====================================================
// 1С: ПЛАТЕЖНОЕ ПОРУЧЕНИЕ ИСХОДЯЩЕЕ
// doc_outgoingpaymentorder + 10 табличных частей
// =====================================================

await pool.query(`
  CREATE TABLE IF NOT EXISTS onec.doc_outgoingpaymentorder (
    document_id text PRIMARY KEY,
    document_number text,
    document_date timestamptz,
    document_posted boolean,

    bank_intermediary text,
    bank_intermediary_account text,
    tax_type text,
    payment_type text,
    include_bank_commission boolean,

    value_date date,
    statement_date date,
    date_receipt_goods date,

    code_bk text,
    code_purpose_of_payment text,
    document_commentary text,

    rnn_payer text,
    rnn_recipient text,
    text_payer text,
    text_recipient text,

    percent_commission numeric(10,4),
    amount_commission numeric(18,2),

    fact_payer text,

    organization_bin text,
    organization_name text,

    paid boolean,
    document_author_name text,
    responsible text,
    operation_type text,
    currency_name text,
    document_sum numeric(18,2),

    cash_flow_item text,
    bank_account text,
    counterparty_account text,
    organization_account text,
    purpose_of_payment text,

    incoming_doc_date date,
    incoming_doc_number text,

    advance text,
    target_entity text,
    action_required text,
    is_executed boolean,
    ft_idzft text,

    counterparty_id text,
    counterparty_bin text,
    counterparty_name text,

    deleted boolean DEFAULT false,

    created_at timestamptz DEFAULT now(),
    updated_at timestamptz DEFAULT now()
  );
`);

await pool.query(`
  CREATE TABLE IF NOT EXISTS onec.doc_outgoingpaymentorder_payment_transcript (
    document_id text NOT NULL,
    line_no integer NOT NULL,

    contract_id text,
    contract_name text,
    doc_deal text,
    settlement_rate numeric(18,6),
    payment_amount numeric(18,2),
    frequency_settlements numeric(18,6),
    settlement_amount numeric(18,2),
    vat_percent numeric(10,4),
    vat_amount numeric(18,2),
    cash_flow_item text,
    project_id text,
    project_name text,

    created_at timestamptz DEFAULT now(),
    updated_at timestamptz DEFAULT now(),

    PRIMARY KEY (document_id, line_no),
    CONSTRAINT outgoingpaymentorder_transcript_fk
      FOREIGN KEY (document_id)
      REFERENCES onec.doc_outgoingpaymentorder(document_id)
      ON DELETE CASCADE
  );
`);

await pool.query(`
  CREATE TABLE IF NOT EXISTS onec.doc_outgoingpaymentorder_payment_transfer_salary (
    document_id text NOT NULL,
    line_no integer NOT NULL,
    project_id text,
    project_name text,
    transfer_sum numeric(18,2),
    doc_transfer text,
    created_at timestamptz DEFAULT now(),
    updated_at timestamptz DEFAULT now(),
    PRIMARY KEY (document_id, line_no),
    CONSTRAINT outgoingpaymentorder_salary_fk
      FOREIGN KEY (document_id)
      REFERENCES onec.doc_outgoingpaymentorder(document_id)
      ON DELETE CASCADE
  );
`);

await pool.query(`
  CREATE TABLE IF NOT EXISTS onec.doc_outgoingpaymentorder_payment_transfer_pension (
    document_id text NOT NULL,
    line_no integer NOT NULL,
    project_id text,
    project_name text,
    transfer_sum numeric(18,2),
    doc_transfer text,
    created_at timestamptz DEFAULT now(),
    updated_at timestamptz DEFAULT now(),
    PRIMARY KEY (document_id, line_no),
    CONSTRAINT outgoingpaymentorder_pension_fk
      FOREIGN KEY (document_id)
      REFERENCES onec.doc_outgoingpaymentorder(document_id)
      ON DELETE CASCADE
  );
`);

await pool.query(`
  CREATE TABLE IF NOT EXISTS onec.doc_outgoingpaymentorder_payment_transfer_social (
    document_id text NOT NULL,
    line_no integer NOT NULL,
    project_id text,
    project_name text,
    transfer_sum numeric(18,2),
    doc_transfer text,
    created_at timestamptz DEFAULT now(),
    updated_at timestamptz DEFAULT now(),
    PRIMARY KEY (document_id, line_no),
    CONSTRAINT outgoingpaymentorder_social_fk
      FOREIGN KEY (document_id)
      REFERENCES onec.doc_outgoingpaymentorder(document_id)
      ON DELETE CASCADE
  );
`);

await pool.query(`
  CREATE TABLE IF NOT EXISTS onec.doc_outgoingpaymentorder_payment_transfer_execution (
    document_id text NOT NULL,
    line_no integer NOT NULL,
    project_id text,
    project_name text,
    transfer_sum numeric(18,2),
    transfer_sum_payment numeric(18,2),
    transfer_sum_fees numeric(18,2),
    doc_transfer text,
    created_at timestamptz DEFAULT now(),
    updated_at timestamptz DEFAULT now(),
    PRIMARY KEY (document_id, line_no),
    CONSTRAINT outgoingpaymentorder_execution_fk
      FOREIGN KEY (document_id)
      REFERENCES onec.doc_outgoingpaymentorder(document_id)
      ON DELETE CASCADE
  );
`);

await pool.query(`
  CREATE TABLE IF NOT EXISTS onec.doc_outgoingpaymentorder_payment_transfer_vat (
    document_id text NOT NULL,
    line_no integer NOT NULL,
    project_id text,
    project_name text,
    contract_id text,
    contract_name text,
    counterparty_id text,
    counterparty_bin text,
    counterparty_name text,
    type_receipt_vat text,
    type_turnover_vat text,
    vat_percent numeric(10,4),
    term_of_payment date,
    sum_of_payment numeric(18,2),
    created_at timestamptz DEFAULT now(),
    updated_at timestamptz DEFAULT now(),
    PRIMARY KEY (document_id, line_no),
    CONSTRAINT outgoingpaymentorder_vat_fk
      FOREIGN KEY (document_id)
      REFERENCES onec.doc_outgoingpaymentorder(document_id)
      ON DELETE CASCADE
  );
`);

await pool.query(`
  CREATE TABLE IF NOT EXISTS onec.doc_outgoingpaymentorder_payment_transfer_report (
    document_id text NOT NULL,
    line_no integer NOT NULL,
    project_id text,
    project_name text,
    individual text,
    number_card_account text,
    type_of_debt text,
    sum_of_payment numeric(18,2),
    created_at timestamptz DEFAULT now(),
    updated_at timestamptz DEFAULT now(),
    PRIMARY KEY (document_id, line_no),
    CONSTRAINT outgoingpaymentorder_report_fk
      FOREIGN KEY (document_id)
      REFERENCES onec.doc_outgoingpaymentorder(document_id)
      ON DELETE CASCADE
  );
`);

await pool.query(`
  CREATE TABLE IF NOT EXISTS onec.doc_outgoingpaymentorder_payment_transfer_single (
    document_id text NOT NULL,
    line_no integer NOT NULL,
    project_id text,
    project_name text,
    transfer_sum numeric(18,2),
    doc_transfer text,
    created_at timestamptz DEFAULT now(),
    updated_at timestamptz DEFAULT now(),
    PRIMARY KEY (document_id, line_no),
    CONSTRAINT outgoingpaymentorder_single_fk
      FOREIGN KEY (document_id)
      REFERENCES onec.doc_outgoingpaymentorder(document_id)
      ON DELETE CASCADE
  );
`);

await pool.query(`
  CREATE TABLE IF NOT EXISTS onec.doc_outgoingpaymentorder_payment_transfer_other (
    document_id text NOT NULL,
    line_no integer NOT NULL,
    transfer_sum numeric(18,2),
    doc_transfer text,
    created_at timestamptz DEFAULT now(),
    updated_at timestamptz DEFAULT now(),
    PRIMARY KEY (document_id, line_no),
    CONSTRAINT outgoingpaymentorder_other_fk
      FOREIGN KEY (document_id)
      REFERENCES onec.doc_outgoingpaymentorder(document_id)
      ON DELETE CASCADE
  );
`);

await pool.query(`
  CREATE TABLE IF NOT EXISTS onec.doc_outgoingpaymentorder_payment_transfer_other_income (
    document_id text NOT NULL,
    line_no integer NOT NULL,
    transfer_sum numeric(18,2),
    doc_transfer text,
    created_at timestamptz DEFAULT now(),
    updated_at timestamptz DEFAULT now(),
    PRIMARY KEY (document_id, line_no),
    CONSTRAINT outgoingpaymentorder_other_income_fk
      FOREIGN KEY (document_id)
      REFERENCES onec.doc_outgoingpaymentorder(document_id)
      ON DELETE CASCADE
  );
`);

await pool.query(`
  CREATE INDEX IF NOT EXISTS outgoingpaymentorder_document_date_idx
  ON onec.doc_outgoingpaymentorder(document_date);
`);

await pool.query(`
  CREATE INDEX IF NOT EXISTS outgoingpaymentorder_counterparty_id_idx
  ON onec.doc_outgoingpaymentorder(counterparty_id);
`);

await pool.query(`
  CREATE INDEX IF NOT EXISTS outgoingpaymentorder_ft_idzft_idx
  ON onec.doc_outgoingpaymentorder(ft_idzft);
`);



// =====================================================
// 1С: ДОП. МИГРАЦИИ ДЛЯ ВСЕХ ТАБЛИЧНЫХ ЧАСТЕЙ
// Логика API: шапка ON CONFLICT, табличные части DELETE + INSERT
// =====================================================

// ВАЖНО:
// service_id/item_id могут повторяться в одном документе.
// Поэтому первичный ключ табличных частей делаем по document_id + line_no.
// При каждом новом JSON старые строки документа удаляются и вставляются заново.
await pool.query(`
DO $$
BEGIN
  IF to_regclass('onec.doc_receipts_items') IS NOT NULL THEN
    ALTER TABLE onec.doc_receipts_items ADD COLUMN IF NOT EXISTS line_no integer;
    WITH x AS (
      SELECT ctid, ROW_NUMBER() OVER (PARTITION BY document_id ORDER BY created_at, item_id, ctid) AS rn
      FROM onec.doc_receipts_items
      WHERE line_no IS NULL
    )
    UPDATE onec.doc_receipts_items t
    SET line_no = x.rn
    FROM x
    WHERE t.ctid = x.ctid;

    ALTER TABLE onec.doc_receipts_items DROP CONSTRAINT IF EXISTS doc_items_pkey;
    ALTER TABLE onec.doc_receipts_items DROP CONSTRAINT IF EXISTS doc_receipts_items_pkey;
    ALTER TABLE onec.doc_receipts_items ALTER COLUMN line_no SET NOT NULL;

    IF NOT EXISTS (
      SELECT 1 FROM pg_constraint
      WHERE conname = 'doc_receipts_items_pkey'
        AND conrelid = 'onec.doc_receipts_items'::regclass
    ) THEN
      ALTER TABLE onec.doc_receipts_items
      ADD CONSTRAINT doc_receipts_items_pkey PRIMARY KEY (document_id, line_no);
    END IF;
  END IF;

  IF to_regclass('onec.doc_receipts_services') IS NOT NULL THEN
    ALTER TABLE onec.doc_receipts_services ADD COLUMN IF NOT EXISTS line_no integer;
    WITH x AS (
      SELECT ctid, ROW_NUMBER() OVER (PARTITION BY document_id ORDER BY created_at, service_id, ctid) AS rn
      FROM onec.doc_receipts_services
      WHERE line_no IS NULL
    )
    UPDATE onec.doc_receipts_services t
    SET line_no = x.rn
    FROM x
    WHERE t.ctid = x.ctid;

    ALTER TABLE onec.doc_receipts_services DROP CONSTRAINT IF EXISTS doc_services_pkey;
    ALTER TABLE onec.doc_receipts_services DROP CONSTRAINT IF EXISTS doc_receipts_services_pkey;
    ALTER TABLE onec.doc_receipts_services ALTER COLUMN line_no SET NOT NULL;

    IF NOT EXISTS (
      SELECT 1 FROM pg_constraint
      WHERE conname = 'doc_receipts_services_pkey'
        AND conrelid = 'onec.doc_receipts_services'::regclass
    ) THEN
      ALTER TABLE onec.doc_receipts_services
      ADD CONSTRAINT doc_receipts_services_pkey PRIMARY KEY (document_id, line_no);
    END IF;
  END IF;
END $$;
`);

// =====================================================
// 1С: РЕАЛИЗАЦИЯ doc_sales + doc_items/doc_services
// =====================================================
await pool.query(`
  CREATE TABLE IF NOT EXISTS onec.doc_sales (
    document_id text PRIMARY KEY,
    document_number text,
    document_posted boolean,
    document_date timestamptz,
    organization_bin text,
    organization_name text,
    warehouse_id text,
    warehouse_name text,
    counterparty_id text,
    counterparty_bin text,
    counterparty_name text,
    contract_id text,
    contract_name text,
    currency_name text,
    income_kpn text,
    settlement_account text,
    advance_account text,
    vat_enable boolean,
    vat_mode text,
    document_sum numeric(18,2),
    document_commentary text,
    document_author_name text,
    document_type text,
    advance_withheld numeric(18,2),
    guarantee_withheld numeric(18,2),
    penalty_withheld numeric(18,2),
    other_withheld numeric(18,2),
    target_entity text,
    action_required text,
    is_executed text,
    is_managerial text,
    id_dov text,
    dov_name text,
    deleted boolean DEFAULT false,
    created_at timestamptz DEFAULT now(),
    updated_at timestamptz DEFAULT now()
  );
`);

await pool.query(`
  CREATE TABLE IF NOT EXISTS onec.doc_sales_items (
    document_id text NOT NULL,
    line_no integer NOT NULL,
    item_id text,
    item_name text,
    quantity numeric(18,6),
    price numeric(18,2),
    amount numeric(18,2),
    vat_percent numeric(10,4),
    vat_amount numeric(18,2),
    amount_with_vat numeric(18,2),
    vat_account text,
    cost_account_bu text,
    cost_account_nu text,
    project_id text,
    project_name text,
    created_at timestamptz DEFAULT now(),
    updated_at timestamptz DEFAULT now(),
    PRIMARY KEY (document_id, line_no),
    CONSTRAINT doc_sales_items_document_fk
      FOREIGN KEY (document_id)
      REFERENCES onec.doc_sales(document_id)
      ON DELETE CASCADE
  );
`);

await pool.query(`
  CREATE TABLE IF NOT EXISTS onec.doc_sales_services (
    document_id text NOT NULL,
    line_no integer NOT NULL,
    service_id text,
    service_name text,
    service_content text,
    quantity numeric(18,6),
    price numeric(18,2),
    amount numeric(18,2),
    vat_percent numeric(10,4),
    vat_amount numeric(18,2),
    amount_with_vat numeric(18,2),
    vat_account text,
    cost_account_bu text,
    cost_account_nu text,
    project_id text,
    project_name text,
    created_at timestamptz DEFAULT now(),
    updated_at timestamptz DEFAULT now(),
    PRIMARY KEY (document_id, line_no),
    CONSTRAINT doc_sales_services_document_fk
      FOREIGN KEY (document_id)
      REFERENCES onec.doc_sales(document_id)
      ON DELETE CASCADE
  );
`);

await pool.query(`
DO $$
BEGIN
  IF to_regclass('onec.doc_sales_items') IS NOT NULL THEN
    ALTER TABLE onec.doc_sales_items ADD COLUMN IF NOT EXISTS line_no integer;
    WITH x AS (
      SELECT ctid, ROW_NUMBER() OVER (PARTITION BY document_id ORDER BY created_at, item_id, ctid) AS rn
      FROM onec.doc_sales_items
      WHERE line_no IS NULL
    )
    UPDATE onec.doc_sales_items t
    SET line_no = x.rn
    FROM x
    WHERE t.ctid = x.ctid;

    ALTER TABLE onec.doc_sales_items DROP CONSTRAINT IF EXISTS doc_sales_items_pkey;
    ALTER TABLE onec.doc_sales_items ALTER COLUMN line_no SET NOT NULL;

    IF NOT EXISTS (
      SELECT 1 FROM pg_constraint
      WHERE conname = 'doc_sales_items_pkey'
        AND conrelid = 'onec.doc_sales_items'::regclass
    ) THEN
      ALTER TABLE onec.doc_sales_items
      ADD CONSTRAINT doc_sales_items_pkey PRIMARY KEY (document_id, line_no);
    END IF;
  END IF;

  IF to_regclass('onec.doc_sales_services') IS NOT NULL THEN
    ALTER TABLE onec.doc_sales_services ADD COLUMN IF NOT EXISTS line_no integer;
    WITH x AS (
      SELECT ctid, ROW_NUMBER() OVER (PARTITION BY document_id ORDER BY created_at, service_id, ctid) AS rn
      FROM onec.doc_sales_services
      WHERE line_no IS NULL
    )
    UPDATE onec.doc_sales_services t
    SET line_no = x.rn
    FROM x
    WHERE t.ctid = x.ctid;

    ALTER TABLE onec.doc_sales_services DROP CONSTRAINT IF EXISTS doc_sales_services_pkey;
    ALTER TABLE onec.doc_sales_services ALTER COLUMN line_no SET NOT NULL;

    IF NOT EXISTS (
      SELECT 1 FROM pg_constraint
      WHERE conname = 'doc_sales_services_pkey'
        AND conrelid = 'onec.doc_sales_services'::regclass
    ) THEN
      ALTER TABLE onec.doc_sales_services
      ADD CONSTRAINT doc_sales_services_pkey PRIMARY KEY (document_id, line_no);
    END IF;
  END IF;
END $$;
`);

// =====================================================
// 1С: ПЛАТЕЖНОЕ ПОРУЧЕНИЕ ВХОДЯЩЕЕ + payment_transcript
// =====================================================
await pool.query(`
  CREATE TABLE IF NOT EXISTS onec.doc_incomingpaymentorder (
    document_id text PRIMARY KEY,
    document_number text,
    document_posted boolean,
    document_date timestamptz,
    organization_bin text,
    organization_name text,
    paid boolean,
    document_author_name text,
    responsible text,
    operation_type text,
    currency_name text,
    document_commentary text,
    statement_date date,
    document_sum numeric(18,2),
    cash_flow_item text,
    bank_account text,
    counterparty_account text,
    organization_account text,
    purpose_of_payment text,
    incoming_doc_date date,
    incoming_doc_number text,
    advance text,
    counterparty_id text,
    counterparty_bin text,
    counterparty_name text,
    deleted boolean DEFAULT false,
    created_at timestamptz DEFAULT now(),
    updated_at timestamptz DEFAULT now()
  );
`);

await pool.query(`
  CREATE TABLE IF NOT EXISTS onec.doc_incomingpaymentorder_payment_transcript (
    document_id text NOT NULL,
    line_no integer NOT NULL,
    contract_id text,
    contract_name text,
    doc_deal text,
    settlement_rate numeric(18,6),
    payment_amount numeric(18,2),
    frequency_settlements numeric(18,6),
    settlement_amount numeric(18,2),
    vat_percent numeric(10,4),
    vat_amount numeric(18,2),
    cash_flow_item text,
    project_id text,
    project_name text,
    created_at timestamptz DEFAULT now(),
    updated_at timestamptz DEFAULT now(),
    PRIMARY KEY (document_id, line_no),
    CONSTRAINT incomingpaymentorder_transcript_fk
      FOREIGN KEY (document_id)
      REFERENCES onec.doc_incomingpaymentorder(document_id)
      ON DELETE CASCADE
  );
`);

await pool.query(`
  CREATE TABLE IF NOT EXISTS onec.doc_incomingpaymentorder_payment_return_other (
    document_id text NOT NULL,
    line_no integer NOT NULL,
    return_sum numeric(18,2),
    doc_return text,
    created_at timestamptz DEFAULT now(),
    updated_at timestamptz DEFAULT now(),
    PRIMARY KEY (document_id, line_no),
    CONSTRAINT incomingpaymentorder_return_other_fk
      FOREIGN KEY (document_id)
      REFERENCES onec.doc_incomingpaymentorder(document_id)
      ON DELETE CASCADE
  );
`);

// =====================================================
// 1С: КОРРЕКТИРОВКА ДОЛГА doc_debt_adjustment + debt_amounts
// =====================================================
await pool.query(`
  CREATE TABLE IF NOT EXISTS onec.doc_debt_adjustment (
    document_id text PRIMARY KEY,
    document_number text,
    document_date timestamptz,
    document_posted boolean,
    currency_name text,
    counterparty_id text,
    counterparty_bin text,
    counterparty_name text,
    document_commentary text,
    counterparty_id_debitor text,
    counterparty_bin_debitor text,
    counterparty_name_debitor text,
    counterparty_id_creditor text,
    counterparty_bin_creditor text,
    counterparty_name_creditor text,
    multiplicity numeric(18,6),
    rate_of_document numeric(18,6),
    organization_bin text,
    organization_name text,
    responsible text,
    consider_kpn boolean,
    management_act text,
    deleted boolean DEFAULT false,
    created_at timestamptz DEFAULT now(),
    updated_at timestamptz DEFAULT now()
  );
`);

await pool.query(`
  CREATE TABLE IF NOT EXISTS onec.doc_debt_adjustment_debt_amounts (
    document_id text NOT NULL,
    line_no integer NOT NULL,
    contract_id text,
    contract_name text,
    deal text,
    sum numeric(18,2),
    settlement_amount numeric(18,2),
    settlement_rate numeric(18,6),
    frequency_settlements numeric(18,6),
    type_of_debt text,
    sum_of_nu numeric(18,2),
    project_id text,
    project_name text,
    created_at timestamptz DEFAULT now(),
    updated_at timestamptz DEFAULT now(),
    PRIMARY KEY (document_id, line_no),
    CONSTRAINT debt_adjustment_amounts_fk
      FOREIGN KEY (document_id)
      REFERENCES onec.doc_debt_adjustment(document_id)
      ON DELETE CASCADE
  );
`);

// Индексы для новых таблиц и сортировки по новым данным сверху
await pool.query(`ALTER TABLE onec.doc_receipts ADD COLUMN IF NOT EXISTS dov_name text;`);
await pool.query(`ALTER TABLE onec.doc_sales ADD COLUMN IF NOT EXISTS dov_name text;`);

await pool.query(`CREATE INDEX IF NOT EXISTS doc_sales_created_at_idx ON onec.doc_sales (created_at DESC);`);
await pool.query(`CREATE INDEX IF NOT EXISTS doc_incomingpaymentorder_created_at_idx ON onec.doc_incomingpaymentorder (created_at DESC);`);
await pool.query(`CREATE INDEX IF NOT EXISTS doc_outgoingpaymentorder_created_at_idx ON onec.doc_outgoingpaymentorder (created_at DESC);`);
await pool.query(`CREATE INDEX IF NOT EXISTS doc_debt_adjustment_created_at_idx ON onec.doc_debt_adjustment (created_at DESC);`);
await pool.query(`CREATE INDEX IF NOT EXISTS doc_receipts_created_at_idx ON onec.doc_receipts (created_at DESC);`);


// =====================================================
// LZK: последовательные IDPLXK и служебные поля ПТО
// =====================================================
await pool.query(`
  CREATE SEQUENCE IF NOT EXISTS lzk.plxk_seq START 1;
`);

  await pool.query(`
    ALTER TABLE lzk.supply
    ADD COLUMN IF NOT EXISTS ordered_qty numeric(18,6) DEFAULT 0;
  `);

  await pool.query(`
    ALTER TABLE lzk.supply
    ADD COLUMN IF NOT EXISTS received_qty numeric(18,6) DEFAULT 0;
  `);

  await pool.query(`ALTER TABLE lzk.supply
    ADD COLUMN IF NOT EXISTS comparison_protocol text,
    ADD COLUMN IF NOT EXISTS supplier_name text,
    ADD COLUMN IF NOT EXISTS contract_details text,
    ADD COLUMN IF NOT EXISTS unit_price numeric(18,5),
    ADD COLUMN IF NOT EXISTS delivery_cost numeric(18,2),
    ADD COLUMN IF NOT EXISTS payment_invoice text,
    ADD COLUMN IF NOT EXISTS delivery_terms text,
    ADD COLUMN IF NOT EXISTS payment_terms text,
    ADD COLUMN IF NOT EXISTS destination_warehouse_mol text,
    ADD COLUMN IF NOT EXISTS onec_receipt_status text,
    ADD COLUMN IF NOT EXISTS purchase_status_note text,
    ADD COLUMN IF NOT EXISTS documents_esf text;`);

  // Цена за единицу: 5 знаков после запятой для уже существующей базы.
  // ADD COLUMN IF NOT EXISTS не меняет тип существующего столбца.
  await pool.query(`
    ALTER TABLE lzk.supply
    ALTER COLUMN unit_price TYPE numeric(18,5);
  `);

  await pool.query(`
    ALTER TABLE lzk.limits
    ADD COLUMN IF NOT EXISTS fact_received numeric(18,6) DEFAULT 0;
  `);

  await pool.query(`
    ALTER TABLE lzk.limits
    ADD COLUMN IF NOT EXISTS note text;
  `);


await pool.query(`
  ALTER TABLE lzk.requests
  ADD COLUMN IF NOT EXISTS pto_date timestamptz;
`);

await pool.query(`
  ALTER TABLE lzk.requests
  ADD COLUMN IF NOT EXISTS updated_at timestamptz DEFAULT NOW();
`);

await pool.query(`
  SELECT setval(
    'lzk.plxk_seq',
    GREATEST(
      COALESCE(
        (
          SELECT MAX(
            NULLIF(regexp_replace(idplxk, '\\D', '', 'g'), '')::bigint
          )
          FROM lzk.supply
          WHERE COALESCE(trim(idplxk), '') <> ''
        ),
        0
      ),
      1
    ),
    COALESCE(
      (
        SELECT MAX(
          NULLIF(regexp_replace(idplxk, '\\D', '', 'g'), '')::bigint
        )
        FROM lzk.supply
        WHERE COALESCE(trim(idplxk), '') <> ''
      ),
      0
    ) > 0
  );
`);



// =====================================================
// ALATAU CITY BANK: САЛЬДО СЧЕТОВ
// =====================================================
await pool.query(`
  CREATE TABLE IF NOT EXISTS public.account_saldo (
    id bigserial PRIMARY KEY,
    company_id text NOT NULL,
    iban text NOT NULL,
    account_type text,
    account_status text,
    date_from date NOT NULL,
    date_to date NOT NULL,
    statement_date timestamptz,
    balance_in numeric(24,2),
    balance_in_currency text,
    balance_out numeric(24,2),
    balance_out_currency text,
    balance_in_lcy numeric(24,2),
    balance_in_lcy_currency text,
    balance_out_lcy numeric(24,2),
    balance_out_lcy_currency text,
    received_at timestamptz NOT NULL DEFAULT now(),
    raw_json jsonb NOT NULL DEFAULT '{}'::jsonb,
    UNIQUE (company_id, iban, date_from, date_to)
  );
`);

await pool.query(`
  CREATE INDEX IF NOT EXISTS account_saldo_date_idx
  ON public.account_saldo (date_to DESC, iban);
`);


// =====================================================
// КАЗНАЧЕЙСТВО: статус платежа и ручной приоритет
// Данные самой заявки НЕ дублируются — берутся из Реестра.
// =====================================================
await pool.query(`
  CREATE TABLE IF NOT EXISTS public.treasury_queue (
    zvk_row_id bigint PRIMARY KEY,
    payment_status text NOT NULL DEFAULT 'Стандарт',
    sort_order integer NOT NULL DEFAULT 1000,
    updated_by text,
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT treasury_queue_status_chk
      CHECK (payment_status IN ('Грос', 'Стандарт', 'Пауза'))
  );
`);

await pool.query(`
  ALTER TABLE public.treasury_queue
  ADD COLUMN IF NOT EXISTS payment_person text;
`);

await pool.query(`
  CREATE INDEX IF NOT EXISTS treasury_queue_sort_idx
  ON public.treasury_queue (payment_status, sort_order, zvk_row_id);
`);

   console.log("DB init OK ✅");
}

initDb().catch((e) => console.error("DB init error:", e));

// =====================================================
// Health
// =====================================================
app.get("/", (req, res) => res.send("Service-NS API работает 🚀 v-fixed-full-2"));

app.get("/db-ping", async (req, res) => {
  try {
    const r = await pool.query("SELECT NOW() as now");
    res.json({ ok: true, now: r.rows[0].now });
  } catch (e) {
    res.status(500).json({ ok: false, error: e.message });
  }
});

app.post("/register", async (req, res) => {
  try {
    const {
      email,
      login,
      password,
      phone,
      last_name,
      first_name,
      middle_name
    } = req.body || {};

    const emailNorm = normalizeEmail(email);
    const loginNorm = String(login || "").trim().toLowerCase();
const loginOriginal = String(login || "").trim();

if (/[А-Яа-яЁё]/.test(loginOriginal)) {
  return res.status(400).json({
    success: false,
    message: "В логине нельзя использовать русские буквы"
  });
}

if (!/^[A-Za-z]_[A-Za-z]+$/.test(loginOriginal)) {
  return res.status(400).json({
    success: false,
    message:
      "Логин должен быть в формате A_Sagyndyk: первая буква фамилии, затем _ и имя"
  });
}
    const pass = String(password || "").trim();

    if (!emailNorm) {
      return res.status(400).json({ success:false, message:"Почта обязательна" });
    }

    if (!loginNorm) {
      return res.status(400).json({ success:false, message:"Логин обязателен" });
    }

    if (!pass) {
      return res.status(400).json({ success:false, message:"Пароль обязателен" });
    }

    if (!first_name || !last_name) {
      return res.status(400).json({ success:false, message:"Имя и фамилия обязательны" });
    }

    const emailExists = await pool.query(
      `SELECT id FROM public.users WHERE lower(trim(email)) = $1 LIMIT 1`,
      [emailNorm]
    );

    if (emailExists.rowCount > 0) {
      return res.status(400).json({
        success:false,
        message:"Пользователь с такой почтой уже существует"
      });
    }

    const loginExists = await pool.query(
      `SELECT id FROM public.users WHERE lower(trim(login)) = $1 LIMIT 1`,
      [loginNorm]
    );

    if (loginExists.rowCount > 0) {
      return res.status(400).json({
        success:false,
        message:"Пользователь с таким логином уже существует"
      });
    }

const r = await pool.query(`
  INSERT INTO public.users (
    email,
    login,
    password,
    phone,
    last_name,
    first_name,
    middle_name,
    role_ft,
    role_hr,
    is_active
  )
  VALUES ($1,$2,$3,$4,$5,$6,$7,NULL,NULL,true)
  RETURNING id, email, login, role_ft, role_hr, first_name, last_name
`, [
      emailNorm,
      loginNorm,
      pass,
      phone ? String(phone).trim() : null,
      last_name ? String(last_name).trim() : null,
      first_name ? String(first_name).trim() : null,
      middle_name ? String(middle_name).trim() : null
    ]);

    return res.json({
      success:true,
      user:r.rows[0]
    });

  } catch (e) {
    console.error("REGISTER ERROR:", e);
    return res.status(500).json({
      success:false,
      message:"Ошибка сервера"
    });
  }
});


// Подтверждение серверной сессии. Сам login в теле запроса не является авторизацией.
function hashFtAuthToken(token) {
  return crypto.createHash('sha256').update(String(token)).digest('hex');
}
async function getAuthenticatedFtUser(req, db = pool) {
  const match = String(req.get('authorization') || '').match(/^Bearer\s+([A-Za-z0-9_-]{32,256})$/i);
  if (!match) return null;
  const result = await db.query(`
    SELECT u.login, u.role_ft, u.role_hr
    FROM public.app_sessions s
    JOIN public.users u ON lower(trim(u.login)) = lower(trim(s.user_login))
    WHERE s.token_hash = $1 AND s.expires_at > NOW() AND u.is_active = true
    LIMIT 1
  `, [hashFtAuthToken(match[1])]);
  return result.rows[0] || null;
}
async function getAuthenticatedFtUserOrLogin(req, loginValue, db = pool) {
  // SECURITY: Login alone is not proof of identity. Only a valid Bearer token is accepted.
  // The loginValue parameter remains for compatibility with existing call sites.
  const byToken = await getAuthenticatedFtUser(req, db);
  if (!byToken) return null;
  if (loginValue && String(loginValue).trim().toLowerCase() !== String(byToken.login).trim().toLowerCase()) {
    return null;
  }
  return byToken;
}


// История примечаний только для Панели снабженца.
// Существующее r.note сохраняется как legacy и не редактируется этим API.
app.get('/lzk/request-notes', async (req, res) => {
  try {
    const user = await getAuthenticatedFtUser(req);
    if (!user) return res.status(401).json({success:false,error:'AUTH_REQUIRED'});
    const id = String(req.query.idzlzk || '').trim().toUpperCase();
    if (!/^ZLZK\d+$/.test(id)) return res.status(400).json({success:false,error:'INVALID_ZLZK'});
    const found = await pool.query('SELECT idzlzk,initiator,note FROM lzk.requests WHERE idzlzk=$1 LIMIT 1',[id]);
    if (!found.rowCount) return res.status(404).json({success:false,error:'ZLZK_NOT_FOUND'});
    const access = await pool.query('SELECT role_lzk FROM public.users WHERE lower(trim(login))=lower($1) LIMIT 1',[user.login]);
    const role = String(access.rows[0]?.role_lzk || '').trim().toLowerCase();
    if (String(found.rows[0].initiator || '').trim().toLowerCase() !== String(user.login).toLowerCase() && !['admin','editor','supervisor','supplier','operator','pto'].includes(role) && String(user.login).toLowerCase() !== 'z_karlygash')
      return res.status(403).json({success:false,error:'NO_RIGHTS'});
    const notes = await pool.query('SELECT id,author_login,note,created_at FROM lzk.request_note_history WHERE idzlzk=$1 ORDER BY id ASC',[id]);
    return res.json({success:true,idzlzk:id,legacy_note:found.rows[0].note || '',rows:notes.rows});
  } catch (e) { console.error('LZK NOTE LIST:',e); return res.status(500).json({success:false,error:e.message}); }
});
app.post('/lzk/request-notes', async (req, res) => {
  const client = await pool.connect();
  try {
    const user = await getAuthenticatedFtUser(req,client);
    if (!user) return res.status(401).json({success:false,error:'AUTH_REQUIRED'});
    const id = String(req.body?.idzlzk || '').trim().toUpperCase();
    const note = String(req.body?.note || '').trim();
    if (!/^ZLZK\d+$/.test(id) || !note || note.length > 4000) return res.status(400).json({success:false,error:'INVALID_NOTE'});
    await client.query('BEGIN');
    const found = await client.query('SELECT initiator FROM lzk.requests WHERE idzlzk=$1 FOR UPDATE',[id]);
    if (!found.rowCount) {await client.query('ROLLBACK');return res.status(404).json({success:false,error:'ZLZK_NOT_FOUND'});}
    const access = await client.query('SELECT role_lzk FROM public.users WHERE lower(trim(login))=lower($1) LIMIT 1',[user.login]);
    const role = String(access.rows[0]?.role_lzk || '').trim().toLowerCase();
    if (String(found.rows[0].initiator || '').trim().toLowerCase() !== String(user.login).toLowerCase() && !['admin','editor','supervisor','supplier','operator','pto'].includes(role) && String(user.login).toLowerCase() !== 'z_karlygash') {
      await client.query('ROLLBACK');return res.status(403).json({success:false,error:'NO_RIGHTS'});
    }
    const saved = await client.query('INSERT INTO lzk.request_note_history (idzlzk,author_login,note) VALUES ($1,$2,$3) RETURNING id,author_login,note,created_at',[id,user.login,note]);
    await client.query('COMMIT');
    return res.json({success:true,row:saved.rows[0]});
  } catch (e) {try {await client.query('ROLLBACK');}catch(_){} console.error('LZK NOTE ADD:',e);return res.status(500).json({success:false,error:e.message});}
  finally {client.release();}
});

app.post("/login", async (req, res) => {
  try {
    const { login, password } = req.body || {};

    if (!login || !password) {
      return res.status(400).json({
        success: false,
        message: "Логин и пароль обязательны"
      });
    }

    const q = `
      SELECT *
      FROM public.users
      WHERE lower(trim(login)) = lower(trim($1))
        AND is_active = true
      LIMIT 1
    `;

    const r = await pool.query(q, [login]);

    if (!r.rows.length) {
      return res.json({
        success: false,
        message: "Пользователь не найден"
      });
    }

    const user = r.rows[0];

    if (user.password !== password) {
      return res.json({
        success: false,
        message: "Неверный пароль"
      });
    }

const authToken = crypto.randomBytes(32).toString('hex');
await pool.query(`
  INSERT INTO public.app_sessions (token_hash, user_login, expires_at)
  VALUES ($1, $2, NOW() + INTERVAL '12 hours')
`, [hashFtAuthToken(authToken), user.login]);

return res.json({
  success: true,
  auth_token: authToken,
  user: {
    login: user.login,
    email: user.email,
    role_ft: user.role_ft,
    role_hr: user.role_hr,
    role_lzk: user.role_lzk,
    role_contracts: user.role_contracts,
    first_name: user.first_name,
    last_name: user.last_name
  }
});

  } catch (e) {
    console.error("LOGIN ERROR:", e);
    res.status(500).json({
      success: false,
      message: "Ошибка сервера"
    });
  }
});
app.get("/profile", async (req, res) => {
  try {
    const login = String(req.query.login || "").trim();

    if (!login) {
      return res.status(400).json({
        success: false,
        message: "Логин не передан"
      });
    }

    const q = await pool.query(`
SELECT
  id,
  login,
  email,
  phone,
  role_ft,
  role_hr,
  role_lzk,
  role_contracts,
  first_name,
  last_name,
  middle_name,
  is_active
FROM public.users
      WHERE lower(trim(login)) = lower(trim($1))
      LIMIT 1
    `, [login]);

    if (!q.rows.length) {
      return res.status(404).json({
        success: false,
        message: "Пользователь не найден"
      });
    }

    return res.json({
      success: true,
      user: q.rows[0]
    });

  } catch (e) {
    console.error("PROFILE ERROR:", e);
    return res.status(500).json({
      success: false,
      message: "Ошибка сервера"
    });
  }
});


app.get("/employees", async (req, res) => {
  try {
    const r = await pool.query(`
      SELECT
        id,
        email,
        phone,
        last_name,
        first_name,
        middle_name,
        organization_name,
        role_ft,
        role_hr,
        role_lzk,
        role_contracts,
        is_active,
        created_at,
        login
      FROM public.users
      ORDER BY id ASC;
    `);

    return res.json({
      success: true,
      rows: r.rows
    });

  } catch (e) {
    console.error("EMPLOYEES ERROR:", e);
    return res.status(500).json({
      success: false,
      message: "Ошибка сервера"
    });
  }
});

app.post("/update-user-roles", async (req, res) => {
  const client = await pool.connect();

  try {
    const { login, role_ft, role_hr, role_lzk, role_contracts, actor_login } = req.body || {};

    const loginNorm = String(login || "").trim();
    const actorLoginNorm = String(actor_login || "").trim();

    const newRoleFt = String(role_ft || "").trim().toLowerCase();
    const newRoleHr = String(role_hr || "").trim().toLowerCase();
    const newRoleLzk = String(role_lzk || "").trim().toLowerCase();
    const requestedContracts = role_contracts === undefined ? undefined : String(role_contracts || "").trim().toLowerCase();
    const allowedContracts = ["init", "law", "snab", "pto", "mech", "acc", "rp", "dirb", "dir", "fin", "admin", "obs"];
    const authenticated = await getAuthenticatedFtUserOrLogin(req, actorLoginNorm, client);
    if (!authenticated || String(authenticated.login).trim().toLowerCase() !== "admin") return res.status(403).json({success:false,message:"Требуется подтвержденная сессия администратора"});
    if (requestedContracts && !allowedContracts.includes(requestedContracts)) return res.status(400).json({success:false,message:"Недопустимая роль договоров"});

    const allowedRoles = [
  "initiator",
  "operator",
  "supervisor",
  "admin",
  "pto",
  "editor",
  "supplier"
];

    if (!loginNorm) {
      return res.status(400).json({
        success: false,
        message: "Не передан login"
      });
    }

    if (!actorLoginNorm) {
      return res.status(400).json({
        success: false,
        message: "Не передан actor_login"
      });
    }

    if (
      (newRoleFt && !allowedRoles.includes(newRoleFt)) ||
      (newRoleHr && !allowedRoles.includes(newRoleHr)) ||
      (newRoleLzk && !allowedRoles.includes(newRoleLzk))
    ) {
      return res.status(400).json({
        success: false,
        message: "Недопустимая роль"
      });
    }

    await client.query("BEGIN");

    const actorRes = await client.query(`
      SELECT id, login, role_ft, role_hr, role_lzk, role_contracts
      FROM public.users
      WHERE lower(trim(login)) = lower(trim($1))
      LIMIT 1
    `, [actorLoginNorm]);

    if (!actorRes.rows.length) {
      await client.query("ROLLBACK");
      return res.status(404).json({
        success: false,
        message: "Текущий пользователь не найден"
      });
    }

    const actor = actorRes.rows[0];
    const isMainAdmin = String(actor.login || "").trim().toLowerCase() === "admin";

    if (!isMainAdmin) {
      await client.query("ROLLBACK");
      return res.status(403).json({
        success: false,
        message: "Только пользователь admin может изменять роли"
      });
    }

    const userRes = await client.query(`
      SELECT id, login, role_ft, role_hr, role_lzk, role_contracts
      FROM public.users
      WHERE lower(trim(login)) = lower(trim($1))
      LIMIT 1 FOR UPDATE
    `, [loginNorm]);

    if (!userRes.rows.length) {
      await client.query("ROLLBACK");
      return res.status(404).json({
        success: false,
        message: "Пользователь не найден"
      });
    }

    const user = userRes.rows[0];

    const oldRoleFt = String(user.role_ft || "").trim().toLowerCase();
    const oldRoleHr = String(user.role_hr || "").trim().toLowerCase();
    const oldRoleLzk = String(user.role_lzk || "").trim().toLowerCase();
    const oldRoleContracts = String(user.role_contracts || "").trim().toLowerCase();
    const newRoleContracts = requestedContracts === undefined ? oldRoleContracts : requestedContracts;

    if (
      oldRoleFt === newRoleFt &&
      oldRoleHr === newRoleHr &&
      oldRoleLzk === newRoleLzk && oldRoleContracts === newRoleContracts
    ) {
      await client.query("ROLLBACK");
      return res.json({
        success: true,
        message: "Изменений нет",
        row: {
          id: user.id,
          login: user.login,
          role_ft: user.role_ft,
          role_hr: user.role_hr,
          role_lzk: user.role_lzk,
          role_contracts: user.role_contracts
        }
      });
    }

    const updRes = await client.query(`
      UPDATE public.users
      SET role_ft = NULLIF($1, ''),
          role_hr = NULLIF($2, ''),
          role_lzk = NULLIF($3, ''),
          role_contracts = NULLIF($4, '')
      WHERE lower(trim(login)) = lower(trim($5))
      RETURNING id, login, role_ft, role_hr, role_lzk, role_contracts
    `, [newRoleFt, newRoleHr, newRoleLzk, newRoleContracts, loginNorm]);

    if (oldRoleFt !== newRoleFt || oldRoleHr !== newRoleHr || oldRoleLzk !== newRoleLzk) {
    await client.query(`
      INSERT INTO public.user_role_history
      (
        login,
        old_role_ft,
        new_role_ft,
        old_role_hr,
        new_role_hr,
        old_role_lzk,
        new_role_lzk,
        changed_at
      )
      VALUES ($1, $2, $3, $4, $5, $6, $7, NOW())
    `, [
      user.login,
      oldRoleFt || null,
      newRoleFt,
      oldRoleHr || null,
      newRoleHr,
      oldRoleLzk || null,
      newRoleLzk
    ]);
    }

    await client.query("COMMIT");

    return res.json({
      success: true,
      message: "Роли успешно обновлены",
      row: updRes.rows[0]
    });

  } catch (e) {
    try {
      await client.query("ROLLBACK");
    } catch (_) {}

    console.error("update-user-roles error:", e);

    return res.status(500).json({
      success: false,
      message: "Ошибка сервера"
    });

  } finally {
    client.release();
  }
});


app.get("/user-role-history", async (req, res) => {
  try {
    const login = String(req.query.login || "").trim();

    if (!login) {
      return res.status(400).json({
        success: false,
        message: "login required"
      });
    }

const r = await pool.query(
  `
  SELECT
    id,
    login,
    old_role_ft,
    new_role_ft,
    old_role_hr,
    new_role_hr,
    old_role_lzk,
    new_role_lzk,
    changed_at
  FROM public.user_role_history
  WHERE lower(trim(login)) = lower(trim($1))
  ORDER BY changed_at DESC, id DESC
  `,
  [login]
);

    return res.json({
      success: true,
      rows: r.rows
    });
  } catch (e) {
    console.error("USER-ROLE-HISTORY ERROR:", e);
    return res.status(500).json({
      success: false,
      message: "Ошибка сервера"
    });
  }
});

app.post("/forgot-password", async (req, res) => {
  try {
    const { email } = req.body || {};
    const emailNorm = normalizeEmail(email);

    if (!emailNorm) {
      return res.status(400).json({
        success: false,
        message: "Укажите почту"
      });
    }

    const userRes = await pool.query(`
      SELECT id, email, first_name
      FROM public.users
      WHERE lower(trim(email)) = $1
      LIMIT 1
    `, [emailNorm]);

    if (!userRes.rowCount) {
      return res.status(404).json({
        success: false,
        message: "Пользователь с такой почтой не найден"
      });
    }

    const user = userRes.rows[0];
    const tempPassword = generateTempPassword(8);

    await pool.query(`
      UPDATE public.users
      SET password = $2
      WHERE id = $1
    `, [user.id, tempPassword]);

    await mailTransporter.sendMail({
      from: `"Service NS" <${MAIL_USER}>`,
      to: user.email,
      subject: "Сброс пароля — Service NS",
      text:
        `Здравствуйте${user.first_name ? ", " + user.first_name : ""}!\n\n` +
        `Ваш временный пароль: ${tempPassword}\n\n` +
        `Используйте его для входа в систему.\n` +
        `После входа рекомендуется сменить пароль.\n\n` +
        `Service NS`,
      html:
        `<p>Здравствуйте${user.first_name ? ", " + user.first_name : ""}!</p>` +
        `<p>Ваш временный пароль: <b>${tempPassword}</b></p>` +
        `<p>Используйте его для входа в систему.</p>` +
        `<p>После входа рекомендуется сменить пароль.</p>` +
        `<p><b>Service NS</b></p>`
    });

    return res.json({
      success: true,
      message: "Новый пароль отправлен на почту"
    });

  } catch (e) {
    console.error("FORGOT-PASSWORD ERROR:", e);
    return res.status(500).json({
      success: false,
      message: "Не удалось отправить письмо"
    });
  }
});
// =====================================================
// GET FT
// =====================================================
app.get("/ft", async (req, res) => {
  try {
    const limit = Math.min(Number(req.query.limit || 500), 500);
    const login = String(req.query.login || "").trim();
    const isAdmin = String(req.query.is_admin || "0") === "1";
    const isAll   = String(req.query.is_all   || "0") === "1"; // ✅ НОВОЕ
    if (!login) return res.status(400).json({ success: false, error: "login is required" });

    const qAdmin = `
      SELECT f.*
      FROM ft f
      ORDER BY COALESCE(NULLIF(substring(f.id_ft from '\\d+'), ''), '0')::int DESC
      LIMIT $1
    `;

    const qUser = `
      SELECT f.*
      FROM ft f
      WHERE lower(trim(f.input_name)) = lower(trim($2))
      ORDER BY COALESCE(NULLIF(substring(f.id_ft from '\\d+'), ''), '0')::int DESC
      LIMIT $1
    `;

     const r = (isAdmin || isAll)
      ? await pool.query(qAdmin, [limit])
      : await pool.query(qUser, [limit, login]);

    res.json({ success: true, rows: r.rows, admin: isAdmin });
  } catch (e) {
    console.error("GET FT ERROR:", e);
    res.status(500).json({ success: false, error: e.message });
  }
});

// =====================================================
// ✅ b_erkin, s_zhasulan и a_zaitova могут менять основные поля FT
// POST /ft-update-main
// =====================================================
app.post("/ft-update-main", async (req, res) => {
  try {
    const body = req.body || {};
    const actor = String(body.login || "").trim().toLowerCase();
    const idFt = String(body.id_ft || "").trim();

    if (!idFt) {
      return res.status(400).json({ success:false, error:"id_ft required" });
    }

    // Доступ только b_erkin, s_zhasulan и a_zaitova.
    if (!["b_erkin", "s_zhasulan", "k_ermek", "a_zaitova"].includes(actor)) {
      return res.status(403).json({ success:false, error:"NO_RIGHTS" });
    }

    /*
     * ЗАЩИТА ОТ ОЧИСТКИ СТРОКИ:
     * массовое изменение Реестр/Оплачено не должно обновлять основные поля FT.
     * Даже если старый клиент повторно отправит пустую карточку, пустые строки
     * здесь НЕ заменят существующие значения в базе.
     */
    const textOrNull = (name) => {
      if (!Object.prototype.hasOwnProperty.call(body, name)) return null;
      const value = String(body[name] ?? "").trim();
      return value === "" ? null : value;
    };

    let sumValue = null;
    if (Object.prototype.hasOwnProperty.call(body, "sum_ft")) {
      const raw = String(body.sum_ft ?? "")
        .replace(/\s/g, "")
        .replace(",", ".")
        .trim();

      if (raw !== "") {
        const parsed = Number(raw);
        if (!Number.isFinite(parsed)) {
          return res.status(400).json({ success:false, error:"sum_ft must be number" });
        }
        sumValue = parsed;
      }
    }

    // Количество и итог счёта ЛЗК изменяются только через согласование ЗЛЗК
    // и ввод цены; общий /ft-update-main не может заменить рассчитанную сумму.
    if (sumValue !== null) {
      const locked = await pool.query(`SELECT 1 FROM public.ft f WHERE f.id_ft=$1
        AND (COALESCE(f.source_type,'MANUAL')='LZK'
          OR EXISTS(SELECT 1 FROM public.ft_lzk_basis b WHERE b.id_ft=f.id_ft))`,[idFt]);
      if (locked.rowCount) return res.status(409).json({success:false,error:'LZK_FT_AMOUNT_IS_CALCULATED_FROM_PRICE'});
    }
    const r = await pool.query(`
      UPDATE public.ft
      SET
        legal_entity    = COALESCE($2, legal_entity),
        "object"    = COALESCE($3, "object"),
        contractor  = COALESCE($4, contractor),
        pay_purpose = COALESCE($5, pay_purpose),
        dds_article = COALESCE($6, dds_article),
        contract_no = COALESCE($7, contract_no),
        invoice_no  = COALESCE($8, invoice_no),
        sum_ft      = COALESCE($9, sum_ft)
      WHERE id_ft = $1
      RETURNING *
    `, [
      idFt,
      textOrNull("legal_entity"),
      textOrNull("object"),
      textOrNull("contractor"),
      textOrNull("pay_purpose"),
      textOrNull("dds_article"),
      textOrNull("contract_no"),
      textOrNull("invoice_no"),
      sumValue
    ]);

    if (!r.rowCount) {
      return res.status(404).json({ success:false, error:"FT_NOT_FOUND" });
    }

    // При изменении Дивизиона Источник Див синхронизируется автоматически.
    await pool.query(
      `
      INSERT INTO public.zvk_status
        (zvk_row_id, status_time, src_d)
      SELECT
        z.id,
        NOW(),
        f.legal_entity
      FROM public.zvk z
      JOIN public.ft f ON f.id_ft = z.id_ft
      WHERE z.id_ft = $1
      ON CONFLICT (zvk_row_id)
      DO UPDATE SET
        status_time = NOW(),
        src_d = EXCLUDED.src_d
      `,
      [idFt]
    );

    return res.json({ success:true, row:r.rows[0] });

  } catch (e) {
    console.error("FT-UPDATE-MAIN ERROR:", e);
    return res.status(500).json({ success:false, error:e.message });
  }
});

// =====================================================
// SAVE (история) — /zvk-save
// ✅ Пока ПОСЛЕДНЯЯ строка цикла НЕ оплачена -> пишем в тот же id_zvk
// ✅ Если ПОСЛЕДНЯЯ строка оплачена -> создаём новый id_zvk
// ✅ Возвращает zvk_row_id (это zvk.id)
// =====================================================
// =====================================================
// SAVE (история) — /zvk-save
// ✅ Права:
//    - Админ / is_all (R_Kasymkhan) → может создавать/менять всем
//    - Инициатор / Оператор → может создавать/менять ТОЛЬКО свои FT (ft.input_name == login)
// ✅ Пока ПОСЛЕДНЯЯ строка цикла НЕ оплачена -> пишем в тот же id_zvk
// ✅ Если ПОСЛЕДНЯЯ строка оплачена -> создаём новый id_zvk
// ✅ Возвращает zvk_row_id (это zvk.id)
// =====================================================

// helpers (если их ещё нет выше по файлу)
function isTruthy(v){
  return v === true || v === 1 || v === "1" || String(v).toLowerCase() === "true";
}
function normLogin(v){
  return String(v || "").trim().toLowerCase();
}
async function canEditFtByLogin(poolOrClient, id_ft, login){
  const ft = String(id_ft || "").trim();
  const lg = normLogin(login);
  if (!ft || !lg) return false;

  const r = await poolOrClient.query(
    `
    SELECT 1
    FROM public.ft f
    LEFT JOIN public.users u
      ON lower(trim(u.login)) = $2
    WHERE f.id_ft = $1
      AND (
        lower(trim(f.input_name)) = $2

        OR lower(
          regexp_replace(trim(f.input_name), '\\s+', ' ', 'g')
        ) = lower(
          regexp_replace(
            trim(concat_ws(' ', u.last_name, u.first_name, u.middle_name)),
            '\\s+',
            ' ',
            'g'
          )
        )

        OR lower(
          regexp_replace(trim(f.input_name), '\\s+', ' ', 'g')
        ) = lower(
          regexp_replace(
            trim(concat_ws(' ', u.first_name, u.last_name, u.middle_name)),
            '\\s+',
            ' ',
            'g'
          )
        )

        OR lower(trim(f.input_name)) = lower(trim(COALESCE(u.email, '')))
      )
    LIMIT 1
    `,
    [ft, lg]
  );

  return r.rowCount > 0;
}

function getDivisionPayRule(login) {
  const lg = String(login || "").trim().toLowerCase();

  if (lg === "s_zhasulan") {
    return {
      mode: "only",
      divisions: ["СК Жилой дом", "ИП КСС", "Smart Estate", "Sapa asphalt"]
    };
  }

  if (lg === "k_arailym") {
    return {
      mode: "except",
      divisions: ["СК Жилой дом", "ИП КСС", "Smart Estate", "Sapa asphalt"]
    };
  }

  return null;
}

function canSetPaid(login, roleFt) {
  const lg = String(login || "").trim().toLowerCase();
  const role = String(roleFt || "").trim().toLowerCase();

  return (
    lg === "s_zhasulan" ||
    lg === "k_arailym"
  );
}

async function canEditRowByLogin(poolOrClient, zvk_row_id, login) {
  
  const normalizedLogin = String(login || "").trim().toLowerCase();
  if (normalizedLogin === "s_zhasulan" || normalizedLogin === "k_ermek") {
    return true;
  }
const rid = Number(zvk_row_id);
  const lg = normLogin(login);

  if (!rid || Number.isNaN(rid) || !lg) return false;

  const r = await poolOrClient.query(
    `
    SELECT 1
    FROM public.zvk z
    JOIN public.ft f
      ON f.id_ft = z.id_ft
    LEFT JOIN public.users u
      ON lower(trim(u.login)) = $2
    WHERE z.id = $1
      AND (
        lower(trim(f.input_name)) = $2

        OR lower(
          regexp_replace(trim(f.input_name), '\\s+', ' ', 'g')
        ) = lower(
          regexp_replace(
            trim(concat_ws(' ', u.last_name, u.first_name, u.middle_name)),
            '\\s+',
            ' ',
            'g'
          )
        )

        OR lower(
          regexp_replace(trim(f.input_name), '\\s+', ' ', 'g')
        ) = lower(
          regexp_replace(
            trim(concat_ws(' ', u.first_name, u.last_name, u.middle_name)),
            '\\s+',
            ' ',
            'g'
          )
        )

        OR lower(trim(f.input_name)) = lower(trim(COALESCE(u.email, '')))
      )
    LIMIT 1
    `,
    [rid, lg]
  );

  return r.rowCount > 0;
}

const ISMAGULOV_LOGIN = "z_karlygash";

// Карлыгаш участвует в согласовании ТОЛЬКО по Статье ДДС.
// Объект и дивизион на маршрут согласования не влияют.

// Справочник Google Sheets:
// лист «Статья ДДС»
// столбец B = Статья ДДС
// столбец G = «Да», если согласует Исмагулов
const ISMAGULOV_DDS_SPREADSHEET_ID =
  process.env.ISMAGULOV_DDS_SPREADSHEET_ID ||
  "1nfp0EGfhEgLMJqR2GezKDApMuUTDSX6KCR5gmTmmaFg";

const ISMAGULOV_DDS_SHEET_NAME =
  process.env.ISMAGULOV_DDS_SHEET_NAME ||
  "Статья ДДС";

let ismagulovDdsCache = {
  loadedAt: 0,
  articles: new Set()
};

function normalizeRequestDds(value) {
  return String(value || "")
    .replace(/\u00A0/g, " ")
    .replace(/\s+/g, " ")
    .trim()
    .toLowerCase();
}

function parseSimpleCsv(text) {
  const rows = [];
  let row = [];
  let cell = "";
  let quoted = false;

  const input = String(text || "");

  for (let i = 0; i < input.length; i++) {
    const ch = input[i];

    if (quoted) {
      if (ch === '"') {
        if (input[i + 1] === '"') {
          cell += '"';
          i++;
        } else {
          quoted = false;
        }
      } else {
        cell += ch;
      }
      continue;
    }

    if (ch === '"') {
      quoted = true;
    } else if (ch === ",") {
      row.push(cell);
      cell = "";
    } else if (ch === "\n") {
      row.push(cell.replace(/\r$/, ""));
      rows.push(row);
      row = [];
      cell = "";
    } else {
      cell += ch;
    }
  }

  row.push(cell.replace(/\r$/, ""));
  if (row.some(v => String(v || "").trim() !== "")) {
    rows.push(row);
  }

  return rows;
}

async function loadIsmagulovDdsArticles() {
  const now = Date.now();

  if (now - ismagulovDdsCache.loadedAt < 5 * 60 * 1000) {
    return ismagulovDdsCache.articles;
  }

  const url =
    "https://docs.google.com/spreadsheets/d/" +
    ISMAGULOV_DDS_SPREADSHEET_ID +
    "/gviz/tq?tqx=out:csv&sheet=" +
    encodeURIComponent(ISMAGULOV_DDS_SHEET_NAME);

  try {
    const response = await fetch(url);

    if (!response.ok) {
      throw new Error("Google Sheets HTTP " + response.status);
    }

    const rows = parseSimpleCsv(await response.text());
    const articles = new Set();

    for (const row of rows) {
      const article = normalizeRequestDds(row[1]); // B
      const flag = String(row[6] || "").trim().toLowerCase(); // G

      if (article && flag === "да") {
        articles.add(article);
      }
    }

    ismagulovDdsCache = {
      loadedAt: now,
      articles
    };

    return articles;
  } catch (e) {
    console.error("ISMAGULOV DDS ERROR:", e.message);

    // Если лист недоступен, строка идёт Сулейменову.
    ismagulovDdsCache = {
      loadedAt: now,
      articles: new Set()
    };

    return ismagulovDdsCache.articles;
  }
}

function getRequestDdsCode(value) {
  const normalized = normalizeRequestDds(value);

  // Например:
  // «84. Расчеты с бюджетом...» -> «84»
  // Это защищает от небольших различий в тексте статьи.
  const match = normalized.match(/^\s*(\d+(?:\.\d+)*)\s*[.\-–—)]?/);
  return match ? match[1] : "";
}

const KARLYGASH_EXCLUDED_OBJECTS = new Set([
  "Кордай пос. (Мост через р.Шу на Каз-Кыр границе)",
  "Офис",
  "Офис Жетысу"
]);

function normalizeKarlygashObject(value) {
  return String(value || "")
    .replace(/\u00A0/g, " ")
    .replace(/\s+/g, " ")
    .trim();
}

async function rowNeedsIsmagulov(row) {
  // Карлыгаш согласует по Статье ДДС, НО не согласует три объекта-исключения.
  const currentObject = normalizeKarlygashObject(row?.object);

  if (KARLYGASH_EXCLUDED_OBJECTS.has(currentObject)) {
    return false;
  }

  const allowed = await loadIsmagulovDdsArticles();
  const currentArticle = normalizeRequestDds(row?.dds_article);

  if (allowed.has(currentArticle)) {
    return true;
  }

  const currentCode = getRequestDdsCode(currentArticle);
  if (!currentCode) {
    return false;
  }

  for (const allowedArticle of allowed) {
    if (getRequestDdsCode(allowedArticle) === currentCode) {
      return true;
    }
  }

  return false;
}

async function requestNeedsIsmagulov(client, requestId) {
  const result = await client.query(`
    SELECT
      COALESCE(
        NULLIF(trim(cur.object), ''),
        NULLIF(trim(i.object), ''),
        ''
      ) AS object,
      COALESCE(
        NULLIF(trim(cur.dds_article), ''),
        NULLIF(trim(i.dds_article), ''),
        ''
      ) AS dds_article
    FROM public.request_items i
    LEFT JOIN public.ft_zvk_current_v2 cur
      ON cur.zvk_row_id = i.zvk_row_id
    WHERE i.request_id = $1
  `, [Number(requestId)]);

  for (const row of result.rows) {
    if (await rowNeedsIsmagulov(row)) {
      return true;
    }
  }

  return false;
}

// Второй согласующий: Алия для Сервис НС, ИП КСС и OzgeMusic.
const REGISTRY_ALIA_ENTITY_SQL = "lower(trim(regexp_replace(replace(COALESCE(NULLIF(trim(f.legal_entity), ''), NULLIF(trim(cur.legal_entity), ''), NULLIF(trim(i.src_d), ''), ''), chr(160), ' '), '[[:space:]]+', ' ', 'g')))";
async function requestUsesZaitova(client, requestId) {
  const result = await client.query(`
    SELECT EXISTS (
      SELECT 1
      FROM public.request_items i
      LEFT JOIN public.ft f ON f.id_ft = i.id_ft
      LEFT JOIN public.ft_zvk_current_v2 cur ON cur.zvk_row_id = i.zvk_row_id
      WHERE i.request_id = $1
        AND (${REGISTRY_ALIA_ENTITY_SQL} IN ('сервис нс', 'ozgemusic')
          OR ${REGISTRY_ALIA_ENTITY_SQL} ~ '^ип [kк][cс][cс]$')
    ) AS uses_zaitova
  `, [Number(requestId)]);
  return result.rows[0]?.uses_zaitova === true;
}
// Не переписываем историю уже выполненных согласований: для существующих
// заявок используем сохранённый маршрут, а ЮрЛицо — только как резерв.
function registryUsesSavedZaitova(head, entityDefault) {
  const z = String(head?.acc_zhasulan_status || '').trim().toLowerCase();
  const a = String(head?.acc_zaitova_status || '').trim().toLowerCase();
  if (z === 'не требуется' && a && a !== 'не требуется') return true;
  if (a === 'не требуется' && z && z !== 'не требуется') return false;
  return entityDefault;
}

// Статус попадания в реестр фиксируется сразу при создании.
// agree_time не устанавливаем: это не дата согласования.
async function markRowsAsRegistryCreated(client, rowIds) {
  const ids = [...new Set(rowIds.map(Number).filter(Number.isSafeInteger))];
  if (!ids.length) return;
  await client.query(`
    INSERT INTO public.zvk_pay (zvk_row_id, registry_flag)
    SELECT z.id, 'Да' FROM public.zvk z WHERE z.id = ANY($1::bigint[])
    ON CONFLICT (zvk_row_id) DO UPDATE
    SET registry_flag = 'Да'
    WHERE COALESCE(public.zvk_pay.registry_flag, '') <> 'Обнуление'
  `, [ids]);
}


// Предпросмотр строк перед созданием заявки.
// Возвращает только выбранные row_ids и не создаёт request_head/request_items.
app.post("/request-preview", async (req, res) => {
  try {
    const rowIds = Array.isArray(req.body?.row_ids)
      ? [...new Set(req.body.row_ids.map(Number).filter(Boolean))]
      : [];

    const login = String(req.body?.login || "").trim();

    if (!rowIds.length) {
      return res.status(400).json({ success:false, error:"row_ids required" });
    }

    if (!login) {
      return res.status(400).json({ success:false, error:"login required" });
    }

    const activeUser = await pool.query(`
      SELECT login
      FROM public.users
      WHERE lower(trim(login)) = lower(trim($1))
        AND COALESCE(active, true) = true
      LIMIT 1
    `, [login]);

    if (!activeUser.rowCount) {
      return res.status(403).json({ success:false, error:"USER_NOT_ALLOWED" });
    }

    const rows = await pool.query(`
      SELECT
        v.zvk_row_id,
        v.id_ft,
        v.id_zvk,
        v.object,
        v.input_name,
        v.contractor,
        v.pay_purpose,
        v.dds_article,
        v.contract_no,
        v.invoice_no,
        v.invoice_date,
        v.invoice_pdf,
        v.src_d,
        v.src_o,
        v.money_type,
        v.idlzk,
        v.to_pay,
        COALESCE(v.esk_return, false) AS esk_return,
        COALESCE(v.acc_buh_status, '') AS acc_buh_status
      FROM public.ft_zvk_current_v2 v
      WHERE v.zvk_row_id = ANY($1::bigint[])
      ORDER BY array_position($1::bigint[], v.zvk_row_id)
    `, [rowIds]);

    if (!rows.rowCount) {
      return res.status(404).json({ success:false, error:"Строки ФТ не найдены" });
    }

    return res.json({
      success:true,
      items:rows.rows
    });
  } catch (e) {
    console.error("request-preview error:", e);
    return res.status(500).json({ success:false, error:e.message || String(e) });
  }
});

// Те же признаки, что в getDicts() формы ФТ.
let ftZlzkRulesCache;
async function ftZlzkRules() {
  if (ftZlzkRulesCache && Date.now() < ftZlzkRulesCache.expires) return ftZlzkRulesCache;
  async function allowed(sheet, nameCol, flagCol) {
    const url = 'https://docs.google.com/spreadsheets/d/' + ISMAGULOV_DDS_SPREADSHEET_ID +
      '/gviz/tq?tqx=out:csv&headers=1&sheet=' + encodeURIComponent(sheet);
    const response = await fetch(url, {signal: AbortSignal.timeout(10000)});
    const csv = await response.text();
    const [header, ...rows] = parseSimpleCsv(csv);
    if (!response.ok || csv.trimStart().startsWith('<') || !header || header.length <= flagCol)
      throw new Error('Не удалось проверить справочник «' + sheet + '». Повторите сохранение.');
    return new Set(rows.filter(r => normalizeRequestDds(r[flagCol]) === 'да')
      .map(r => normalizeRequestDds(r[nameCol])).filter(Boolean));
  }
  const [objects, articles] = await Promise.all([allowed('Объект',0,3), allowed('Статья ДДС',1,6)]);
  ftZlzkRulesCache = {objects, articles, expires:Date.now()+60000};
  return ftZlzkRulesCache;
}

const FT_MANUAL_LZK_MESSAGE = "По выбранному объекту и статье ДДС необходимо создавать счет через ЛЗК. Создайте счет в разделе «Панель снабженца».";
function ftManualRequiresLzk_(rules, object, article) {
  return rules.objects.has(normalizeRequestDds(object)) && rules.articles.has(normalizeRequestDds(article));
}
app.post('/ft-manual-check', async (req, res) => {
  try {
    const rows = req.body?.rows;
    if (!Array.isArray(rows) || !rows.length || rows.length > 500 || rows.some(r => !r || typeof r.object !== 'string' || typeof r.dds_article !== 'string'))
      return res.status(400).json({success:false,error:'Некорректные данные счета'});
    const rules = await ftZlzkRules();
    const index = rows.findIndex(r => ftManualRequiresLzk_(rules,r.object,r.dds_article));
    if (index !== -1) return res.status(409).json({success:false,error:'Счет № '+(index+1)+': '+FT_MANUAL_LZK_MESSAGE});
    return res.json({success:true});
  } catch (e) {
    return res.status(503).json({success:false,error:'Не удалось проверить справочники ЛЗК. Повторите отправку.'});
  }
});

async function checkFtZlzkRows(db, ids, opts={}) {
  // В ЗФТ больше нет обязательного распределения по ЗЛЗК.
  return;
}

app.post("/create-request", async (req, res) => {
  const client = await pool.connect();

  try {
    const { row_ids, login } = req.body || {};

    const ids = Array.isArray(row_ids)
      ? row_ids.map(x => Number(x)).filter(Boolean)
      : [];

    if (!ids.length) {
      return res.status(400).json({
        success: false,
        error: "row_ids required"
      });
    }

    if (!login) {
      return res.status(400).json({
        success: false,
        error: "login required"
      });
    }

    await client.query("BEGIN");
    await checkFtZlzkRows(client, ids);

    const createdRequests = [];

    for (const oneRowId of ids) {
      const head = await client.query(`
        INSERT INTO public.request_head (created_by)
        VALUES ($1)
        RETURNING id, request_no
      `, [
        String(login || "").trim()
      ]);

      const request_id = head.rows[0].id;
      const request_no = head.rows[0].request_no;

      const items = await client.query(`
        INSERT INTO public.request_items
        (
          request_id,
          zvk_row_id,
          id_ft,
          id_zvk,
          object,
          input_name,
          contractor,
          pay_purpose,
          dds_article,
          contract_no,
          invoice_no,
          invoice_date,
          invoice_pdf,
          src_d,
          src_o,
          money_type,
          idlzk,
          idzlzk,
          to_pay,
          esk_return
        )
        SELECT
          $1,
          v.zvk_row_id,
          v.id_ft,
          v.id_zvk,
          v.object,
          v.input_name,
          v.contractor,
          v.pay_purpose,
          v.dds_article,
          v.contract_no,
          v.invoice_no,
          v.invoice_date,
          v.invoice_pdf,
          v.src_d,
          v.src_o,
          v.money_type,
          v.idlzk,
          COALESCE((
            SELECT string_agg(DISTINCT a.id_zlzk, ', ' ORDER BY a.id_zlzk)
            FROM public.zft_zlzk_allocation a
            WHERE a.zvk_row_id = v.zvk_row_id
          ), ''),
          v.to_pay,
          COALESCE(v.esk_return, false)
        FROM public.ft_zvk_current_v2 v
        WHERE v.zvk_row_id = $2
        RETURNING to_pay
      `, [request_id, oneRowId]);

      if (items.rowCount !== 1) throw new Error('Строка ФТ для заявки не найдена');
      await markRowsAsRegistryCreated(client, [oneRowId]);

      const total = items.rows.reduce((s, r) => s + Number(r.to_pay || 0), 0);
      const count = items.rows.length;
      const needsIsmagulovForNewRequest =
        await requestNeedsIsmagulov(client, request_id);
      const usesZaitovaForNewRequest =
        await requestUsesZaitova(client, request_id);

      await client.query(`
        UPDATE public.request_head
        SET
          total_amount = $1,
          items_count = $2,

acc_zhasulan_name = 'Сулейменов Жасулан',
acc_zhasulan_status = CASE
  WHEN $5::boolean = true THEN 'Не требуется'
  ELSE 'Ожидает'
END,
acc_zhasulan_time = NULL,
acc_zhasulan_comment = NULL,

acc_zhas_name = 'Жаркымбаева Карлыгаш ',
acc_zhas_status = CASE
  WHEN $4::boolean = true THEN 'Ожидает'
  ELSE 'Не требуется'
END,
acc_zhas_time = NULL,
acc_zhas_comment = NULL,

acc_zaitova_name = 'Заитова Алия',
acc_zaitova_status = CASE
  WHEN $5::boolean = true THEN 'Ожидает'
  ELSE 'Не требуется'
END,
acc_zaitova_time = NULL,
acc_zaitova_comment = NULL,


          acc_marat_name = 'Койлибаев Марат',
          acc_marat_status = 'Ожидает',
          acc_marat_time = NULL,
          acc_marat_comment = NULL,

          acc_ermek_name = 'Касенов Ермек',
          acc_ermek_status = 'Ожидает',
          acc_ermek_time = NULL,
          acc_ermek_comment = NULL,

          approve_ermek_name = 'Касенов Ермек',
          approve_ermek_status = 'Ожидает',
          approve_ermek_time = NULL,
          approve_ermek_comment = NULL
        WHERE id = $3
     `, [
  total,
  count,
  request_id,
  needsIsmagulovForNewRequest,
  usesZaitovaForNewRequest
]);

await client.query(`
  INSERT INTO public.request_approve_log
    (request_id, stage_name, approver_login, approver_name, action_type, comment_text)
  VALUES ($1, $2, $3, $4, 'create', $5)
`, [
  request_id,
  'Инициация',
  String(login || ""),
  String(login || ""),
  'Заявка создана'
]);

// ✅ Уведомление согласующим, когда заявка попала в "Отправленные заявки"
const notifyUsers = needsIsmagulovForNewRequest
  ? [ISMAGULOV_LOGIN]
  : (usesZaitovaForNewRequest ? ["a_zaitova"] : ["s_zhasulan"]);

for (const userLogin of notifyUsers) {
  await client.query(`
    INSERT INTO public.notifications
      (
        user_login,
        type,
        title,
        message,
        entity_id,
        entity_page,
        is_read,
        created_at
      )
    VALUES
      ($1, 'request', $2, $3, $4, 'request_card', false, NOW())
  `, [
    userLogin,
    `Заявка №${request_no} создана`,
    `Заявка попала в отправленные заявки. Сумма: ${Number(total || 0).toLocaleString("ru-RU")} ₸`,
    request_id
  ]);
}

createdRequests.push({
  request_id,
  request_no,
  row_id: oneRowId,
  total_amount: total,
  items_count: count
});
    }

    await client.query("COMMIT");

    return res.json({
      success: true,
      count: createdRequests.length,
      requests: createdRequests,
      request_id: createdRequests[0]?.request_id || null,
      request_no: createdRequests[0]?.request_no || null
    });

  } catch (e) {
    try { await client.query("ROLLBACK"); } catch (_) {}

    console.error("CREATE-REQUEST ERROR:", e);

    return res.status(e.status || 500).json({
      success: false,
      error: e.message
    });

  } finally {
    client.release();
  }
});

app.post("/create-registry", async (req, res) => {
  const client = await pool.connect();

  try {
    const { row_ids, login } = req.body || {};

    const ids = Array.isArray(row_ids)
      ? row_ids.map(x => Number(x)).filter(Boolean)
      : [];

    if (!ids.length) {
      return res.status(400).json({
        success: false,
        error: "row_ids required"
      });
    }

    if (!login) {
      return res.status(400).json({
        success: false,
        error: "login required"
      });
    }

    await client.query("BEGIN");
    await checkFtZlzkRows(client, ids);

    const head = await client.query(`
      INSERT INTO public.registry_head
        (created_by, workflow_stage, agree_status, archive_flag)
      VALUES
        ($1, 'Инициация', 'Черновик', 'Нет')
      RETURNING id, registry_no
    `, [
      String(login || "").trim()
    ]);

    const registry_id = head.rows[0].id;
    const registry_no = head.rows[0].registry_no;

    const items = await client.query(`
      INSERT INTO public.registry_items
      (
        registry_id,
        zvk_row_id,
        id_ft,
        id_zvk,
        object,
        contractor,
        pay_purpose,
        dds_article,
        contract_no,
        invoice_no,
        invoice_date,
        invoice_pdf,
        src_d,
        src_o,
        to_pay
      )
      SELECT
        $1,
        v.zvk_row_id,
        v.id_ft,
        v.id_zvk,
        v.object,
        v.contractor,
        v.pay_purpose,
        v.dds_article,
        v.contract_no,
        v.invoice_no,
        v.invoice_date,
        v.invoice_pdf,
        v.src_d,
        v.src_o,
        v.to_pay
      FROM public.ft_zvk_current_v2 v
      WHERE v.zvk_row_id = ANY($2::bigint[])
      RETURNING to_pay, zvk_row_id
    `, [registry_id, ids]);

    if (!items.rowCount) {
      throw new Error("Строки для реестра не найдены");
    }

    await markRowsAsRegistryCreated(client, items.rows.map(r => r.zvk_row_id));

    const total = items.rows.reduce((s, r) => s + Number(r.to_pay || 0), 0);
    const count = items.rows.length;

    await client.query(`
      UPDATE public.registry_head
      SET
        total_amount = $1,
        items_count = $2
      WHERE id = $3
    `, [total, count, registry_id]);

    await client.query("COMMIT");

    return res.json({
      success: true,
      registry_id,
      registry_no,
      total_amount: total,
      items_count: count
    });

  } catch (e) {
    try { await client.query("ROLLBACK"); } catch (_) {}

    console.error("CREATE-REGISTRY ERROR:", e);

    return res.status(e.status || 500).json({
      success: false,
      error: e.message
    });

  } finally {
    client.release();
  }
});

app.get("/registry-card", async (req, res) => {
  try {
    const id = Number(req.query.id);

    if (!id) {
      return res.status(400).json({
        success: false,
        error: "id required"
      });
    }

    const headRes = await pool.query(`
      SELECT
        id,
        registry_no,
        registry_date,
        created_by,
        division,
        total_amount,
        items_count,
        workflow_stage,
        agree_status,
        execution_status,
        archive_flag,
        pdf_url,
        pay_account,
        chat_map,
        registry_mode
      FROM public.registry_head
      WHERE id = $1
      LIMIT 1
    `, [id]);

    if (!headRes.rowCount) {
      return res.status(404).json({
        success: false,
        error: "Реестр не найден"
      });
    }

    const itemsRes = await pool.query(`
      SELECT
        i.registry_id,
        i.zvk_row_id,
        i.id_ft,
        i.id_zvk,

        COALESCE(cur.object, i.object) AS object,
        COALESCE(cur.input_name, i.input_name) AS input_name,
        COALESCE(cur.contractor, i.contractor) AS contractor,
        COALESCE(cur.pay_purpose, i.pay_purpose) AS pay_purpose,
        COALESCE(cur.dds_article, i.dds_article) AS dds_article,
        COALESCE(cur.contract_no, i.contract_no) AS contract_no,
        COALESCE(cur.invoice_no, i.invoice_no) AS invoice_no,
        COALESCE(cur.invoice_date, i.invoice_date) AS invoice_date,
        COALESCE(cur.invoice_pdf, i.invoice_pdf) AS invoice_pdf,
        COALESCE(cur.src_d, i.src_d) AS src_d,
        COALESCE(cur.src_o, i.src_o) AS src_o,
        COALESCE(cur.money_type, i.money_type) AS money_type,
        COALESCE(cur.to_pay, i.to_pay) AS to_pay,

        COALESCE(cur.request_flag, '') AS request_flag,
        COALESCE(cur.registry_flag, '') AS registry_flag,
        COALESCE(cur.is_paid, '') AS is_paid

      FROM public.registry_items i

      LEFT JOIN public.ft_zvk_current_v2 cur
        ON cur.zvk_row_id = i.zvk_row_id

      WHERE i.registry_id = $1

      ORDER BY i.id
    `, [id]);

    return res.json({
      success: true,
      head: headRes.rows[0],
      items: itemsRes.rows,
      transfers: []
    });

  } catch (e) {
    console.error("REGISTRY-CARD ERROR:", e);

    return res.status(500).json({
      success: false,
      error: e.message
    });
  }
});

app.post("/request-created-bulk", async (req, res) => {
  try {
    const rowIds = Array.isArray(req.body.row_ids)
      ? req.body.row_ids.map(Number).filter(Boolean)
      : [];

    const login = String(req.body.login || "")
      .trim()
      .toLowerCase();

    // Важно: пустое значение нельзя заменять на "Да"
    const rawValue =
      req.body.value === null || req.body.value === undefined
        ? ""
        : String(req.body.value).trim();

    const value = rawValue === "" ? null : rawValue;

    if (!rowIds.length) {
      return res.status(400).json({
        success: false,
        error: "row_ids required"
      });
    }

    if (!login) {
      return res.status(400).json({
        success: false,
        error: "login required"
      });
    }

    if (value !== null && value !== "Да") {
      return res.status(400).json({
        success: false,
        error: "Разрешены только пустое значение или Да"
      });
    }

    const isBerkinOrZhasulan = ["b_erkin", "s_zhasulan", "k_ermek", "a_zaitova", "t_serik"].includes(login);

    /*
      Пустое значение вручную могут устанавливать b_erkin, s_zhasulan и a_zaitova.

      Значение "Да":
      - b_erkin, s_zhasulan и a_zaitova могут ставить для любой строки;
      - supervisor/admin/editor могут создавать заявку по доступной строке;
      - инициатор может ставить только на своей строке.
    */
    if (value === null && !isBerkinOrZhasulan) {
      return res.status(403).json({
        success: false,
        error: "Нет доступа к очистке ЗаявкаСоздано"
      });
    }

    const userResult = await pool.query(
      `
      SELECT LOWER(TRIM(COALESCE(role_ft, ''))) AS role_ft
      FROM public.users
      WHERE LOWER(TRIM(login)) = $1
      LIMIT 1
      `,
      [login]
    );

    const roleFt = String(
      userResult.rows[0]?.role_ft || ""
    ).trim().toLowerCase();

    const canManageAll =
      isBerkinOrZhasulan ||
      roleFt === "admin" ||
      roleFt === "админ" ||
      roleFt === "администратор" ||
      roleFt === "supervisor" ||
      roleFt === "супервайзер" ||
      roleFt === "editor" ||
      roleFt === "редактор";

    let allowedRows;

    if (canManageAll) {
      allowedRows = await pool.query(
        `
        SELECT z.id
        FROM public.zvk z
        WHERE z.id = ANY($1::bigint[])
        `,
        [rowIds]
      );
    } else {
      allowedRows = await pool.query(
        `
        SELECT z.id
        FROM public.zvk z
        JOIN public.ft f
          ON f.id_ft = z.id_ft
        WHERE z.id = ANY($1::bigint[])
          AND LOWER(TRIM(COALESCE(f.input_name, ''))) = $2
        `,
        [rowIds, login]
      );
    }

    const allowedIds = allowedRows.rows
      .map(row => Number(row.id))
      .filter(Boolean);

    if (!allowedIds.length) {
      return res.status(403).json({
        success: false,
        error: "Нет доступа к выбранным строкам"
      });
    }

    // Создаём zvk_status, если строки там ещё нет
    await pool.query(
      `
      INSERT INTO public.zvk_status
      (
        zvk_row_id,
        status_time,
        chief_approved
      )
      SELECT
        row_id,
        NOW(),
        $1
      FROM UNNEST($2::bigint[]) AS row_id
      ON CONFLICT (zvk_row_id)
      DO UPDATE SET
        chief_approved = EXCLUDED.chief_approved,
        status_time = NOW()
      `,
      [value, allowedIds]
    );

    return res.json({
      success: true,
      updated: allowedIds.length,
      value: value
    });

  } catch (e) {
    console.error("request-created-bulk error:", e);

    return res.status(500).json({
      success: false,
      error: e.message
    });
  }
});

app.post("/registry-save", async (req, res) => {
  const client = await pool.connect();

  try {
    const registry_id = Number(req.body?.registry_id);
    const login = String(req.body?.login || "").trim();
    const transfers = Array.isArray(req.body?.transfers)
      ? req.body.transfers
      : [];

    if (!registry_id) {
      return res.status(400).json({
        success: false,
        error: "registry_id required"
      });
    }

    await client.query("BEGIN");

    const exists = await client.query(`
      SELECT id
      FROM public.registry_head
      WHERE id = $1
      LIMIT 1
    `, [registry_id]);

    if (!exists.rowCount) {
      throw new Error("Реестр не найден");
    }

    await client.query(`
      DELETE FROM public.registry_transfers
      WHERE registry_id = $1
    `, [registry_id]);

    for (const t of transfers) {
      const amount = Number(
        String(t.amount || 0)
          .replace(/\s/g, "")
          .replace(",", ".")
      ) || 0;

      await client.query(`
        INSERT INTO public.registry_transfers
        (
          registry_id,
          src_o,
          debit_account,
          debit_dds,
          credit_account,
          credit_dds,
          amount
        )
        VALUES ($1,$2,$3,$4,$5,$6,$7)
      `, [
        registry_id,
        String(t.src_o || "").trim(),
        String(t.debit_account || "").trim(),
        String(t.debit_dds || "").trim(),
        String(t.credit_account || "").trim(),
        String(t.credit_dds || "").trim(),
        amount
      ]);
    }

    await client.query(`
      UPDATE public.registry_head
      SET
        workflow_stage = COALESCE(workflow_stage, 'Инициация'),
        agree_status = COALESCE(agree_status, 'Черновик')
      WHERE id = $1
    `, [registry_id]);

    await client.query("COMMIT");

    return res.json({
      success: true,
      registry_id,
      saved: true,
      transfers_count: transfers.length
    });

  } catch (e) {
    try { await client.query("ROLLBACK"); } catch (_) {}

    console.error("REGISTRY-SAVE ERROR:", e);

    return res.status(500).json({
      success: false,
      error: e.message
    });

  } finally {
    client.release();
  }
});

async function resetExpiredZhasulanRequests() {
  const client = await pool.connect();

  try {
    await client.query("BEGIN");

    const expired = await client.query(`
      SELECT
        h.id AS request_id,
        h.request_no,
        ARRAY_AGG(i.zvk_row_id) AS row_ids
      FROM public.request_head h
      JOIN public.request_items i
        ON i.request_id = h.id
      WHERE COALESCE(h.acc_zhasulan_status, '') = 'Согласовано'
        AND COALESCE(h.approve_ermek_status, '') NOT IN ('Согласовано', 'Утверждено', 'Да')
        AND h.acc_zhasulan_time IS NOT NULL
        AND (NOW() AT TIME ZONE 'Asia/Almaty') >=
            (
              ((h.acc_zhasulan_time AT TIME ZONE 'Asia/Almaty')::date + INTERVAL '2 days')
              + TIME '18:00'
            )
      GROUP BY h.id, h.request_no
    `);

    for (const row of expired.rows) {
      const requestId = Number(row.request_id);
      const rowIds = (row.row_ids || []).map(Number).filter(Boolean);

      if (!requestId || !rowIds.length) continue;

      // Заявка = пусто
      await client.query(`
        UPDATE public.zvk
        SET request_flag = NULL
        WHERE id = ANY($1::bigint[])
      `, [rowIds]);

      // Реестр = пусто
      await client.query(`
        UPDATE public.zvk_pay
        SET
          registry_flag = NULL,
          agree_time = NULL
        WHERE zvk_row_id = ANY($1::bigint[])
      `, [rowIds]);

      // Источник Объект = пусто
      await client.query(`
        INSERT INTO public.zvk_status (zvk_row_id, status_time, src_o, money_type)
        SELECT x, NOW(), '', NULL
        FROM unnest($1::bigint[]) AS x
        ON CONFLICT (zvk_row_id)
        DO UPDATE SET
          src_o = '',
          money_type = NULL,
          status_time = NOW()
      `, [rowIds]);

      // РеестрСоздано = пусто, если колонка chief_approved есть
      const hasChiefApproved = await client.query(`
        SELECT 1
        FROM information_schema.columns
        WHERE table_schema = 'public'
          AND table_name = 'zvk_status'
          AND column_name = 'chief_approved'
        LIMIT 1
      `);

      if (hasChiefApproved.rowCount) {
        await client.query(`
          UPDATE public.zvk_status
          SET chief_approved = NULL
          WHERE zvk_row_id = ANY($1::bigint[])
        `, [rowIds]);
      }

      // Освобождаем денежные пулы при автообнулении D+2.
      await client.query(`
        DELETE FROM public.zvk_funding_pool_allocations
        WHERE zvk_row_id = ANY($1::bigint[])
      `, [rowIds]);

      await client.query(`
        UPDATE public.zvk_status
        SET
          funding_pool_id = NULL,
          money_type = NULL
        WHERE zvk_row_id = ANY($1::bigint[])
      `, [rowIds]);

      // Удаляем отправленную заявку, чтобы инициатор создал заново
      await client.query(`
        DELETE FROM public.request_approve_log
        WHERE request_id = $1
      `, [requestId]);

      await client.query(`
        DELETE FROM public.request_items
        WHERE request_id = $1
      `, [requestId]);

      await client.query(`
        DELETE FROM public.request_head
        WHERE id = $1
      `, [requestId]);

      // Пересобираем хвост FT
      for (const rid of rowIds) {
        if (typeof rebuildFtTail === "function") {
          await rebuildFtTail(client, rid);
        }
      }
    }

    await client.query("COMMIT");

    return {
      success: true,
      reset_count: expired.rows.length
    };

  } catch (e) {
    try { await client.query("ROLLBACK"); } catch (_) {}

    console.error("resetExpiredZhasulanRequests error:", e);

    return {
      success: false,
      error: e.message
    };

  } finally {
    client.release();
  }
}

// Мадина: доступ по ЮрЛицу ФТ, источник — резерв только при отсутствии ЮрЛица.
const MADINA_ENTITIES = new Set(["ozgemusic", "ип aman"]);
function normalizeRegistryEntity(value) {
  return String(value || "").replace(/\s+/g, " ").trim().toLowerCase();
}
function isMadinaRegistryEntity(value) {
  return MADINA_ENTITIES.has(normalizeRegistryEntity(value));
}
const MADINA_REGISTRY_ENTITY_SQL = "COALESCE(NULLIF(trim(f.legal_entity), ''), NULLIF(trim(cur.legal_entity), ''), NULLIF(trim(i.src_d), ''), '')";
const MADINA_REGISTRY_SCOPE_SQL = "(lower(trim(regexp_replace(replace(" + MADINA_REGISTRY_ENTITY_SQL + ", chr(160), ' '), '[[:space:]]+', ' ', 'g'))) IN ('ozgemusic', 'ип aman') OR lower(trim(replace(COALESCE(i.input_name, ''), chr(160), ' '))) = 'i_madina')";

app.get("/request-list", async (req, res) => {
  try {
    // Автоматическое удаление/сброс строк Реестра отключено.
    // resetExpiredZhasulanRequests() больше не вызывается автоматически.

    const login = String(req.query.login || "")
      .trim()
      .toLowerCase();

    const roleFt = String(
      req.query.role_ft ||
      req.query.role ||
      ""
    ).trim().toLowerCase();

    if (!login) {
      return res.status(400).json({
        success: false,
        error: "login required"
      });
    }

    const isMadina = login === "i_madina";
    if (isMadina && !(await getAuthenticatedFtUserOrLogin(req, login))) {
      return res.status(401).json({success:false, error:"Войдите заново в Service NS"});
    }
    let whereSql = "";
    const params = [];

    if (isMadina) {
      // Все реестры двух ЮрЛиц + собственные строки (ВводИмя = i_madina) любого ЮрЛица.
      // Ограничиваем также строки смешанных реестров, а не только их шапки.
      whereSql = "WHERE madina_scope.scoped_count > 0";
    } else if (login === "a_zaitova") {
      // Просмотр всех ЮрЛиц. Ограничения согласования остаются в обработчике действий.
      whereSql = "";

} else if (login === "s_zhasulan") {
  // Сулейменов видит ВСЕ реестры,
  // включая Сервис НС до согласования Заитовой.
  // Право согласования определяется отдельно.
  whereSql = "";
    } else if (login === ISMAGULOV_LOGIN) {
      /*
       * Карлыгаш заменяет старого согласующего zhas.
       * Для уже созданных реестров маршрут уже сохранён в acc_zhas_status.
       * Поэтому при открытии Реестра НЕ пересчитываем заново Дивизион/Объект/ДДС,
       * а показываем все заявки, где этот этап был назначен.
       */
      whereSql = `
        WHERE COALESCE(trim(acc_zhas_status), '') <> ''
          AND lower(trim(COALESCE(acc_zhas_status, ''))) <> 'не требуется'
      `;

    } else if (
      login === "k_marat" ||
      login === "k_ermek"
    ) {
      // Видят все реестры сразу, но действия сервер проверяет по этапам.
      whereSql = "";

} else if (login === "o_bakytzhan") {
  // Бакытжан видит только реестры,
  // где ВводИмя = r_gulnur.
  params.push("r_gulnur");

  whereSql = `
    WHERE id IN (
      SELECT DISTINCT request_id
      FROM public.request_items
      WHERE lower(trim(input_name)) = $1
    )
  `;


    } else if (
      login === "admin" ||
      login === "b_erkin" ||
      login === "t_serik" ||
      login === "k_arailym" ||
      login === "zh_elena" ||
      login === "e_muhtar" ||
      roleFt === "admin" ||
      roleFt === "админ" ||
      roleFt === "administrator"
    ) {
      // Операторы оплаты получают заявки.
      // На клиенте список распределяется по дивизионам.
      whereSql = "";

    } else {
      params.push(login);

      whereSql = `
        WHERE lower(trim(created_by)) = $1
           OR id IN (
             SELECT request_id
             FROM public.request_items
             WHERE lower(trim(input_name)) = $1
           )
      `;
    }

    const result = await pool.query(`
      SELECT
        id,
        request_no,
        request_date,
        created_by,
        ${isMadina ? "madina_scope.scoped_total AS total_amount, madina_scope.scoped_count AS items_count" : "total_amount, items_count"},
        created_at,

        acc_zhasulan_name,
        acc_zhasulan_status,
        acc_zhasulan_time,
        acc_zhasulan_comment,

        acc_zaitova_name,
        acc_zaitova_status,
        acc_zaitova_time,
        acc_zaitova_comment,

        acc_zhas_name,
        acc_zhas_status,
        acc_zhas_time,
        acc_zhas_comment,


        acc_marat_name,
        acc_marat_status,
        acc_marat_time,
        acc_marat_comment,

        acc_ermek_name,
        acc_ermek_status,
        acc_ermek_time,
        acc_ermek_comment,

        approve_ermek_name,
        approve_ermek_status,
        approve_ermek_time,
        approve_ermek_comment

      FROM public.request_head
      ${isMadina ? `JOIN LATERAL (
        SELECT COUNT(*)::int AS scoped_count, COALESCE(SUM(COALESCE(cur.to_pay, i.to_pay)), 0) AS scoped_total
        FROM public.request_items i
        LEFT JOIN public.ft f ON f.id_ft = i.id_ft
        LEFT JOIN public.ft_zvk_current_v2 cur ON cur.zvk_row_id = i.zvk_row_id
        WHERE i.request_id = request_head.id
          AND ${MADINA_REGISTRY_SCOPE_SQL}
          AND lower(trim(COALESCE(cur.registry_flag, ''))) <> 'обнуление'
      ) madina_scope ON TRUE` : ""}
      ${whereSql}
      ORDER BY id DESC
    `, params);

    let requestRows = result.rows;

    // Для Карлыгаш маршрут уже зафиксирован в request_head.acc_zhas_status
    // при создании заявки. Повторная фильтрация здесь не нужна.

    const wantsFlat =
      String(req.query.flat || "").trim() === "1";

    if (!wantsFlat) {
      return res.json({
        success: true,
        rows: requestRows
      });
    }

    const requestIds = requestRows
      .map(row => Number(row.id))
      .filter(Boolean);

    if (!requestIds.length) {
      return res.json({
        success: true,
        rows: requestRows,
        flat_rows: []
      });
    }

    /*
     * Быстрая загрузка реестра:
     * все строки разрешённых пользователю заявок получаем одним SQL.
     * Это заменяет десятки/сотни последовательных /request-card.
     */
    const flatResult = await pool.query(`
      SELECT
        i.id AS request_item_id,
        i.id,
        i.request_id,
        i.zvk_row_id,
        i.id_ft,
        i.id_zvk,
        i.object,

        ${isMadina ? MADINA_REGISTRY_ENTITY_SQL : "COALESCE(NULLIF(trim(cur.legal_entity), ''), NULLIF(trim(i.src_d), ''), '')"} AS legal_entity,

        i.input_name,
        i.contractor,
        i.pay_purpose,
        i.dds_article,
        i.contract_no,
        i.invoice_no,
        i.invoice_date,
        i.invoice_pdf,
        i.src_d,
        i.src_o,
        COALESCE(
          NULLIF(trim(cur.money_type), ''),
          NULLIF(trim(i.money_type), ''),
          ''
        ) AS money_type,

        COALESCE(
          NULLIF(trim(i.idlzk), ''),
          cur.idlzk,
          ''
        ) AS idlzk,
        COALESCE(i.idzlzk, (
            SELECT string_agg(DISTINCT a.id_zlzk, ', ' ORDER BY a.id_zlzk)
            FROM public.zft_zlzk_allocation a
            WHERE a.zvk_row_id = i.zvk_row_id
          ), '') AS idzlzk,

        COALESCE(cur.to_pay, i.to_pay) AS to_pay,
        COALESCE(cur.esk_return, i.esk_return, false) AS esk_return,
        COALESCE(cur.return_amount, 0) AS return_amount,
        COALESCE(cur.returned_amount, 0) AS returned_amount,
        COALESCE(cur.return_status, '') AS return_status,
        cur.return_time,
        COALESCE(cur.return_by, '') AS return_by,

        COALESCE(cur.request_flag, '') AS request_flag,
        COALESCE(cur.registry_flag, '') AS registry_flag,
        COALESCE(i.aray_paid, '') AS aray_paid,
        COALESCE(cur.is_paid, '') AS is_paid,

        h.request_no,
        h.request_date,
        h.created_by,
        h.created_at,

        COALESCE(h.acc_zhasulan_status, 'Ожидает')
          AS acc_zhasulan_status,
        COALESCE(h.acc_zaitova_status, 'Ожидает')
          AS acc_zaitova_status,
        COALESCE(h.acc_zhas_status, 'Ожидает')
          AS acc_zhas_status,
        COALESCE(h.acc_marat_status, 'Ожидает')
          AS acc_marat_status,
        COALESCE(h.acc_ermek_status, 'Ожидает')
          AS acc_ermek_status,
        COALESCE(h.approve_ermek_status, 'Ожидает')
          AS approve_ermek_status,

        h.acc_zhasulan_time,
        h.acc_zaitova_time,
        h.acc_zhas_time,
        h.acc_marat_time,
        h.acc_ermek_time,
        h.approve_ermek_time,

        COALESCE(h.acc_zhasulan_comment, '')
          AS acc_zhasulan_comment,
        COALESCE(h.acc_zaitova_comment, '')
          AS acc_zaitova_comment,
        COALESCE(h.acc_zhas_comment, '')
          AS acc_zhas_comment,
        COALESCE(h.acc_marat_comment, '')
          AS acc_marat_comment,
        COALESCE(h.acc_ermek_comment, '')
          AS acc_ermek_comment,
        COALESCE(h.approve_ermek_comment, '')
          AS approve_ermek_comment

      FROM public.request_items i

      JOIN public.request_head h
        ON h.id = i.request_id

      LEFT JOIN public.ft_zvk_current_v2 cur
        ON cur.zvk_row_id = i.zvk_row_id

      ${isMadina ? "LEFT JOIN public.ft f ON f.id_ft = i.id_ft" : ""}
      WHERE i.request_id = ANY($1::bigint[])
        ${isMadina ? "AND " + MADINA_REGISTRY_SCOPE_SQL : ""}
        AND lower(
          trim(
            COALESCE(cur.registry_flag, '')
          )
        ) <> 'обнуление'

      ORDER BY h.id DESC, i.id ASC
    `, [requestIds]);

    const flatRowsWithRoute = [];

    for (const item of flatResult.rows) {
      const savedKarlygashStatus = String(item.acc_zhas_status || '').trim().toLowerCase();

      flatRowsWithRoute.push({
        ...item,
        // Для Реестра используем сохранённый маршрут согласования.
        // Это гарантирует, что z_karlygash увидит те же заявки, которые раньше видел zhas.
        needs_ismagulov:
          savedKarlygashStatus !== '' &&
          savedKarlygashStatus !== 'не требуется'
      });
    }

    return res.json({
      success: true,
      rows: requestRows,
      flat_rows: flatRowsWithRoute
    });

  } catch (e) {
    console.error("REQUEST-LIST ERROR:", e);

    return res.status(500).json({
      success: false,
      error: e.message
    });
  }
});


// =====================================================
// ФАКТИЧЕСКИЙ ОСТАТОК FT
// Считает по всей истории ZFT, включая уже оплаченные/скрытые строки.
// excludeRowId нужен при редактировании существующей строки:
// её старая сумма временно исключается, чтобы пользователь мог изменить её.
// =====================================================
async function getFtAvailableAmount(client, idFt, excludeRowId = null) {
  const ft = String(idFt || "").trim();

  const r = await client.query(
    `
    WITH last_reset AS (
      SELECT MAX(z.id)::bigint AS reset_row_id
      FROM public.zvk z
      LEFT JOIN public.zvk_pay p
        ON p.zvk_row_id = z.id
      WHERE z.id_ft = $1
        AND (
          COALESCE(z.request_flag, '') = 'Обнуление'
          OR COALESCE(p.registry_flag, '') = 'Обнуление'
        )
    )
    SELECT
      COALESCE(f.sum_ft, 0)::numeric AS sum_ft,

      COALESCE((
        SELECT SUM(COALESCE(z.to_pay, 0))
        FROM public.zvk z
        CROSS JOIN last_reset lr
        WHERE z.id_ft = f.id_ft
          AND z.request_flag = 'Да'
          AND z.id > COALESCE(lr.reset_row_id, 0)
          AND ($2::bigint IS NULL OR z.id <> $2::bigint)
      ), 0)::numeric AS used_sum,

      COALESCE((SELECT reset_row_id FROM last_reset), 0)::bigint AS last_reset_row_id

    FROM public.ft f
    WHERE f.id_ft = $1
    LIMIT 1
    `,
    [ft, excludeRowId ? Number(excludeRowId) : null]
  );

  if (!r.rowCount) {
    return {
      exists: false,
      sum_ft: 0,
      used_sum: 0,
      available: 0,
      last_reset_row_id: 0
    };
  }

  const sumFt = Number(r.rows[0].sum_ft || 0);
  const usedSum = Number(r.rows[0].used_sum || 0);
  const lastResetRowId = Number(r.rows[0].last_reset_row_id || 0);

  return {
    exists: true,
    sum_ft: sumFt,
    used_sum: usedSum,
    available: Math.max(sumFt - usedSum, 0),
    last_reset_row_id: lastResetRowId
  };
}

app.post("/zvk-save", async (req, res) => {
  const client = await pool.connect();
  let transaction = false;
  try {
    await client.query("BEGIN");
    transaction = true;
    const {
      id_ft,
      zvk_row_id,
      user_name,
      to_pay,
      return_amount,
      esk_return,
      request_flag,
      login,
      is_admin,
      is_all,
      can_edit_all
    } = req.body || {};

    if (!id_ft) {
      return res.status(400).json({ success:false, error:"id_ft is required" });
    }

    const actor = String(login || user_name || "").trim();
    if (!actor) {
      return res.status(400).json({ success:false, error:"login required" });
    }

    const adminOk =
      isTruthy(is_admin) ||
      isTruthy(is_all) ||
      isTruthy(can_edit_all) ||
      ["b_erkin", "s_zhasulan", "k_ermek", "a_zaitova", "t_serik"].includes(actor.toLowerCase());

    const ft = String(id_ft).trim();
   let flag = String(request_flag || "Нет").trim();

if (!["Да", "Нет", "Обнуление"].includes(flag)) {
  flag = "Нет";
}

// ✅ ЖЁСТКО: если пришло Нет — сумма 0 и имя СИСТЕМА
const isNoRequest = flag === "Нет";

const toPayNum = isNoRequest
  ? 0
  : (
      to_pay === "" || to_pay === undefined || to_pay === null
        ? 0
        : Number(to_pay)
    );

    if (!Number.isFinite(toPayNum) || toPayNum < 0) {
      return res.status(400).json({ success:false, error:"to_pay must be number" });
    }

    const returnAmountNum =
      return_amount === "" || return_amount === undefined || return_amount === null
        ? 0
        : Number(return_amount);

    if (Number.isNaN(returnAmountNum) || returnAmountNum < 0) {
      return res.status(400).json({ success:false, error:"return_amount must be a non-negative number" });
    }

    const eskReturnBool =
      esk_return === true ||
      esk_return === 1 ||
      String(esk_return || "").trim().toLowerCase() === "true" ||
      String(esk_return || "").trim().toLowerCase() === "да";

    // ✅ ГЛАВНОЕ: если пришёл zvk_row_id — обновляем выбранную строку, не создаём новую
    if (zvk_row_id) {
      const rid = Number(zvk_row_id);

      if (!rid || Number.isNaN(rid)) {
        return res.status(400).json({ success:false, error:"bad zvk_row_id" });
      }

      if (!adminOk) {
        const ok = await canEditRowByLogin(client, rid, actor);
        if (!ok) {
          return res.status(403).json({ success:false, error:"NO_RIGHTS_THIS_ROW" });
        }
      }

      const finalName = flag === "Нет"
        ? "СИСТЕМА"
        : String(user_name || actor || "СИСТЕМА").trim();

      // Серверная защита от превышения остатка.
      // Считаем по ВСЕЙ истории FT, а текущую редактируемую строку исключаем.
      await saveZftAllocationAtomic(client,req,ft,rid,flag,toPayNum);
      if (flag === "Да") {
        const balance = await getFtAvailableAmount(client, ft, rid);

        if (!balance.exists) {
          return res.status(404).json({ success:false, error:"FT_NOT_FOUND" });
        }

        if (toPayNum > balance.available + 0.000001) {
          return res.status(400).json({
            success:false,
            error:"TO_PAY_EXCEEDS_REMAINING",
            message:"Сумма к оплате больше остатка",
            remaining: balance.available,
            requested: toPayNum
          });
        }
      }

      const upd = await client.query(`
        UPDATE public.zvk
           SET request_flag = $1,
               to_pay       = $2,
               return_amount = $3,
               esk_return   = $4,
               zvk_name     = $5,
               zvk_date     = NOW()
         WHERE id = $6
         RETURNING id, id_zvk, id_ft, zvk_date, zvk_name, to_pay, return_amount, esk_return, request_flag
      `, [
        flag,
        toPayNum,
        returnAmountNum,
        flag === "Нет" ? false : eskReturnBool,
        finalName,
        rid
      ]);

      if (!upd.rows.length) {
        return res.status(404).json({
          success:false,
          error:"zvk_row_id not found"
        });
      }

      // ✅ если Заявка = Нет:
      // 1) НЕ пересоздаём ID ZFT;
      // 2) очищаем Источник Объект;
      // 3) очищаем РеестрСоздано.
      if (flag === "Нет") {
        await client.query(`
          INSERT INTO public.zvk_status (zvk_row_id, src_o, chief_approved, status_time)
          VALUES ($1, '', NULL, NOW())
          ON CONFLICT (zvk_row_id)
          DO UPDATE SET
            src_o = '',
            chief_approved = NULL,
            status_time = NOW()
        `, [rid]);
      }

      // ВАЖНО:
      // rebuildFtTail удаляет открытые системные хвосты и создаёт новый ZFT.
      // Поэтому при Заявка=Нет его запускать нельзя, иначе ZFT3200 станет ZFT3344.
const rebuild =
  flag === "Да" && toPayNum > 0
    ? await rebuildFtTail(client, rid)
    : null;

      await client.query("COMMIT");
      transaction = false;
      return res.json({
        success: true,
        updated: true,
        row: upd.rows[0],
        id_zvk: upd.rows[0].id_zvk,
        zvk_row_id: upd.rows[0].id,
        rebuild
      });
    }

    // ✅ если zvk_row_id не пришёл, но админ/система ставит Заявка=Нет,
    // обновляем последнюю строку этого id_ft и НЕ создаём новый ZFT.
    if (flag === "Нет") {
      const lastExisting = await client.query(
        `
        SELECT z.id
        FROM public.zvk z
        WHERE z.id_ft = $1
        ORDER BY
          z.zvk_date DESC NULLS LAST,
          z.id DESC
        LIMIT 1
        `,
        [ft]
      );

      const lastRid = Number(lastExisting.rows[0]?.id || 0);

      if (lastRid) {
        if (!adminOk) {
          const ok = await canEditRowByLogin(client, lastRid, actor);
          if (!ok) {
            return res.status(403).json({ success:false, error:"NO_RIGHTS_THIS_ROW" });
          }
        }

        const updNoId = await client.query(`
          UPDATE public.zvk
             SET request_flag = 'Нет',
                 to_pay       = 0,
                 return_amount = 0,
                 esk_return   = false,
                 zvk_name     = 'СИСТЕМА',
                 zvk_date     = NOW()
           WHERE id = $1
           RETURNING id, id_zvk, id_ft, zvk_date, zvk_name, to_pay, request_flag
        `, [lastRid]);

        await client.query(`
          INSERT INTO public.zvk_status (zvk_row_id, src_o, chief_approved, status_time)
          VALUES ($1, '', NULL, NOW())
          ON CONFLICT (zvk_row_id)
          DO UPDATE SET
            src_o = '',
            chief_approved = NULL,
            status_time = NOW()
        `, [lastRid]);

        await client.query("COMMIT");
        transaction = false;
        return res.json({
          success: true,
          updated: true,
          no_recreate: true,
          row: updNoId.rows[0],
          id_zvk: updNoId.rows[0].id_zvk,
          zvk_row_id: updNoId.rows[0].id,
          rebuild: null
        });
      }
    }

    // ✅ ниже старая логика создания новой строки, если zvk_row_id не пришёл
    if (!adminOk) {
      const ok = await canEditFtByLogin(client, id_ft, actor);
      if (!ok) {
        return res.status(403).json({ success:false, error:"NO_RIGHTS_THIS_FT" });
      }
    }

    const exists = await client.query(
      `SELECT 1 FROM public.zvk WHERE id_ft = $1 LIMIT 1`,
      [ft]
    );

    const isFirst = exists.rowCount === 0;

    let finalName;
    let finalToPay;
    let finalFlag;

    if (isFirst) {
      finalName = "СИСТЕМА";
      finalToPay = 0;
      finalFlag = "Нет";
    } else if (flag === "Нет") {
      finalName = "СИСТЕМА";
      finalToPay = 0;
      finalFlag = "Нет";
    } else {
      finalName = String(user_name || actor || "СИСТЕМА").trim();
      finalToPay = toPayNum;
      finalFlag = flag;
    }

    const lastCycle = await client.query(
      `
      SELECT z.id_zvk
      FROM public.zvk z
      WHERE z.id_ft = $1
      ORDER BY
        COALESCE(NULLIF(substring(z.id_zvk from '\\d+'), ''), '0')::int DESC,
        z.zvk_date DESC NULLS LAST,
        z.id DESC
      LIMIT 1
      `,
      [ft]
    );

    let id_zvk = lastCycle.rows[0]?.id_zvk || null;

    if (id_zvk) {
      const lastRow = await client.query(
        `
        SELECT z.id
        FROM public.zvk z
        WHERE z.id_zvk = $1
        ORDER BY z.zvk_date DESC NULLS LAST, z.id DESC
        LIMIT 1
        `,
        [id_zvk]
      );

      const lastRowId = lastRow.rows[0]?.id || null;

      if (lastRowId) {
        const paid = await client.query(
          `SELECT is_paid FROM public.zvk_pay WHERE zvk_row_id = $1`,
          [Number(lastRowId)]
        );

        if (paid.rows[0]?.is_paid === "Да") {
          id_zvk = null;
        }
      }
    }

    if (!id_zvk) {
      const created = await client.query(
        `SELECT 'ZFT' || nextval('public.zvk_id_seq')::text AS id_zvk`
      );
      id_zvk = created.rows[0].id_zvk;
    }

    if (finalFlag === "Да") {
      await checkFtZlzkRows(client,[],{idFt:ft});
      const balance = await getFtAvailableAmount(client, ft, null);

      if (!balance.exists) {
        return res.status(404).json({ success:false, error:"FT_NOT_FOUND" });
      }

      if (finalToPay > balance.available + 0.000001) {
        return res.status(400).json({
          success:false,
          error:"TO_PAY_EXCEEDS_REMAINING",
          message:"Сумма к оплате больше остатка",
          remaining: balance.available,
          requested: finalToPay
        });
      }
    }

    const r = await client.query(
      `
      INSERT INTO public.zvk
        (id_zvk, id_ft, zvk_date, zvk_name, to_pay, return_amount, esk_return, request_flag)
      VALUES
        ($1, $2, NOW(), $3, $4, $5, $6, $7)
      RETURNING id, id_zvk, id_ft, zvk_date, zvk_name, to_pay, return_amount, esk_return, request_flag
      `,
      [
        id_zvk,
        ft,
        finalName,
        finalToPay,
        finalFlag === "Нет" ? 0 : returnAmountNum,
        finalFlag === "Нет" ? false : eskReturnBool,
        finalFlag
      ]
    );

    let rebuild = null;

    if (finalFlag === "Да") {
      rebuild = await rebuildFtTail(client, Number(r.rows[0].id));
    }

    await client.query("COMMIT");
    transaction = false;
    return res.json({
      success: true,
      row: r.rows[0],
      id_zvk,
      zvk_row_id: r.rows[0].id,
      rebuild
    });

  } catch (e) {
    console.error("ZVK-SAVE ERROR:", e);
    return res.status(e.status || 500).json({ success:false, error:e.message });
  } finally {
    try { if (transaction) await client.query("ROLLBACK"); } finally { client.release(); }
  }
});
app.post("/zvk-bulk-request-flag", async (req, res) => {
  const client = await pool.connect();

  try {
    const { row_ids, request_flag, login, is_admin, is_all, can_edit_all } = req.body || {};

    const ids = Array.isArray(row_ids)
      ? row_ids.map(x => Number(x)).filter(Boolean)
      : [];

    const actor = String(login || "").trim();
    const flag = String(request_flag || "").trim();

    if (!ids.length) {
      return res.status(400).json({ success:false, error:"row_ids required" });
    }

    if (!actor) {
      return res.status(400).json({ success:false, error:"login required" });
    }

    if (!["Да", "Нет", "Обнуление"].includes(flag)) {
      return res.status(400).json({ success:false, error:"bad request_flag" });
    }

    const adminOk =
      isTruthy(is_admin) ||
      isTruthy(is_all) ||
      isTruthy(can_edit_all) ||
      ["b_erkin", "s_zhasulan", "k_ermek", "a_zaitova", "t_serik"].includes(actor.toLowerCase());

    if (!adminOk) {
      return res.status(403).json({ success:false, error:"NO_RIGHTS" });
    }

    await client.query("BEGIN");
    if (flag === "Да") await checkFtZlzkRows(client, ids);

    await client.query(`
      UPDATE public.zvk
      SET
        request_flag = $2,
        zvk_name = CASE
          WHEN $2 = 'Нет' THEN 'СИСТЕМА'
          ELSE $3
        END,
        to_pay = CASE
          WHEN $2 = 'Нет' THEN 0
          ELSE to_pay
        END,
        zvk_date = NOW()
      WHERE id = ANY($1::bigint[])
    `, [ids, flag, actor]);

    await client.query(`
      INSERT INTO public.zvk_status (zvk_row_id, src_o, chief_approved, status_time)
      SELECT
        x,
        CASE WHEN $2 = 'Нет' THEN '' ELSE COALESCE(s.src_o, '') END,
        CASE WHEN $2 = 'Нет' THEN NULL ELSE s.chief_approved END,
        NOW()
      FROM unnest($1::bigint[]) AS x
      LEFT JOIN public.zvk_status s ON s.zvk_row_id = x
      ON CONFLICT (zvk_row_id)
      DO UPDATE SET
        src_o = CASE WHEN $2 = 'Нет' THEN '' ELSE public.zvk_status.src_o END,
        chief_approved = CASE WHEN $2 = 'Нет' THEN NULL ELSE public.zvk_status.chief_approved END,
        status_time = NOW()
    `, [ids, flag]);

    const rebuild = [];

    // При Заявка=Нет НЕ запускаем rebuildFtTail,
    // чтобы старый ZFT не удалялся и не создавался новый.
    if (flag === "Да") {
      for (const rid of ids) {
        rebuild.push(await rebuildFtTail(client, rid));
      }
    }

    await client.query("COMMIT");

    return res.json({
      success:true,
      updated: ids.length,
      request_flag: flag,
      rebuild
    });

  } catch (e) {
    try { await client.query("ROLLBACK"); } catch (_) {}
    console.error("zvk-bulk-request-flag error:", e);
    return res.status(e.status || 500).json({ success:false, error:e.message });
  } finally {
    client.release();
  }
});

// =====================================================
// ✅ Источник по строке истории
// POST /zvk-status-row  { zvk_row_id, src_d, src_o }
// =====================================================

// =====================================================
// ЭСК — инициатор может менять плановую "Сумму возврата"
// даже после отправки строки в Реестр.
// =====================================================
app.post("/zvk-return-amount", async (req, res) => {
  try {
    const rid = Number(req.body?.zvk_row_id);
    const login = String(req.body?.login || "").trim().toLowerCase();
    const amount = Number(req.body?.return_amount ?? 0);

    if (!rid) {
      return res.status(400).json({ success:false, error:"zvk_row_id required" });
    }
    if (!login) {
      return res.status(400).json({ success:false, error:"login required" });
    }
    if (!Number.isFinite(amount) || amount < 0) {
      return res.status(400).json({ success:false, error:"Сумма возврата должна быть 0 или больше" });
    }

    const rowRes = await pool.query(`
      SELECT
        z.id,
        COALESCE(s.src_o, '') AS src_o,
        COALESCE(s.money_type, '') AS money_type,
        COALESCE(p.return_status, '') AS return_status
      FROM public.zvk z
      LEFT JOIN public.zvk_status s ON s.zvk_row_id = z.id
      LEFT JOIN public.zvk_pay p ON p.zvk_row_id = z.id
      WHERE z.id = $1
      LIMIT 1
    `, [rid]);

    if (!rowRes.rowCount) {
      return res.status(404).json({ success:false, error:"ZVK_ROW_NOT_FOUND" });
    }

    const row = rowRes.rows[0];
    if (!String(row.money_type || "").toUpperCase().includes("ЭСК")) {
      return res.status(400).json({ success:false, error:"Сумма возврата доступна только для Источник Объект с ЭСК" });
    }

    if (String(row.return_status || "").trim().toLowerCase() === "полностью возвращено") {
      return res.status(409).json({ success:false, error:"Возврат уже закрыт как «Полностью возвращено»" });
    }

    const adminOk = ["b_erkin", "s_zhasulan", "k_ermek", "admin", "a_zaitova"].includes(login);
    if (!adminOk) {
      const ownerOk = await canEditRowByLogin(pool, rid, login);
      if (!ownerOk) {
        return res.status(403).json({ success:false, error:"NO_RIGHTS_THIS_ROW" });
      }
    }

    const upd = await pool.query(`
      UPDATE public.zvk
      SET return_amount = $2,
          zvk_date = NOW()
      WHERE id = $1
      RETURNING id, id_zvk, id_ft, return_amount
    `, [rid, amount]);

    return res.json({ success:true, row:upd.rows[0] });
  } catch (e) {
    console.error("ZVK-RETURN-AMOUNT ERROR:", e);
    return res.status(500).json({ success:false, error:e.message });
  }
});

app.post("/zvk-status-row", async (req, res) => {
  try {
    const {
      zvk_row_id,
      src_o,
      money_type,
      funding_pool_id,
      idlzk,
      status_comment,
      login,
      is_admin,
      can_edit_all,
      is_all
    } = req.body;

    const rid = Number(zvk_row_id);
    if (isNaN(rid)) {
      return res.status(400).json({ success: false, error: "zvk_row_id must be a number" });
    }

    // Проверка прав
    const actor = String(login || "").trim();
    const adminOk =
      isTruthy(is_admin) ||
      isTruthy(can_edit_all) ||
      String(is_all || "0") === "1" ||
      ["b_erkin", "s_zhasulan", "k_ermek", "a_zaitova"].includes(actor.toLowerCase());

    if (!adminOk) {
      const ok = await canEditRowByLogin(pool, rid, actor);
      if (!ok) {
        return res.status(403).json({ success: false, error: "NO_RIGHTS_THIS_ROW" });
      }
    }

    const isSerikActor = actor.toLowerCase() === "t_serik";
    const hasStatusComment =
      !isSerikActor &&
      Object.prototype.hasOwnProperty.call(req.body, "status_comment");
    const hasIdlzk =
      !isSerikActor &&
      Object.prototype.hasOwnProperty.call(req.body, "idlzk");

    const hasFundingPoolId =
      Object.prototype.hasOwnProperty.call(req.body, "funding_pool_id");

    // Всегда берём ЮрЛицо и Объект напрямую из FT.
    const ftResult = await pool.query(
      `
      SELECT
        f.legal_entity,
        f."object" AS object_name,
        z.to_pay,
        z.request_flag
      FROM public.zvk z
      JOIN public.ft f ON f.id_ft = z.id_ft
      WHERE z.id = $1
      LIMIT 1
      `,
      [rid]
    );

    if (!ftResult.rowCount) {
      return res.status(404).json({ success:false, error:"ZVK_ROW_NOT_FOUND" });
    }

    const ftRow = ftResult.rows[0];
    const autoSrcD = String(ftRow.legal_entity || "").trim() || null;
    const ftObject = String(ftRow.object_name || "").trim();

    let poolId = null;
    let autoSrcO = src_o ?? null;

    if (hasFundingPoolId && funding_pool_id !== null && funding_pool_id !== "") {
      poolId = Number(funding_pool_id);

      if (!Number.isInteger(poolId) || poolId <= 0) {
        return res.status(400).json({
          success:false,
          error:"Некорректный денежный пул"
        });
      }

      // Пул должен быть дочерним распределением, активным,
      // а его ЮрЛицо + Объект должны совпасть со строкой ФТ.
      const poolRes = await pool.query(
        `
        SELECT
          p.id,
          p.legal_entity,
          p.source_name,
          p.money_type,
          p.object_name,
          p.amount,

          COALESCE((
            SELECT SUM(COALESCE(cur.to_pay, 0))
            FROM public.zvk_status zs
            JOIN public.ft_zvk_current_v2 cur
              ON cur.zvk_row_id = zs.zvk_row_id
            WHERE zs.funding_pool_id = p.id
              AND cur.zvk_row_id <> $2
              AND lower(trim(COALESCE(cur.request_flag, ''))) <> lower('Обнуление')
          ), 0)::numeric AS used_other

        FROM public.draft_funding_pool p
        WHERE p.id = $1
          AND p.is_active = true
          AND p.parent_pool_id IS NOT NULL
          AND lower(trim(COALESCE(p.legal_entity, '')))
              = lower(trim(COALESCE($3, '')))
          AND lower(trim(COALESCE(p.object_name, '')))
              = lower(trim(COALESCE($4, '')))
        LIMIT 1
        `,
        [poolId, rid, autoSrcD, ftObject]
      );

      if (!poolRes.rowCount) {
        return res.status(400).json({
          success:false,
          error:"Выбранный пул не соответствует ЮрЛицу и Объекту этой строки ФТ"
        });
      }

      const selectedPool = poolRes.rows[0];
      const usedOther = Number(selectedPool.used_other || 0);
      const currentToPay =
        String(ftRow.request_flag || "").trim().toLowerCase() === "обнуление"
          ? 0
          : Number(ftRow.to_pay || 0);

      const poolAmount = Number(selectedPool.amount || 0);

      if (usedOther + currentToPay > poolAmount + 0.000001) {
        return res.status(400).json({
          success:false,
          error:
            "Недостаточно остатка в пуле. Доступно: " +
            Math.max(0, poolAmount - usedOther).toLocaleString("ru-RU", {
              minimumFractionDigits: 2,
              maximumFractionDigits: 2
            })
        });
      }

      // Старое поле src_o сохраняем для совместимости старой логики:
      // в нём остаётся объект, а конкретный пул хранится в funding_pool_id.
      autoSrcO = String(selectedPool.object_name || "").trim() || null;
    } else if (hasFundingPoolId) {
      // Явное очищение выбора пула.
      poolId = null;
      autoSrcO = null;
    }

    const result = await pool.query(
      `
      INSERT INTO zvk_status
        (
          zvk_row_id,
          status_time,
          src_d,
          src_o,
          funding_pool_id,
          status_comment,
          idlzk
        )
      VALUES
        ($1, NOW(), $2, $3, $4, $5, $7)

      ON CONFLICT (zvk_row_id)
      DO UPDATE SET
        status_time = NOW(),
        src_d = EXCLUDED.src_d,

        src_o = CASE
                  WHEN $8 THEN EXCLUDED.src_o
                  WHEN EXCLUDED.src_o IS NULL THEN NULL
                  ELSE COALESCE(EXCLUDED.src_o, zvk_status.src_o)
                END,

        funding_pool_id = CASE
                            WHEN $8 THEN EXCLUDED.funding_pool_id
                            ELSE zvk_status.funding_pool_id
                          END,

        status_comment = CASE
                           WHEN $6 THEN EXCLUDED.status_comment
                           ELSE zvk_status.status_comment
                         END,

        idlzk = CASE
                  WHEN $9 THEN EXCLUDED.idlzk
                  ELSE zvk_status.idlzk
                END

      RETURNING *
      `,
      [
        rid,                                             // $1
        autoSrcD,                                        // $2
        autoSrcO,                                        // $3
        poolId,                                          // $4
        hasStatusComment ? String(status_comment || "") : null, // $5
        hasStatusComment,                                // $6
        hasIdlzk ? String(idlzk || "").trim() : null,    // $7
        hasFundingPoolId,                                // $8
        hasIdlzk                                         // $9
      ]
    );

    res.json({ success: true, row: result.rows[0] });

  } catch (e) {
    console.error("ZVK-STATUS-ROW ERROR:", e);
    res.status(500).json({ success: false, error: e.message });
  }
});

// =====================================================
// ✅ Оплата/Реестр — ПО СТРОКЕ истории (zvk_row_id)
// POST /zvk-pay-row  { is_admin, zvk_row_id, registry_flag, is_paid }
// Новая ZFT создаётся при Заявка = Да, а не при Реестр = Да
// ✅ FIX: авто-строка СИСТЕМА создаётся с is_paid=NULL (пусто), а НЕ "Нет"
// =====================================================

async function rebuildFtTail(client, zvk_row_id) {
  const zr = await client.query(
    `
    SELECT id_ft
    FROM zvk
    WHERE id = $1
    LIMIT 1
    `,
    [Number(zvk_row_id)]
  );

  const ft = String(zr.rows[0]?.id_ft || "").trim();
  if (!ft) {
    return { success:false, reason:"FT_NOT_FOUND" };
  }

const hasReset = await client.query(
  `
  SELECT 1
  FROM zvk z
  JOIN zvk_pay p ON p.zvk_row_id = z.id
  WHERE z.id_ft = $1
    AND p.registry_flag = 'Обнуление'
    AND lower(trim(COALESCE(z.zvk_name,''))) <> 'система'
  LIMIT 1
  `,
  [ft]
);

if (hasReset.rowCount > 0) {
  return {
    success: true,
    ft,
    remaining: 0,
    created: false,
    reason: "HAS_OBNULENIE"
  };
}

  // 1. сумма FT
  const ftRes = await client.query(
    `
    SELECT COALESCE(sum_ft, 0) AS sum_ft
    FROM ft
    WHERE id_ft = $1
    LIMIT 1
    `,
    [ft]
  );

  const ftSum = Number(ftRes.rows[0]?.sum_ft || 0);

  // 2. сколько уже поставлено в Заявка = Да по обычным строкам
  const usedRes = await client.query(
    `
    SELECT COALESCE(SUM(COALESCE(z.to_pay,0)),0) AS used_sum
    FROM public.zvk z
    WHERE z.id_ft = $1
      AND z.request_flag = 'Да'
      AND lower(trim(COALESCE(z.zvk_name,''))) <> 'система'
    `,
    [ft]
  );

  const usedSum = Number(usedRes.rows[0]?.used_sum || 0);
  const remaining = Math.max(ftSum - usedSum, 0);

  // 3. удалить ВСЕ открытые системные хвосты по этому FT
  const tails = await client.query(
    `
    SELECT z.id
    FROM zvk z
    LEFT JOIN zvk_pay p ON p.zvk_row_id = z.id
    WHERE z.id_ft = $1
      AND lower(trim(COALESCE(z.zvk_name,''))) = 'система'
      AND COALESCE(z.request_flag,'') = 'Нет'
      AND COALESCE(p.registry_flag,'') <> 'Да'
      AND COALESCE(p.is_paid,'') <> 'Да'
    `,
    [ft]
  );

  for (const row of tails.rows) {
    const rid = Number(row.id);
    await client.query(`DELETE FROM zvk_pay WHERE zvk_row_id = $1`, [rid]);
    await client.query(`DELETE FROM zvk_status WHERE zvk_row_id = $1`, [rid]);
    await client.query(`DELETE FROM zvk WHERE id = $1`, [rid]);
  }

  // 4. если остаток есть -> создать только ОДИН хвост
  if (remaining > 0) {
    const created = await client.query(
      `SELECT 'ZFT' || nextval('zvk_id_seq')::text AS id_zvk`
    );
    const newIdZvk = created.rows[0].id_zvk;

    const ins = await client.query(
      `
      INSERT INTO zvk (id_zvk, id_ft, zvk_date, zvk_name, to_pay, request_flag)
      VALUES ($1, $2, NOW(), 'СИСТЕМА', 0, 'Нет')
      RETURNING id, id_zvk
      `,
      [newIdZvk, ft]
    );

    const newRowId = Number(ins.rows[0].id);

    await client.query(
      `
      INSERT INTO zvk_pay (zvk_row_id, registry_flag, is_paid, pay_time, agree_time)
      VALUES ($1, NULL, NULL, NULL, NULL)
      ON CONFLICT (zvk_row_id) DO NOTHING
      `,
      [newRowId]
    );

    return {
      success:true,
      ft,
      remaining,
      created:true,
      id_zvk:newIdZvk,
      zvk_row_id:newRowId
    };
  }

  return {
    success:true,
    ft,
    remaining:0,
    created:false
  };
}

app.post("/zvk-pay-row", async (req, res) => {
  const client = await pool.connect();

  try {
    const { is_admin, zvk_row_id, registry_flag, is_paid, login } = req.body;

    const actor = String(login || "").trim().toLowerCase();

    const adminOk =
      is_admin === true || is_admin === 1 || is_admin === "1" ||
      String(is_admin).toLowerCase() === "true";

    const payOk = adminOk || ["b_erkin", "s_zhasulan", "k_ermek", "a_zaitova"].includes(actor);

    if (!payOk) {
      return res.status(403).json({ success:false, error:"only b_erkin/s_zhasulan/k_ermek/a_zaitova/admin allowed" });
    }

    if (!zvk_row_id) {
      return res.status(400).json({ success:false, error:"zvk_row_id required" });
    }

    await client.query("BEGIN");

    const rawReg =
      registry_flag === undefined || registry_flag === null
        ? ""
        : String(registry_flag).trim();

    const reg =
      rawReg === "" || rawReg === "-" || rawReg === "—"
        ? null
        : rawReg;

    if (reg === "Да") await checkFtZlzkRows(client,[Number(zvk_row_id)]);

    const rawPaid =
      is_paid === undefined || is_paid === null
        ? ""
        : String(is_paid).trim();

    const paid =
      rawPaid === "" || rawPaid === "-" || rawPaid === "—"
        ? null
        : rawPaid;

    const r = await client.query(
      `
      INSERT INTO zvk_pay (zvk_row_id, registry_flag, is_paid, pay_time, agree_time)
      VALUES (
        $1,
        $2,
        $3,
        CASE WHEN $3 = 'Да' THEN NOW() ELSE NULL END,
        CASE WHEN $2 IN ('Да','Обнуление') THEN NOW() ELSE NULL END
      )
      ON CONFLICT (zvk_row_id)
      DO UPDATE SET
        registry_flag = EXCLUDED.registry_flag,

        agree_time = CASE
          WHEN EXCLUDED.registry_flag IN ('Да','Обнуление')
            THEN COALESCE(zvk_pay.agree_time, NOW())
          WHEN COALESCE(EXCLUDED.registry_flag,'') = ''
            THEN NULL
          ELSE zvk_pay.agree_time
        END,

        is_paid = EXCLUDED.is_paid,

        pay_time = CASE
          WHEN EXCLUDED.is_paid = 'Да'
            THEN COALESCE(zvk_pay.pay_time, NOW())
          WHEN COALESCE(EXCLUDED.is_paid,'') <> 'Да'
            THEN NULL
          ELSE zvk_pay.pay_time
        END
      RETURNING *;
      `,
      [Number(zvk_row_id), reg, paid]
    );

    let rebuild = null;
    let deletedTail = null;

    // Реестр больше не создаёт и не удаляет новую ZFT.
    if (reg === "Обнуление") {
      await client.query(`
        INSERT INTO public.zvk_status (zvk_row_id, src_o, status_time)
        VALUES ($1, '', NOW())
        ON CONFLICT (zvk_row_id)
        DO UPDATE SET
          src_o = '',
          status_time = NOW()
      `, [Number(zvk_row_id)]);
    }

    await client.query("COMMIT");

    return res.json({
      success: true,
      row: r.rows[0],
      rebuild,
      deletedTail
    });

  } catch (e) {
    await client.query("ROLLBACK");
    console.error("ZVK-PAY-ROW ERROR:", e);
    return res.status(e.status || 500).json({ success:false, error:e.message });
  } finally {
    client.release();
  }
});

async function deleteLastAutoTailByFt(client, zvk_row_id) {
  const zr = await client.query(
    `
    SELECT id_ft, id_zvk
    FROM zvk
    WHERE id = $1
    LIMIT 1
    `,
    [Number(zvk_row_id)]
  );

  const row = zr.rows[0];
  if (!row) return { success:false, reason:"ROW_NOT_FOUND" };

  const ft = String(row.id_ft || "").trim();
  const currentIdZvk = String(row.id_zvk || "").trim();

  if (!ft) return { success:false, reason:"FT_NOT_FOUND" };

  // ищем самый последний авто-хвост СИСТЕМА/Нет, но не текущий цикл
  const tailRes = await client.query(
    `
    SELECT z.id, z.id_zvk
    FROM zvk z
    LEFT JOIN zvk_pay p ON p.zvk_row_id = z.id
    WHERE z.id_ft = $1
      AND z.id_zvk <> $2
      AND lower(trim(COALESCE(z.zvk_name,''))) = 'система'
      AND COALESCE(z.request_flag,'') = 'Нет'
      AND COALESCE(p.registry_flag,'') = ''
      AND COALESCE(p.is_paid,'') = ''
    ORDER BY
      COALESCE(NULLIF(substring(z.id_zvk from '\\d+'), ''), '0')::int DESC,
      z.id DESC
    LIMIT 1
    `,
    [ft, currentIdZvk]
  );

  if (!tailRes.rowCount) {
    return { success:true, deleted:false, reason:"NO_TAIL_FOUND" };
  }

  const tailId = Number(tailRes.rows[0].id);

  await client.query(`DELETE FROM zvk_pay WHERE zvk_row_id = $1`, [tailId]);
  await client.query(`DELETE FROM zvk_status WHERE zvk_row_id = $1`, [tailId]);
  await client.query(`DELETE FROM zvk WHERE id = $1`, [tailId]);

  return {
    success:true,
    deleted:true,
    deleted_row_id: tailId,
    deleted_id_zvk: tailRes.rows[0].id_zvk
  };
}

async function resetFtToInitialState(client, id_ft) {
  // 1. найти самый первый ZFT/системную строку
  const firstRes = await client.query(
    `
    SELECT z.id, z.id_zvk
    FROM zvk z
    WHERE z.id_ft = $1
      AND lower(trim(COALESCE(z.zvk_name,''))) = 'система'
    ORDER BY
      COALESCE(NULLIF(substring(z.id_zvk from '\\d+'), ''), '0')::int ASC,
      z.id ASC
    LIMIT 1
    `,
    [id_ft]
  );

  const firstRow = firstRes.rows[0];
  if (!firstRow) return { success:false, reason:"FIRST_SYSTEM_NOT_FOUND" };

  const keepRowId = Number(firstRow.id);

  // 2. удалить все остальные строки этого FT
  const allRows = await client.query(
    `
    SELECT id
    FROM zvk
    WHERE id_ft = $1
      AND id <> $2
    `,
    [id_ft, keepRowId]
  );

  for (const row of allRows.rows) {
    const rid = Number(row.id);
    await client.query(`DELETE FROM zvk_pay WHERE zvk_row_id = $1`, [rid]);
    await client.query(`DELETE FROM zvk_status WHERE zvk_row_id = $1`, [rid]);
    await client.query(`DELETE FROM zvk WHERE id = $1`, [rid]);
  }

  // 3. у первой системной строки вернуть начальные значения
  await client.query(
    `
UPDATE zvk z
SET
  zvk_name = 'СИСТЕМА',
  to_pay = COALESCE(f.sum_ft, 0),
  request_flag = 'Нет',
  zvk_date = NOW()
FROM ft f
WHERE z.id = $1
  AND f.id_ft = z.id_ft
    `,
    [keepRowId]
  );

  await client.query(
    `
    DELETE FROM zvk_pay
    WHERE zvk_row_id = $1
    `,
    [keepRowId]
  );

  await client.query(
    `
    DELETE FROM zvk_status
    WHERE zvk_row_id = $1
    `,
    [keepRowId]
  );

  await client.query(
    `
    INSERT INTO zvk_pay (zvk_row_id, registry_flag, is_paid, pay_time, agree_time)
    VALUES ($1, NULL, NULL, NULL, NULL)
    ON CONFLICT (zvk_row_id) DO UPDATE SET
      registry_flag = NULL,
      is_paid = NULL,
      pay_time = NULL,
      agree_time = NULL
    `,
    [keepRowId]
  );

  return { success:true, reset:true, keep_row_id: keepRowId, id_zvk: firstRow.id_zvk };
}
// =====================================================
// JOIN: читаем из VIEW ft_zvk_current_v2
// =====================================================

app.get("/ft-zvk-join", async (req, res) => {
  try {
    const login = String(req.query.login || "").trim();
    const loginNorm = login.toLowerCase();

    const isAdmin    = String(req.query.is_admin || "0") === "1";
    const isAll      = String(req.query.is_all || "0") === "1";
    const isOperator = String(req.query.is_operator || "0") === "1";

    // active = без оплаченных
    // paid = только оплаченные
    // all = все
    const paidMode = String(req.query.paid || "active").trim();

    if (!login) {
      return res.status(400).json({ success:false, error:"login is required" });
    }

    const where = [];
    const params = [];

// ✅ Разделение оплаченных только для Админа
if (isAdmin || isAll) {
  if (paidMode === "paid") {
    // ✅ Оплаченные: только Оплачено = Да
    // ❌ Реестр = Обнуление сюда НЕ входит
    where.push(`(
      COALESCE(v.is_paid, '') = 'Да'
      AND COALESCE(v.registry_flag, '') <> 'Обнуление'
    )`);
} else if (paidMode === "reset") {

  // Обнуленные:
  // показываем только строки, где Реестр = Обнуление
  where.push(`
    COALESCE(TRIM(v.registry_flag), '') = 'Обнуление'
  `);

} else {

  // Обычная таблица:
  // показываем неоплаченные строки,
  // где Реестр не равен Обнуление
  where.push(`(
    COALESCE(TRIM(v.is_paid), '') <> 'Да'
    AND COALESCE(TRIM(v.registry_flag), '') <> 'Обнуление'
  )`);
}
}

// ✅ Для инициатора/оператора НЕ фильтруем оплаченные вообще

    if (!(isAdmin || isAll || isOperator)) {
      if (loginNorm === "a_zaitova") {
        // Заитова видит:
        // 1) все свои строки;
        // 2) строки любых инициаторов только для
        //    ЮрЛицо = Сервис НС + Статья ДДС = 103.Командировочные.
        params.push(login);
        const loginParam = `$${params.length}`;

        where.push(`(
          lower(trim(v.input_name)) = lower(trim(${loginParam}))
          OR (
            lower(trim(COALESCE(v.legal_entity, v.src_d, ''))) = lower('Сервис НС')
            AND lower(regexp_replace(COALESCE(v.dds_article, ''), '\\s+', '', 'g'))
                = lower('103.Командировочные')
          )
        )`);
      } else {
        params.push(login);
        where.push(`lower(trim(v.input_name)) = lower(trim($${params.length}))`);
      }
    }


    // Вкладка «ЛЗК счета»: только дополнительный фильтр.
    // Все старые условия прав просмотра и статусов остаются без изменений.
    const ftView = String(req.query.ft_view || 'all').trim().toLowerCase();
    if (!['all', 'lzk'].includes(ftView)) {
      return res.status(400).json({ success:false, error:'INVALID_FT_VIEW' });
    }
    // Вкладки взаимоисключающие. Основание — наличие привязанных ZLZK
    // либо явно отмеченный источник LZK (для старых записей).
    const lzkInvoiceCondition = `(
      EXISTS (
        SELECT 1
        FROM public.zft_zlzk_allocation zza
        JOIN public.zvk zz ON zz.id = zza.zvk_row_id
        WHERE zz.id_ft = v.id_ft
      )
      OR EXISTS (SELECT 1 FROM public.ft_lzk_basis fbl WHERE fbl.id_ft = v.id_ft)
      OR EXISTS (SELECT 1 FROM public.ft fo WHERE fo.id_ft = v.id_ft AND COALESCE(fo.source_type, 'MANUAL') = 'LZK')
    )`;
    where.push(ftView === 'lzk' ? lzkInvoiceCondition : `NOT ${lzkInvoiceCondition}`);

    const whereSql = where.length ? `WHERE ${where.join(" AND ")}` : "";

const query = `
  WITH balance_rows AS (
    SELECT
      v.*,

      GREATEST(
        COALESCE(v.sum_ft, 0)
        - COALESCE(b.used_before, 0),
        0
      )::numeric AS base_balance,

      CASE
        WHEN COALESCE(b.has_reset_to_here, false) THEN 0::numeric
        ELSE GREATEST(
          COALESCE(v.sum_ft, 0)
          - COALESCE(b.used_before, 0)
          - CASE
              WHEN COALESCE(v.request_flag, '') = 'Да'
                THEN COALESCE(v.to_pay, 0)
              ELSE 0
            END,
          0
        )::numeric
      END AS ostatok_calc

    FROM public.ft_zvk_current_v2 v

    LEFT JOIN LATERAL (
      SELECT
        COALESCE(
          SUM(COALESCE(z2.to_pay, 0))
            FILTER (
              WHERE z2.id < v.zvk_row_id
                AND COALESCE(z2.request_flag, '') = 'Да'
            ),
          0
        )::numeric AS used_before,

        COALESCE(
          BOOL_OR(
            z2.id <= v.zvk_row_id
            AND (
              COALESCE(z2.request_flag, '') = 'Обнуление'
              OR COALESCE(p2.registry_flag, '') = 'Обнуление'
            )
          ),
          false
        ) AS has_reset_to_here

      FROM public.zvk z2
      LEFT JOIN public.zvk_pay p2
        ON p2.zvk_row_id = z2.id
      WHERE z2.id_ft = v.id_ft
        AND z2.id <= v.zvk_row_id
    ) b ON TRUE
  )

  SELECT
    v.*,

    ft_origin.source_type AS source_type,

    -- Берём сумму ДоРеестра напрямую из живой строки public.zvk.
    -- Так отображение не зависит от того, успел ли пересоздаться VIEW.
    zlive.pre_registry_amount AS pre_registry_amount_live,

    COALESCE(
      NULLIF(trim(zs.money_type), ''),
      pool_type.money_type,
      ''
    ) AS money_type,

    zs.funding_pool_id,
    COALESCE(lzk_basis.idzlzk_ids, '') AS idzlzk_ids,

    EXISTS (
      SELECT 1
      FROM public.pre_registry_items pri
      WHERE pri.zvk_row_id = v.zvk_row_id
        AND COALESCE(pri.approval_status, '') NOT IN ('Отменено', 'Отклонено')
    ) AS pre_registry_sent

  FROM balance_rows v
  JOIN public.ft ft_origin ON ft_origin.id_ft = v.id_ft

  LEFT JOIN LATERAL (
    SELECT string_agg(x.id_zlzk, ', ' ORDER BY x.id_zlzk) AS idzlzk_ids
    FROM (
      SELECT DISTINCT zza.id_zlzk
      FROM public.zft_zlzk_allocation zza
      JOIN public.zvk zz ON zz.id = zza.zvk_row_id
      WHERE zz.id_ft = v.id_ft

      UNION

      SELECT DISTINCT fbl.id_zlzk
      FROM public.ft_lzk_basis fbl
      WHERE fbl.id_ft = v.id_ft
    ) x
  ) lzk_basis ON TRUE

  LEFT JOIN public.zvk zlive
    ON zlive.id = v.zvk_row_id

  LEFT JOIN public.zvk_status zs
    ON zs.zvk_row_id = v.zvk_row_id
  LEFT JOIN LATERAL (
    SELECT string_agg(
      DISTINCT NULLIF(trim(p.money_type), ''),
      ' + '
      ORDER BY NULLIF(trim(p.money_type), '')
    ) AS money_type
    FROM public.zvk_funding_pool_allocations a
    JOIN public.draft_funding_pool p
      ON p.id = a.funding_pool_id
    WHERE a.zvk_row_id = v.zvk_row_id
  ) pool_type ON TRUE
  ${whereSql}
  ORDER BY
    COALESCE(NULLIF(substring(v.id_ft from '\\d+'), ''), '0')::int DESC,
    v.zvk_date DESC NULLS LAST,
    v.zvk_row_id DESC
`;

    const r = await pool.query(query, params);

    return res.json({
      success: true,
      rows: r.rows,
      paidMode
    });

  } catch (e) {
    console.error("FT-ZVK-JOIN ERROR:", e);
    return res.status(500).json({ success:false, error:e.message });
  }
});


// Проверка остатка на сервере обязательна даже при обходе интерфейса.
async function getLzkInvoiceQtyRemaining_(db,ids,includeDetails=false){
  return db.query(`
    WITH used AS (
      SELECT b.id_zlzk, COALESCE(SUM(b.qty),0)::numeric AS invoiced_qty,
             COUNT(*) FILTER(WHERE b.qty IS NULL OR b.qty<=0)::int AS unknown_invoices
      FROM public.ft_lzk_basis b
      WHERE b.id_zlzk=ANY($1::text[])
      GROUP BY b.id_zlzk
    )
    SELECT r.idzlzk AS id_zlzk,r.fact_qty AS approved_qty,
           CASE WHEN $2::boolean AND lower(trim(COALESCE(r.pto_status,''))) IN ('согласован','согласовано')
                THEN jsonb_build_object(
                   'idlzk',r.idlzk,'object_name',r.object_name,
                   'constructive_name',r.constructive_name,'group_name',r.group_name,
                   'material_name',r.material_name,'unit',r.unit,'initiator',r.initiator,
                   'request_date',to_char(r.request_date,'DD.MM.YYYY HH24:MI'),
                   'pto_status',r.pto_status,'pto_date',to_char(r.pto_date,'DD.MM.YYYY HH24:MI'),
                   'deadline',to_char(r.deadline,'DD.MM.YYYY'),
                   'note',concat_ws(E'\n',NULLIF(r.note,''),(SELECT string_agg(
                      to_char(h.created_at AT TIME ZONE 'Asia/Almaty','DD.MM.YYYY, HH24:MI') || ' · ' || h.author_login || ': ' || h.note,
                      E'\n' ORDER BY h.id) FROM lzk.request_note_history h WHERE h.idzlzk=r.idzlzk)),
                   'documents_url',r.documents_url)
           END AS request_details,
           COALESCE(u.invoiced_qty,0)::numeric AS invoiced_qty,
           COALESCE(u.unknown_invoices,0)::int AS unknown_invoices,
           pp.qty AS previous_qty, COALESCE(pp.amount,0)::numeric AS previous_amount,
           CASE WHEN COALESCE(u.unknown_invoices,0)>0 OR (pp.qty IS NULL AND COALESCE(pp.amount,0)>0)
                THEN NULL
                ELSE ROUND(r.fact_qty-COALESCE(u.invoiced_qty,0)-COALESCE(pp.qty,0),6)
           END AS invoice_remaining_qty
    FROM lzk.requests r
    LEFT JOIN used u ON u.id_zlzk=r.idzlzk
    LEFT JOIN lzk.previous_payments pp ON pp.idzlzk=r.idzlzk
    WHERE r.idzlzk=ANY($1::text[])
  `,[ids,includeDetails]);
}
// Счета резервируют количество сразу при создании, даже до оплаты.
// Проверка выполняется в той же транзакции, что INSERT ft_lzk_basis.
async function validateLzkInvoiceBalances_(db, ids, quantities) {
  const q=await getLzkInvoiceQtyRemaining_(db,ids);
  const byId=new Map(q.rows.map(r=>[r.id_zlzk,r]));
  for(const id of ids){
    const r=byId.get(id), remaining=r?.invoice_remaining_qty;
    if(remaining===null||remaining===undefined||Number(quantities.get(id))>Number(remaining)+1e-7){
      const reason=Number(r?.unknown_invoices)>0?'у ранее созданного счёта отсутствует количество':
        (r?.previous_qty==null&&Number(r?.previous_amount)>0?'неизвестно количество старой оплаты':'доступно '+(remaining??'неизвестно'));
      const e=new Error(id+': превышение остатка для нового счёта ('+reason+')');e.httpStatus=409;throw e;
    }
  }
}

// =====================================================
// SAVE FT (создать FT + авто ZFT + строка СИСТЕМА)
// =====================================================
app.post("/save-ft", async (req, res) => {
  const client = await pool.connect();
  let sourceFileId = "";

  const findExistingBySourceFileId = async (db, fileId) => {
    if (!fileId) return null;

    const existing = await db.query(
      `
      SELECT
        f.id_ft,
        z.id_zvk
      FROM public.ft f
      LEFT JOIN LATERAL (
        SELECT id_zvk
        FROM public.zvk
        WHERE id_ft = f.id_ft
        ORDER BY zvk_date DESC NULLS LAST, id DESC
        LIMIT 1
      ) z ON TRUE
      WHERE f.source_file_id = $1
      LIMIT 1
      `,
      [fileId]
    );

    return existing.rows[0] || null;
  };

  try {
    const {
      input_date,
      input_name,
      legal_entity,
      mechanization,
      object,
      contractor,

      pay_purpose,
      dds_article,
      contract_no,
      contract_date,

      invoice_no,
      invoice_date,
      invoice_pdf,
      sum_ft,
      source_file_id,
      source_type,
      idzlzk_ids,
      idzlzk_amounts
    } = req.body || {};

    sourceFileId = String(source_file_id || "").trim();

    // Никаких ZLZK у обычного ручного ввода не требуется.
    const origin = source_type == null || source_type === "" ? "MANUAL" : String(source_type).trim().toUpperCase();
    if (!["MANUAL", "LZK"].includes(origin)) {
      return res.status(400).json({ success:false, error:"Invalid source_type" });
    }
    if (idzlzk_ids !== undefined && !Array.isArray(idzlzk_ids)) {
      return res.status(400).json({ success:false, error:"idzlzk_ids must be an array" });
    }
    const lzkIds = (idzlzk_ids || []).map(v => String(v ?? "").trim());
    if (lzkIds.some(v => !v || v.length > 120) || new Set(lzkIds).size !== lzkIds.length || lzkIds.length > 500) {
      return res.status(400).json({ success:false, error:"Invalid or duplicate idzlzk_ids" });
    }
    let lzkAmountById=new Map();
    const lzkQtyById=new Map();
    const lzkPriceById=new Map();
    const lzkEnteredAmountById=new Map();
    if(origin==='LZK'){
      if(!Array.isArray(idzlzk_amounts)||idzlzk_amounts.length!==lzkIds.length)return res.status(400).json({success:false,error:'ZLZK_AMOUNTS_REQUIRED'});
      for(const x of idzlzk_amounts){
        const id=String(x?.id_zlzk||'').trim();
        // Некоторые опубликованные Code.gs передают старый формат qty + amount,
        // поэтому при отсутствии нового unit_price восстанавливаем цену из них.
        let price=String(x?.unit_price??x?.price??'').trim().replace(',','.');
        if(!price){
          const oldQty=Number(String(x?.qty??'').replace(',','.'));
          const oldAmount=Number(String(x?.amount??'').replace(',','.'));
          if(!Number.isFinite(oldQty)||oldQty<=0||!Number.isFinite(oldAmount)||oldAmount<=0)
            return res.status(400).json({success:false,error:'UNIT_PRICE_REQUIRED: '+id});
          price=(oldAmount/oldQty).toFixed(5);
        }
        if(!lzkIds.includes(id)||lzkPriceById.has(id)||!/^\d{1,14}(?:\.\d{1,5})?$/.test(price)||Number(price)<=0)
          return res.status(400).json({success:false,error:'INVALID_ZLZK_UNIT_PRICE: '+id});
        const qtyText=String(x?.qty??'').trim().replace(',','.');
        if(!/^\d{1,14}(?:\.\d{1,6})?$/.test(qtyText)||Number(qtyText)<=0)
          return res.status(400).json({success:false,error:'INVALID_INVOICE_QTY: '+id});
        lzkQtyById.set(id,qtyText);
        lzkPriceById.set(id,price);
        const entered=String(x?.amount??'').trim().replace(',','.');
        if(entered){
          const cents=Math.round(Number(entered)*100);
          if(!/^\d+(?:\.\d{1,2})?$/.test(entered)||!Number.isSafeInteger(cents)||cents<=0)
            return res.status(400).json({success:false,error:'INVALID_ZLZK_AMOUNT: '+id});
          lzkEnteredAmountById.set(id,cents);
        }
      }
    }
    if ((origin === "LZK" && lzkIds.length === 0) || (origin !== "LZK" && lzkIds.length > 0)) {
      return res.status(400).json({ success:false, error:"LZK origin must include idzlzk_ids" });
    }


    if (!input_name) {
      return res.status(400).json({ success:false, error:"input_name is required" });
    }
    if (!legal_entity || !object) {
      return res.status(400).json({ success:false, error:"legal_entity/object required" });
    }
    if (!contractor) {
      return res.status(400).json({ success:false, error:"contractor required" });
    }
    if (!invoice_no) {
      return res.status(400).json({ success:false, error:"invoice_no required" });
    }
    if (!invoice_date) {
      return res.status(400).json({ success:false, error:"invoice_date required" });
    }

    const invoiceDateNormalized = doFtNormalizeInvoiceDateBackend_(invoice_date);
    if (!invoiceDateNormalized) {
      return res.status(400).json({
        success:false,
        error:"invoice_date must be YYYY-MM-DD",
        received:String(invoice_date || "")
      });
    }

    const sumNum =
      (sum_ft === "" || sum_ft === null || sum_ft === undefined)
        ? 0
        : Number(sum_ft);

    if (Number.isNaN(sumNum)) {
      return res.status(400).json({ success:false, error:"sum_ft must be number" });
    }

    // Ручной ввод: если оба признака «Да», счет создается только через ЛЗК.
    if (origin === 'MANUAL') {
      let rules;
      try { rules = await ftZlzkRules(); }
      catch (e) { return res.status(503).json({success:false,error:'Не удалось проверить справочники ЛЗК. Повторите отправку.'}); }
      if (ftManualRequiresLzk_(rules, object, dds_article)) {
        return res.status(409).json({success:false,error:FT_MANUAL_LZK_MESSAGE});
      }
    }

    // Сумма проверяется ниже, после загрузки СОГЛАСОВАННОГО количества
    // и расчёта amount = fact_qty × unit_price внутри транзакции.
    await client.query("BEGIN");

    // Все выбранные ZLZK должны существовать; проверка внутри одной транзакции.
    if (origin === "LZK") {
      const found = await client.query(
        `SELECT DISTINCT idzlzk FROM lzk.requests WHERE idzlzk = ANY($1::text[])`,
        [lzkIds]
      );
      const known = new Set(found.rows.map(r => r.idzlzk));
      const missing = lzkIds.filter(id => !known.has(id));
      if (missing.length) {
        await client.query("ROLLBACK");
        return res.status(400).json({ success:false, error:"Unknown idzlzk", missing });
      }
    }

    if(origin==='LZK'){
      // Сериализация конкурирующих попыток создать счета для тех же ZLZK.
      for(const id of [...lzkIds].sort()){
        await client.query('SELECT pg_advisory_xact_lock(hashtext($1))',['ft-lzk:'+id]);
      }
      const approved=await client.query(`
        SELECT idzlzk,fact_qty,pto_status FROM lzk.requests
        WHERE idzlzk=ANY($1::text[]) ORDER BY idzlzk FOR UPDATE`,[lzkIds]);
      if(approved.rows.length!==lzkIds.length||approved.rows.some(x=>
        !['согласован','согласовано'].includes(String(x.pto_status||'').trim().toLowerCase())||Number(x.fact_qty)<=0))
        throw new Error('Не все ЗЛЗК согласованы или количество не положительное');
      for(const x of approved.rows){
        const qty=Number(lzkQtyById.get(x.idzlzk));
        if(!Number.isFinite(qty)||qty<=0||qty>Number(x.fact_qty)+1e-7)
          throw new Error('Количество счёта должно быть больше нуля и не превышать согласованное по '+x.idzlzk);
        const price=Number(lzkPriceById.get(x.idzlzk));
        // Цена вручную: количество × цена. Сумма вручную: точные тиыны
        // сохраняются, если цена совпадает с сумма / количество до 5 знаков.
        // Это исключает расхождение на округлении цены, не отменяя проверку остатка.
        const calculated=Math.round(qty*price*100);
        const entered=lzkEnteredAmountById.get(x.idzlzk);
        if(!Number.isSafeInteger(calculated)||calculated<=0)
          throw new Error('INVALID_ZLZK_AMOUNT: '+x.idzlzk);
        const reverseMatches=entered!==undefined&&Number((entered/100/qty).toFixed(5))===price;
        if(entered!==undefined&&entered!==calculated&&!reverseMatches)
          throw new Error('ZLZK_AMOUNT_PRICE_MISMATCH: '+x.idzlzk);
        lzkAmountById.set(x.idzlzk,((reverseMatches?entered:calculated)/100).toFixed(2));
      }
      const expectedCents=lzkIds.reduce((s,id)=>s+Math.round(Number(lzkAmountById.get(id))*100),0);
      if(expectedCents!==Math.round(Number(sum_ft)*100))
        throw new Error('FT_SUM_MISMATCH_APPROVED_QTY_X_PRICE');
      await validateLzkInvoiceBalances_(client,lzkIds,lzkQtyById);
    }

    // Первая проверка идемпотентности:
    // если этот Google Drive PDF уже отправлялся — просто возвращаем прежние ID.
    if (sourceFileId) {
      const existing = await findExistingBySourceFileId(client, sourceFileId);

      if (existing) {
        await client.query("COMMIT");
        return res.json({
          success:true,
          already_exists:true,
          message:"Этот PDF уже был отправлен. Повторная запись не создана.",
          id_ft:String(existing.id_ft || ""),
          id_zvk:String(existing.id_zvk || "")
        });
      }
    }

    const idRow = await client.query(
      `SELECT 'FT' || nextval('ft_id_seq')::text AS id_ft`
    );
    const id_ft = idRow.rows[0].id_ft;

    let inputDateFormatted = input_date;
    if (input_date && typeof input_date === "string") {
      inputDateFormatted = new Date(input_date);
    }

    const r = await client.query(
      `
      INSERT INTO public.ft
        (
          id_ft,
          input_date,
          input_name,
          legal_entity,
          mechanization,
          "object",
          contractor,
          pay_purpose,
          dds_article,
          contract_no,
          contract_date,
          invoice_no,
          invoice_date,
          invoice_pdf,
          sum_ft,
          source_file_id,
          source_type
        )
      VALUES
        (
          $1,$2,$3,$4,$5,$6,$7,
          $8,$9,$10,$11,
          $12,$13,$14,$15,$16,$17
        )
      RETURNING id_ft
      `,
      [
        id_ft,
        inputDateFormatted,
        String(input_name).trim(),
        String(legal_entity).trim(),
        mechanization ? String(mechanization).trim() : null,
        String(object).trim(),
        String(contractor).trim(),

        pay_purpose ? String(pay_purpose).trim() : null,
        dds_article ? String(dds_article).trim() : null,
        contract_no ? String(contract_no).trim() : null,
        contract_date ? contract_date : null,

        String(invoice_no).trim(),
        invoiceDateNormalized,
        invoice_pdf ? String(invoice_pdf).trim() : null,
        sumNum,
        sourceFileId || null,
        origin
      ]
    );

    // Первоначальное основание FT (не фактическое распределение будущих ZFT).
    for (const id_zlzk of lzkIds) {
      await client.query(
        `INSERT INTO public.ft_lzk_basis (id_ft, id_zlzk, amount, qty, unit_price) VALUES ($1, $2, $3, $4, $5)`,
        [id_ft, id_zlzk, lzkAmountById.get(id_zlzk), lzkQtyById.get(id_zlzk), lzkPriceById.get(id_zlzk)]
      );
    }

    if(origin==='LZK'){
      for(const id of lzkIds){await client.query(
        `INSERT INTO public.ft_lzk_basis_history (id_ft,id_zlzk,action,changed_by,new_amount) VALUES ($1,$2,'ADD',$3,$4)`,
        [id_ft,id,String(input_name).trim(),lzkAmountById.get(id)]);
      }
    }
    const zftRow = await client.query(
      `SELECT 'ZFT' || nextval('zvk_id_seq')::text AS id_zvk`
    );
    const id_zvk = zftRow.rows[0].id_zvk;

    const newZvk = await client.query(
      `
      INSERT INTO public.zvk
        (id_zvk, id_ft, zvk_date, zvk_name, to_pay, request_flag)
      VALUES
        ($1, $2, NOW(), 'СИСТЕМА', 0, 'Нет')
      RETURNING id
      `,
      [id_zvk, id_ft]
    );

    // Источник Див всегда равен выбранному ЮрЛицо/дивизиону.
    await client.query(
      `
      INSERT INTO public.zvk_status
        (zvk_row_id, status_time, src_d)
      VALUES
        ($1, NOW(), $2)
      ON CONFLICT (zvk_row_id)
      DO UPDATE SET
        status_time = NOW(),
        src_d = EXCLUDED.src_d
      `,
      [newZvk.rows[0].id, String(legal_entity).trim()]
    );

    // Реквизиты каждого счёта остаются в public.ft, количество/цена/сумма — в
    // public.ft_lzk_basis. НЕ перезаписываем lzk.supply: у одной ЗЛЗК могут быть
    // разные поставщики и договоры. Панель читает счета через /lzk/ft-invoices.

    await client.query("COMMIT");

    return res.json({
      success:true,
      already_exists:false,
      id_ft:r.rows[0].id_ft,
      id_zvk,
      source_type:origin,
      idzlzk_ids:lzkIds
    });

  } catch (e) {
    try {
      await client.query("ROLLBACK");
    } catch (_) {}

    // Вторая, обязательная защита от гонки:
    // два запроса могли одновременно пройти первую проверку.
    // UNIQUE(source_file_id) пропустит только один.
    if (e && e.code === "23505" && sourceFileId) {
      try {
        const existing = await findExistingBySourceFileId(pool, sourceFileId);

        if (existing) {
          return res.json({
            success:true,
            already_exists:true,
            message:"Этот PDF уже был отправлен. Повторная запись не создана.",
            id_ft:String(existing.id_ft || ""),
            id_zvk:String(existing.id_zvk || "")
          });
        }
      } catch (lookupErr) {
        console.error("SAVE-FT duplicate lookup error:", lookupErr);
      }
    }

    console.error("SAVE-FT ERROR:", e);
    return res.status(e && e.httpStatus ? e.httpStatus : 500).json({
      success:false,
      error:e && e.message ? e.message : String(e)
    });

  } finally {
    client.release();
  }
});

// =====================================================
// FT BASIS: чтение основания и истории; изменение только создателем
// Авторизация по токену текущего входа (без повторного ввода пароля).
// =====================================================
// Поиск заявок для FT BASIS. Требует действующую сессию.
// Источник — те же IDZLZK, которые сервер проверяет при сохранении.


// =====================================================
// ZFT -> ZLZK: список одобренных ZLZK для выбора в карточке ZFT.
// Доступные остатки считаются отдельно в количестве и деньгах.
// Текущая редактируемая ZFT исключается из already allocated, чтобы её можно было менять.
// =====================================================
app.get('/zft-zlzk-options', async (req,res) => {
  try {
    const actor=await getAuthenticatedFtUser(req);
    if(!actor)return res.status(401).json({success:false,error:'AUTH_REQUIRED'});
    const rid=Number(req.query.zvk_row_id);
    if(!Number.isSafeInteger(rid)||rid<=0)return res.status(400).json({success:false,error:'INVALID_ZVK_ROW_ID'});
    const z=(await pool.query(`SELECT z.id_ft,f.input_name,f.object,f.source_type FROM public.zvk z JOIN public.ft f ON f.id_ft=z.id_ft WHERE z.id=$1`,[rid])).rows[0];
    if(!z)return res.status(404).json({success:false,error:'ZFT_ROW_NOT_FOUND'});
    const login=String(actor.login).trim().toLowerCase();
    const canChange=login===String(z.input_name||'').trim().toLowerCase()||['s_zhasulan','k_ermek','a_zaitova'].includes(login);
    if(!canChange)return res.status(403).json({success:false,error:'ZLZK_ONLY_FT_AUTHOR'});
    const basis=(await pool.query(`SELECT id_zlzk,qty,amount FROM public.ft_lzk_basis WHERE id_ft=$1 ORDER BY id`,[z.id_ft])).rows;
    const allocations=(await pool.query(`SELECT id_zlzk,qty,amount FROM public.zft_zlzk_allocation WHERE zvk_row_id=$1 ORDER BY id`,[rid])).rows;
    const rows=(await pool.query(`SELECT idzlzk AS id_zlzk,object_name,material_name,unit,fact_qty AS approved_qty FROM lzk.requests WHERE (lower(trim(COALESCE(pto_status,''))) IN ('согласован','согласовано') AND trim(object_name)=trim($1)) OR idzlzk=ANY($2::text[]) ORDER BY idzlzk`,[z.object,[...new Set([...basis,...allocations].map(x=>x.id_zlzk))]])).rows;
    const quantities=(await getSupplierPaymentQuantities_(pool,rows.map(x=>x.id_zlzk),rid)).rows;
    const byId=new Map(quantities.map(x=>[x.id_zlzk,x]));
    res.json({success:true,basis,allocations,rows:rows.map(x=>({...x,remaining_qty:byId.get(x.id_zlzk)?.supplier_remaining_qty??null}))});
  }catch(e){res.status(500).json({success:false,error:e.message});}
});

app.get('/zft-zlzk-allocation', async (req,res) => {
  try {
    const actor = await getAuthenticatedFtUserOrLogin(req, req.query.login);
    if (!actor) return res.status(401).json({success:false,error:'AUTH_REQUIRED'});
    const rowId=Number(req.query.zvk_row_id||0);
    if(!rowId)return res.status(400).json({success:false,error:'INVALID_ZVK_ROW_ID'});
    const q=await pool.query(`SELECT id,id_zlzk,qty,amount,created_by,created_at,updated_at FROM public.zft_zlzk_allocation WHERE zvk_row_id=$1 ORDER BY id`,[rowId]);
    return res.json({success:true,rows:q.rows});
  }catch(e){return res.status(500).json({success:false,error:e.message});}
});

app.post('/zft-zlzk-allocation/save', (req,res) => res.status(409).json({success:false,error:'Распределение сохраняется вместе с заявкой через /zvk-save'}));

async function saveZftAllocationAtomic(db, req, ft, rid, flag, toPay) {
  // В ЗФТ сохраняется только сумма платежа. Старые исторические
  // распределения не удаляем и не перезаписываем.
  return;
}

// =====================================================
// ЛЗК: сумма закупки, оплачено по FT/ZFT, выставленные счета, остаток.
// Оплаты частичных ZFT распределяются ПРОПОРЦИОНАЛЬНО суммам FT BASIS.
// Не считать начисления оплатой: статус должен быть is_paid='Да'.
// =====================================================

async function getLzkBalancesWithPrevious_(db, ids) {
    return db.query(`
      WITH requested AS (SELECT unnest($1::text[]) AS id_zlzk),
      costs AS (
        SELECT
          r.idzlzk AS id_zlzk,
          MAX(COALESCE(r.fact_qty,0))::numeric AS approved_qty,
          (
            MAX(COALESCE(r.fact_qty,0)) *
            MAX(COALESCE(lim.price_without_vat,0))
          )::numeric AS purchase_total
        FROM lzk.requests r
        LEFT JOIN lzk.limits lim ON lim.idlzk = r.idlzk
        WHERE r.idzlzk=ANY($1::text[])
        GROUP BY r.idzlzk
      ),
      real_alloc AS (
        SELECT
          a.id_zlzk,
          SUM(CASE WHEN p.is_paid='Да' THEN a.qty ELSE 0 END)::numeric AS paid_qty,
          SUM(CASE WHEN p.is_paid='Да' THEN a.amount ELSE 0 END)::numeric AS paid,
          SUM(
            CASE WHEN COALESCE(p.is_paid,'')<>'Да'
                   AND COALESCE(z.request_flag,'')='Да'
              THEN a.qty
              ELSE 0
            END
          )::numeric AS pending_qty,
          SUM(
            CASE WHEN COALESCE(p.is_paid,'')<>'Да'
                   AND COALESCE(z.request_flag,'')='Да'
              THEN a.amount
              ELSE 0
            END
          )::numeric AS pending
        FROM public.zft_zlzk_allocation a
        JOIN public.zvk z ON z.id=a.zvk_row_id
        LEFT JOIN public.zvk_pay p ON p.zvk_row_id=z.id
        WHERE a.id_zlzk=ANY($1::text[])
          AND COALESCE(z.request_flag,'')<>'Обнуление'
          AND COALESCE(p.registry_flag,'')<>'Обнуление'
        GROUP BY a.id_zlzk
      ),
      basis AS (
        SELECT b.id_ft,b.id_zlzk,COALESCE(b.amount,0)::numeric AS amount,NULLIF(f.sum_ft,0)::numeric AS ft_total
        FROM public.ft_lzk_basis b JOIN public.ft f ON f.id_ft=b.id_ft
        WHERE b.id_zlzk=ANY($1::text[])
          AND NOT EXISTS (SELECT 1 FROM public.zft_zlzk_allocation a WHERE a.id_zlzk=b.id_zlzk)
      ),
      zft_current AS (
        SELECT DISTINCT ON (z.id_ft,z.id_zvk) z.id_ft,z.id_zvk,z.to_pay,z.request_flag,z.id AS row_id,p.is_paid,p.registry_flag
        FROM public.zvk z LEFT JOIN public.zvk_pay p ON p.zvk_row_id=z.id
        ORDER BY z.id_ft,z.id_zvk,z.zvk_date DESC NULLS LAST,z.id DESC
      ),
      paid_ft AS (
        SELECT id_ft,SUM(GREATEST(COALESCE(to_pay,0),0))::numeric AS paid_total
        FROM zft_current WHERE is_paid='Да' AND COALESCE(request_flag,'')<>'Обнуление' AND COALESCE(registry_flag,'')<>'Обнуление'
        GROUP BY id_ft
      ),
      legacy AS (
        SELECT b.id_zlzk,SUM(b.amount)::numeric AS invoiced,
               SUM(b.amount*LEAST(COALESCE(p.paid_total,0),COALESCE(b.ft_total,0))/b.ft_total) FILTER(WHERE b.ft_total>0)::numeric AS paid
        FROM basis b LEFT JOIN paid_ft p ON p.id_ft=b.id_ft GROUP BY b.id_zlzk
      )
      SELECT r.id_zlzk,
             COALESCE(c.approved_qty,0)::numeric AS approved_qty,
             COALESCE(c.purchase_total,0)::numeric AS purchase_total,
             CASE WHEN ra.id_zlzk IS NOT NULL THEN 0 ELSE COALESCE(l.invoiced,0) END::numeric AS invoiced,
             COALESCE(pp.amount,0)::numeric AS paid_previous,
             ROUND(COALESCE(ra.paid,l.paid,0),2)::numeric AS paid,
             ROUND(COALESCE(ra.pending,0),2)::numeric AS pending,
             COALESCE(ra.paid_qty,0)::numeric AS paid_qty,
             COALESCE(ra.pending_qty,0)::numeric AS pending_qty,
             GREATEST(COALESCE(c.approved_qty,0)-COALESCE(ra.paid_qty,0)-COALESCE(ra.pending_qty,0),0)::numeric AS remaining_qty,
             ROUND(COALESCE(c.purchase_total,0)-COALESCE(pp.amount,0)-COALESCE(ra.paid,l.paid,0)-COALESCE(ra.pending,0),2)::numeric AS balance,
             ROUND(GREATEST(COALESCE(c.purchase_total,0)-COALESCE(pp.amount,0)-CASE WHEN ra.id_zlzk IS NOT NULL THEN COALESCE(ra.paid,0)+COALESCE(ra.pending,0) ELSE COALESCE(l.invoiced,0) END,0),2)::numeric AS available_to_invoice,
             (c.id_zlzk IS NOT NULL) AS has_purchase_cost,
             CASE WHEN ra.id_zlzk IS NOT NULL THEN 'zft_zlzk_allocation' ELSE 'legacy_ft_basis' END AS allocation_mode
      FROM requested r
      LEFT JOIN costs c ON c.id_zlzk=r.id_zlzk
      LEFT JOIN real_alloc ra ON ra.id_zlzk=r.id_zlzk
      LEFT JOIN legacy l ON l.id_zlzk=r.id_zlzk
      LEFT JOIN lzk.previous_payments pp ON pp.idzlzk=r.id_zlzk
      ORDER BY r.id_zlzk`,[ids]);
}
app.post('/lzk/previous-payment', async (req,res) => {
  try {
    const actor=await getAuthenticatedFtUser(req);
    if(!actor) return res.status(401).json({success:false,error:'AUTH_REQUIRED'});
    if(!['z_karlygash','r_gulnur'].includes(String(actor.login).trim().toLowerCase())) return res.status(403).json({success:false,error:'ACCESS_DENIED'});
    const id=String(req.body?.idzlzk||'').trim().toUpperCase();
    const isQty=req.body?.qty !== undefined;
    const field=isQty?'qty':'amount';
    const raw=String(req.body?.[field]??'').trim().replace(',','.');
    const valid=isQty?/^\d{1,14}(\.\d{1,6})?$/:/^\d{1,16}(\.\d{1,2})?$/;
    if(!/^ZLZK\d+$/.test(id)||!valid.test(raw)) return res.status(400).json({success:false,error:'Некорректное значение'});
    const q=await pool.query(`INSERT INTO lzk.previous_payments(idzlzk,amount,qty,updated_by)
      SELECT $1,${isQty?'0':'$2::numeric'},${isQty?'$2::numeric':'NULL::numeric'},$3 WHERE EXISTS(SELECT 1 FROM lzk.requests WHERE idzlzk=$1)
      ON CONFLICT(idzlzk) DO UPDATE SET ${field}=EXCLUDED.${field},updated_by=EXCLUDED.updated_by,updated_at=now() RETURNING idzlzk`,[id,raw,actor.login]);
    if(!q.rowCount) return res.status(404).json({success:false,error:'ZLZK_NOT_FOUND'});
    res.json({success:true});
  }catch(e){console.error('previous-payment',e);res.status(500).json({success:false,error:e.message});}
});
// Quantities for supplier panel: explicit ZFT allocations take precedence per ZFT.
// A historical zero qty with a positive amount means quantity was not recorded.
// FT basis without explicit allocation: proportion of invoice quantity, not physical receipt.
async function getSupplierPaymentQuantities_(db, ids, excludeRow = 0) {
  return db.query(`
    WITH requested AS (SELECT DISTINCT unnest($1::text[]) AS id_zlzk),
    current_zft AS (
      SELECT DISTINCT ON (z.id_ft,z.id_zvk) z.id,z.id_ft,z.id_zvk,z.to_pay,z.request_flag,
             p.is_paid,p.registry_flag
      FROM public.zvk z LEFT JOIN public.zvk_pay p ON p.zvk_row_id=z.id
      ORDER BY z.id_ft,z.id_zvk,z.zvk_date DESC NULLS LAST,z.id DESC
    ), active_zft AS (
      SELECT *, CASE WHEN is_paid='Да' THEN 'paid' ELSE 'pending' END AS state
      FROM current_zft
      WHERE COALESCE(request_flag,'')<>'Обнуление'
        AND COALESCE(registry_flag,'')<>'Обнуление'
        AND id<>$2 AND COALESCE(to_pay,0)>0
        AND (is_paid='Да' OR request_flag='Да')
    ), pieces AS (
      SELECT a.id_zlzk,z.state,
        CASE WHEN a.qty>0 THEN a.qty ELSE NULL END AS qty
      FROM active_zft z JOIN public.zft_zlzk_allocation a ON a.zvk_row_id=z.id
      WHERE a.id_zlzk=ANY($1::text[]) AND a.amount>0
      UNION ALL
      SELECT b.id_zlzk,z.state,
        CASE WHEN b.qty>0 AND f.sum_ft>0
          THEN b.qty*z.to_pay/f.sum_ft ELSE NULL END AS qty
      FROM active_zft z JOIN public.ft f ON f.id_ft=z.id_ft
      JOIN public.ft_lzk_basis b ON b.id_ft=z.id_ft
      WHERE b.id_zlzk=ANY($1::text[])
        AND NOT EXISTS (SELECT 1 FROM public.zft_zlzk_allocation a WHERE a.zvk_row_id=z.id)
    ), agg AS (
      SELECT id_zlzk,
        CASE WHEN COUNT(*) FILTER (WHERE state='paid' AND qty IS NULL)>0 THEN NULL
          ELSE COALESCE(SUM(qty) FILTER (WHERE state='paid'),0) END AS paid_qty,
        CASE WHEN COUNT(*) FILTER (WHERE state='pending' AND qty IS NULL)>0 THEN NULL
          ELSE COALESCE(SUM(qty) FILTER (WHERE state='pending'),0) END AS pending_qty
      FROM pieces GROUP BY id_zlzk
    )
    SELECT r.id_zlzk,
      CASE WHEN a.id_zlzk IS NULL THEN 0 ELSE ROUND(a.paid_qty,6) END AS supplier_paid_qty,
      CASE WHEN a.id_zlzk IS NULL THEN 0 ELSE ROUND(a.pending_qty,6) END AS supplier_pending_qty,
      CASE WHEN pp.qty IS NOT NULL THEN pp.qty WHEN COALESCE(pp.amount,0)=0 THEN 0 ELSE NULL END AS supplier_previous_qty,
      CASE WHEN req.idzlzk IS NULL THEN NULL
        WHEN a.id_zlzk IS NULL THEN ROUND(req.fact_qty-COALESCE(pp.qty,0),6)
        ELSE ROUND(req.fact_qty-COALESCE(pp.qty,0)-a.paid_qty-a.pending_qty,6) END AS supplier_remaining_qty
    FROM requested r LEFT JOIN lzk.requests req ON req.idzlzk=r.id_zlzk
    LEFT JOIN agg a ON a.id_zlzk=r.id_zlzk
    LEFT JOIN lzk.previous_payments pp ON pp.idzlzk=r.id_zlzk
  `,[ids,excludeRow]);
}

// Все счета ФТ по одной ЗЛЗК — не перезаписываем поставщика вторым счётом.
app.get('/lzk/ft-invoices',async(req,res)=>{
 try{
  const actor=await getAuthenticatedFtUser(req);
  if(!actor)return res.status(401).json({success:false,error:'AUTH_REQUIRED'});
  const ids=String(req.query.ids||'').split(',').map(x=>x.trim().toUpperCase()).filter(Boolean);
  if(!ids.length||ids.length>100||ids.some(x=>!/^ZLZK\d+$/.test(x)))
    return res.status(400).json({success:false,error:'INVALID_ZLZK_IDS'});
  const q=await pool.query(`
    SELECT b.id_zlzk,b.id_ft,b.qty,b.unit_price,b.amount,
           f.contractor AS contractor,
           NULLIF(BTRIM(f.contractor), '') AS supplier_name,
           f.contract_no AS contract_details,
           f.invoice_no,f.invoice_date,f.invoice_pdf,f.input_date
    FROM public.ft_lzk_basis b JOIN public.ft f ON f.id_ft=b.id_ft
    WHERE b.id_zlzk=ANY($1::text[])
    ORDER BY f.input_date DESC NULLS LAST,b.id DESC
  `,[ids]);
  // Денежные поля Панели снабженца доступны только Карлыгаш.
  const canSeeMoney=String(actor.login||'').trim().toLowerCase()==='z_karlygash';
  res.json({success:true,rows:q.rows.map(x=>canSeeMoney?x:{...x,unit_price:null,amount:null})});
 }catch(e){console.error('lzk/ft-invoices',e);res.status(500).json({success:false,error:e.message});}
});

app.get('/ft-lzk-balances', async (req,res) => {
  try {
    const actor = await getAuthenticatedFtUser(req);
    if (!actor) return res.status(401).json({success:false,error:'AUTH_REQUIRED'});
    const ids = String(req.query.ids||'').split(',').map(x=>x.trim().toUpperCase()).filter(Boolean);
    if (!ids.length || ids.length>100 || ids.some(x=>!/^ZLZK\d+$/i.test(x))) {
      return res.status(400).json({success:false,error:'INVALID_ZLZK_IDS'});
    }
    const q = await getLzkBalancesWithPrevious_(pool, ids);
    const quantities=await getSupplierPaymentQuantities_(pool,ids);
    const invoiceRemaining=await getLzkInvoiceQtyRemaining_(pool,ids,true);
    const invoicesById=new Map(invoiceRemaining.rows.map(r=>[r.id_zlzk,r]));
    const qtyById=new Map(quantities.rows.map(r=>[r.id_zlzk,r]));
    res.json({success:true,rows:q.rows.map(r=>({...r,...qtyById.get(r.id_zlzk),...invoicesById.get(r.id_zlzk)})),allocation_mode:'zft_zlzk_with_legacy_ft_basis_fallback'});
  } catch(e) {
    console.error('ft-lzk-balances error',e);
    res.status(500).json({success:false,error:e.message});
  }
});

app.get('/ft-lzk-basis/candidates', async (req,res) => {
  try {
    const actor = await getAuthenticatedFtUser(req);
    if (!actor) return res.status(401).json({success:false,error:'AUTH_REQUIRED'});
    const search = String(req.query.q || '').trim().slice(0,150);
    const pattern = '%' + search + '%';
    const data = await pool.query(`
      SELECT r.idzlzk, r.object_name, r.material_name, r.fact_qty AS approved_qty,
             COALESCE((SELECT MAX(s.supplier_name) FROM lzk.supply s WHERE s.idzlzk=r.idzlzk),'') AS supplier_name
      FROM lzk.requests r
      WHERE r.idzlzk ILIKE $1
         OR COALESCE(r.object_name,'') ILIKE $1
         OR COALESCE(r.material_name,'') ILIKE $1
         OR EXISTS (SELECT 1 FROM lzk.supply s WHERE s.idzlzk=r.idzlzk AND COALESCE(s.supplier_name,'') ILIKE $1)
      ORDER BY r.request_date DESC NULLS LAST, r.idzlzk DESC
      LIMIT 80`,[pattern]);
    return res.json({success:true,rows:data.rows});
  } catch(e) {
    console.error('FT BASIS CANDIDATES:',e);
    return res.status(500).json({success:false,error:'CANDIDATES_UNAVAILABLE'});
  }
});

app.get("/ft-lzk-basis", async (req, res) => {
  try {
    const idFt = String(req.query.id_ft || "").trim();
    if (!idFt) return res.status(400).json({ success:false, error:"id_ft required" });
    const actor = await getAuthenticatedFtUser(req);
    if (!actor) return res.status(401).json({success:false, error:'AUTH_REQUIRED'});

    const ft = await pool.query(
      `SELECT id_ft, input_name, COALESCE(source_type, 'MANUAL') AS source_type
       FROM public.ft WHERE id_ft=$1 LIMIT 1`, [idFt]
    );
    if (!ft.rowCount) return res.status(404).json({ success:false, error:"FT_NOT_FOUND" });
    const owner = String(ft.rows[0].input_name || '').trim().toLowerCase();
    const actorLogin = String(actor.login || '').trim().toLowerCase();
    const privileged = ['admin','supervisor','operator'].includes(String(actor.role_ft || '').toLowerCase())
      || ['b_erkin','s_zhasulan','zh_elnur','t_serik','a_zaitova'].includes(actorLogin);
    if (!privileged && actorLogin !== owner) return res.status(403).json({success:false,error:'NO_VIEW_RIGHTS'});

    const basis = await pool.query(
      `SELECT id_zlzk, qty, amount, unit_price, created_at
       FROM public.ft_lzk_basis WHERE id_ft=$1 ORDER BY id`, [idFt]
    );
    const history = await pool.query(
      `SELECT id_zlzk, action, changed_by, changed_at, old_amount, new_amount
       FROM public.ft_lzk_basis_history WHERE id_ft=$1
       ORDER BY changed_at DESC, id DESC LIMIT 500`, [idFt]
    );
    return res.json({ success:true, ft:ft.rows[0], basis:basis.rows, history:history.rows });
  } catch (e) {
    console.error("GET FT-LZK-BASIS ERROR:", e);
    return res.status(500).json({ success:false, error:"INTERNAL_ERROR" });
  }
});

// POST /ft-lzk-basis/update
// { id_ft:"FT50", idzlzk_ids:["ZLZK101","ZLZK102"] } + Authorization: Bearer <token>
// Передаётся ПОЛНЫЙ итоговый список; пустой список удаляет все связи.
app.post("/ft-lzk-basis/update", async (req, res) => {
  const client=await pool.connect();
  try{
    const actor=await getAuthenticatedFtUser(req,client);
    if(!actor)return res.status(401).json({success:false,error:'AUTH_REQUIRED'});
    const idFt=String(req.body?.id_ft||'').trim();
    if(!/^FT\d+$/.test(idFt))return res.status(400).json({success:false,error:'INVALID_FT'});
    const submitted=req.body?.idzlzk_prices;
    if(!Array.isArray(submitted)||!submitted.length||submitted.length>200)
      return res.status(400).json({success:false,error:'UNIT_PRICES_REQUIRED'});
    const prices=new Map();
    for(const x of submitted){
      const id=String(x?.id_zlzk||'').trim().toUpperCase();
      const price=String(x?.unit_price??'').trim().replace(',','.');
      if(!/^ZLZK\d+$/.test(id)||prices.has(id)||!/^\d{1,14}(?:\.\d{1,5})?$/.test(price)||Number(price)<=0)
        return res.status(400).json({success:false,error:'INVALID_PRICE_OR_ID'});
      prices.set(id,price);
    }
    await client.query('BEGIN');
    const ft=(await client.query('SELECT * FROM public.ft WHERE id_ft=$1 FOR UPDATE',[idFt])).rows[0];
    if(!ft){await client.query('ROLLBACK');return res.status(404).json({success:false,error:'FT_NOT_FOUND'});}
    const login=String(actor.login).trim().toLowerCase();
    if(login!==String(ft.input_name||'').trim().toLowerCase()){
      await client.query('ROLLBACK');return res.status(403).json({success:false,error:'ONLY_FT_CREATOR_CAN_EDIT_BASIS'});
    }
    const basis=(await client.query('SELECT * FROM public.ft_lzk_basis WHERE id_ft=$1 ORDER BY id FOR UPDATE',[idFt])).rows;
    if(basis.length!==prices.size||basis.some(x=>!prices.has(x.id_zlzk))){
      await client.query('ROLLBACK');return res.status(409).json({success:false,error:'BASIS_IDS_ARE_FIXED'});
    }
    let totalCents=0;
    for(const x of basis){
      // Историческое количество, зафиксированное при выставлении счёта,
      // никогда не заменяем актуальным количеством заявки автоматически.
      if(x.qty==null||Number(x.qty)<=0)throw new Error('У старого основания '+x.id_zlzk+' нет сохранённого количества');
      const newAmount=Math.round(Number(x.qty)*Number(prices.get(x.id_zlzk))*100)/100;
      if(!Number.isSafeInteger(Math.round(newAmount*100))||newAmount<=0)throw new Error('INVALID_AMOUNT');
      totalCents+=Math.round(newAmount*100);
      if(Math.round(Number(x.amount||0)*100)!==Math.round(newAmount*100))
        await client.query(`INSERT INTO public.ft_lzk_basis_history (id_ft,id_zlzk,action,changed_by,old_amount,new_amount)
          VALUES($1,$2,'AMOUNT_CHANGE',$3,$4,$5)`,[idFt,x.id_zlzk,login,x.amount,newAmount]);
      await client.query(`UPDATE public.ft_lzk_basis SET unit_price=$3, amount=$4 WHERE id_ft=$1 AND id_zlzk=$2`,
        [idFt,x.id_zlzk,prices.get(x.id_zlzk),newAmount]);
    }
    const allocated=(await client.query(`SELECT COALESCE(SUM(COALESCE(z.to_pay,0)),0) AS used
      FROM public.zvk z WHERE z.id_ft=$1 AND z.request_flag='Да'`,[idFt])).rows[0];
    if(totalCents<Math.round(Number(allocated.used||0)*100)){
      await client.query('ROLLBACK');return res.status(409).json({success:false,error:'FT_TOTAL_BELOW_ZFT_ALLOCATIONS'});
    }
    await client.query('UPDATE public.ft SET sum_ft=$2 WHERE id_ft=$1',[idFt,totalCents/100]);
    await client.query('COMMIT');
    return res.json({success:true,id_ft:idFt,sum_ft:(totalCents/100).toFixed(2)});
  }catch(e){try{await client.query('ROLLBACK')}catch(_){}console.error('FT BASIS PRICE UPDATE',e);return res.status(500).json({success:false,error:e.message})}
  finally{client.release()}
});

// =====================================================
// СОЗДАНИЕ ВХ / ИСХ + ИСТОРИЯ
// =====================================================
app.post("/io-save", async (req, res) => {
  const client = await pool.connect();

  try {
    const rows = Array.isArray(req.body?.rows) ? req.body.rows : [];

    if (!rows.length) {
      return res.status(400).json({
        success: false,
        error: "rows required"
      });
    }

    await client.query("BEGIN");

    let inserted = 0;

    for (const row of rows) {
      const inputDate = String(row?.input_date || "").trim();
      const objectName = String(row?.object || "").trim();
      const divIn = String(row?.div_in || "").trim();
      const dds = String(row?.dds || row?.dds_in || row?.dds_out || "").trim();
      const divOut = String(row?.div_out || "").trim();
      const ddsIn = dds;
      const ddsOut = dds;

      const sumValue = Number(
        String(row?.sum || "")
          .replace(/\s/g, "")
          .replace(",", ".")
      );

      if (!Number.isFinite(sumValue) || sumValue === 0) {
        throw new Error("Введите правильную сумму");
      }

      if (!objectName) {
        throw new Error("Источник Объект не указан");
      }

      if (!divIn) {
        throw new Error("Дивизион Вх не указан");
      }

      if (!dds) {
        throw new Error("ДДС не указан");
      }

      if (!divOut) {
        throw new Error("Дивизион Исх не указан");
      }


      // 1. Сначала создаём историю
      const historyResult = await client.query(
        `
        INSERT INTO public.io_history
        (
          input_date_text,
          sum_value,
          object_name,
          div_in,
          dds_in,
          div_out,
          dds_out
        )
        VALUES ($1,$2,$3,$4,$5,$6,$7)
        RETURNING id
        `,
        [
          inputDate,
          sumValue,
          objectName,
          divIn,
          ddsIn,
          divOut,
          ddsOut
        ]
      );

      const historyId = Number(historyResult.rows[0].id);

      // 2. Создаём ВХ
      await client.query(
        `
        INSERT INTO public.prihod6
        (
          amount_in,
          object_name,
          division_in,
          dds_in,
          io_history_id
        )
        VALUES ($1,$2,$3,$4,$5)
        `,
        [
          sumValue,
          objectName,
          divIn,
          ddsIn,
          historyId
        ]
      );

      // 3. Создаём ИСХ
      await client.query(
        `
        INSERT INTO public.perevod7
        (
          amount_out,
          object_name,
          division_out,
          dds_out,
          io_history_id
        )
        VALUES ($1,$2,$3,$4,$5)
        `,
        [
          sumValue,
          objectName,
          divOut,
          ddsOut,
          historyId
        ]
      );

      inserted++;
    }

    await client.query("COMMIT");

    return res.json({
      success: true,
      inserted
    });

  } catch (e) {
    try {
      await client.query("ROLLBACK");
    } catch (_) {}

    console.error("IO-SAVE ERROR:", e);

    return res.status(500).json({
      success: false,
      error: e.message
    });

  } finally {
    client.release();
  }
});


app.get("/io-history", async (req, res) => {
  const client = await pool.connect();
  try {
    const limit = Math.min(Number(req.query.limit || 200), 500);

    const r = await client.query(`
      SELECT
        id,
        input_date_text,
        sum_value,
        object_name,
        div_in,
        dds_in,
        div_out,
        dds_out
      FROM public.io_history
      ORDER BY id DESC
      LIMIT $1
    `, [limit]);

    res.json({
      success: true,
      rows: r.rows
    });
  } catch (e) {
    console.error("IO-HISTORY ERROR:", e);
    res.status(500).json({ success:false, error:e.message });
  } finally {
    client.release();
  }
});

// =====================================================
// ИЗМЕНЕНИЕ ВХ / ИСХ ИЗ ИСТОРИИ
// Работает и для новых, и для старых записей
// =====================================================
app.put("/io-history/:id", async (req, res) => {
  const client = await pool.connect();

  try {
    const historyId = Number(req.params.id);
    const login = String(req.body?.login || "").trim();

    if (!Number.isInteger(historyId) || historyId <= 0) {
      return res.status(400).json({
        success: false,
        error: "Некорректный ID записи"
      });
    }

    if (!login) {
      return res.status(400).json({
        success: false,
        error: "Логин не передан"
      });
    }

    const userResult = await client.query(
      `
      SELECT login, role_ft, is_active
      FROM public.users
      WHERE lower(trim(login)) = lower(trim($1))
      LIMIT 1
      `,
      [login]
    );

    if (!userResult.rows.length) {
      return res.status(404).json({
        success: false,
        error: "Пользователь не найден"
      });
    }

    const user = userResult.rows[0];

    if (user.is_active === false) {
      return res.status(403).json({
        success: false,
        error: "Пользователь отключён"
      });
    }

    const role = String(user.role_ft || "")
      .trim()
      .toLowerCase();

    const actorLogin = String(user.login || "")
      .trim()
      .toLowerCase();

    const canEdit =
      role === "admin" ||
      role === "админ" ||
      role === "администратор" ||
      ["b_erkin", "s_zhasulan"].includes(actorLogin);

    if (!canEdit) {
      return res.status(403).json({
        success: false,
        error: "Нет доступа на изменение"
      });
    }

    const inputDate = String(req.body?.input_date || "").trim();
    const objectName = String(req.body?.object || "").trim();
    const divIn = String(req.body?.div_in || "").trim();
    const ddsIn = String(req.body?.dds_in || "").trim();
    const divOut = String(req.body?.div_out || "").trim();
    const ddsOut = String(req.body?.dds_out || "").trim();

    const sumValue = Number(
      String(req.body?.sum || "")
        .replace(/\s/g, "")
        .replace(",", ".")
    );

    if (!Number.isFinite(sumValue) || sumValue === 0) {
      return res.status(400).json({
        success: false,
        error: "Введите правильную сумму"
      });
    }

    if (!objectName) {
      return res.status(400).json({
        success: false,
        error: "Источник Объект не указан"
      });
    }

    if (!divIn || !ddsIn || !divOut || !ddsOut) {
      return res.status(400).json({
        success: false,
        error: "Заполните все поля"
      });
    }

    await client.query("BEGIN");

    // Берём старые значения до изменения
    const oldResult = await client.query(
      `
      SELECT
        id,
        created_at,
        input_date_text,
        sum_value,
        object_name,
        div_in,
        dds_in,
        div_out,
        dds_out
      FROM public.io_history
      WHERE id = $1
      LIMIT 1
      `,
      [historyId]
    );

    if (!oldResult.rows.length) {
      await client.query("ROLLBACK");

      return res.status(404).json({
        success: false,
        error: "Запись истории не найдена"
      });
    }

    const old = oldResult.rows[0];

    // =================================================
    // 1. ПРИХОД
    // Сначала пробуем по io_history_id
    // =================================================
    let prihodResult = await client.query(
      `
      UPDATE public.prihod6
      SET
        amount_in = $1,
        object_name = $2,
        division_in = $3,
        dds_in = $4
      WHERE io_history_id = $5
      `,
      [
        sumValue,
        objectName,
        divIn,
        ddsIn,
        historyId
      ]
    );

    // Если старая запись и io_history_id пустой
    if (prihodResult.rowCount === 0) {
      prihodResult = await client.query(
        `
        UPDATE public.prihod6
        SET
          amount_in = $1,
          object_name = $2,
          division_in = $3,
          dds_in = $4,
          io_history_id = $5
        WHERE ctid = (
          SELECT ctid
          FROM public.prihod6
          WHERE io_history_id IS NULL
            AND COALESCE(amount_in, 0) = COALESCE($6::numeric, 0)
            AND trim(COALESCE(object_name, '')) =
                trim(COALESCE($7::text, ''))
            AND trim(COALESCE(division_in, '')) =
                trim(COALESCE($8::text, ''))
            AND trim(COALESCE(dds_in, '')) =
                trim(COALESCE($9::text, ''))
          ORDER BY
            ABS(
              EXTRACT(
                EPOCH FROM (
                  doc_time - COALESCE($10::timestamptz, doc_time)
                )
              )
            ) ASC,
            doc_time DESC
          LIMIT 1
        )
        `,
        [
          sumValue,
          objectName,
          divIn,
          ddsIn,
          historyId,

          old.sum_value,
          old.object_name,
          old.div_in,
          old.dds_in,
          old.created_at
        ]
      );
    }

    // =================================================
    // 2. ПЕРЕВОД
    // Сначала пробуем по io_history_id
    // =================================================
    let perevodResult = await client.query(
      `
      UPDATE public.perevod7
      SET
        amount_out = $1,
        object_name = $2,
        division_out = $3,
        dds_out = $4
      WHERE io_history_id = $5
      `,
      [
        sumValue,
        objectName,
        divOut,
        ddsOut,
        historyId
      ]
    );

    // Если старая запись и io_history_id пустой
    if (perevodResult.rowCount === 0) {
      perevodResult = await client.query(
        `
        UPDATE public.perevod7
        SET
          amount_out = $1,
          object_name = $2,
          division_out = $3,
          dds_out = $4,
          io_history_id = $5
        WHERE ctid = (
          SELECT ctid
          FROM public.perevod7
          WHERE io_history_id IS NULL
            AND COALESCE(amount_out, 0) = COALESCE($6::numeric, 0)
            AND trim(COALESCE(object_name, '')) =
                trim(COALESCE($7::text, ''))
            AND trim(COALESCE(division_out, '')) =
                trim(COALESCE($8::text, ''))
            AND trim(COALESCE(dds_out, '')) =
                trim(COALESCE($9::text, ''))
          ORDER BY
            ABS(
              EXTRACT(
                EPOCH FROM (
                  doc_time - COALESCE($10::timestamptz, doc_time)
                )
              )
            ) ASC,
            doc_time DESC
          LIMIT 1
        )
        `,
        [
          sumValue,
          objectName,
          divOut,
          ddsOut,
          historyId,

          old.sum_value,
          old.object_name,
          old.div_out,
          old.dds_out,
          old.created_at
        ]
      );
    }

    if (
      prihodResult.rowCount === 0 ||
      perevodResult.rowCount === 0
    ) {
      await client.query("ROLLBACK");

      return res.status(404).json({
        success: false,
        error:
          "Связанные строки в prihod6 или perevod7 не найдены. " +
          "История и база не были изменены.",
        updated: {
          prihod: prihodResult.rowCount,
          perevod: perevodResult.rowCount
        }
      });
    }

    // Историю меняем только после успешного изменения базы
    await client.query(
      `
      UPDATE public.io_history
      SET
        input_date_text = $1,
        sum_value = $2,
        object_name = $3,
        div_in = $4,
        dds_in = $5,
        div_out = $6,
        dds_out = $7
      WHERE id = $8
      `,
      [
        inputDate,
        sumValue,
        objectName,
        divIn,
        ddsIn,
        divOut,
        ddsOut,
        historyId
      ]
    );

    await client.query("COMMIT");

    return res.json({
      success: true,
      message: "История и база обновлены",
      updated: {
        history: 1,
        prihod: prihodResult.rowCount,
        perevod: perevodResult.rowCount
      }
    });

  } catch (e) {
    try {
      await client.query("ROLLBACK");
    } catch (_) {}

    console.error("IO-HISTORY UPDATE ERROR:", e);

    return res.status(500).json({
      success: false,
      error: e.message
    });

  } finally {
    client.release();
  }
});

app.get("/division-svod", async (req, res) => {
  const client = await pool.connect();

  try {
    const r = await client.query(`
      SELECT
        division_dds,
        amount_in,
        amount_out,
        to_pay_paid,
        balance,
        to_pay_registry,
        balance_after_registry
      FROM public.division_svod_web_v1
      ORDER BY division_dds
    `);

    res.json({ ok: true, rows: r.rows });

  } catch (e) {
    console.error("DIVISION-SVOD ERROR:", e);
    res.status(500).json({ ok: false, error: String(e.message || e) });
  } finally {
    client.release();
  }
});

// =====================================================
// САЛЬДО ПО ИСТОЧНИКАМ ЗА ВЫБРАННЫЙ ПЕРИОД
// =====================================================
app.get("/division-saldo-period", async (req, res) => {
  try {
    const dateFrom = String(req.query.dateFrom || "").trim();
    const dateTo = String(req.query.dateTo || "").trim();

    if (
      !/^\d{4}-\d{2}-\d{2}$/.test(dateFrom) ||
      !/^\d{4}-\d{2}-\d{2}$/.test(dateTo)
    ) {
      return res.status(400).json({
        success: false,
        error: "dateFrom и dateTo обязательны в формате YYYY-MM-DD"
      });
    }

    if (dateFrom > dateTo) {
      return res.status(400).json({
        success: false,
        error: "Дата начала не может быть позже даты окончания"
      });
    }

    const result = await pool.query(
      `
      SELECT
        division_dds,
        opening_balance,
        period_amount_in,
        period_amount_out,
        period_to_pay_paid,
        period_result,
        closing_balance
      FROM public.get_division_saldo(
        $1::date,
        $2::date
      )
      ORDER BY division_dds
      `,
      [dateFrom, dateTo]
    );

    return res.json({
      success: true,
      dateFrom,
      dateTo,
      rows: result.rows
    });

  } catch (error) {
    console.error("DIVISION SALDO PERIOD ERROR:", error);

    return res.status(500).json({
      success: false,
      error: error.message || String(error)
    });
  }
});

// Эндпоинт для получения конкретной записи по ID
app.get("/data/:number", async (req, res) => {
  try {
    const number = String(req.params.number || "").trim();

    const result = await pool.query(
      `
      SELECT *
      FROM public.docs_from_1c
      WHERE doc_number = $1
      `,
      [number]
    );

    if (result.rows.length === 0) {
      return res.status(404).json({
        success: false,
        error: "Запись не найдена"
      });
    }

    res.json({
      success: true,
      row: result.rows[0]
    });
  } catch (error) {
    console.error("❌ Ошибка в /data/:number:", error);
    res.status(500).json({
      success: false,
      error: error.message
    });
  }
});


app.get("/svod-object", async (req, res) => {
  const client = await pool.connect();

  try {
    const r = await client.query(`
      SELECT
        object_name,

        amount AS amount_in,
        to_pay_paid AS to_pay,
        balance,

        ft_kasenov,
        balance_kasenov,

        to_pay_registry AS registry,
        balance_after_registry AS balance_registry,

        ft_zayavka,
        balance_zayavka

      FROM public.svod_object_v1
      ORDER BY object_name
    `);

    res.json({
      ok: true,
      rows: r.rows
    });

  } catch (e) {
    console.error("SVOD-OBJECT ERROR:", e);

    res.status(500).json({
      ok: false,
      error: String(e.message || e)
    });

  } finally {
    client.release();
  }
});





async function createNotification({
  userLogin,
  type,
  title,
  message,
  entityId,
  entityPage
}) {
  try {
    if (!userLogin) return;

    await pool.query(`
      INSERT INTO public.notifications
      (
        user_login,
        type,
        title,
        message,
        entity_id,
        entity_page
      )
      VALUES ($1,$2,$3,$4,$5,$6)
    `, [
      String(userLogin || "").trim(),
      String(type || "").trim(),
      String(title || "").trim(),
      String(message || "").trim(),
      entityId ? Number(entityId) : null,
      entityPage ? String(entityPage).trim() : null
    ]);

  } catch (e) {
    console.error("createNotification error:", e);
  }
}


app.post("/change-password", async (req, res) => {
  try {
    const { email, old_password, new_password } = req.body || {};

    const emailNorm = normalizeEmail(email);
    const oldPass = String(old_password || "").trim();
    const newPass = String(new_password || "").trim();

    if (!emailNorm || !oldPass || !newPass) {
      return res.status(400).json({
        success: false,
        message: "Заполните все поля"
      });
    }

    if (newPass.length < 6) {
      return res.status(400).json({
        success: false,
        message: "Новый пароль должен быть не менее 6 символов"
      });
    }

    const userRes = await pool.query(`
      SELECT id, password
      FROM public.users
      WHERE lower(trim(email)) = $1
      LIMIT 1
    `, [emailNorm]);

    if (!userRes.rows.length) {
      return res.status(404).json({
        success: false,
        message: "Пользователь не найден"
      });
    }

    const user = userRes.rows[0];

    if (String(user.password || "") !== oldPass) {
      return res.status(400).json({
        success: false,
        message: "Старый пароль неверный"
      });
    }

    await pool.query(`
      UPDATE public.users
      SET password = $1
      WHERE id = $2
    `, [newPass, user.id]);

    // Revoke every previously issued session for this user after password change.
    await pool.query(`
      DELETE FROM public.app_sessions
      WHERE lower(trim(user_login)) = (
        SELECT lower(trim(login)) FROM public.users WHERE id = $1
      )
    `, [user.id]);

    res.json({ success: true });

  } catch (e) {
    console.error("CHANGE PASSWORD ERROR:", e);
    res.status(500).json({
      success: false,
      message: "Ошибка сервера"
    });
  }
});

async function setRequestRegistryYes(client, request_id) {
  await client.query(`
    INSERT INTO public.zvk_pay (zvk_row_id, registry_flag, agree_time)
    SELECT
      i.zvk_row_id,
      'Да',
      NOW()
    FROM public.request_items i
    WHERE i.request_id = $1
      AND i.zvk_row_id IS NOT NULL
    ON CONFLICT (zvk_row_id)
    DO UPDATE SET
      registry_flag = 'Да',
      agree_time = COALESCE(public.zvk_pay.agree_time, NOW())
  `, [request_id]);

  // Реестр Согласовано = Да здесь только меняет статус.
  // Новая ZFT с остатком создаётся при Заявка = Да.

}

// =====================================================
// ПЕЧАТЬ НОВЫХ СТРОК, УТВЕРЖДЁННЫХ КАСЕНОВЫМ ЕРМЕКОМ
// =====================================================
app.get("/request-print-pending", async (req, res) => {
  try {
    const rows = await pool.query(`
      SELECT
        i.id AS request_item_id,
        i.object,
        COALESCE(NULLIF(trim(i.src_d), ''), '') AS legal_entity,
        i.input_name,
        i.id_zvk,
        i.contractor,
        i.pay_purpose,
        i.dds_article,
        i.contract_no,
        i.invoice_no,
        i.invoice_date,
        i.src_o,
        i.to_pay
      FROM public.request_items i
      JOIN public.request_head h
        ON h.id = i.request_id
      WHERE lower(trim(COALESCE(h.approve_ermek_status, ''))) IN
            ('утверждено', 'согласовано', 'да')
        AND i.printed_at IS NULL
      ORDER BY h.approve_ermek_time ASC NULLS LAST, i.id ASC
    `);

    return res.json({
      success: true,
      count: rows.rowCount,
      rows: rows.rows
    });
  } catch (e) {
    console.error("REQUEST PRINT PENDING ERROR:", e);
    return res.status(500).json({ success: false, error: e.message });
  }
});

app.post("/request-print-mark", async (req, res) => {
  try {
    const login = String(req.body?.login || "").trim();
    const itemIds = Array.isArray(req.body?.item_ids)
      ? [...new Set(req.body.item_ids.map(Number).filter(Boolean))]
      : [];

    if (!login) {
      return res.status(400).json({ success: false, error: "login required" });
    }
    if (!itemIds.length) {
      return res.status(400).json({ success: false, error: "item_ids required" });
    }

    const updated = await pool.query(`
      UPDATE public.request_items i
      SET printed_at = NOW(),
          printed_by = $2
      FROM public.request_head h
      WHERE h.id = i.request_id
        AND i.id = ANY($1::bigint[])
        AND i.printed_at IS NULL
        AND lower(trim(COALESCE(h.approve_ermek_status, ''))) IN
            ('утверждено', 'согласовано', 'да')
      RETURNING i.id, i.printed_at, i.printed_by
    `, [itemIds, login]);

    return res.json({
      success: true,
      updated_count: updated.rowCount,
      rows: updated.rows
    });
  } catch (e) {
    console.error("REQUEST PRINT MARK ERROR:", e);
    return res.status(500).json({ success: false, error: e.message });
  }
});

app.get("/request-card", async (req, res) => {
  try {
    const id = Number(req.query.id);
    const login = String(req.query.login || "").trim().toLowerCase();
    const isMadina = login === "i_madina";
    if (isMadina && !(await getAuthenticatedFtUserOrLogin(req, login))) {
      return res.status(401).json({success:false, error:"Войдите заново в Service NS"});
    }

    if (!id) {
      return res.status(400).json({
        success: false,
        error: "id required"
      });
    }

    const headRes = await pool.query(`
      SELECT
        id,
        request_no,
        request_date,
        created_by,
        total_amount,
        items_count,
        created_at,

        acc_zhasulan_status,
        acc_zhasulan_time,
        acc_zhasulan_comment,

        acc_zaitova_status,
        acc_zaitova_time,
        acc_zaitova_comment,

        acc_zhas_status,
        acc_zhas_time,
        acc_zhas_comment,


        acc_marat_status,
        acc_marat_time,
        acc_marat_comment,

        acc_ermek_status,
        acc_ermek_time,
        acc_ermek_comment,

        approve_ermek_status,
        approve_ermek_time,
        approve_ermek_comment
      FROM public.request_head
      WHERE id = $1
      LIMIT 1
    `, [id]);

    if (!headRes.rowCount) {
      return res.status(404).json({
        success: false,
        error: "Заявка не найдена"
      });
    }

    const itemsRes = await pool.query(`
      SELECT
        i.id,
        i.request_id,
        i.zvk_row_id,
        i.id_ft,
        i.id_zvk,
        i.object,
        ${isMadina ? MADINA_REGISTRY_ENTITY_SQL : "COALESCE(NULLIF(trim(cur.legal_entity), ''), NULLIF(trim(i.src_d), ''), '')"} AS legal_entity,
        i.input_name,
        i.contractor,
        i.pay_purpose,
        i.dds_article,
        i.contract_no,
        i.invoice_no,
        i.invoice_date,
        i.invoice_pdf,
        i.src_d,
        i.src_o,
        COALESCE(
          NULLIF(trim(cur.money_type), ''),
          NULLIF(trim(i.money_type), ''),
          ''
        ) AS money_type,
        COALESCE(NULLIF(i.idlzk, ''), cur.idlzk, '') AS idlzk,
        COALESCE(i.idzlzk, (
            SELECT string_agg(DISTINCT a.id_zlzk, ', ' ORDER BY a.id_zlzk)
            FROM public.zft_zlzk_allocation a
            WHERE a.zvk_row_id = i.zvk_row_id
          ), '') AS idzlzk,
        COALESCE(cur.to_pay, i.to_pay) AS to_pay,
        COALESCE(cur.esk_return, i.esk_return, false) AS esk_return,
        COALESCE(cur.return_amount, 0) AS return_amount,
        COALESCE(cur.returned_amount, 0) AS returned_amount,
        COALESCE(cur.return_status, '') AS return_status,
        cur.return_time,
        COALESCE(cur.return_by, '') AS return_by,

        COALESCE(cur.request_flag, '') AS request_flag,
        COALESCE(cur.registry_flag, '') AS registry_flag,
        COALESCE(i.aray_paid, '') AS aray_paid,
        COALESCE(cur.is_paid, '') AS is_paid
      FROM public.request_items i
      LEFT JOIN public.ft_zvk_current_v2 cur
        ON cur.zvk_row_id = i.zvk_row_id
      ${isMadina ? "LEFT JOIN public.ft f ON f.id_ft = i.id_ft" : ""}
      WHERE i.request_id = $1
        ${isMadina ? "AND " + MADINA_REGISTRY_SCOPE_SQL + " AND lower(trim(COALESCE(cur.registry_flag, ''))) <> 'обнуление'" : ""}
      ORDER BY i.id ASC
    `, [id]);

    if (isMadina && !itemsRes.rowCount) {
      return res.status(404).json({success:false, error:"Реестр не найден"});
    }
    const itemsWithRoute = [];

    for (const item of itemsRes.rows) {
      itemsWithRoute.push({
        ...item,
        needs_ismagulov: await rowNeedsIsmagulov(item)
      });
    }

    return res.json({
      success: true,
      head: isMadina ? {
        ...headRes.rows[0],
        items_count: itemsWithRoute.length,
        total_amount: itemsWithRoute.reduce((sum, item) => sum + Number(item.to_pay || 0), 0)
      } : headRes.rows[0],
      items: itemsWithRoute
    });

  } catch (e) {
    console.error("REQUEST-CARD ERROR:", e);
    return res.status(500).json({
      success: false,
      error: e.message
    });
  }
});

app.post("/approve-rows", async (req, res) => {
  const client = await pool.connect();

  try {
    const requestId = Number(
      req.body?.request_id ||
      req.body?.id
    );

    const login = String(req.body?.login || "")
      .trim()
      .toLowerCase();

    const action = String(req.body?.action || "agree")
      .trim()
      .toLowerCase();

    const comment = String(req.body?.comment || "").trim();

    if (!requestId) {
      return res.status(400).json({
        success: false,
        error: "request_id required"
      });
    }

    if (!login) {
      return res.status(400).json({
        success: false,
        error: "login required"
      });
    }

    const agreeApprovers = {
      s_zhasulan: {
        title: "Сулейменов Жасулан",
        nameCol: "acc_zhasulan_name",
        statusCol: "acc_zhasulan_status",
        timeCol: "acc_zhasulan_time",
        commentCol: "acc_zhasulan_comment"
      },

z_karlygash: {
  title: "Жаркымбаева Карлыгаш ",
  nameCol: "acc_zhas_name",
  statusCol: "acc_zhas_status",
  timeCol: "acc_zhas_time",
  commentCol: "acc_zhas_comment"
},

      a_zaitova: {
        title: "Заитова Алия",
        nameCol: "acc_zaitova_name",
        statusCol: "acc_zaitova_status",
        timeCol: "acc_zaitova_time",
        commentCol: "acc_zaitova_comment"
      },


      k_marat: {
        title: "Койлибаев Марат",
        nameCol: "acc_marat_name",
        statusCol: "acc_marat_status",
        timeCol: "acc_marat_time",
        commentCol: "acc_marat_comment"
      },

      k_ermek: {
        title: "Касенов Ермек",
        nameCol: "acc_ermek_name",
        statusCol: "acc_ermek_status",
        timeCol: "acc_ermek_time",
        commentCol: "acc_ermek_comment"
      }
    };

    const approveApprovers = {
      k_ermek: {
        title: "Касенов Ермек",
        nameCol: "approve_ermek_name",
        statusCol: "approve_ermek_status",
        timeCol: "approve_ermek_time",
        commentCol: "approve_ermek_comment"
      }
    };

    let approver = null;
    let stageName = "";

    if (
      action === "agree" ||
      action === "reject_agree"
    ) {
      approver = agreeApprovers[login];
      stageName = "Согласование";
    }

    // Только Касенов Ермек может вернуть своё выполненное согласование
    // из «Согласовано» обратно в «Ожидает».
    if (action === "reset_agree") {
      approver = login === "k_ermek" ? agreeApprovers.k_ermek : null;
      stageName = "Согласование";
    }

    if (
      action === "approve" ||
      action === "reject_approve"
    ) {
      approver = approveApprovers[login];
      stageName = "Утверждение";
    }

    if (!approver) {
      return res.status(403).json({
        success: false,
        error: "Нет прав на это действие"
      });
    }

    await client.query("BEGIN");

    const headResult = await client.query(`
      SELECT
        id,
        request_no,
        total_amount,

        acc_zhasulan_status,
        acc_zhas_status,
        acc_zaitova_status,

        acc_marat_status,
        acc_ermek_status,
        approve_ermek_status

      FROM public.request_head
      WHERE id = $1
      LIMIT 1
      FOR UPDATE
    `, [requestId]);

    if (!headResult.rowCount) {
      throw new Error("Заявка не найдена");
    }

    const head = headResult.rows[0];

    // Касенов Ермек может снять только своё собственное согласование.
    // Финальное утверждение approve_ermek_status и остальные этапы не меняем.
    if (action === "reset_agree") {
      const currentStatus = String(head.acc_ermek_status || "").trim().toLowerCase();

      if (!["согласовано", "согласован", "да", "утверждено"].includes(currentStatus)) {
        const err = new Error("Согласование Касенова Ермека уже находится в статусе «Ожидает»");
        err.statusCode = 409;
        throw err;
      }

      await client.query(`
        UPDATE public.request_head
        SET
          acc_ermek_name = 'Касенов Ермек',
          acc_ermek_status = 'Ожидает',
          acc_ermek_time = NULL,
          acc_ermek_comment = NULL
        WHERE id = $1
      `, [requestId]);

      await client.query(`
        INSERT INTO public.request_approve_log
        (
          request_id,
          stage_name,
          approver_login,
          approver_name,
          action_type,
          comment_text
        )
        VALUES ($1, $2, $3, $4, $5, $6)
      `, [
        requestId,
        "Согласование",
        login,
        "Касенов Ермек",
        "reset_agree",
        "Возвращено в Ожидает"
      ]);

      await client.query("COMMIT");

      return res.json({
        success: true,
        request_id: requestId,
        login,
        action: "reset_agree",
        status: "Ожидает"
      });
    }

    const needsIsmagulov = await requestNeedsIsmagulov(
      client,
      requestId
    );
    const usesZaitova = registryUsesSavedZaitova(
      head,
      await requestUsesZaitova(client, requestId)
    );

    /*
     * КАСЕНОВ ЕРМЕК — ЗАЩИТА ОСТАТКА ПО ИСТОЧНИКУ ОБЪЕКТА.
     *
     * 1) На action="agree" текущая заявка ЕЩЁ не входит в «ФТ Касенов Е.Е».
     *    Поэтому считаем прогноз:
     *      текущий balance_kasenov - сумма текущей заявки по Источник Объект.
     *    Если прогноз < 0 — согласование запрещаем.
     *
     * 2) На action="approve" заявка уже должна входить в «ФТ Касенов Е.Е».
     *    Поэтому повторно сумму заявки не вычитаем, а просто запрещаем
     *    утверждение, если готовый balance_kasenov уже меньше нуля.
     *
     * Advisory lock не даёт двум параллельным действиям по одному
     * Источник Объект одновременно пройти проверку на старом остатке.
     */
    if (
      login === "k_ermek" &&
      (action === "agree" || action === "approve")
    ) {
      await client.query(`
        SELECT pg_advisory_xact_lock(hashtext(x.object_key))
        FROM (
          SELECT DISTINCT lower(trim(i.src_o)) AS object_key
          FROM public.request_items i
          WHERE i.request_id = $1
            AND NULLIF(trim(i.src_o), '') IS NOT NULL
          ORDER BY lower(trim(i.src_o))
        ) x
      `, [requestId]);
    }

    if (login === "k_ermek" && action === "agree") {
      const currentErmekAgreeStatus =
        String(head.acc_ermek_status || "").trim().toLowerCase();

      if (
        ["согласовано", "согласован", "да", "утверждено"]
          .includes(currentErmekAgreeStatus)
      ) {
        const err = new Error(
          "Касенов Ермек уже согласовал эту заявку. " +
          "Сначала верните его согласование в «Ожидает»."
        );
        err.statusCode = 409;
        err.errorCode = "ERMEK_AGREE_ALREADY_DONE";
        throw err;
      }

      // Проверка отрицательного остатка при согласовании отключена.
      // Согласование Ермека больше не блокируется по этому условию.
    }

    // Проверка отрицательного остатка при финальном утверждении отключена.
    // Ермек может утвердить заявку независимо от balance_kasenov.

    // Для заявок с маршрутом Алии Жасулан не участвует — после Карлыгаш идёт Алия.
    // Карлыгаш может участвовать и в Сервис НС, если Статья ДДС требует её согласования.
    if (
      usesZaitova &&
      login === "s_zhasulan"
    ) {
      throw new Error(
        "Для этой заявки согласует Заитова Алия"
      );
    }

    if (login === "a_zaitova" && !usesZaitova) {
      throw new Error(
        "Заитова Алия не назначена согласующим по этой заявке"
      );
    }

    /*
     * 1. Жаркымбаева Карлыгаш согласует первым ТОЛЬКО по Статье ДДС.
     * Объект, Дивизион и ЮрЛицо на необходимость её этапа больше не влияют.
     */
    if (
      login === ISMAGULOV_LOGIN &&
      !needsIsmagulov
    ) {
      throw new Error(
        "Для этой Статьи ДДС согласование Жаркымбаевой Карлыгаш не требуется"
      );
    }

    /*
     * Этапность:
     * 1) Карлыгаш — если Статья ДДС требует её согласования.
     * 2) Затем либо Жасулан (обычные ЮрЛицо), либо Алия (Сервис НС, ИП КСС, OzgeMusic).
     * 3) Марат.
     *
     * Ермек — исключение:
     * action="agree", "reject_agree" и "approve" не ждут Марата.
     */

    const karlygashDone =
      !needsIsmagulov ||
      String(head.acc_zhas_status || "").trim() === "Согласовано";

    const secondStageDone = usesZaitova
      ? String(head.acc_zaitova_status || "").trim() === "Согласовано"
      : String(head.acc_zhasulan_status || "").trim() === "Согласовано";


    const maratDone =
      String(head.acc_marat_status || "").trim() === "Согласовано";

    // Алия и Жасулан ждут Карлыгаш, только если её этап требуется.
    if (
      (action === "agree" || action === "reject_agree") &&
      login === "a_zaitova" &&
      !karlygashDone
    ) {
      throw new Error("Сначала должна согласовать Жаркымбаева Карлыгаш");
    }

    if (
      (action === "agree" || action === "reject_agree") &&
      login === "s_zhasulan" &&
      !karlygashDone
    ) {
      throw new Error("Сначала должна согласовать Жаркымбаева Карлыгаш");
    }

    // Марат ждёт Карлыгаш (если требуется) и Жасулана/Алию.
    if ((action === "agree" || action === "reject_agree") && login === "k_marat") {
      if (!karlygashDone) throw new Error("Сначала должна согласовать Жаркымбаева Карлыгаш");
      if (!secondStageDone) throw new Error(usesZaitova
        ? "Сначала должна согласовать Заитова Алия"
        : "Сначала должен согласовать Сулейменов Жасулан");
    }

    // Ермек может согласовать сразу.
    // Для action="agree" / "reject_agree" он не ждёт Марата.
    // Финальное утверждение action="approve" также доступно сразу.

    const isReject =
      action === "reject_agree" ||
      action === "reject_approve";

    const statusText = isReject
      ? "Отклонено"
      : "Согласовано";

    await client.query(`
      UPDATE public.request_head
      SET
        ${approver.nameCol} = $2,
        ${approver.statusCol} = $3,
        ${approver.timeCol} = NOW(),
        ${approver.commentCol} = $4
      WHERE id = $1
    `, [
      requestId,
      approver.title,
      statusText,
      comment
    ]);

    await client.query(`
      INSERT INTO public.request_approve_log
      (
        request_id,
        stage_name,
        approver_login,
        approver_name,
        action_type,
        comment_text
      )
      VALUES ($1, $2, $3, $4, $5, $6)
    `, [
      requestId,
      stageName,
      login,
      approver.title,
      action,
      comment
    ]);

    /*
     * Отклонение Исмагулова или Сулейменова сохраняем в заявке.
     * Строки request_head/request_items не удаляем и в FT не очищаем.
     * Поэтому в «Отправленных заявках» остаётся статус «Отклонено»
     * и комментарий с причиной отклонения.
     */

    /*
     * После Сулейменова заявка открывается основным согласующим.
     * Для специальных объектов к этому моменту Исмагулов уже согласовал.
     */
    if (
      action === "agree" &&
      (
        (!usesZaitova && login === "s_zhasulan") ||
        (usesZaitova && login === "a_zaitova")
      )
    ) {
      const nextUsers = ["k_marat"];

      for (const nextLogin of nextUsers) {
        await client.query(`
          INSERT INTO public.notifications
          (
            user_login,
            type,
            title,
            message,
            entity_id,
            entity_page,
            is_read,
            created_at
          )
          VALUES
          (
            $1,
            'request',
            $2,
            $3,
            $4,
            'request_card',
            false,
            NOW()
          )
        `, [
          nextLogin,
          `Заявка №${head.request_no} ожидает согласования`,
          `Сумма: ${Number(head.total_amount || 0).toLocaleString("ru-RU")} ₸`,
          requestId
        ]);
      }
    }

    /*
     * После Карлыгаш заявка передаётся:
     * - Сервис НС / ИП КСС / OzgeMusic -> Алие;
     * - остальные -> Жасулану.
     */
    if (
      login === ISMAGULOV_LOGIN &&
      action === "agree"
    ) {
      for (
        const nextLogin of [
          usesZaitova ? "a_zaitova" : "s_zhasulan"
        ]
      ) {
        await client.query(`
          INSERT INTO public.notifications
          (
            user_login,
            type,
            title,
            message,
            entity_id,
            entity_page,
            is_read,
            created_at
          )
          VALUES
          (
            $1,
            'request',
            $2,
            $3,
            $4,
            'request_card',
            false,
            NOW()
          )
        `, [
          nextLogin,
          `Заявка №${head.request_no} согласована Жаркымбаевой Карлыгаш`,
          `${usesZaitova ? "Заявка передана Заитовой Алие." : "Заявка передана Сулейменову Жасулану."} Сумма: ${Number(head.total_amount || 0).toLocaleString("ru-RU")} ₸`,
          requestId
        ]);
      }
    }


    // После Марата уведомляем Ермека о его этапе согласования.
    if (login === "k_marat" && action === "agree") {
      await client.query(`
        INSERT INTO public.notifications
          (user_login, type, title, message, entity_id, entity_page, is_read, created_at)
        VALUES
          ('k_ermek', 'request', $1, $2, $3, 'request_card', false, NOW())
      `, [
        `Заявка №${head.request_no} ожидает согласования Ермека`,
        `Койлибаев Марат согласовал заявку. Сумма: ${Number(head.total_amount || 0).toLocaleString("ru-RU")} ₸`,
        requestId
      ]);
    }

    /*
     * Реестр Согласовано = Да ставится автоматически только тогда,
     * когда Сулейменов Жасулан (s_zhasulan) нажимает «Согласовано».
     * Остальные согласующие это поле автоматически не меняют.
     */
    const shouldSetRegistryYes =
      action === "agree" &&
      (
        (!usesZaitova && login === "s_zhasulan") ||
        (usesZaitova && login === "a_zaitova")
      );

    // Признак реестра уже проставлен при создании; согласование его не меняет.

    await client.query("COMMIT");

    return res.json({
      success: true,
      request_id: requestId,
      login,
      action,
      status: statusText,
      needs_ismagulov: needsIsmagulov,
      registry_flag: "Да"
    });

  } catch (e) {
    try {
      await client.query("ROLLBACK");
    } catch (_) {}

    console.error("APPROVE-ROWS ERROR:", e);

    return res.status(Number(e.statusCode || 500)).json({
      success: false,
      code: e.errorCode || "APPROVE_ROWS_ERROR",
      error: e.message
    });

  } finally {
    client.release();
  }
});



// =====================================================
// ОТМЕНА ОТКЛОНЁННЫХ СТРОК ПО ОДИНАКОВОМУ ID FT
// Доступ: s_zhasulan, b_erkin и a_zaitova
//
// Для каждого ID FT:
// 1) находим строки, отклонённые Исмагуловым, Сулейменовым или по утверждению Касенова;
// 2) самую раннюю созданную строку ZFT оставляем, но очищаем поля заявки;
// 3) остальные отклонённые строки этого ID FT полностью удаляем;
// 4) согласованные/утверждённые строки не затрагиваются.
// =====================================================
app.post("/cancel-rejected-ft-lines", async (req, res) => {
  const client = await pool.connect();

  try {
    const login = String(req.body?.login || "").trim().toLowerCase();
    const rowIds = Array.isArray(req.body?.row_ids)
      ? [...new Set(req.body.row_ids.map(Number).filter(Boolean))]
      : [];

    if (!["s_zhasulan", "b_erkin", "a_zaitova"].includes(login)) {
      return res.status(403).json({
        success: false,
        error: "Отменять отклонённые строки могут только s_zhasulan, b_erkin и a_zaitova"
      });
    }

    if (!rowIds.length) {
      return res.status(400).json({
        success: false,
        error: "row_ids required"
      });
    }

    await client.query("BEGIN");

    // Проверяем выбранные строки и получаем их ID FT.
    const selectedResult = await client.query(`
      SELECT
        z.id,
        z.id_ft
      FROM public.zvk z
      WHERE z.id = ANY($1::bigint[])
        AND EXISTS (
          SELECT 1
          FROM public.request_items i
          JOIN public.request_head h
            ON h.id = i.request_id
          WHERE i.zvk_row_id = z.id
            AND (
              LOWER(TRIM(COALESCE(h.acc_zhas_status, ''))) = 'отклонено'
              OR LOWER(TRIM(COALESCE(h.acc_zhasulan_status, ''))) = 'отклонено'
              OR LOWER(TRIM(COALESCE(h.acc_zaitova_status, ''))) = 'отклонено'
              OR LOWER(TRIM(COALESCE(h.approve_ermek_status, ''))) = 'отклонено'
            )
        )
      FOR UPDATE OF z
    `, [rowIds]);

    const selectedValidIds = new Set(
      selectedResult.rows.map(row => Number(row.id)).filter(Boolean)
    );

    if (selectedValidIds.size !== rowIds.length) {
      throw new Error(
        "Отменить можно только строки, где отклонено согласование Исмагулова, Сулейменова или утверждение Касенова Ермека"
      );
    }

    const ftIds = [...new Set(
      selectedResult.rows
        .map(row => String(row.id_ft || "").trim())
        .filter(Boolean)
    )];

    if (!ftIds.length) {
      throw new Error("Не найден ID FT");
    }

    let keptCount = 0;
    let deletedCount = 0;
    const details = [];
    const affectedRequestIds = new Set();

    for (const idFt of ftIds) {
      // Только строки, отклонённые на одном из разрешённых этапов. Согласованные строки не затрагиваются.
      const rejectedResult = await client.query(`
        SELECT
          z.id AS zvk_row_id,
          z.id_zvk,
          z.zvk_date,
          (
            SELECT MIN(i.request_id)
            FROM public.request_items i
            JOIN public.request_head h
              ON h.id = i.request_id
            WHERE i.zvk_row_id = z.id
              AND (
              LOWER(TRIM(COALESCE(h.acc_zhas_status, ''))) = 'отклонено'
              OR LOWER(TRIM(COALESCE(h.acc_zhasulan_status, ''))) = 'отклонено'
              OR LOWER(TRIM(COALESCE(h.acc_zaitova_status, ''))) = 'отклонено'
              OR LOWER(TRIM(COALESCE(h.approve_ermek_status, ''))) = 'отклонено'
            )
          ) AS request_id
        FROM public.zvk z
        WHERE z.id_ft = $1
          AND EXISTS (
            SELECT 1
            FROM public.request_items i
            JOIN public.request_head h
              ON h.id = i.request_id
            WHERE i.zvk_row_id = z.id
              AND (
              LOWER(TRIM(COALESCE(h.acc_zhas_status, ''))) = 'отклонено'
              OR LOWER(TRIM(COALESCE(h.acc_zhasulan_status, ''))) = 'отклонено'
              OR LOWER(TRIM(COALESCE(h.acc_zaitova_status, ''))) = 'отклонено'
              OR LOWER(TRIM(COALESCE(h.approve_ermek_status, ''))) = 'отклонено'
            )
          )
        ORDER BY z.zvk_date ASC NULLS LAST, z.id ASC
        FOR UPDATE OF z
      `, [idFt]);

      const rejectedRows = rejectedResult.rows
        .slice()
        .sort((a, b) => {
          const ad = a.zvk_date ? new Date(a.zvk_date).getTime() : Number.MAX_SAFE_INTEGER;
          const bd = b.zvk_date ? new Date(b.zvk_date).getTime() : Number.MAX_SAFE_INTEGER;
          return ad - bd || Number(a.zvk_row_id) - Number(b.zvk_row_id);
        });

      if (!rejectedRows.length) continue;

      const keepRow = rejectedRows[0];
      const keepId = Number(keepRow.zvk_row_id);
      const deleteIds = rejectedRows
        .slice(1)
        .map(row => Number(row.zvk_row_id))
        .filter(Boolean);
      const allRejectedIds = rejectedRows
        .map(row => Number(row.zvk_row_id))
        .filter(Boolean);

      rejectedRows.forEach(row => affectedRequestIds.add(Number(row.request_id)));

      // Сохраняем первую созданную отклонённую ZFT, но делаем её свободной для новой заявки.
      await client.query(`
        UPDATE public.zvk
        SET
          to_pay = NULL,
          request_flag = NULL
        WHERE id = $1
      `, [keepId]);

      await client.query(`
        INSERT INTO public.zvk_status
        (
          zvk_row_id,
          status_time,
          src_d,
          src_o,
          money_type,
          funding_pool_id,
          chief_approved
        )
        VALUES ($1, NOW(), NULL, NULL, NULL, NULL, NULL)
        ON CONFLICT (zvk_row_id)
        DO UPDATE SET
          status_time = NOW(),
          src_d = NULL,
          src_o = NULL,
          money_type = NULL,
          funding_pool_id = NULL,
          chief_approved = NULL
      `, [keepId]);

      await client.query(`
        UPDATE public.zvk_pay
        SET
          registry_flag = NULL,
          agree_time = NULL
        WHERE zvk_row_id = $1
      `, [keepId]);

      // Освобождаем денежные пулы по всем отклонённым ZFT.
      // После этого суммы снова доступны инициатору при новой заявке.
      await client.query(`
        DELETE FROM public.zvk_funding_pool_allocations
        WHERE zvk_row_id = ANY($1::bigint[])
      `, [allRejectedIds]);

      // Очищаем старую одиночную связь с пулом и Тип у отклонённых строк.
      await client.query(`
        UPDATE public.zvk_status
        SET
          funding_pool_id = NULL,
          money_type = NULL
        WHERE zvk_row_id = ANY($1::bigint[])
      `, [allRejectedIds]);

      // Все отклонённые строки убираем из «Отправленных заявок», включая оставляемую ZFT.
      await client.query(`
        DELETE FROM public.request_items
        WHERE zvk_row_id = ANY($1::bigint[])
      `, [allRejectedIds]);

      if (deleteIds.length) {
        await client.query(`
          DELETE FROM public.zvk_pay
          WHERE zvk_row_id = ANY($1::bigint[])
        `, [deleteIds]);

        await client.query(`
          DELETE FROM public.zvk_status
          WHERE zvk_row_id = ANY($1::bigint[])
        `, [deleteIds]);

        await client.query(`
          DELETE FROM public.zvk
          WHERE id = ANY($1::bigint[])
        `, [deleteIds]);
      }

      keptCount += 1;
      deletedCount += deleteIds.length;
      details.push({
        id_ft: idFt,
        kept_zvk_row_id: keepId,
        kept_id_zvk: keepRow.id_zvk || "",
        deleted_zvk_row_ids: deleteIds
      });
    }

    const requestIds = [...affectedRequestIds].filter(Boolean);

    if (requestIds.length) {
      // Обновляем непустые шапки.
      await client.query(`
        UPDATE public.request_head h
        SET
          items_count = x.items_count,
          total_amount = x.total_amount
        FROM (
          SELECT
            request_id,
            COUNT(*)::integer AS items_count,
            COALESCE(SUM(to_pay), 0)::numeric(18,2) AS total_amount
          FROM public.request_items
          WHERE request_id = ANY($1::bigint[])
          GROUP BY request_id
        ) x
        WHERE h.id = x.request_id
      `, [requestIds]);

      // Удаляем журнал и шапки заявок, в которых больше не осталось строк.
      const emptyRequests = await client.query(`
        SELECT h.id
        FROM public.request_head h
        WHERE h.id = ANY($1::bigint[])
          AND NOT EXISTS (
            SELECT 1
            FROM public.request_items i
            WHERE i.request_id = h.id
          )
      `, [requestIds]);

      const emptyIds = emptyRequests.rows.map(row => Number(row.id)).filter(Boolean);

      if (emptyIds.length) {
        await client.query(`
          DELETE FROM public.request_approve_log
          WHERE request_id = ANY($1::bigint[])
        `, [emptyIds]);

        await client.query(`
          DELETE FROM public.request_head
          WHERE id = ANY($1::bigint[])
        `, [emptyIds]);
      }
    }

    await client.query("COMMIT");

    return res.json({
      success: true,
      kept_count: keptCount,
      deleted_count: deletedCount,
      details
    });

  } catch (e) {
    try { await client.query("ROLLBACK"); } catch (_) {}

    console.error("cancel-rejected-ft-lines error:", e);

    return res.status(500).json({
      success: false,
      error: e.message
    });

  } finally {
    client.release();
  }
});


// =====================================================
// ЭСК — фактический возврат Арай
// action: "returned" | "full"
// "returned" прибавляет указанную сумму к уже возвращённой.
// "full" фиксирует статус "Полностью возвращено".
// =====================================================
app.post("/request-items-return", async (req, res) => {
  const client = await pool.connect();

  try {
    const rowIds = Array.isArray(req.body?.row_ids)
      ? [...new Set(req.body.row_ids.map(Number).filter(Boolean))]
      : [];
    const login = String(req.body?.login || "").trim().toLowerCase();
    const action = String(req.body?.action || "").trim().toLowerCase();
    const amount = Number(req.body?.amount ?? 0);

    if (!rowIds.length) {
      return res.status(400).json({ success:false, error:"row_ids required" });
    }

    if (!["k_arailym", "admin", "b_erkin"].includes(login)) {
      return res.status(403).json({ success:false, error:"Возврат доступен только Арай/администратору" });
    }

    if (!["returned", "full"].includes(action)) {
      return res.status(400).json({ success:false, error:"action must be returned or full" });
    }

    if (action === "returned" && (!Number.isFinite(amount) || amount <= 0)) {
      return res.status(400).json({ success:false, error:"Сумма возврата должна быть больше 0" });
    }

    const rowsCheck = await client.query(`
      SELECT
        z.id AS zvk_row_id,
        COALESCE(s.src_o, '') AS src_o,
        COALESCE(s.money_type, '') AS money_type
      FROM public.zvk z
      LEFT JOIN public.zvk_status s ON s.zvk_row_id = z.id
      WHERE z.id = ANY($1::bigint[])
    `, [rowIds]);

    if (rowsCheck.rowCount !== rowIds.length) {
      return res.status(404).json({ success:false, error:"Не все строки ZFT найдены" });
    }

    const nonEsk = rowsCheck.rows.filter(r =>
      !String(r.money_type || "").toUpperCase().includes("ЭСК")
    );
    if (nonEsk.length) {
      return res.status(400).json({ success:false, error:"Возврат доступен только для Источник Объект с надписью ЭСК" });
    }

    await client.query("BEGIN");

    if (action === "returned") {
      await client.query(`
        INSERT INTO public.zvk_pay
          (zvk_row_id, returned_amount, return_status, return_time, return_by)
        SELECT x, $2::numeric, 'Возвращено', NOW(), $3
        FROM unnest($1::bigint[]) AS x
        ON CONFLICT (zvk_row_id)
        DO UPDATE SET
          returned_amount = EXCLUDED.returned_amount,
          return_status = 'Возвращено',
          return_time = NOW(),
          return_by = EXCLUDED.return_by
      `, [rowIds, amount, login]);
    } else {
      await client.query(`
        INSERT INTO public.zvk_pay
          (zvk_row_id, returned_amount, return_status, return_time, return_by)
        SELECT
          z.id,
          GREATEST(COALESCE(p.returned_amount,0), COALESCE(z.return_amount,0)),
          'Полностью возвращено',
          NOW(),
          $2
        FROM public.zvk z
        LEFT JOIN public.zvk_pay p ON p.zvk_row_id = z.id
        WHERE z.id = ANY($1::bigint[])
        ON CONFLICT (zvk_row_id)
        DO UPDATE SET
          returned_amount = GREATEST(
            COALESCE(public.zvk_pay.returned_amount,0),
            EXCLUDED.returned_amount
          ),
          return_status = 'Полностью возвращено',
          return_time = NOW(),
          return_by = EXCLUDED.return_by
      `, [rowIds, login]);
    }

    await client.query("COMMIT");

    return res.json({
      success:true,
      action,
      amount: action === "returned" ? amount : null,
      updated: rowIds.length
    });
  } catch (e) {
    try { await client.query("ROLLBACK"); } catch (_) {}
    console.error("request-items-return error:", e);
    return res.status(500).json({ success:false, error:e.message });
  } finally {
    client.release();
  }
});

app.post("/request-items-paid-bulk", async (req, res) => {
  const client = await pool.connect();

  try {
    const request_id = Number(req.body?.request_id);
    const row_ids = Array.isArray(req.body?.row_ids)
      ? req.body.row_ids.map(Number).filter(Boolean)
      : [];
    const loginNorm = String(req.body?.login || "").trim().toLowerCase();
    const paidValue = String(req.body?.is_paid || "").trim();

    if (!request_id) return res.status(400).json({ success:false, error:"request_id required" });
    if (!row_ids.length) return res.status(400).json({ success:false, error:"row_ids required" });
    if (!["Да", "Нет"].includes(paidValue)) {
      return res.status(400).json({ success:false, error:"is_paid must be Да or Нет" });
    }

    if (loginNorm === "i_madina") {
      if (!(await getAuthenticatedFtUserOrLogin(req, loginNorm, client))) {
        return res.status(401).json({success:false, error:"Войдите заново в Service NS"});
      }
      if (paidValue !== "Да") {
        return res.status(403).json({success:false, error:"Мадина может ставить только Оплачено = Да"});
      }
    }
    if (loginNorm === "a_zaitova") {
      if (!(await getAuthenticatedFtUserOrLogin(req, loginNorm, client))) {
        return res.status(401).json({success:false, error:"Войдите заново в Service NS"});
      }
      if (paidValue !== "Да") {
        return res.status(403).json({success:false, error:"Заитова может ставить только Оплачено = Да"});
      }
    }
    const canPay = ["k_arailym", "s_zhasulan", "i_madina", "b_erkin", "a_zaitova", "admin"].includes(loginNorm);
    if (!canPay) return res.status(403).json({ success:false, error:"Нет прав ставить Оплачено" });

    await client.query("BEGIN");

    const divisionCheck = await client.query(`
      SELECT
        i.id AS request_item_id,
        i.zvk_row_id,
        COALESCE(NULLIF(trim(f.legal_entity), ''), NULLIF(trim(s.src_d), ''), '') AS legal_entity,
        COALESCE(i.aray_paid, '') AS aray_paid
      FROM public.request_items i
      JOIN public.zvk z ON z.id = i.zvk_row_id
      JOIN public.ft f ON f.id_ft = z.id_ft
      LEFT JOIN public.zvk_status s ON s.zvk_row_id = z.id
      WHERE i.request_id = $1
        AND i.zvk_row_id = ANY($2::bigint[])
        AND i.zvk_row_id IS NOT NULL
    `, [request_id, row_ids]);

    if (divisionCheck.rowCount !== row_ids.length) {
      throw new Error("Не все выбранные строки найдены в заявке");
    }

    const ZHASULAN_DIVISIONS = new Set(["СК Жилой дом", "ИП КСС", "Smart Estate", "Sapa asphalt"]);
    const DELEGATED_DIVISIONS = new Set([...ZHASULAN_DIVISIONS]);

    const forbidden = divisionCheck.rows.filter(row => {
      const legalEntity = String(row.legal_entity || "").replace(/\s+/g, " ").trim();
      if (loginNorm === "s_zhasulan") return !ZHASULAN_DIVISIONS.has(legalEntity);
      if (loginNorm === "i_madina") return !isMadinaRegistryEntity(legalEntity);
      if (loginNorm === "a_zaitova") return normalizeRegistryEntity(legalEntity) !== "нұр орда құрылыс";
      if (loginNorm === "k_arailym") return false; // Арай видит и обрабатывает все дивизионы
      return false;
    });

    if (forbidden.length) {
      await client.query("ROLLBACK");
      const divisions = [...new Set(forbidden.map(row => String(row.legal_entity || "").trim() || "Без дивизиона"))];
      return res.status(403).json({
        success:false,
        error:"Нет прав менять Оплачено для дивизиона: " + divisions.join(", ")
      });
    }

    // KEDO finance rows require a full funding-pool allocation before payment.
    if (paidValue === 'Да') {
      const insufficient = await client.query(`
        SELECT l.application_id::text AS application_id
        FROM hr.kedo_finance_links l
        WHERE l.zvk_row_id = ANY($1::bigint[])
          AND COALESCE((SELECT SUM(a.amount) FROM public.zvk_funding_pool_allocations a
                        WHERE a.zvk_row_id=l.zvk_row_id),0) < l.amount
        LIMIT 1`,[row_ids]);
      if (insufficient.rowCount) {
        await client.query('ROLLBACK');
        return res.status(409).json({success:false,error:'Командировка: не выделены деньги из пула. Оплата запрещена.'});
      }
    }

    const head = await client.query(`
      SELECT approve_ermek_status
      FROM public.request_head
      WHERE id = $1
      LIMIT 1
    `, [request_id]);

    if (!head.rowCount) throw new Error("Заявка не найдена");
    const approveStatus = String(head.rows[0].approve_ermek_status || "").trim();
    if (!["Согласовано", "Утверждено", "Да"].includes(approveStatus)) {
      throw new Error("Оплачено можно ставить только после утверждения Ермека");
    }

    // Жасулан завершает оплату независимо от отметки Арай.

    if (loginNorm === "k_arailym") {
      const delegatedRows = divisionCheck.rows.filter(row =>
        (DELEGATED_DIVISIONS.has(String(row.legal_entity || "").replace(/\s+/g, " ").trim()) || isMadinaRegistryEntity(row.legal_entity))
      );
      const ownRows = divisionCheck.rows.filter(row =>
        !DELEGATED_DIVISIONS.has(String(row.legal_entity || "").replace(/\s+/g, " ").trim()) && !isMadinaRegistryEntity(row.legal_entity)
      );

      // Отметка Арай сохраняется только в request_items — обычную FT не меняет.
      await client.query(`
        UPDATE public.request_items
        SET aray_paid = CASE WHEN $3 = 'Да' THEN 'Да' ELSE NULL END,
            aray_pay_time = CASE WHEN $3 = 'Да' THEN NOW() ELSE NULL END,
            aray_paid_by = CASE WHEN $3 = 'Да' THEN $4 ELSE NULL END
        WHERE request_id = $1
          AND zvk_row_id = ANY($2::bigint[])
      `, [request_id, row_ids, paidValue, loginNorm]);

      // Для собственных дивизионов Арай дополнительно ставит окончательное
      // старое Оплачено в zvk_pay. Только это поле влияет на обычную FT.
      const ownIds = ownRows.map(row => Number(row.zvk_row_id));
      if (ownIds.length) {
        await client.query(`
          INSERT INTO public.zvk_pay (zvk_row_id, is_paid, pay_time)
          SELECT x,
                 CASE WHEN $2 = 'Да' THEN 'Да' ELSE NULL END,
                 CASE WHEN $2 = 'Да' THEN NOW() ELSE NULL END
          FROM unnest($1::bigint[]) AS x
          ON CONFLICT (zvk_row_id) DO UPDATE SET
            is_paid = EXCLUDED.is_paid,
            pay_time = EXCLUDED.pay_time
        `, [ownIds, paidValue]);
      }
    } else {
      // Операторы с разрешением меняют финальный столбец «Оплачено».
      await client.query(`
        INSERT INTO public.zvk_pay (zvk_row_id, is_paid, pay_time)
        SELECT x,
               CASE WHEN $2 = 'Да' THEN 'Да' ELSE NULL END,
               CASE WHEN $2 = 'Да' THEN NOW() ELSE NULL END
        FROM unnest($1::bigint[]) AS x
        ON CONFLICT (zvk_row_id) DO UPDATE SET
          is_paid = EXCLUDED.is_paid,
          pay_time = EXCLUDED.pay_time
      `, [row_ids, paidValue]);
    }

    await client.query("COMMIT");
    return res.json({ success:true, request_id, paid:paidValue, updated:row_ids.length });
  } catch (e) {
    try { await client.query("ROLLBACK"); } catch (_) {}
    console.error("request-items-paid-bulk error:", e);
    return res.status(500).json({ success:false, error:e.message });
  } finally {
    client.release();
  }
});

app.post("/update-row", async (req,res)=>{
  try{
    const {
      zvk_row_id,
      request_flag,
      to_pay,
      src_o,
      status_comment,
      is_paid,
      login
    } = req.body;

    // запрет если уже в реестре
    const check = await pool.query(`
      SELECT registry_flag FROM zvk_pay WHERE zvk_row_id=$1
    `,[zvk_row_id]);

    if (check.rows[0]?.registry_flag === "Да"){
      return res.json({ success:false, error:"LOCKED_BY_REGISTRY" });
    }

    // обновление
    await pool.query(`
      UPDATE zvk
      SET request_flag=$1,
          to_pay=$2
      WHERE id=$3
    `,[request_flag, to_pay, zvk_row_id]);

    await pool.query(`
      INSERT INTO zvk_status(zvk_row_id, src_o, status_comment)
      VALUES($1,$2,$3)
      ON CONFLICT (zvk_row_id)
      DO UPDATE SET
        src_o=EXCLUDED.src_o,
        status_comment=EXCLUDED.status_comment
    `,[zvk_row_id, src_o, status_comment]);

    // только админ
    if (is_paid !== null){
      await pool.query(`
        UPDATE zvk_pay
        SET is_paid=$1
        WHERE zvk_row_id=$2
      `,[is_paid, zvk_row_id]);
    }

    res.json({ success:true });

  }catch(e){
    console.error(e);
    res.status(500).json({ success:false, error:e.message });
  }
});




app.get("/notifications", async (req, res) => {
  try {
    const login = String(req.query.login || "").trim();
    const filter = String(req.query.filter || "all").trim();

    if (!login) {
      return res.status(400).json({ success:false, error:"login required" });
    }

    let whereFilter = "";
    if (filter === "unread") whereFilter = "AND is_read = false";
    if (filter === "read") whereFilter = "AND is_read = true";

    const r = await pool.query(`
      SELECT
        id,
        type,
        title,
        message,
        entity_id,
        entity_page,
        is_read,
        created_at
      FROM public.notifications
      WHERE lower(trim(user_login)) = lower(trim($1))
      ${whereFilter}
      ORDER BY created_at DESC
      LIMIT 100
    `, [login]);

    const cnt = await pool.query(`
      SELECT COUNT(*)::int AS unread_count
      FROM public.notifications
      WHERE lower(trim(user_login)) = lower(trim($1))
        AND is_read = false
    `, [login]);

    return res.json({
      success: true,
      rows: r.rows,
      unread_count: Number(cnt.rows[0]?.unread_count || 0)
    });

  } catch (e) {
    return res.status(500).json({ success:false, error:e.message });
  }
});
app.post("/notifications/read-all", async (req, res) => {
  try {
    const { login } = req.body || {};

    if (!login) {
      return res.status(400).json({
        success:false,
        error:"login required"
      });
    }

    await pool.query(`
      UPDATE public.notifications
      SET is_read = true
      WHERE lower(trim(user_login)) = lower(trim($1))
    `, [String(login).trim()]);

    return res.json({ success:true });

  } catch (e) {
    console.error("READ ALL ERROR:", e);
    return res.status(500).json({
      success:false,
      error:e.message
    });
  }
});
app.post("/notifications/read", async (req, res) => {
  try {
    const { id, login } = req.body || {};

    if (!id || !login) {
      return res.status(400).json({
        success:false,
        error:"id and login required"
      });
    }

    await pool.query(`
      UPDATE public.notifications
      SET is_read = true
      WHERE id = $1
        AND lower(trim(user_login)) = lower(trim($2))
    `, [
      Number(id),
      String(login).trim()
    ]);

    return res.json({ success:true });

  } catch (e) {
    console.error("READ ONE ERROR:", e);
    return res.status(500).json({
      success:false,
      error:e.message
    });
  }
});

app.get("/matrix-sources", async (req, res) => {
  try {
    const { date_from, date_to } = req.query;

    const params = [];
    let dateWhere = "";

    if (date_from) {
      params.push(date_from);
      dateWhere += ` AND cur.pay_time::date >= $${params.length}::date`;
    }

    if (date_to) {
      params.push(date_to);
      dateWhere += ` AND cur.pay_time::date <= $${params.length}::date`;
    }

    /*
      ВАЖНО:
      - новые платежи, которые распределены по денежным пулам,
        показываем ПО ФАКТИЧЕСКИМ allocations;
      - если один ZFT оплачен из 2 пулов, будет 2 строки с суммами каждого пула;
      - старые платежи, у которых allocations нет, оставляем по старому src_o.
      Так мы не считаем всю сумму ZFT целиком на один источник.
    */
    const result = await pool.query(`
      WITH paid_current AS (
        SELECT *
        FROM public.ft_zvk_current_v2 cur
        WHERE COALESCE(TRIM(cur.object), '') <> ''
          AND COALESCE(TRIM(cur.is_paid), '') = 'Да'
          ${dateWhere}
      ),

      pool_rows AS (
        SELECT
          cur.id_ft,
          cur.id_zvk,
          cur.input_date,
          cur.zvk_date,
          cur.pay_time,

          cur.legal_entity,
          cur.object,
          cur.contractor,
          cur.pay_purpose,
          cur.dds_article,
          cur.contract_no,
          cur.invoice_no,
          cur.invoice_date,
          cur.invoice_pdf,

          cur.src_d,
          CASE
            WHEN upper(trim(COALESCE(p.money_type, ''))) = 'ЭСК'
              THEN concat_ws(
                ' ',
                NULLIF(trim(p.source_name), ''),
                'ЭСК'
              )
            ELSE NULLIF(trim(p.source_name), '')
          END AS src_o,
          a.amount::numeric AS to_pay,
          cur.request_flag,
          cur.status_comment,
          cur.chief_approved,
          cur.registry_flag,
          cur.is_paid

        FROM paid_current cur
        JOIN public.zvk_funding_pool_allocations a
          ON a.zvk_row_id = cur.zvk_row_id
        JOIN public.draft_funding_pool p
          ON p.id = a.funding_pool_id

        WHERE COALESCE(TRIM(p.source_name), '') <> ''
      ),

      legacy_rows AS (
        SELECT
          cur.id_ft,
          cur.id_zvk,
          cur.input_date,
          cur.zvk_date,
          cur.pay_time,

          cur.legal_entity,
          cur.object,
          cur.contractor,
          cur.pay_purpose,
          cur.dds_article,
          cur.contract_no,
          cur.invoice_no,
          cur.invoice_date,
          cur.invoice_pdf,

          cur.src_d,
          cur.src_o,
          cur.to_pay::numeric AS to_pay,
          cur.request_flag,
          cur.status_comment,
          cur.chief_approved,
          cur.registry_flag,
          cur.is_paid

        FROM paid_current cur
        WHERE COALESCE(TRIM(cur.src_o), '') <> ''
          AND NOT EXISTS (
            SELECT 1
            FROM public.zvk_funding_pool_allocations a
            WHERE a.zvk_row_id = cur.zvk_row_id
          )
      )

      SELECT *
      FROM (
        SELECT * FROM pool_rows
        UNION ALL
        SELECT * FROM legacy_rows
      ) x

      ORDER BY
        pay_time DESC NULLS LAST,
        object,
        src_o,
        contractor
    `, params);

    res.json({ success:true, rows: result.rows });

  } catch (e) {
    console.error("matrix-sources error:", e);
    res.status(500).json({ success:false, error:e.message });
  }
});


// =====================================================
// JSON API-ПРИЁМНИКИ ДЛЯ 1С
// =====================================================

function oneCArray(body) {
  if (Array.isArray(body)) return body;
  if (Array.isArray(body?.rows)) return body.rows;
  if (Array.isArray(body?.data)) return body.data;
  return body && typeof body === "object" ? [body] : [];
}

function oneCText(value) {
  if (value === undefined || value === null) return null;

  const result = String(value).trim();
  return result === "" ? null : result;
}

function oneCNumber(value) {
  if (value === undefined || value === null || value === "") return null;

  const result = Number(
    String(value)
      .replace(/\s/g, "")
      .replace(",", ".")
  );

  return Number.isFinite(result) ? result : null;
}

function oneCBoolean(value) {
  if (value === undefined || value === null || value === "") return null;
  if (typeof value === "boolean") return value;

  const normalized = String(value).trim().toLowerCase();

  if (["true", "1", "да", "yes"].includes(normalized)) return true;
  if (["false", "0", "нет", "no"].includes(normalized)) return false;

  return null;
}

// Необязательная защита API ключом.
// В Render можно добавить переменную 1C_API_KEY.
// 1С должна передавать заголовок: x-api-key
function checkOneCApiKey(req, res, next) {
  const expectedKey = String(process.env.ONE_C_API_KEY || "").trim();

  // Пока ключ не задан в ENV, запросы пропускаются.
  if (!expectedKey) return next();

  const receivedKey = String(req.headers["x-api-key"] || "").trim();

  if (receivedKey !== expectedKey) {
    return res.status(401).json({
      success: false,
      error: "INVALID_API_KEY",
      message: "Неверный API-ключ"
    });
  }

  next();
}

// Проверка работы API
app.get("/api/1c/health", (req, res) => {
  return res.json({
    success: true,
    service: "1C integration API",
    time: new Date().toISOString()
  });
});


// =====================================================
// 1. ПРИЁМ ДОКУМЕНТОВ doc_receipts
// Внутри: doc_items и doc_services
// =====================================================

app.post(
  "/api/1c/doc_receipts",
  checkOneCApiKey,
  async (req, res) => {
    const client = await pool.connect();

    try {
      const documents = oneCArray(req.body);

      if (!documents.length) {
        return res.status(400).json({
          success: false,
          error: "EMPTY_BODY",
          message: "JSON не содержит документов"
        });
      }

      await client.query("BEGIN");

      const results = [];

      for (const doc of documents) {
        const documentId = oneCText(doc.document_id);

        if (!documentId) {
          throw new Error("В одном из документов отсутствует document_id");
        }

        const oldDocument = await client.query(
          `
          SELECT document_id
          FROM onec.doc_receipts
          WHERE document_id = $1
          LIMIT 1
          `,
          [documentId]
        );

        const operation =
          oldDocument.rowCount > 0 ? "updated" : "inserted";

        await client.query(
          `
          INSERT INTO onec.doc_receipts (
            document_id,
            base_id,
            document_number,
            document_posted,
            document_date,
            organization_bin,
            organization_name,
            warehouse_id,
            warehouse_name,
            counterparty_id,
            counterparty_bin,
            counterparty_name,
            contract_id,
            contract_name,
            currency_name,
            income_kpn,
            settlement_account,
            advance_account,
            vat_enable,
            vat_mode,
            document_sum,
            document_commentary,
            document_author_name,
            document_type,
            advance_withheld,
            guarantee_withheld,
            penalty_withheld,
            other_withheld,
            target_entity,
            action_required,
            is_executed,
            is_managerial,
            id_dov,
            dov_name,
            deleted,
            updated_at
          )
          VALUES (
            $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,
            $11,$12,$13,$14,$15,$16,$17,$18,$19,$20,
            $21,$22,$23,$24,$25,$26,$27,$28,$29,$30,
            $31,$32,$33,$34,$35,NOW()
          )
          ON CONFLICT (document_id)
          DO UPDATE SET
            base_id = EXCLUDED.base_id,
            document_number = EXCLUDED.document_number,
            document_posted = EXCLUDED.document_posted,
            document_date = EXCLUDED.document_date,
            organization_bin = EXCLUDED.organization_bin,
            organization_name = EXCLUDED.organization_name,
            warehouse_id = EXCLUDED.warehouse_id,
            warehouse_name = EXCLUDED.warehouse_name,
            counterparty_id = EXCLUDED.counterparty_id,
            counterparty_bin = EXCLUDED.counterparty_bin,
            counterparty_name = EXCLUDED.counterparty_name,
            contract_id = EXCLUDED.contract_id,
            contract_name = EXCLUDED.contract_name,
            currency_name = EXCLUDED.currency_name,
            income_kpn = EXCLUDED.income_kpn,
            settlement_account = EXCLUDED.settlement_account,
            advance_account = EXCLUDED.advance_account,
            vat_enable = EXCLUDED.vat_enable,
            vat_mode = EXCLUDED.vat_mode,
            document_sum = EXCLUDED.document_sum,
            document_commentary = EXCLUDED.document_commentary,
            document_author_name = EXCLUDED.document_author_name,
            document_type = EXCLUDED.document_type,
            advance_withheld = EXCLUDED.advance_withheld,
            guarantee_withheld = EXCLUDED.guarantee_withheld,
            penalty_withheld = EXCLUDED.penalty_withheld,
            other_withheld = EXCLUDED.other_withheld,
            target_entity = EXCLUDED.target_entity,
            action_required = EXCLUDED.action_required,
            is_executed = EXCLUDED.is_executed,
            is_managerial = EXCLUDED.is_managerial,
            id_dov = EXCLUDED.id_dov,
            dov_name = EXCLUDED.dov_name,
            deleted = EXCLUDED.deleted,
            updated_at = NOW()
          `,
          [
            documentId,
            oneCText(doc.base_id),
            oneCText(doc.document_number),
            oneCBoolean(doc.document_posted),
            oneCText(doc.document_date),

            oneCText(doc.organization_bin),
            oneCText(doc.organization_name),

            oneCText(doc.warehouse_id),
            oneCText(doc.warehouse_name),

            oneCText(doc.counterparty_id),
            oneCText(doc.counterparty_bin),
            oneCText(doc.counterparty_name),

            oneCText(doc.contract_id),
            oneCText(doc.contract_name),

            oneCText(doc.currency_name),
            oneCText(doc.income_kpn),
            oneCText(doc.settlement_account),
            oneCText(doc.advance_account),

            oneCBoolean(doc.vat_enable),
            oneCText(doc.vat_mode),

            oneCNumber(doc.document_sum),
            oneCText(doc.document_commentary),
            oneCText(doc.document_author_name),
            oneCText(doc.document_type),

            oneCNumber(doc.advance_withheld),
            oneCNumber(doc.guarantee_withheld),
            oneCNumber(doc.penalty_withheld),
            oneCNumber(doc.other_withheld),

            oneCText(doc.target_entity),
oneCText(doc.action_required),
oneCText(doc.is_executed),
oneCText(doc.is_managerial),

            oneCText(doc.id_dov),
            oneCText(doc.dov_name),
            oneCBoolean(doc.deleted) ?? false
          ]
        );

        /*
         * При повторной отправке документа очищаем старые массивы
         * и записываем актуальные строки из 1С.
         */
        await client.query(
          `DELETE FROM onec.doc_receipts_items WHERE document_id = $1`,
          [documentId]
        );

        await client.query(
          `DELETE FROM onec.doc_receipts_services WHERE document_id = $1`,
          [documentId]
        );

        const docItems = Array.isArray(doc.doc_items)
          ? doc.doc_items
          : [];

        for (let index = 0; index < docItems.length; index++) {
          const item = docItems[index];
          const lineNo = index + 1;
          const itemId = oneCText(item.item_id);

          if (!itemId) {
            throw new Error(
              `В doc_items документа ${documentId} отсутствует item_id`
            );
          }

          await client.query(
            `
            INSERT INTO onec.doc_receipts_items (
              document_id,
              line_no,
              item_id,
              item_name,
              quantity,
              price,
              amount,
              vat_percent,
              vat_amount,
              amount_with_vat,
              vat_account,
              turnover_type,
              receipt_type_name,
              cost_account_bu,
              cost_account_nu,
              project_id,
              project_name,
              updated_at
            )
            VALUES (
              $1,$2,$3,$4,$5,$6,$7,$8,
              $9,$10,$11,$12,$13,$14,$15,$16,$17,NOW()
            )
            `,
            [
              documentId,
              lineNo,
              itemId,
              oneCText(item.item_name),
              oneCNumber(item.quantity),
              oneCNumber(item.price),
              oneCNumber(item.amount),
              oneCNumber(item.vat_percent),
              oneCNumber(item.vat_amount),
              oneCNumber(item.amount_with_vat),
              oneCText(item.vat_account),
              oneCText(item.turnover_type ?? item.Turnover_type),
              oneCText(item.receipt_type_name),
              oneCText(item.cost_account_bu),
              oneCText(item.cost_account_nu),
              oneCText(item.project_id),
              oneCText(item.project_name)
            ]
          );
        }

        const docServices = Array.isArray(doc.doc_services)
          ? doc.doc_services
          : [];

        for (let index = 0; index < docServices.length; index++) {
          const service = docServices[index];
          const lineNo = index + 1;
          const serviceId = oneCText(service.service_id);

          if (!serviceId) {
            throw new Error(
              `В doc_services документа ${documentId} отсутствует service_id`
            );
          }

          await client.query(
            `
            INSERT INTO onec.doc_receipts_services (
              document_id,
              line_no,
              service_id,
              service_name,
              service_content,
              quantity,
              price,
              amount,
              vat_percent,
              vat_amount,
              amount_with_vat,
              vat_account,
              turnover_type,
              receipt_type_name,
              cost_account_bu,
              cost_account_nu,
              project_id,
              project_name,
              updated_at
            )
            VALUES (
              $1,$2,$3,$4,$5,$6,$7,$8,$9,
              $10,$11,$12,$13,$14,$15,$16,$17,$18,NOW()
            )
            `,
            [
              documentId,
              lineNo,
              serviceId,
              oneCText(service.service_name),
              oneCText(service.service_content),
              oneCNumber(service.quantity),
              oneCNumber(service.price),
              oneCNumber(service.amount),
              oneCNumber(service.vat_percent),
              oneCNumber(service.vat_amount),
              oneCNumber(service.amount_with_vat),
              oneCText(service.vat_account),
              oneCText(service.turnover_type ?? service.Turnover_type),
              oneCText(service.receipt_type_name),
              oneCText(service.cost_account_bu),
              oneCText(service.cost_account_nu),
              oneCText(service.project_id),
              oneCText(service.project_name)
            ]
          );
        }

        results.push({
          document_id: documentId,
          operation,
          doc_items_count: docItems.length,
          doc_services_count: docServices.length
        });
      }

      await client.query("COMMIT");

      return res.json({
        success: true,
        received: documents.length,
        results
      });

    } catch (error) {
      try {
        await client.query("ROLLBACK");
      } catch (_) {}

      console.error("1C DOC_RECEIPTS ERROR:", error);

      return res.status(500).json({
        success: false,
        error: "DOC_RECEIPTS_ERROR",
        message: error.message
      });

    } finally {
      client.release();
    }
  }
);


// =====================================================
// 2. КОНТРАГЕНТЫ
// =====================================================

app.post(
  "/api/1c/ref_counterparties",
  checkOneCApiKey,
  async (req, res) => {
    try {
      const rows = oneCArray(req.body);
      let saved = 0;

      for (const row of rows) {
        const id = oneCText(row.counterparty_id);

        if (!id) {
          return res.status(400).json({
            success: false,
            message: "counterparty_id обязателен"
          });
        }

        await pool.query(
          `
          INSERT INTO onec.ref_counterparties (
            counterparty_id,
            counterparty_name,
            individual_or_legal,
            group_name,
            counterparty_bin,
            counterparty_kbe,
            is_government_institution,
            is_small_retail_outlet,
            residence_country,
            vat_series,
            vat_number,
            vat_date,
            bank_account,
            bank_name,
            counterparty_comment,
            deleted,
            updated_at
          )
          VALUES (
            $1,$2,$3,$4,$5,$6,$7,$8,$9,
            $10,$11,$12,$13,$14,$15,$16,NOW()
          )
          ON CONFLICT (counterparty_id)
          DO UPDATE SET
            counterparty_name = EXCLUDED.counterparty_name,
            individual_or_legal = EXCLUDED.individual_or_legal,
            group_name = EXCLUDED.group_name,
            counterparty_bin = EXCLUDED.counterparty_bin,
            counterparty_kbe = EXCLUDED.counterparty_kbe,
            is_government_institution =
              EXCLUDED.is_government_institution,
            is_small_retail_outlet =
              EXCLUDED.is_small_retail_outlet,
            residence_country = EXCLUDED.residence_country,
            vat_series = EXCLUDED.vat_series,
            vat_number = EXCLUDED.vat_number,
            vat_date = EXCLUDED.vat_date,
            bank_account = EXCLUDED.bank_account,
            bank_name = EXCLUDED.bank_name,
            counterparty_comment = EXCLUDED.counterparty_comment,
            deleted = EXCLUDED.deleted,
            updated_at = NOW()
          `,
          [
            id,
            oneCText(row.counterparty_name),
            oneCText(row.individual_or_legal),
            oneCText(row.group_name),
            oneCText(row.counterparty_bin),
            oneCText(row.counterparty_kbe),
            oneCBoolean(row.is_government_institution),
            oneCBoolean(row.is_small_retail_outlet),
            oneCText(row.residence_country),
            oneCText(row.vat_series),
            oneCText(row.vat_number),
            oneCText(row.vat_date),
            oneCText(row.bank_account),
            oneCText(row.bank_name),
            oneCText(row.counterparty_comment),
            oneCBoolean(row.deleted) ?? false
          ]
        );

        saved++;
      }

      return res.json({ success: true, received: rows.length, saved });

    } catch (error) {
      console.error("1C COUNTERPARTIES ERROR:", error);

      return res.status(500).json({
        success: false,
        message: error.message
      });
    }
  }
);


// =====================================================
// 3. СКЛАДЫ
// =====================================================

app.post(
  "/api/1c/ref_warehouses",
  checkOneCApiKey,
  async (req, res) => {
    try {
      const rows = oneCArray(req.body);
      let saved = 0;

      for (const row of rows) {
        const id = oneCText(row.warehouse_id);

        if (!id) {
          return res.status(400).json({
            success: false,
            message: "warehouse_id обязателен"
          });
        }

        await pool.query(
          `
          INSERT INTO onec.ref_warehouses (
            warehouse_id,
            warehouse_name,
            warehouse_comment,
            deleted,
            updated_at
          )
          VALUES ($1,$2,$3,$4,NOW())
          ON CONFLICT (warehouse_id)
          DO UPDATE SET
            warehouse_name = EXCLUDED.warehouse_name,
            warehouse_comment = EXCLUDED.warehouse_comment,
            deleted = EXCLUDED.deleted,
            updated_at = NOW()
          `,
          [
            id,
            oneCText(row.warehouse_name),
            oneCText(row.warehouse_comment),
            oneCBoolean(row.deleted) ?? false
          ]
        );

        saved++;
      }

      return res.json({ success: true, received: rows.length, saved });

    } catch (error) {
      console.error("1C WAREHOUSES ERROR:", error);

      return res.status(500).json({
        success: false,
        message: error.message
      });
    }
  }
);


// =====================================================
// 4. ТОВАРЫ И УСЛУГИ
// =====================================================

app.post(
  "/api/1c/ref_products",
  checkOneCApiKey,
  async (req, res) => {
    try {
      const rows = oneCArray(req.body);
      let saved = 0;

      for (const row of rows) {
        const id = oneCText(row.product_id);

        if (!id) {
          return res.status(400).json({
            success: false,
            message: "product_id обязателен"
          });
        }

        await pool.query(
          `
          INSERT INTO onec.ref_products (
            product_id,
            product_code,
            product_name,
            is_group,
            is_service,
            article,
            unit,
            vat_percent,
            tnvd_code,
            kpvd_code,
            nkt_code,
            product_type,
            product_group,
            product_comment,
            deleted,
            updated_at
          )
          VALUES (
            $1,$2,$3,$4,$5,$6,$7,$8,
            $9,$10,$11,$12,$13,$14,$15,NOW()
          )
          ON CONFLICT (product_id)
          DO UPDATE SET
            product_code = EXCLUDED.product_code,
            product_name = EXCLUDED.product_name,
            is_group = EXCLUDED.is_group,
            is_service = EXCLUDED.is_service,
            article = EXCLUDED.article,
            unit = EXCLUDED.unit,
            vat_percent = EXCLUDED.vat_percent,
            tnvd_code = EXCLUDED.tnvd_code,
            kpvd_code = EXCLUDED.kpvd_code,
            nkt_code = EXCLUDED.nkt_code,
            product_type = EXCLUDED.product_type,
            product_group = EXCLUDED.product_group,
            product_comment = EXCLUDED.product_comment,
            deleted = EXCLUDED.deleted,
            updated_at = NOW()
          `,
          [
            id,
            oneCText(row.product_code),
            oneCText(row.product_name),
            oneCBoolean(row.is_group),
            oneCBoolean(row.is_service),
            oneCText(row.article),
            oneCText(row.unit),
            oneCNumber(row.vat_percent),
            oneCText(row.tnvd_code),
            oneCText(row.kpvd_code),
            oneCText(row.nkt_code),
            oneCText(row.product_type),
            oneCText(row.product_group),
            oneCText(row.product_comment),
            oneCBoolean(row.deleted) ?? false
          ]
        );

        saved++;
      }

      return res.json({ success: true, received: rows.length, saved });

    } catch (error) {
      console.error("1C PRODUCTS ERROR:", error);

      return res.status(500).json({
        success: false,
        message: error.message
      });
    }
  }
);


// =====================================================
// 5. ДОГОВОРЫ КОНТРАГЕНТОВ
// =====================================================

app.post(
  "/api/1c/ref_counterparties_contracts",
  checkOneCApiKey,
  async (req, res) => {
    try {
      const rows = oneCArray(req.body);
      let saved = 0;

      for (const row of rows) {
        const id = oneCText(row.contract_id);

        if (!id) {
          return res.status(400).json({
            success: false,
            message: "contract_id обязателен"
          });
        }

        await pool.query(
          `
          INSERT INTO onec.ref_counterparties_contracts (
            contract_id,
            contract_number,
            contract_date,
            contract_name,
            contract_type,
            organization_name,
            organization_bin,
            counterparty_id,
            counterparty_bin,
            counterparty_name,
            deleted,
            updated_at
          )
          VALUES (
            $1,$2,$3,$4,$5,$6,
            $7,$8,$9,$10,$11,NOW()
          )
          ON CONFLICT (contract_id)
          DO UPDATE SET
            contract_number = EXCLUDED.contract_number,
            contract_date = EXCLUDED.contract_date,
            contract_name = EXCLUDED.contract_name,
            contract_type = EXCLUDED.contract_type,
            organization_name = EXCLUDED.organization_name,
            organization_bin = EXCLUDED.organization_bin,
            counterparty_id = EXCLUDED.counterparty_id,
            counterparty_bin = EXCLUDED.counterparty_bin,
            counterparty_name = EXCLUDED.counterparty_name,
            deleted = EXCLUDED.deleted,
            updated_at = NOW()
          `,
          [
            id,
            oneCText(row.contract_number),
            oneCText(row.contract_date),
            oneCText(row.contract_name),
            oneCText(row.contract_type),
            oneCText(row.organization_name),
            oneCText(row.organization_bin),
            oneCText(row.counterparty_id),
            oneCText(row.counterparty_bin),
            oneCText(row.counterparty_name),
            oneCBoolean(row.deleted) ?? false
          ]
        );

        saved++;
      }

      return res.json({ success: true, received: rows.length, saved });

    } catch (error) {
      console.error("1C CONTRACTS ERROR:", error);

      return res.status(500).json({
        success: false,
        message: error.message
      });
    }
  }
);


// =====================================================
// 6. ПРОЕКТЫ
// =====================================================

app.post(
  "/api/1c/ref_project_groups",
  checkOneCApiKey,
  async (req, res) => {
    try {
      const rows = oneCArray(req.body);
      let saved = 0;

      for (const row of rows) {
        const id = oneCText(row.project_id);

        if (!id) {
          return res.status(400).json({
            success: false,
            message: "project_id обязателен"
          });
        }

        await pool.query(
          `
          INSERT INTO onec.ref_project_groups (
            project_id,
            project_name,
            deleted,
            updated_at
          )
          VALUES ($1,$2,$3,NOW())
          ON CONFLICT (project_id)
          DO UPDATE SET
            project_name = EXCLUDED.project_name,
            deleted = EXCLUDED.deleted,
            updated_at = NOW()
          `,
          [
            id,
            oneCText(row.project_name),
            oneCBoolean(row.deleted) ?? false
          ]
        );

        saved++;
      }

      return res.json({ success: true, received: rows.length, saved });

    } catch (error) {
      console.error("1C PROJECT GROUPS ERROR:", error);

      return res.status(500).json({
        success: false,
        message: error.message
      });
    }
  }
);

// =====================================================
// ПРИЁМ ДОКУМЕНТОВ ПРОДАЖИ doc_sales
// Внутри JSON: doc_items и doc_services
// =====================================================

app.post(
  "/api/1c/doc_sales",
  checkOneCApiKey,
  async (req, res) => {
    const client = await pool.connect();

    try {
      const documents = oneCArray(req.body);

      if (!documents.length) {
        return res.status(400).json({
          success: false,
          error: "EMPTY_BODY",
          message: "JSON не содержит документов продажи"
        });
      }

      await client.query("BEGIN");

      const results = [];

      for (const doc of documents) {
        const documentId = oneCText(doc.document_id);

        if (!documentId) {
          throw new Error(
            "В одном из документов продажи отсутствует document_id"
          );
        }

        const oldDocument = await client.query(
          `
          SELECT document_id
          FROM onec.doc_sales
          WHERE document_id = $1
          LIMIT 1
          `,
          [documentId]
        );

        const operation =
          oldDocument.rowCount > 0 ? "updated" : "inserted";

        // =================================================
        // ШАПКА ДОКУМЕНТА ПРОДАЖИ
        // =================================================

        await client.query(
          `
          INSERT INTO onec.doc_sales (
            document_id,
            document_number,
            document_posted,
            document_date,

            organization_bin,
            organization_name,

            warehouse_id,
            warehouse_name,

            counterparty_id,
            counterparty_bin,
            counterparty_name,

            contract_id,
            contract_name,

            currency_name,
            income_kpn,
            settlement_account,
            advance_account,

            vat_enable,
            vat_mode,

            document_sum,
            document_commentary,
            document_author_name,
            document_type,

            advance_withheld,
            guarantee_withheld,
            penalty_withheld,
            other_withheld,

            target_entity,
            action_required,
            is_executed,
            is_managerial,

            id_dov,
            dov_name,
            deleted,
            updated_at
          )
          VALUES (
            $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,
            $11,$12,$13,$14,$15,$16,$17,$18,$19,$20,
            $21,$22,$23,$24,$25,$26,$27,$28,$29,$30,
            $31,$32,$33,$34,NOW()
          )
          ON CONFLICT (document_id)
          DO UPDATE SET
            document_number = EXCLUDED.document_number,
            document_posted = EXCLUDED.document_posted,
            document_date = EXCLUDED.document_date,

            organization_bin = EXCLUDED.organization_bin,
            organization_name = EXCLUDED.organization_name,

            warehouse_id = EXCLUDED.warehouse_id,
            warehouse_name = EXCLUDED.warehouse_name,

            counterparty_id = EXCLUDED.counterparty_id,
            counterparty_bin = EXCLUDED.counterparty_bin,
            counterparty_name = EXCLUDED.counterparty_name,

            contract_id = EXCLUDED.contract_id,
            contract_name = EXCLUDED.contract_name,

            currency_name = EXCLUDED.currency_name,
            income_kpn = EXCLUDED.income_kpn,
            settlement_account = EXCLUDED.settlement_account,
            advance_account = EXCLUDED.advance_account,

            vat_enable = EXCLUDED.vat_enable,
            vat_mode = EXCLUDED.vat_mode,

            document_sum = EXCLUDED.document_sum,
            document_commentary = EXCLUDED.document_commentary,
            document_author_name = EXCLUDED.document_author_name,
            document_type = EXCLUDED.document_type,

            advance_withheld = EXCLUDED.advance_withheld,
            guarantee_withheld = EXCLUDED.guarantee_withheld,
            penalty_withheld = EXCLUDED.penalty_withheld,
            other_withheld = EXCLUDED.other_withheld,

            target_entity = EXCLUDED.target_entity,
            action_required = EXCLUDED.action_required,
            is_executed = EXCLUDED.is_executed,
            is_managerial = EXCLUDED.is_managerial,

            id_dov = EXCLUDED.id_dov,
            dov_name = EXCLUDED.dov_name,
            deleted = EXCLUDED.deleted,
            updated_at = NOW()
          `,
          [
            documentId,
            oneCText(doc.document_number),
            oneCBoolean(doc.document_posted),
            oneCText(doc.document_date),

            oneCText(doc.organization_bin),
            oneCText(doc.organization_name),

            oneCText(doc.warehouse_id),
            oneCText(doc.warehouse_name),

            oneCText(doc.counterparty_id),
            oneCText(doc.counterparty_bin),
            oneCText(doc.counterparty_name),

            oneCText(doc.contract_id),
            oneCText(doc.contract_name),

            oneCText(doc.currency_name),
            oneCText(doc.income_kpn),
            oneCText(doc.settlement_account),
            oneCText(doc.advance_account),

            oneCBoolean(doc.vat_enable),
            oneCText(doc.vat_mode),

            oneCNumber(doc.document_sum),
            oneCText(doc.document_commentary),
            oneCText(doc.document_author_name),
            oneCText(doc.document_type),

            oneCNumber(doc.advance_withheld),
            oneCNumber(doc.guarantee_withheld),
            oneCNumber(doc.penalty_withheld),
            oneCNumber(doc.other_withheld),

            oneCText(doc.target_entity),
oneCText(doc.action_required),
oneCText(doc.is_executed),
oneCText(doc.is_managerial),

            oneCText(doc.id_dov),
            oneCText(doc.dov_name),
            oneCBoolean(doc.deleted) ?? false
          ]
        );

        /*
         * При повторной отправке документа продажи удаляем
         * старые строки массивов и записываем новые из 1С.
         */
        await client.query(
          `
          DELETE FROM onec.doc_sales_items
          WHERE document_id = $1
          `,
          [documentId]
        );

        await client.query(
          `
          DELETE FROM onec.doc_sales_services
          WHERE document_id = $1
          `,
          [documentId]
        );

        // =================================================
        // МАССИВ doc_items
        // =================================================

        const docItems = Array.isArray(doc.doc_items)
          ? doc.doc_items
          : [];

        for (let index = 0; index < docItems.length; index++) {
          const item = docItems[index];
          const lineNo = index + 1;
          const itemId = oneCText(item.item_id);

          if (!itemId) {
            throw new Error(
              `В doc_items документа продажи ${documentId} отсутствует item_id`
            );
          }

          await client.query(
            `
            INSERT INTO onec.doc_sales_items (
              document_id,
              line_no,
              item_id,
              item_name,
              quantity,
              price,
              amount,
              vat_percent,
              vat_amount,
              amount_with_vat,
              vat_account,
              cost_account_bu,
              cost_account_nu,
              project_id,
              project_name,
              updated_at
            )
            VALUES (
              $1,$2,$3,$4,$5,$6,$7,$8,
              $9,$10,$11,$12,$13,$14,$15,NOW()
            )
            `,
            [
              documentId,
              lineNo,
              itemId,
              oneCText(item.item_name),
              oneCNumber(item.quantity),
              oneCNumber(item.price),
              oneCNumber(item.amount),
              oneCNumber(item.vat_percent),
              oneCNumber(item.vat_amount),
              oneCNumber(item.amount_with_vat),
              oneCText(item.vat_account),
              oneCText(item.cost_account_bu),
              oneCText(item.cost_account_nu),
              oneCText(item.project_id),
              oneCText(item.project_name)
            ]
          );
        }

        // =================================================
        // МАССИВ doc_services
        // =================================================

        const docServices = Array.isArray(doc.doc_services)
          ? doc.doc_services
          : [];

        for (let index = 0; index < docServices.length; index++) {
          const service = docServices[index];
          const lineNo = index + 1;
          const serviceId = oneCText(service.service_id);

          if (!serviceId) {
            throw new Error(
              `В doc_services документа продажи ${documentId} отсутствует service_id`
            );
          }

          await client.query(
            `
            INSERT INTO onec.doc_sales_services (
              document_id,
              line_no,
              service_id,
              service_name,
              service_content,
              quantity,
              price,
              amount,
              vat_percent,
              vat_amount,
              amount_with_vat,
              vat_account,
              cost_account_bu,
              cost_account_nu,
              project_id,
              project_name,
              updated_at
            )
            VALUES (
              $1,$2,$3,$4,$5,$6,$7,$8,$9,
              $10,$11,$12,$13,$14,$15,$16,NOW()
            )
            `,
            [
              documentId,
              lineNo,
              serviceId,
              oneCText(service.service_name),
              oneCText(service.service_content),
              oneCNumber(service.quantity),
              oneCNumber(service.price),
              oneCNumber(service.amount),
              oneCNumber(service.vat_percent),
              oneCNumber(service.vat_amount),
              oneCNumber(service.amount_with_vat),
              oneCText(service.vat_account),
              oneCText(service.cost_account_bu),
              oneCText(service.cost_account_nu),
              oneCText(service.project_id),
              oneCText(service.project_name)
            ]
          );
        }

        results.push({
          document_id: documentId,
          operation,
          doc_items_count: docItems.length,
          doc_services_count: docServices.length
        });
      }

      await client.query("COMMIT");

      return res.json({
        success: true,
        received: documents.length,
        results
      });

    } catch (error) {
      try {
        await client.query("ROLLBACK");
      } catch (_) {}

      console.error("1C DOC_SALES ERROR:", error);

      return res.status(500).json({
        success: false,
        error: "DOC_SALES_ERROR",
        message: error.message
      });

    } finally {
      client.release();
    }
  }
);

// =====================================================
// ПЛАТЕЖНОЕ ПОРУЧЕНИЕ ВХОДЯЩЕЕ
// POST /api/1c/doc_incomingpaymentorder
// Табличная часть: payment_transcript
// =====================================================

app.post(
  "/api/1c/doc_incomingpaymentorder",
  checkOneCApiKey,
  async (req, res) => {
    const client = await pool.connect();

    try {
      const documents = oneCArray(req.body);

      if (!documents.length) {
        return res.status(400).json({
          success: false,
          error: "EMPTY_BODY",
          message: "JSON не содержит документов"
        });
      }

      await client.query("BEGIN");

      const results = [];

      for (const doc of documents) {
        const documentId = oneCText(doc.document_id);

        if (!documentId) {
          throw new Error(
            "В одном из документов отсутствует document_id"
          );
        }

        const oldDocument = await client.query(
          `
          SELECT document_id
          FROM onec.doc_incomingpaymentorder
          WHERE document_id = $1
          LIMIT 1
          `,
          [documentId]
        );

        const operation =
          oldDocument.rowCount > 0 ? "updated" : "inserted";

        await client.query(
          `
          INSERT INTO onec.doc_incomingpaymentorder (
            document_id,
            document_number,
            document_posted,
            document_date,

            organization_bin,
            organization_name,

            paid,
            document_author_name,
            responsible,
            operation_type,
            currency_name,
            document_commentary,

            statement_date,
            document_sum,

            cash_flow_item,
            bank_account,
            counterparty_account,
            organization_account,
            purpose_of_payment,

            incoming_doc_date,
            incoming_doc_number,

            advance,

            counterparty_id,
            counterparty_bin,
            counterparty_name,

            deleted,
            updated_at
          )
          VALUES (
            $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,
            $11,$12,$13,$14,$15,$16,$17,$18,$19,$20,
            $21,$22,$23,$24,$25,$26,NOW()
          )
          ON CONFLICT (document_id)
          DO UPDATE SET
            document_number = EXCLUDED.document_number,
            document_posted = EXCLUDED.document_posted,
            document_date = EXCLUDED.document_date,

            organization_bin = EXCLUDED.organization_bin,
            organization_name = EXCLUDED.organization_name,

            paid = EXCLUDED.paid,
            document_author_name = EXCLUDED.document_author_name,
            responsible = EXCLUDED.responsible,
            operation_type = EXCLUDED.operation_type,
            currency_name = EXCLUDED.currency_name,
            document_commentary = EXCLUDED.document_commentary,

            statement_date = EXCLUDED.statement_date,
            document_sum = EXCLUDED.document_sum,

            cash_flow_item = EXCLUDED.cash_flow_item,
            bank_account = EXCLUDED.bank_account,
            counterparty_account = EXCLUDED.counterparty_account,
            organization_account = EXCLUDED.organization_account,
            purpose_of_payment = EXCLUDED.purpose_of_payment,

            incoming_doc_date = EXCLUDED.incoming_doc_date,
            incoming_doc_number = EXCLUDED.incoming_doc_number,

            advance = EXCLUDED.advance,

            counterparty_id = EXCLUDED.counterparty_id,
            counterparty_bin = EXCLUDED.counterparty_bin,
            counterparty_name = EXCLUDED.counterparty_name,

            deleted = EXCLUDED.deleted,
            updated_at = NOW()
          `,
          [
            documentId,
            oneCText(doc.document_number),
            oneCBoolean(doc.document_posted),
            oneCText(doc.document_date),

            oneCText(doc.organization_bin),
            oneCText(doc.organization_name),

            oneCBoolean(doc.paid),
            oneCText(doc.document_author_name),
            oneCText(doc.responsible),
            oneCText(doc.operation_type),
            oneCText(doc.currency_name),
            oneCText(doc.document_commentary),

            oneCText(doc.statement_date),
            oneCNumber(doc.document_sum),

            oneCText(doc.cash_flow_item),
            oneCText(doc.bank_account),
            oneCText(doc.counterparty_account),
            oneCText(doc.organization_account),
            oneCText(doc.purpose_of_payment),

            oneCText(doc.incoming_doc_date),
            oneCText(doc.incoming_doc_number),

            oneCText(doc.advance),

            oneCText(doc.counterparty_id),
            oneCText(doc.counterparty_bin),
            oneCText(doc.counterparty_name),

            oneCBoolean(doc.deleted)
          ]
        );

        // При обновлении документа старые строки расшифровки удаляются.
        await client.query(
          `
          DELETE FROM onec.doc_incomingpaymentorder_payment_transcript
          WHERE document_id = $1
          `,
          [documentId]
        );

        await client.query(
          `
          DELETE FROM onec.doc_incomingpaymentorder_payment_return_other
          WHERE document_id = $1
          `,
          [documentId]
        );

        const paymentTranscript = Array.isArray(doc.payment_transcript)
          ? doc.payment_transcript
          : [];

        let insertedRows = 0;

        for (let index = 0; index < paymentTranscript.length; index++) {
          const row = paymentTranscript[index];
          const lineNo = index + 1;

          await client.query(
            `
            INSERT INTO onec.doc_incomingpaymentorder_payment_transcript (
              document_id,
              line_no,

              contract_id,
              contract_name,
              doc_deal,

              settlement_rate,
              payment_amount,
              frequency_settlements,
              settlement_amount,

              vat_percent,
              vat_amount,

              cash_flow_item,
              project_id,
              project_name,
              updated_at
            )
            VALUES (
              $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,NOW()
            )
            `,
            [
              documentId,
              lineNo,

              oneCText(row.contract_id),
              oneCText(row.contract_name),
              oneCText(row.doc_deal),

              oneCNumber(row.settlement_rate),
              oneCNumber(row.payment_amount),
              oneCNumber(row.frequency_settlements),
              oneCNumber(row.settlement_amount),

              oneCNumber(row.vat_percent),
              oneCNumber(row.vat_amount),

              oneCText(row.cash_flow_item),
              oneCText(row.project_id),
              oneCText(row.project_name)
            ]
          );

          insertedRows++;
        }

        const paymentReturnOther = Array.isArray(doc.payment_return_other)
          ? doc.payment_return_other
          : [];

        let paymentReturnOtherRows = 0;

        for (let index = 0; index < paymentReturnOther.length; index++) {
          const row = paymentReturnOther[index] || {};
          const lineNo = index + 1;

          await client.query(
            `
            INSERT INTO onec.doc_incomingpaymentorder_payment_return_other (
              document_id,
              line_no,
              return_sum,
              doc_return,
              updated_at
            )
            VALUES ($1,$2,$3,$4,NOW())
            `,
            [
              documentId,
              lineNo,
              oneCNumber(row.return_sum),
              oneCText(row.doc_return)
            ]
          );

          paymentReturnOtherRows++;
        }

        results.push({
          document_id: documentId,
          operation,
          payment_transcript_count: insertedRows,
          payment_return_other_count: paymentReturnOtherRows
        });
      }

      await client.query("COMMIT");

      return res.json({
        success: true,
        count: results.length,
        results
      });

    } catch (e) {
      try {
        await client.query("ROLLBACK");
      } catch (_) {}

      console.error("DOC-INCOMINGPAYMENTORDER ERROR:", e);

      return res.status(500).json({
        success: false,
        error: e.message
      });

    } finally {
      client.release();
    }
  }
);

// =====================================================
// Start
// =====================================================
const PORT = process.env.PORT || 3000;

// =====================================================
// ПЛАТЕЖНОЕ ПОРУЧЕНИЕ ИСХОДЯЩЕЕ
// POST /api/1c/doc_outgoingpaymentorder
// Один API принимает шапку и 10 массивов
// =====================================================

const OUTGOING_PAYMENT_PARTS = {
  payment_transcript: {
    table: "doc_outgoingpaymentorder_payment_transcript",
    fields: [
      ["contract_id", oneCText],
      ["contract_name", oneCText],
      ["doc_deal", oneCText],
      ["settlement_rate", oneCNumber],
      ["payment_amount", oneCNumber],
      ["frequency_settlements", oneCNumber],
      ["settlement_amount", oneCNumber],
      ["vat_percent", oneCNumber],
      ["vat_amount", oneCNumber],
      ["cash_flow_item", oneCText],
      ["project_id", oneCText],
      ["project_name", oneCText]
    ]
  },

  payment_transfer_salary: {
    table: "doc_outgoingpaymentorder_payment_transfer_salary",
    fields: [
      ["project_id", oneCText],
      ["project_name", oneCText],
      ["transfer_sum", oneCNumber],
      ["doc_transfer", oneCText]
    ]
  },

  payment_transfer_pension: {
    table: "doc_outgoingpaymentorder_payment_transfer_pension",
    fields: [
      ["project_id", oneCText],
      ["project_name", oneCText],
      ["transfer_sum", oneCNumber],
      ["doc_transfer", oneCText]
    ]
  },

  payment_transfer_social: {
    table: "doc_outgoingpaymentorder_payment_transfer_social",
    fields: [
      ["project_id", oneCText],
      ["project_name", oneCText],
      ["transfer_sum", oneCNumber],
      ["doc_transfer", oneCText]
    ]
  },

  payment_transfer_execution: {
    table: "doc_outgoingpaymentorder_payment_transfer_execution",
    fields: [
      ["project_id", oneCText],
      ["project_name", oneCText],
      ["transfer_sum", oneCNumber],
      ["transfer_sum_payment", oneCNumber],
      ["transfer_sum_fees", oneCNumber],
      ["doc_transfer", oneCText]
    ]
  },

  payment_transfer_vat: {
    table: "doc_outgoingpaymentorder_payment_transfer_vat",
    fields: [
      ["project_id", oneCText],
      ["project_name", oneCText],
      ["contract_id", oneCText],
      ["contract_name", oneCText],
      ["counterparty_id", oneCText],
      ["counterparty_bin", oneCText],
      ["counterparty_name", oneCText],
      ["type_receipt_vat", oneCText],
      ["type_turnover_vat", oneCText],
      ["vat_percent", oneCNumber],
      ["term_of_payment", oneCText],
      ["sum_of_payment", oneCNumber]
    ]
  },

  payment_transfer_report: {
    table: "doc_outgoingpaymentorder_payment_transfer_report",
    fields: [
      ["project_id", oneCText],
      ["project_name", oneCText],
      ["individual", oneCText],
      ["number_card_account", oneCText],
      ["type_of_debt", oneCText],
      ["sum_of_payment", oneCNumber]
    ]
  },

  payment_transfer_single: {
    table: "doc_outgoingpaymentorder_payment_transfer_single",
    fields: [
      ["project_id", oneCText],
      ["project_name", oneCText],
      ["transfer_sum", oneCNumber],
      ["doc_transfer", oneCText]
    ]
  },

  payment_transfer_other: {
    table: "doc_outgoingpaymentorder_payment_transfer_other",
    fields: [
      ["transfer_sum", oneCNumber],
      ["doc_transfer", oneCText]
    ]
  },

  payment_transfer_other_income: {
    table: "doc_outgoingpaymentorder_payment_transfer_other_income",
    fields: [
      ["transfer_sum", oneCNumber],
      ["doc_transfer", oneCText]
    ]
  }
};

async function replaceOutgoingPaymentPart(
  client,
  documentId,
  rows,
  config
) {
  await client.query(
    `DELETE FROM onec.${config.table} WHERE document_id = $1`,
    [documentId]
  );

  const list = Array.isArray(rows) ? rows : [];
  const fieldNames = config.fields.map(([name]) => name);

  for (let index = 0; index < list.length; index++) {
    const row = list[index] || {};
    const lineNo = index + 1;

    const columns = ["document_id", "line_no", ...fieldNames, "updated_at"];
    const placeholders = [
      "$1",
      "$2",
      ...fieldNames.map((_, fieldIndex) => `$${fieldIndex + 3}`),
      "NOW()"
    ];

    const values = [
      documentId,
      lineNo,
      ...config.fields.map(([name, converter]) => converter(row[name]))
    ];

    await client.query(
      `
      INSERT INTO onec.${config.table} (
        ${columns.join(", ")}
      )
      VALUES (
        ${placeholders.join(", ")}
      )
      `,
      values
    );
  }

  return list.length;
}

app.post(
  "/api/1c/doc_outgoingpaymentorder",
  checkOneCApiKey,
  async (req, res) => {
    const client = await pool.connect();

    try {
      const documents = oneCArray(req.body);

      if (!documents.length) {
        return res.status(400).json({
          success: false,
          error: "EMPTY_BODY",
          message: "JSON не содержит документов"
        });
      }

      await client.query("BEGIN");

      const results = [];

      for (const doc of documents) {
        const documentId = oneCText(doc.document_id);

        if (!documentId) {
          throw new Error(
            "В одном из документов отсутствует document_id"
          );
        }

        const exists = await client.query(
          `
          SELECT document_id
          FROM onec.doc_outgoingpaymentorder
          WHERE document_id = $1
          LIMIT 1
          `,
          [documentId]
        );

        const operation = exists.rowCount ? "updated" : "inserted";

        await client.query(
          `
          INSERT INTO onec.doc_outgoingpaymentorder (
            document_id,
            document_number,
            document_date,
            document_posted,

            bank_intermediary,
            bank_intermediary_account,
            tax_type,
            payment_type,
            include_bank_commission,

            value_date,
            statement_date,
            date_receipt_goods,

            code_bk,
            code_purpose_of_payment,
            document_commentary,

            rnn_payer,
            rnn_recipient,
            text_payer,
            text_recipient,

            percent_commission,
            amount_commission,
            fact_payer,

            organization_bin,
            organization_name,

            paid,
            document_author_name,
            responsible,
            operation_type,
            currency_name,
            document_sum,

            cash_flow_item,
            bank_account,
            counterparty_account,
            organization_account,
            purpose_of_payment,

            incoming_doc_date,
            incoming_doc_number,

            advance,
            target_entity,
            action_required,
            is_executed,
            ft_idzft,

            counterparty_id,
            counterparty_bin,
            counterparty_name,

            deleted,
            updated_at
          )
          VALUES (
            $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,
            $11,$12,$13,$14,$15,$16,$17,$18,$19,$20,
            $21,$22,$23,$24,$25,$26,$27,$28,$29,$30,
            $31,$32,$33,$34,$35,$36,$37,$38,$39,$40,
            $41,$42,$43,$44,$45,$46,NOW()
          )
          ON CONFLICT (document_id)
          DO UPDATE SET
            document_number = EXCLUDED.document_number,
            document_date = EXCLUDED.document_date,
            document_posted = EXCLUDED.document_posted,

            bank_intermediary = EXCLUDED.bank_intermediary,
            bank_intermediary_account = EXCLUDED.bank_intermediary_account,
            tax_type = EXCLUDED.tax_type,
            payment_type = EXCLUDED.payment_type,
            include_bank_commission = EXCLUDED.include_bank_commission,

            value_date = EXCLUDED.value_date,
            statement_date = EXCLUDED.statement_date,
            date_receipt_goods = EXCLUDED.date_receipt_goods,

            code_bk = EXCLUDED.code_bk,
            code_purpose_of_payment = EXCLUDED.code_purpose_of_payment,
            document_commentary = EXCLUDED.document_commentary,

            rnn_payer = EXCLUDED.rnn_payer,
            rnn_recipient = EXCLUDED.rnn_recipient,
            text_payer = EXCLUDED.text_payer,
            text_recipient = EXCLUDED.text_recipient,

            percent_commission = EXCLUDED.percent_commission,
            amount_commission = EXCLUDED.amount_commission,
            fact_payer = EXCLUDED.fact_payer,

            organization_bin = EXCLUDED.organization_bin,
            organization_name = EXCLUDED.organization_name,

            paid = EXCLUDED.paid,
            document_author_name = EXCLUDED.document_author_name,
            responsible = EXCLUDED.responsible,
            operation_type = EXCLUDED.operation_type,
            currency_name = EXCLUDED.currency_name,
            document_sum = EXCLUDED.document_sum,

            cash_flow_item = EXCLUDED.cash_flow_item,
            bank_account = EXCLUDED.bank_account,
            counterparty_account = EXCLUDED.counterparty_account,
            organization_account = EXCLUDED.organization_account,
            purpose_of_payment = EXCLUDED.purpose_of_payment,

            incoming_doc_date = EXCLUDED.incoming_doc_date,
            incoming_doc_number = EXCLUDED.incoming_doc_number,

            advance = EXCLUDED.advance,
            target_entity = EXCLUDED.target_entity,
            action_required = EXCLUDED.action_required,
            is_executed = EXCLUDED.is_executed,
            ft_idzft = EXCLUDED.ft_idzft,

            counterparty_id = EXCLUDED.counterparty_id,
            counterparty_bin = EXCLUDED.counterparty_bin,
            counterparty_name = EXCLUDED.counterparty_name,

            deleted = EXCLUDED.deleted,
            updated_at = NOW()
          `,
          [
            documentId,
            oneCText(doc.document_number),
            oneCText(doc.document_date),
            oneCBoolean(doc.document_posted),

            oneCText(doc.bank_intermediary),
            oneCText(doc.bank_intermediary_account),
            oneCText(doc.tax_type),
            oneCText(doc.payment_type),
            oneCBoolean(doc.include_bank_commission),

            oneCText(doc.value_date),
            oneCText(doc.statement_date),
            oneCText(doc.date_receipt_goods),

            oneCText(doc.code_bk),
            oneCText(doc.code_purpose_of_payment),
            oneCText(doc.document_commentary),

            oneCText(doc.rnn_payer),
            oneCText(doc.rnn_recipient),
            oneCText(doc.text_payer),
            oneCText(doc.text_recipient),

            oneCNumber(doc.percent_commission),
            oneCNumber(doc.amount_commission),
            oneCText(doc.fact_payer),

            oneCText(doc.organization_bin),
            oneCText(doc.organization_name),

            oneCBoolean(doc.paid),
            oneCText(doc.document_author_name),
            oneCText(doc.responsible),
            oneCText(doc.operation_type),
            oneCText(doc.currency_name),
            oneCNumber(doc.document_sum),

            oneCText(doc.cash_flow_item),
            oneCText(doc.bank_account),
            oneCText(doc.counterparty_account),
            oneCText(doc.organization_account),
            oneCText(doc.purpose_of_payment),

            oneCText(doc.incoming_doc_date),
            oneCText(doc.incoming_doc_number),

            oneCText(doc.advance),
            oneCText(doc.target_entity),
            oneCText(doc.action_required),
            oneCBoolean(doc.is_executed),
            oneCText(doc.ft_idzft),

            oneCText(doc.counterparty_id),
            oneCText(doc.counterparty_bin),
            oneCText(doc.counterparty_name),

            oneCBoolean(doc.deleted)
          ]
        );

        const counts = {};

        for (const [jsonName, config] of Object.entries(OUTGOING_PAYMENT_PARTS)) {
          counts[`${jsonName}_count`] = await replaceOutgoingPaymentPart(
            client,
            documentId,
            doc[jsonName],
            config
          );
        }

        results.push({
          document_id: documentId,
          operation,
          ...counts
        });
      }

      await client.query("COMMIT");

      return res.json({
        success: true,
        count: results.length,
        results
      });

    } catch (error) {
      try {
        await client.query("ROLLBACK");
      } catch (_) {}

      console.error("DOC-OUTGOINGPAYMENTORDER ERROR:", error);

      return res.status(500).json({
        success: false,
        error: "DOC_OUTGOINGPAYMENTORDER_ERROR",
        message: error.message
      });

    } finally {
      client.release();
    }
  }
);


app.post(["/api/doc_debt_adjustment", "/api/1c/doc_debt_adjustment"], async (req, res) => {
  const client = await pool.connect();

  try {
    const data = req.body || {};
    const rows = Array.isArray(data.debt_amounts) ? data.debt_amounts : [];

    if (!data.document_id) {
      return res.status(400).json({
        success: false,
        error: "document_id required"
      });
    }

    await client.query("BEGIN");

    await client.query(`
      INSERT INTO onec.doc_debt_adjustment (
        document_id,
        document_number,
        document_date,
        document_posted,
        currency_name,
        counterparty_id,
        counterparty_bin,
        counterparty_name,
        document_commentary,
        counterparty_id_debitor,
        counterparty_bin_debitor,
        counterparty_name_debitor,
        counterparty_id_creditor,
        counterparty_bin_creditor,
        counterparty_name_creditor,
        multiplicity,
        rate_of_document,
        organization_bin,
        organization_name,
        responsible,
        consider_kpn,
        management_act,
        deleted,
        updated_at
      )
      VALUES (
        $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,
        $11,$12,$13,$14,$15,$16,$17,$18,$19,$20,
        $21,$22,$23,NOW()
      )
      ON CONFLICT (document_id)
      DO UPDATE SET
        document_number = EXCLUDED.document_number,
        document_date = EXCLUDED.document_date,
        document_posted = EXCLUDED.document_posted,
        currency_name = EXCLUDED.currency_name,
        counterparty_id = EXCLUDED.counterparty_id,
        counterparty_bin = EXCLUDED.counterparty_bin,
        counterparty_name = EXCLUDED.counterparty_name,
        document_commentary = EXCLUDED.document_commentary,
        counterparty_id_debitor = EXCLUDED.counterparty_id_debitor,
        counterparty_bin_debitor = EXCLUDED.counterparty_bin_debitor,
        counterparty_name_debitor = EXCLUDED.counterparty_name_debitor,
        counterparty_id_creditor = EXCLUDED.counterparty_id_creditor,
        counterparty_bin_creditor = EXCLUDED.counterparty_bin_creditor,
        counterparty_name_creditor = EXCLUDED.counterparty_name_creditor,
        multiplicity = EXCLUDED.multiplicity,
        rate_of_document = EXCLUDED.rate_of_document,
        organization_bin = EXCLUDED.organization_bin,
        organization_name = EXCLUDED.organization_name,
        responsible = EXCLUDED.responsible,
        consider_kpn = EXCLUDED.consider_kpn,
        management_act = EXCLUDED.management_act,
        deleted = EXCLUDED.deleted,
        updated_at = NOW()
    `, [
      data.document_id,
      data.document_number || null,
      data.document_date || null,
      data.document_posted ?? null,
      data.currency_name || null,
      data.counterparty_id || null,
      data.counterparty_bin || null,
      data.counterparty_name || null,
      data.document_commentary || null,
      data.counterparty_id_debitor || null,
      data.counterparty_bin_debitor || null,
      data.counterparty_name_debitor || null,
      data.counterparty_id_creditor || null,
      data.counterparty_bin_creditor || null,
      data.counterparty_name_creditor || null,
      data.multiplicity ?? null,
      data.rate_of_document ?? null,
      data.organization_bin || null,
      data.organization_name || null,
      data.responsible || null,
      data.consider_kpn ?? null,
      data.management_act ?? null,
      data.deleted ?? false
    ]);

    await client.query(`
      DELETE FROM onec.doc_debt_adjustment_debt_amounts
      WHERE document_id = $1
    `, [data.document_id]);

    let lineNo = 0;

    for (const r of rows) {
      lineNo++;

      await client.query(`
        INSERT INTO onec.doc_debt_adjustment_debt_amounts (
          document_id,
          line_no,
          contract_id,
          contract_name,
          deal,
          sum,
          settlement_amount,
          settlement_rate,
          frequency_settlements,
          type_of_debt,
          sum_of_nu,
          project_id,
          project_name,
          updated_at
        )
        VALUES (
          $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,NOW()
        )
      `, [
        data.document_id,
        lineNo,
        r.contract_id || null,
        r.contract_name || null,
        r.deal || null,
        r.sum ?? null,
        r.settlement_amount ?? null,
        r.settlement_rate ?? null,
        r.frequency_settlements ?? null,
        r.type_of_debt || null,
        r.sum_of_nu ?? null,
        r.project_id || null,
        r.project_name || null
      ]);
    }

    await client.query("COMMIT");

    res.json({
      success: true,
      document_id: data.document_id,
      debt_amounts_count: rows.length
    });

  } catch (e) {
    await client.query("ROLLBACK");
    console.error("DOC_DEBT_ADJUSTMENT ERROR:", e);
    res.status(500).json({
      success: false,
      error: e.message
    });
  } finally {
    client.release();
  }
});

// =====================================================
// ЛЗК API — POSTGRESQL
// Google Sheets в этих маршрутах не используется.
// =====================================================

function lzkText(v) {
  return v === null || v === undefined ? "" : String(v).trim();
}

function lzkNum(v) {
  if (v === null || v === undefined || lzkText(v) === "") return null;
  const n = Number(String(v).replace(/\s/g, "").replace(",", "."));
  return Number.isFinite(n) ? n : null;
}

function lzkYes(v) {
  const s = lzkText(v).toLowerCase();
  return s === "да" || s === "true" || s === "1";
}

function lzkDate(v) {
  const s = lzkText(v);
  if (!s) return null;

  const direct = new Date(s);
  if (!Number.isNaN(direct.getTime())) return direct;

  const m = s.match(/^(\d{1,2})\.(\d{1,2})\.(\d{4})(?:\s+(\d{1,2}):(\d{2})(?::(\d{2}))?)?$/);
  if (!m) return null;

  return new Date(
    Number(m[3]),
    Number(m[2]) - 1,
    Number(m[1]),
    Number(m[4] || 0),
    Number(m[5] || 0),
    Number(m[6] || 0)
  );
}

function lzkRoleCanSeeAll(role) {
  const r = lzkText(role).toLowerCase();
  return [
    "admin", "админ", "администратор",
    "editor", "редактор",
    "pto", "пто",
    "supervisor", "супервайзер",
    "operator", "оператор",
    "supplier", "снабженец"
  ].includes(r);
}

async function nextLzkTextId(client, tableName, columnName, prefix) {
  await client.query("SELECT pg_advisory_xact_lock(hashtext($1))", [
    "lzk:" + tableName + ":" + columnName
  ]);

  const sql = `
    SELECT COALESCE(
      MAX(NULLIF(regexp_replace(${columnName}, '\\D', '', 'g'), '')::bigint),
      0
    ) + 1 AS next_no
    FROM ${tableName}
  `;

  const result = await client.query(sql);
  return prefix + String(result.rows[0].next_no);
}

app.get("/lzk/materials", async (req, res) => {
  try {
    const q = await pool.query(`
      SELECT DISTINCT material_name AS value
      FROM lzk.limits
      WHERE COALESCE(trim(material_name), '') <> ''
      ORDER BY material_name
    `);

    res.json({
      success: true,
      rows: q.rows.map(r => r.value)
    });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

app.get("/lzk/limits", async (req, res) => {
  try {
    const q = await pool.query(`
      SELECT
        l.idlzk,
        l.object_name AS object,
        l.constructive_name AS constructive,
        l.group_name,
        l.material_name AS tmc_name,
        l.unit_name AS unit,
        COALESCE(l.plan_qty, 0) AS plan,
        COALESCE(l.price_without_vat, 0) AS column_l,
        COALESCE(l.amount, 0) AS amount_sum,
        COALESCE(l.fact_received, 0) AS fact_received,
        COALESCE(l.note, '') AS note,
        COALESCE(l.created_by, '') AS created_by,
        l.created_at,

        COALESCE(
          SUM(
            CASE
              WHEN lower(trim(COALESCE(r.pto_status, '')))
                   IN ('согласован', 'согласовано')
              THEN COALESCE(r.fact_qty, 0)
              ELSE 0
            END
          ),
          0
        ) AS fact_approved,

        COALESCE(
          SUM(
            CASE
              WHEN lower(trim(COALESCE(r.pto_status, '')))
                   NOT IN ('согласован', 'согласовано', 'отклонено')
              THEN COALESCE(r.fact_qty, 0)
              ELSE 0
            END
          ),
          0
        ) AS fact_not_approved

      FROM lzk.limits l

      LEFT JOIN lzk.requests r
        ON r.idlzk = l.idlzk

      GROUP BY
        l.idlzk,
        l.object_name,
        l.constructive_name,
        l.group_name,
        l.material_name,
        l.unit_name,
        l.plan_qty,
        l.price_without_vat,
        l.amount,
        l.fact_received,
        l.note,
        l.created_by,
        l.created_at

      ORDER BY
        regexp_replace(l.idlzk, '\\D', '', 'g')::bigint ASC
    `);

    // Единый источник с Панелью снабженца. Каждая ЗЛЗК учитывается один раз.
    const links = await pool.query(`SELECT DISTINCT idlzk, idzlzk FROM lzk.requests
      WHERE idlzk IS NOT NULL AND idzlzk IS NOT NULL`);
    const ids = [...new Set(links.rows.map(r => r.idzlzk))];
    const amounts = new Map(), quantities = new Map();
    for (let i=0; i<ids.length; i+=500) {
      const batch=ids.slice(i,i+500);
      const [m,n]=await Promise.all([getLzkBalancesWithPrevious_(pool,batch),getSupplierPaymentQuantities_(pool,batch)]);
      for(const r of m.rows) amounts.set(r.id_zlzk,r);
      for(const r of n.rows) quantities.set(r.id_zlzk,r);
    }
    const totals=new Map();
    for(const link of links.rows) {
      const m=amounts.get(link.idzlzk), n=quantities.get(link.idzlzk);
      const t=totals.get(link.idlzk)||{paidQty:0,paidAmount:0,pendingQty:0,pendingAmount:0,paidUnknown:false,pendingUnknown:false};
      t.paidUnknown ||= !n || n.supplier_previous_qty==null || n.supplier_paid_qty==null;
      t.pendingUnknown ||= !n || n.supplier_pending_qty==null;
      t.paidQty+=Number(n?.supplier_previous_qty||0)+Number(n?.supplier_paid_qty||0);
      t.paidAmount+=Number(m?.paid_previous||0)+Number(m?.paid||0);
      t.pendingQty+=Number(n?.supplier_pending_qty||0);
      t.pendingAmount+=Number(m?.pending||0);
      totals.set(link.idlzk,t);
    }
    const rows=q.rows.map(row=>{
      const plan=Number(row.plan||0), approvedWithoutLzk=Number(row.fact_received||0), approved=Number(row.fact_approved||0), pending=Number(row.fact_not_approved||0);
      const t=totals.get(row.idlzk)||{paidQty:0,paidAmount:0,pendingQty:0,pendingAmount:0};
      const paidQty=t.paidUnknown?null:Number(t.paidQty.toFixed(6));
      const pendingQty=t.pendingUnknown?null:Number(t.pendingQty.toFixed(6));
      return {...row,
        difference:plan-approvedWithoutLzk-approved,
        difference2:plan-approvedWithoutLzk-approved-pending,
        payment_paid_qty:paidQty,
        payment_paid_amount:Number(t.paidAmount.toFixed(2)),
        payment_pending_qty:pendingQty,
        payment_pending_amount:Number(t.pendingAmount.toFixed(2)),
        payment_remaining_qty:paidQty==null||pendingQty==null?null:Number((plan-paidQty-pendingQty).toFixed(6)),
        payment_remaining_amount:Number((Number(row.amount_sum||0)-t.paidAmount-t.pendingAmount).toFixed(2))
      };
    });

    res.json({
      success: true,
      rows
    });

  } catch (e) {
    console.error("LZK LIMITS ERROR:", e);

    res.status(500).json({
      success: false,
      error: e.message
    });
  }
});

// Примечание в ЛЗК / Лимиты может изменять только z_karlygash.
app.post("/lzk/limit-note", async (req, res) => {
  try {
    const body = req.body || {};
    const idlzk = lzkText(body.idlzk);
    const note = String(body.note ?? "").trim();
    const login = lzkText(body.login).toLowerCase();

    if (!idlzk) {
      return res.status(400).json({ success: false, error: "IDLZK не передан" });
    }

    if (login !== "z_karlygash") {
      return res.status(403).json({
        success: false,
        error: "Примечание может изменять только z_karlygash"
      });
    }

    // Дополнительно убеждаемся, что такой пользователь реально есть в public.users.
    const user = await pool.query(`
      SELECT 1
      FROM public.users
      WHERE lower(trim(login)) = $1
        AND COALESCE(is_active, true) = true
      LIMIT 1
    `, [login]);

    if (!user.rows.length) {
      return res.status(403).json({
        success: false,
        error: "Пользователь z_karlygash не найден или отключен"
      });
    }

    const q = await pool.query(`
      UPDATE lzk.limits
      SET note = $2
      WHERE idlzk = $1
      RETURNING idlzk, note
    `, [idlzk, note]);

    if (!q.rows.length) {
      return res.status(404).json({
        success: false,
        error: "IDLZK не найден: " + idlzk
      });
    }

    return res.json({
      success: true,
      row: q.rows[0]
    });
  } catch (e) {
    console.error("LZK LIMIT NOTE ERROR:", e);
    return res.status(500).json({ success: false, error: e.message });
  }
});

app.post('/lzk/limit-update', async (req, res) => {
  const client = await pool.connect();

  try {
    const body = req.body || {};
    const idlzk = lzkText(body.idlzk);
    const objectName = lzkText(body.object_name);
    const constructiveName = lzkText(body.constructive_name);
    const groupName = lzkText(body.group_name);
    const materialName = lzkText(body.material_name);
    const unitName = lzkText(body.unit_name);
    const login = lzkText(body.login).toLowerCase();
    const requestedPlanQty = lzkNum(body.plan_qty);
    const requestedPriceWithoutVat = lzkNum(body.price_without_vat);
    const factReceived = lzkNum(body.fact_received ?? 0);

    if (!idlzk) throw new Error('IDLZK не передан');
    if (!objectName) throw new Error('Объект не заполнен');
    if (!constructiveName) throw new Error('Конструктив не заполнен');
    if (!groupName) throw new Error('Группа не заполнена');
    if (!materialName) throw new Error('ТМЦ по факту не заполнено');
    if (!unitName) throw new Error('Ед.изм. не заполнена');
    if (!login) throw new Error('Логин пользователя не передан');
    if (login === 'z_karlygash' && (requestedPlanQty === null || requestedPlanQty < 0)) throw new Error('Кол-во по плану заполнено неправильно');
    if (login === 'z_karlygash' && (requestedPriceWithoutVat === null || requestedPriceWithoutVat < 0)) throw new Error('Цена без НДС заполнена неправильно');
    if (factReceived === null || factReceived < 0) throw new Error('Одобрено без ЛЗК заполнено неправильно');

    const userResult = await client.query(`
      SELECT role_lzk
      FROM public.users
      WHERE lower(trim(login)) = $1
      LIMIT 1
    `, [login]);

    if (!userResult.rows.length) {
      throw new Error('Пользователь не найден: ' + login);
    }

    const roleLzk = lzkText(userResult.rows[0].role_lzk).toLowerCase();
    const canEdit = [
      'editor', 'редактор',
      'admin', 'админ', 'администратор'
    ].includes(roleLzk);

    if (!canEdit) {
      return res.status(403).json({
        success: false,
        error: 'Редактирование лимитов доступно только Редактору/Админу'
      });
    }

    await client.query('BEGIN');

    const limitResult = await client.query(`
      SELECT
        idlzk,
        COALESCE(plan_qty,0)::numeric AS plan_qty,
        COALESCE(price_without_vat,0)::numeric AS price_without_vat
      FROM lzk.limits
      WHERE idlzk = $1
      FOR UPDATE
    `, [idlzk]);

    if (!limitResult.rows.length) {
      throw new Error('IDLZK не найден: ' + idlzk);
    }

    // Только z_karlygash меняет план и цену.
    // Остальные редакторы сохраняют текущие значения из БД.
    const planQty = login === 'z_karlygash'
      ? requestedPlanQty
      : Number(limitResult.rows[0].plan_qty || 0);

    const priceWithoutVat = login === 'z_karlygash'
      ? requestedPriceWithoutVat
      : Number(limitResult.rows[0].price_without_vat || 0);

    async function findByName(table, idCol, nameCol, name) {
      const q = await client.query(
        `SELECT ${idCol} AS id, ${nameCol} AS name
           FROM ${table}
          WHERE lower(trim(${nameCol})) = lower(trim($1))
          ORDER BY ${idCol}
          LIMIT 1`,
        [name]
      );
      return q.rows[0] || null;
    }

    let objectRow = await findByName('lzk.spr_objects', 'object_id', 'object_name', objectName);
    if (!objectRow) {
      const q = await client.query(`
        SELECT COALESCE(MAX(NULLIF(regexp_replace(object_id::text, '\\D', '', 'g'), '')::bigint), 100000000) + 1 AS next_id
        FROM lzk.spr_objects
      `);
      const objectId = String(q.rows[0].next_id);
      await client.query(
        `INSERT INTO lzk.spr_objects (object_id, object_name) VALUES ($1, $2)`,
        [objectId, objectName]
      );
      objectRow = { id: objectId, name: objectName };
    }

    let constructiveRow = await findByName('lzk.spr_constructive', 'constructive_id', 'constructive_name', constructiveName);
    if (!constructiveRow) {
      const id = await nextLzkTextId(client, 'lzk.spr_constructive', 'constructive_id', 'kt');
      await client.query(
        `INSERT INTO lzk.spr_constructive (constructive_id, constructive_name) VALUES ($1, $2)`,
        [id, constructiveName]
      );
      constructiveRow = { id, name: constructiveName };
    }

    let groupRow = await findByName('lzk.spr_material_groups', 'group_id', 'group_name', groupName);
    if (!groupRow) {
      const id = await nextLzkTextId(client, 'lzk.spr_material_groups', 'group_id', 'gr');
      await client.query(
        `INSERT INTO lzk.spr_material_groups (group_id, group_name) VALUES ($1, $2)`,
        [id, groupName]
      );
      groupRow = { id, name: groupName };
    }

    let unitRow = await findByName('lzk.spr_units', 'unit_id', 'unit_name', unitName);
    if (!unitRow) {
      const id = await nextLzkTextId(client, 'lzk.spr_units', 'unit_id', 'ed');
      await client.query(
        `INSERT INTO lzk.spr_units (unit_id, unit_name) VALUES ($1, $2)`,
        [id, unitName]
      );
      unitRow = { id, name: unitName };
    }

    let materialRow = await findByName('lzk.spr_materials', 'material_id', 'material_name', materialName);
    if (!materialRow) {
      const id = await nextLzkTextId(client, 'lzk.spr_materials', 'material_id', 'NTMC');
      await client.query(
        `INSERT INTO lzk.spr_materials (material_id, material_name, unit_id)
         VALUES ($1, $2, $3)`,
        [id, materialName, unitRow.id]
      );
      materialRow = { id, name: materialName };
    } else {
      // Если у существующей ТМЦ поменяли единицу измерения — обновляем справочник.
      await client.query(`
        UPDATE lzk.spr_materials
        SET unit_id = $2
        WHERE material_id = $1
      `, [materialRow.id, unitRow.id]);
    }

    const amount = Number((planQty * priceWithoutVat).toFixed(2));

    const updated = await client.query(`
      UPDATE lzk.limits
      SET
        object_id = $2,
        object_name = $3,
        constructive_id = $4,
        constructive_name = $5,
        group_id = $6,
        group_name = $7,
        material_id = $8,
        material_name = $9,
        unit_id = $10,
        unit_name = $11,
        plan_qty = $12,
        price_without_vat = $13,
        amount = $14,
        fact_received = $15
      WHERE idlzk = $1
      RETURNING *
    `, [
      idlzk,
      objectRow.id,
      objectName,
      constructiveRow.id,
      constructiveName,
      groupRow.id,
      groupName,
      materialRow.id,
      materialName,
      unitRow.id,
      unitName,
      planQty,
      priceWithoutVat,
      amount,
      factReceived
    ]);

    await client.query('COMMIT');

    return res.json({
      success: true,
      idlzk,
      amount,
      row: updated.rows[0]
    });
  } catch (e) {
    await client.query('ROLLBACK');
    console.error('LZK LIMIT UPDATE ERROR:', e);
    return res.status(500).json({ success: false, error: e.message });
  } finally {
    client.release();
  }
});

app.post("/lzk/requests", async (req, res) => {
  const client = await pool.connect();

  try {
    const body = req.body || {};
    const idlzk = lzkText(body.idlzk);
    const initiator = lzkText(body.initiator || body.login);
    const qty = lzkNum(body.qty ?? body.fact_qty);

    if (!idlzk) throw new Error("IDLZK не передан");
    if (!initiator) throw new Error("Инициатор не передан");
    if (qty === null) throw new Error("Кол-во не заполнено");

    await client.query("BEGIN");

    const limitResult = await client.query(`
      SELECT *
      FROM lzk.limits
      WHERE idlzk = $1
      LIMIT 1
    `, [idlzk]);

    if (!limitResult.rows.length) {
      throw new Error("IDLZK не найден в lzk.limits: " + idlzk);
    }

    const limit = limitResult.rows[0];
    const idzlzk = await nextLzkTextId(
      client,
      "lzk.requests",
      "idzlzk",
      "ZLZK"
    );

    await client.query(`
      INSERT INTO lzk.requests (
        idzlzk,
        idlzk,
        initiator,
        request_date,
        object_name,
        constructive_name,
        group_name,
        material_name,
        unit,
        fact_qty,
        initial_qty,
        pto_status,
        note,
        deadline,
        documents_url,
        created_at,
        updated_at
      )
      VALUES (
        $1,$2,$3,COALESCE($4,NOW()),$5,$6,$7,$8,$9,$10,$10,
        'На рассмотрении',$11,$12,$13,NOW(),NOW()
      )
    `, [
      idzlzk,
      idlzk,
      initiator,
      lzkDate(body.request_date),
      lzkText(body.object) || limit.object_name,
      lzkText(body.constructive) || limit.constructive_name,
      lzkText(body.group_name) || limit.group_name,
      lzkText(body.tmc_name) || limit.material_name,
      lzkText(body.unit) || limit.unit_name,
      qty,
      lzkText(body.note),
      lzkDate(body.deadline),
      lzkText(body.documents_url || body.pdf)
    ]);

    await client.query("COMMIT");

    res.json({
      success: true,
      id: idzlzk,
      idzlzk
    });
  } catch (e) {
    await client.query("ROLLBACK");
    res.status(500).json({ success: false, error: e.message });
  } finally {
    client.release();
  }
});

async function getLzkRequestRows(req, res, approvedOnly) {
  try {
    const idlzk = lzkText(req.query.idlzk);
    const login = lzkText(req.query.login).toLowerCase();
    const role = lzkText(req.query.role);
    const canSeeAll = lzkRoleCanSeeAll(role);

    const params = [idlzk];
    let accessSql = "";

    if (!canSeeAll && login) {
      params.push(login);
      accessSql = `AND lower(trim(r.initiator)) = $${params.length}`;
    }

    const statusSql = approvedOnly
      ? `lower(trim(COALESCE(r.pto_status, ''))) IN ('согласован', 'согласовано')`
      : `lower(trim(COALESCE(r.pto_status, ''))) NOT IN ('согласован', 'согласовано', 'отклонено')`;

    const q = await pool.query(`
      SELECT
        r.idzlzk AS id,
        r.idzlzk,
        r.idlzk,
        r.initiator,
        to_char(r.request_date, 'DD.MM.YYYY HH24:MI') AS request_date,
        to_char(r.request_date, 'YYYY-MM-DD\"T\"HH24:MI') AS request_date_input,
        r.object_name AS object,
        r.constructive_name AS constructive,
        r.group_name,
        r.material_name AS tmc_name,
        r.unit,
        COALESCE(l.plan_qty, 0) AS plan,
        COALESCE(r.fact_qty, 0) AS qty,
        r.note,
        to_char(r.deadline, 'YYYY-MM-DD') AS deadline,
        r.documents_url AS pdf,
        r.pto_status AS pto
      FROM lzk.requests r
      LEFT JOIN lzk.limits l
        ON l.idlzk = r.idlzk
      WHERE r.idlzk = $1
        AND ${statusSql}
        ${accessSql}
      ORDER BY r.request_date, r.idzlzk
    `, params);

    const total = q.rows.reduce(
      (sum, row) => sum + Number(row.qty || 0),
      0
    );

    res.json({
      success: true,
      rows: q.rows,
      total
    });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
}

app.get("/lzk/requests/pending", (req, res) => {
  return getLzkRequestRows(req, res, false);
});

app.get("/lzk/requests/approved", (req, res) => {
  return getLzkRequestRows(req, res, true);
});

// ============================================================================
// LZK: изменение количества после согласования первоначальной заявки.
// Редактор видит проект изменения, но fact_qty меняется только после решения.
// КАРЛЫГАШ (z_karlygash) вправе менять все заявки с немедленным утверждением.
// Не запрещаем отрицательный остаток лимита: показываем его согласующему.
// ============================================================================
const LZK_QTY_APPROVER = 'z_karlygash';
const lzkQtyNum = (v) => {
  const x=String(v??'').trim().replace(',','.');
  return /^\d{1,14}(?:\.\d{1,6})?$/.test(x) && Number.isFinite(Number(x)) ? Number(x) : null;
};
const lzkQtyError = (res,status,code) => res.status(status).json({success:false,error:code});
async function lzkQtySnapshot(db, idzlzk){
  const row=await db.query(`
    SELECT r.idzlzk,r.idlzk,r.initiator,r.fact_qty,r.initial_qty,r.pto_status,
      COALESCE(l.plan_qty,0) AS limit_qty,
      COALESCE(l.fact_received,0) AS approved_without_lzk,
      COALESCE((SELECT SUM(COALESCE(r2.fact_qty,0))
        FROM lzk.requests r2 WHERE r2.idlzk=r.idlzk
        AND lower(trim(COALESCE(r2.pto_status,''))) IN ('согласован','согласовано')),0) AS used_qty
    FROM lzk.requests r
    LEFT JOIN lzk.limits l ON l.idlzk=r.idlzk
    WHERE r.idzlzk=$1 FOR UPDATE OF r
  `,[idzlzk]);
  return row.rows[0]||null;
}
// Текущий остаток лимита по ЗЛЗК: защищённый источник для окна изменения количества.
app.get('/lzk/qty-changes/snapshot',async(req,res)=>{
  try {
    const actor=await getAuthenticatedFtUser(req);
    if(!actor)return lzkQtyError(res,401,'AUTH_REQUIRED');
    const id=String(req.query.idzlzk||'').trim().toUpperCase();
    if(!/^ZLZK\d+$/.test(id))return lzkQtyError(res,400,'INVALID_ID');
    const q=await pool.query(`
      SELECT r.idzlzk,r.initiator,r.fact_qty,r.initial_qty,r.pto_status,
             l.idlzk, l.plan_qty, l.fact_received,
             COALESCE((SELECT SUM(COALESCE(x.fact_qty,0))
               FROM lzk.requests x WHERE x.idlzk=r.idlzk
                 AND lower(trim(COALESCE(x.pto_status,''))) IN ('согласован','согласовано')),0) AS approved_qty
      FROM lzk.requests r
      LEFT JOIN lzk.limits l ON l.idlzk=r.idlzk
      WHERE r.idzlzk=$1 LIMIT 1
    `,[id]);
    const row=q.rows[0];
    if(!row)return lzkQtyError(res,404,'ZLZK_NOT_FOUND');
    const login=String(actor.login||'').trim().toLowerCase();
    if(login!==LZK_QTY_APPROVER&&login!==String(row.initiator||'').trim().toLowerCase())
      return lzkQtyError(res,403,'NO_RIGHTS');
    if(!row.idlzk||row.plan_qty==null||row.fact_received==null)
      return lzkQtyError(res,409,'LIMIT_DATA_MISSING');
    const remaining=Number(row.plan_qty)-Number(row.fact_received)-Number(row.approved_qty);
    res.json({success:true,idzlzk:id,initial_qty:row.initial_qty??row.fact_qty,
      current_qty:row.fact_qty,limit_remaining_before:remaining,
      plan_qty:row.plan_qty,approved_without_lzk:row.fact_received,approved_via_lzk:row.approved_qty});
  } catch(e) {console.error('LZK QTY SNAPSHOT',e);res.status(500).json({success:false,error:e.message});}
});
app.post('/lzk/qty-changes/submit',async(req,res)=>{
  const client=await pool.connect();
  try {
    const actor=await getAuthenticatedFtUser(req,client);
    if(!actor)return lzkQtyError(res,401,'AUTH_REQUIRED');
    const login=String(actor.login).trim().toLowerCase();
    const id=String(req.body?.idzlzk||'').trim().toUpperCase();
    const qty=lzkQtyNum(req.body?.qty);
    const reason=String(req.body?.reason||'').trim().slice(0,1000);
    if(!/^ZLZK\d+$/.test(id)||qty===null)return lzkQtyError(res,400,'INVALID_ID_OR_QTY');
    await client.query('BEGIN');
    const r=await lzkQtySnapshot(client,id);
    if(!r){await client.query('ROLLBACK');return lzkQtyError(res,404,'ZLZK_NOT_FOUND');}
    if(!['согласован','согласовано'].includes(String(r.pto_status||'').trim().toLowerCase())){
      await client.query('ROLLBACK');return lzkQtyError(res,409,'ZLZK_NOT_APPROVED');
    }
    if(login!==LZK_QTY_APPROVER&&login!==String(r.initiator||'').trim().toLowerCase()){
      await client.query('ROLLBACK');return lzkQtyError(res,403,'ONLY_INITIATOR_OR_KARLYGASH');
    }
    if(Math.abs(Number(r.fact_qty)-qty)<0.0000001){
      await client.query('ROLLBACK');return lzkQtyError(res,409,'QTY_NOT_CHANGED');
    }
    const pending=await client.query(`SELECT id FROM lzk.request_qty_changes WHERE idzlzk=$1 AND status='PENDING'`,[id]);
    if(pending.rowCount){await client.query('ROLLBACK');return lzkQtyError(res,409,'CHANGE_ALREADY_PENDING');}
    const auto=login===LZK_QTY_APPROVER;
    const saved=await client.query(`
      INSERT INTO lzk.request_qty_changes
        (idzlzk,idlzk,original_qty,previous_qty,proposed_qty,status,requested_by,
         decided_by,decided_at,reason)
      VALUES ($1,$2,$3,$4,$5,$6,$7,$8,CASE WHEN $9 THEN now() ELSE NULL END,$10)
      RETURNING *
    `,[id,r.idlzk,r.initial_qty??r.fact_qty,r.fact_qty,qty,auto?'APPROVED':'PENDING',
      login,auto?login:null,auto,reason]);
    if(auto)await client.query('UPDATE lzk.requests SET fact_qty=$2,updated_at=now() WHERE idzlzk=$1',[id,qty]);
    await client.query('COMMIT');
    res.json({success:true,change:saved.rows[0],
      limit_remaining_before:Number(r.limit_qty)-Number(r.approved_without_lzk)-Number(r.used_qty),
      limit_remaining_after_approval:Number(r.limit_qty)-Number(r.approved_without_lzk)-Number(r.used_qty)+Number(r.fact_qty)-qty});
  }catch(e){try{await client.query('ROLLBACK')}catch(_){}console.error('LZK QTY SUBMIT',e);res.status(500).json({success:false,error:e.code==='23505'?'CHANGE_ALREADY_PENDING':e.message})}
  finally{client.release()}
});
app.get('/lzk/qty-changes/pending',async(req,res)=>{
  try{
    const actor=await getAuthenticatedFtUser(req);
    if(!actor)return lzkQtyError(res,401,'AUTH_REQUIRED');
    if(String(actor.login).trim().toLowerCase()!==LZK_QTY_APPROVER)return lzkQtyError(res,403,'KARLYGASH_ONLY');
    const q=await pool.query(`
      SELECT c.*,r.object_name,r.material_name,r.unit,l.plan_qty AS limit_qty,
       COALESCE(l.fact_received,0) AS approved_without_lzk,
       COALESCE((SELECT SUM(COALESCE(x.fact_qty,0)) FROM lzk.requests x WHERE x.idlzk=c.idlzk AND lower(trim(COALESCE(x.pto_status,''))) IN ('согласован','согласовано')),0) AS used_qty,
       COALESCE(l.plan_qty,0)-COALESCE(l.fact_received,0)-COALESCE((SELECT SUM(COALESCE(x.fact_qty,0)) FROM lzk.requests x WHERE x.idlzk=c.idlzk AND lower(trim(COALESCE(x.pto_status,''))) IN ('согласован','согласовано')),0) AS current_remaining,
       COALESCE(l.plan_qty,0)-COALESCE(l.fact_received,0)-COALESCE((SELECT SUM(COALESCE(x.fact_qty,0)) FROM lzk.requests x WHERE x.idlzk=c.idlzk AND lower(trim(COALESCE(x.pto_status,''))) IN ('согласован','согласовано')),0)+c.previous_qty-c.proposed_qty AS proposed_remaining
      FROM lzk.request_qty_changes c JOIN lzk.requests r ON r.idzlzk=c.idzlzk
      LEFT JOIN lzk.limits l ON l.idlzk=c.idlzk
      WHERE c.status='PENDING' ORDER BY c.requested_at ASC,c.id ASC LIMIT 500
    `);
    res.json({success:true,rows:q.rows});
  }catch(e){console.error('LZK QTY PENDING',e);res.status(500).json({success:false,error:e.message})}
});
app.get('/lzk/qty-changes/history',async(req,res)=>{
  try{
    const actor=await getAuthenticatedFtUser(req);
    if(!actor)return lzkQtyError(res,401,'AUTH_REQUIRED');
    const id=String(req.query.idzlzk||'').trim().toUpperCase();
    if(!/^ZLZK\d+$/.test(id))return lzkQtyError(res,400,'INVALID_ID');
    const owner=await pool.query('SELECT initiator FROM lzk.requests WHERE idzlzk=$1',[id]);
    if(!owner.rowCount)return lzkQtyError(res,404,'ZLZK_NOT_FOUND');
    const login=String(actor.login).trim().toLowerCase();
    if(login!==LZK_QTY_APPROVER&&login!==String(owner.rows[0].initiator||'').trim().toLowerCase())return lzkQtyError(res,403,'NO_RIGHTS');
    const q=await pool.query('SELECT * FROM lzk.request_qty_changes WHERE idzlzk=$1 ORDER BY id DESC LIMIT 200',[id]);
    res.json({success:true,rows:q.rows});
  }catch(e){res.status(500).json({success:false,error:e.message})}
});
app.post('/lzk/qty-changes/decision',async(req,res)=>{
  const client=await pool.connect();
  try{
    const actor=await getAuthenticatedFtUser(req,client);
    if(!actor)return lzkQtyError(res,401,'AUTH_REQUIRED');
    const login=String(actor.login).trim().toLowerCase();
    if(login!==LZK_QTY_APPROVER)return lzkQtyError(res,403,'KARLYGASH_ONLY');
    const id=Number(req.body?.change_id),approve=req.body?.approve;
    if(!Number.isSafeInteger(id)||id<=0||typeof approve!=='boolean')return lzkQtyError(res,400,'INVALID_DECISION');
    await client.query('BEGIN');
    const change=(await client.query(`SELECT * FROM lzk.request_qty_changes WHERE id=$1 FOR UPDATE`,[id])).rows[0];
    if(!change||change.status!=='PENDING'){await client.query('ROLLBACK');return lzkQtyError(res,409,'NOT_PENDING');}
    const row=await lzkQtySnapshot(client,change.idzlzk);
    if(!row||Number(row.fact_qty)!==Number(change.previous_qty)){
      await client.query('ROLLBACK');return lzkQtyError(res,409,'QTY_CHANGED_SINCE_REQUEST');
    }
    if(approve){await client.query(`UPDATE lzk.requests SET fact_qty=$2,updated_at=now() WHERE idzlzk=$1`,[change.idzlzk,change.proposed_qty]);}
    const updated=await client.query(`UPDATE lzk.request_qty_changes SET status=$2,decided_by=$3,decided_at=now(),decision_note=$4 WHERE id=$1 RETURNING *`,[id,approve?'APPROVED':'REJECTED',login,String(req.body?.note||'').trim().slice(0,1000)]);
    await client.query('COMMIT');
    res.json({success:true,change:updated.rows[0],limit_remaining_after:Number(row.limit_qty)-Number(row.used_qty)+(approve?Number(row.fact_qty)-Number(change.proposed_qty):0)});
  }catch(e){try{await client.query('ROLLBACK')}catch(_){}console.error('LZK QTY DECISION',e);res.status(500).json({success:false,error:e.message})}
  finally{client.release()}
});

app.post("/lzk/requests/qty", async (req, res) => {
  const client = await pool.connect();

  try {
    const rows = Array.isArray(req.body?.rows) ? req.body.rows : [];
    if (!rows.length) throw new Error("Строки не переданы");

    await client.query("BEGIN");

    let updated = 0;

    for (const row of rows) {
      const id = lzkText(row.idzlzk || row.id);
      const qty = lzkNum(row.qty);

      if (!id || qty === null) continue;

      const q = await client.query(`
        UPDATE lzk.requests
        SET
          fact_qty = $2,
          updated_at = NOW()
        WHERE idzlzk = $1
          AND lower(trim(COALESCE(pto_status, ''))) NOT IN
              ('согласован', 'согласовано', 'отклонено')
      `, [id, qty]);

      updated += q.rowCount;
    }

    await client.query("COMMIT");
    res.json({ success: true, updated });
  } catch (e) {
    await client.query("ROLLBACK");
    res.status(500).json({ success: false, error: e.message });
  } finally {
    client.release();
  }
});

app.post("/lzk/requests/editor-update", async (req, res) => {
  const client = await pool.connect();

  try {
    const rows = Array.isArray(req.body?.rows) ? req.body.rows : [];
    await client.query("BEGIN");

    let updated = 0;

    for (const row of rows) {
      const id = lzkText(row.idzlzk || row.id);
      if (!id) continue;

      const q = await client.query(`
        UPDATE lzk.requests
        SET
          fact_qty = COALESCE($2, fact_qty),
          initiator = COALESCE(NULLIF($3, ''), initiator),
          request_date = COALESCE($4, request_date),
          object_name = COALESCE(NULLIF($5, ''), object_name),
          constructive_name = COALESCE(NULLIF($6, ''), constructive_name),
          group_name = COALESCE(NULLIF($7, ''), group_name),
          material_name = COALESCE(NULLIF($8, ''), material_name),
          unit = COALESCE(NULLIF($9, ''), unit),
          note = $10,
          deadline = $11,
          documents_url = $12,
          updated_at = NOW()
        WHERE idzlzk = $1
          AND lower(trim(COALESCE(pto_status, ''))) NOT IN
              ('согласован', 'согласовано', 'отклонено')
      `, [
        id,
        lzkNum(row.qty),
        lzkText(row.initiator),
        lzkDate(row.request_date),
        lzkText(row.object),
        lzkText(row.constructive),
        lzkText(row.group_name),
        lzkText(row.tmc_name),
        lzkText(row.unit),
        lzkText(row.note),
        lzkDate(row.deadline),
        lzkText(row.pdf)
      ]);

      updated += q.rowCount;
    }

    await client.query("COMMIT");
    res.json({ success: true, updated });
  } catch (e) {
    await client.query("ROLLBACK");
    res.status(500).json({ success: false, error: e.message });
  } finally {
    client.release();
  }
});

app.post("/lzk/requests/status", async (req, res) => {
  const ids = Array.isArray(req.body?.ids)
    ? req.body.ids.map(lzkText).filter(Boolean)
    : [];

  const status = lzkText(req.body?.status);

  if (!ids.length) {
    return res.status(400).json({
      success: false,
      error: "Не выбраны строки"
    });
  }

  if (!["Согласован", "Отклонено"].includes(status)) {
    return res.status(400).json({
      success: false,
      error: "Неверный статус"
    });
  }

  const client = await pool.connect();

  try {
    await client.query("BEGIN");

    const updated = await client.query(`
      UPDATE lzk.requests
      SET
        pto_status = $2,
        pto_date = NOW(),
        updated_at = NOW()
      WHERE idzlzk = ANY($1::text[])
      RETURNING idzlzk
    `, [ids, status]);

    if (status === "Согласован") {
      await client.query(`
        INSERT INTO lzk.supply (
          idzlzk,
          idplxk,
          component,
          recipe,
          payment_status,
          documents_status,
          created_at,
          updated_at
        )
        SELECT
          r.idzlzk,
          'PLXK' || nextval('lzk.plxk_seq')::text,
          c.material_name,
          c.coefficient::text,
          ''::text,
          ''::text,
          NOW(),
          NOW()
        FROM lzk.requests r
        JOIN lzk.components c
          ON lower(trim(c.object_name)) = lower(trim(r.object_name))
         AND lower(trim(c.recipe_name)) = lower(trim(r.material_name))
         AND (
           COALESCE(trim(to_jsonb(c)->>'group_name'), '') = ''
           OR lower(trim(to_jsonb(c)->>'group_name')) =
              lower(trim(r.group_name))
         )
        WHERE r.idzlzk = ANY($1::text[])
          AND NOT EXISTS (
            SELECT 1
            FROM lzk.supply s
            WHERE s.idzlzk = r.idzlzk
              AND lower(trim(COALESCE(s.component, ''))) =
                  lower(trim(COALESCE(c.material_name, '')))
              AND COALESCE(s.recipe, '') =
                  COALESCE(c.coefficient::text, '')
          )
      `, [ids]);
    }

    await client.query("COMMIT");

    res.json({
      success: true,
      updated: updated.rowCount
    });
  } catch (e) {
    try {
      await client.query("ROLLBACK");
    } catch (_) {}

    console.error("LZK STATUS ERROR:", e);

    res.status(500).json({
      success: false,
      error: e.message
    });
  } finally {
    client.release();
  }
});

app.get("/lzk/supply", async (req, res) => {
  try {
    const q = await pool.query(`
      WITH approved AS (
        SELECT
          r.idzlzk,
          r.idlzk,
          r.initiator,
          r.request_date,
          r.object_name,
          r.constructive_name,
          r.group_name,
          r.material_name,
          r.unit,
          r.fact_qty,
          r.note,
          r.deadline,
          r.documents_url,
          r.pto_status,
          r.pto_date,
          COALESCE(lim.price_without_vat, 0)::numeric AS limit_unit_price,
          CASE WHEN lim.idlzk IS NULL THEN NULL ELSE
            LEAST(
              GREATEST(COALESCE(r.fact_qty, 0), 0),
              GREATEST(
                COALESCE(lim.plan_qty, 0) - GREATEST(COALESCE(lim.fact_received, 0), 0) -
                COALESCE(SUM(GREATEST(COALESCE(r.fact_qty, 0), 0)) OVER (
                  PARTITION BY r.idlzk
                  ORDER BY r.request_date ASC NULLS FIRST,
                    NULLIF(regexp_replace(r.idzlzk, '\\D', '', 'g'), '')::bigint ASC NULLS FIRST,
                    r.idzlzk ASC
                  ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
                ), 0),
                0
              )
            )
          END AS within_limit_qty
        FROM lzk.requests r
        LEFT JOIN lzk.limits lim ON lim.idlzk = r.idlzk
        WHERE lower(trim(COALESCE(r.pto_status, '')))
              IN ('согласован', 'согласовано')
      ),

      base_rows AS (
        SELECT
          a.idzlzk AS id,
          a.idzlzk,
          a.idlzk,
          ''::text AS idplxk,
          'base'::text AS row_type,
          a.initiator,
          a.fact_qty AS request_qty,
          a.within_limit_qty,
          to_char(a.request_date, 'DD.MM.YYYY HH24:MI') AS request_date,
          a.object_name AS object,
          a.constructive_name AS constructive,
          a.group_name,
          a.material_name AS tmc_name,
          a.unit,
          COALESCE(a.fact_qty, 0) AS qty,
          concat_ws(E'\n', NULLIF(a.note,''),
            (SELECT string_agg(to_char(h.created_at AT TIME ZONE 'Asia/Almaty','DD.MM.YYYY, HH24:MI:SS') || ' · ' || h.author_login || ' · ' || h.note, E'\n' ORDER BY h.id)
             FROM lzk.request_note_history h WHERE h.idzlzk=a.idzlzk)) AS note,
          to_char(a.deadline, 'YYYY-MM-DD') AS deadline,
          a.documents_url AS pdf,
          a.pto_status AS pto,
          a.pto_date AS approved_at,
          ''::text AS component,
          ''::text AS recipe,
          s.attention,
          s.responsible,
          s.payment_status AS payment,
          s.documents_status AS documents,
          s.receive_status AS receive_tmc,
          COALESCE(s.received_qty, 0) AS done,
          s.comparison_protocol,
          s.supplier_name,
          s.contract_details,
          a.limit_unit_price AS limit_unit_price,
          s.unit_price AS supply_unit_price,
          s.total_cost,
          s.delivery_cost,
          s.payment_invoice,
          s.delivery_terms,
          s.payment_terms,
          s.destination_warehouse_mol,
          s.onec_receipt_status,
          s.purchase_status_note,
          s.documents_esf,
          s.trust_qty,
          s.trust_from AS trust_who,
          s.trust_invoice,
          s.trusted_person,
          EXISTS (
            SELECT 1
            FROM lzk.supply sx
            WHERE sx.idzlzk = a.idzlzk
              AND COALESCE(trim(sx.idplxk), '') <> ''
          ) AS is_component_source
        FROM approved a
        LEFT JOIN lzk.supply s
          ON s.idzlzk = a.idzlzk
         AND COALESCE(trim(s.idplxk), '') = ''

        -- Если у заявки есть компоненты, исходная заявка после ПТО
        -- не должна попадать в панель снабженца.
        -- Она появится там только после заказа конкретного компонента.
        WHERE NOT EXISTS (
          SELECT 1
          FROM lzk.supply component_source
          WHERE component_source.idzlzk = a.idzlzk
            AND COALESCE(trim(component_source.idplxk), '') <> ''
        )
      ),

      component_rows AS (
        SELECT
          a.idzlzk || ':' || s.idplxk AS id,
          a.idzlzk,
          a.idlzk,
          s.idplxk,
          'component'::text AS row_type,
          a.initiator,
          a.fact_qty AS request_qty,
          a.within_limit_qty,
          to_char(a.request_date, 'DD.MM.YYYY HH24:MI') AS request_date,
          a.object_name AS object,
          a.constructive_name AS constructive,
          a.material_name AS group_name,
          s.component AS tmc_name,
          a.unit,
          COALESCE(s.ordered_qty, 0) AS qty,
          concat_ws(E'\n', NULLIF(a.note,''),
            (SELECT string_agg(to_char(h.created_at AT TIME ZONE 'Asia/Almaty','DD.MM.YYYY, HH24:MI:SS') || ' · ' || h.author_login || ' · ' || h.note, E'\n' ORDER BY h.id)
             FROM lzk.request_note_history h WHERE h.idzlzk=a.idzlzk)) AS note,
          to_char(a.deadline, 'YYYY-MM-DD') AS deadline,
          a.documents_url AS pdf,
          a.pto_status AS pto,
          a.pto_date AS approved_at,
          s.component,
          s.recipe,
          s.attention,
          s.responsible,
          s.payment_status AS payment,
          s.documents_status AS documents,
          s.receive_status AS receive_tmc,
          COALESCE(s.received_qty, 0) AS done,
          s.comparison_protocol,
          s.supplier_name,
          s.contract_details,
          a.limit_unit_price AS limit_unit_price,
          s.unit_price AS supply_unit_price,
          s.total_cost,
          s.delivery_cost,
          s.payment_invoice,
          s.delivery_terms,
          s.payment_terms,
          s.destination_warehouse_mol,
          s.onec_receipt_status,
          s.purchase_status_note,
          s.documents_esf,
          s.trust_qty,
          s.trust_from AS trust_who,
          s.trust_invoice,
          s.trusted_person,
          true AS is_component_source
        FROM approved a
        JOIN lzk.supply s
          ON s.idzlzk = a.idzlzk
         AND COALESCE(trim(s.idplxk), '') <> ''
         AND COALESCE(s.ordered_qty, 0) > 0
      )

      SELECT *
      FROM (
        SELECT * FROM base_rows
        UNION ALL
        SELECT * FROM component_rows
      ) all_rows
      ORDER BY
        all_rows.approved_at ASC NULLS FIRST,
        NULLIF(regexp_replace(all_rows.idzlzk, '\\D', '', 'g'), '')::bigint ASC,
        CASE WHEN all_rows.row_type = 'base' THEN 0 ELSE 1 END,
        NULLIF(regexp_replace(all_rows.idplxk, '\\D', '', 'g'), '')::bigint ASC NULLS FIRST
    `);

    res.json({
      success: true,
      role: lzkText(req.query.role),
      rows: q.rows
    });
  } catch (e) {
    console.error("LZK SUPPLY ERROR:", e);

    res.status(500).json({
      success: false,
      error: e.message
    });
  }
});

app.post("/lzk/supply/save", async (req, res) => {
  const client = await pool.connect();

  try {
    const body = req.body || {};

    const idzlzk = lzkText(body.idzlzk || body.id);
    const idplxk = lzkText(body.idplxk);
    const receivedQty = lzkNum(body.received_qty ?? body.done ?? 0);

    if (!idzlzk) {
      return res.status(400).json({
        success: false,
        error: "IDZLZK не передан"
      });
    }

    if (receivedQty === null || receivedQty < 0) {
      return res.status(400).json({
        success: false,
        error: "Фактически принято(на склад) должно быть числом не меньше 0"
      });
    }

    const hasDeliveryCost = Object.prototype.hasOwnProperty.call(body, "delivery_cost");
    const deliveryCost = body.delivery_cost == null || String(body.delivery_cost).trim() === "" ? null : lzkNum(body.delivery_cost);
    if (hasDeliveryCost && body.delivery_cost != null && String(body.delivery_cost).trim() !== "" &&
        (deliveryCost === null || !Number.isFinite(deliveryCost) || deliveryCost < 0)) {
      return res.status(400).json({success:false, error:"Стоимость доставки должна быть числом не меньше 0"});
    }
    await client.query("BEGIN");

    const q = await client.query(`
      INSERT INTO lzk.supply (
        idzlzk,
        idplxk,
        attention,
        responsible,
        payment_status,
        documents_status,
        receive_status,
        received_qty,
        trust_qty,
        trust_from,
        trust_invoice,
        trusted_person,
        comparison_protocol,
        supplier_name,
        contract_details,
        unit_price,
        payment_invoice,
        delivery_terms,
        payment_terms,
        destination_warehouse_mol,
        onec_receipt_status,
        purchase_status_note,
        documents_esf,
        delivery_cost,
        created_at,
        updated_at
      )
      VALUES (
        $1,
        COALESCE($2, ''),
        $3,
        $4,
        $5,
        $6,
        $7,
        $8,
        $9,
        $10,
        $11,
        $12,
        $13,
        $14,
        $15,
        $16,
        $17,
        $18,
        $19,
        $20,
        $21,
        $22,
        $23,
        $24,
        NOW(),
        NOW()
      )
      ON CONFLICT (idzlzk, idplxk)
      DO UPDATE SET
        attention = EXCLUDED.attention,
        responsible = EXCLUDED.responsible,
        payment_status = EXCLUDED.payment_status,
        documents_status = EXCLUDED.documents_status,
        receive_status = EXCLUDED.receive_status,
        received_qty = lzk.supply.received_qty,
        trust_qty = EXCLUDED.trust_qty,
        trust_from = EXCLUDED.trust_from,
        trust_invoice = EXCLUDED.trust_invoice,
        trusted_person = EXCLUDED.trusted_person,
        comparison_protocol = EXCLUDED.comparison_protocol,
        supplier_name = EXCLUDED.supplier_name,
        contract_details = EXCLUDED.contract_details,
        unit_price = EXCLUDED.unit_price,
        payment_invoice = EXCLUDED.payment_invoice,
        delivery_terms = EXCLUDED.delivery_terms,
        payment_terms = EXCLUDED.payment_terms,
        destination_warehouse_mol = EXCLUDED.destination_warehouse_mol,
        onec_receipt_status = EXCLUDED.onec_receipt_status,
        purchase_status_note = EXCLUDED.purchase_status_note,
        documents_esf = EXCLUDED.documents_esf,
        delivery_cost = CASE WHEN $25::boolean THEN EXCLUDED.delivery_cost ELSE lzk.supply.delivery_cost END,

        updated_at = NOW()
      RETURNING *
    `, [
      idzlzk,
      idplxk || "",
      body.attention || null,
      body.responsible || null,
      body.payment || null,
      body.documents || null,
      body.receive_tmc || null,
      0,
      body.trust_qty || null,
      body.trust_who || null,
      body.trust_invoice || null,
      body.trusted_person || null,
      (body.comparison_protocol ?? null),
      (body.supplier_name ?? null),
      (body.contract_details ?? null),
      (lzkNum(body.unit_price) ?? null),
      (body.payment_invoice ?? null),
      (body.delivery_terms ?? null),
      (body.payment_terms ?? null),
      (body.destination_warehouse_mol ?? null),
      (body.onec_receipt_status ?? null),
      (body.purchase_status_note ?? null),
      (body.documents_esf ?? null),
      deliveryCost,
      hasDeliveryCost
    ]);
    // ВАЖНО: lzk.limits.fact_received теперь используется как "Одобрено без ЛЗК".
    // Панель снабженца больше не должна перезаписывать это ручное поле.

    await client.query("COMMIT");

    res.json({
      success: true,
      row: q.rows[0],
      received_qty: q.rows[0].received_qty
    });

  } catch (e) {
    await client.query("ROLLBACK");
    console.error("LZK SUPPLY SAVE ERROR:", e);

    res.status(500).json({
      success: false,
      error: e.message
    });
  } finally {
    client.release();
  }
});

app.get("/lzk/trust-requests", async (req, res) => {
  try {
    const q = await pool.query(`
      SELECT
        iddlzk,
        idzlzk,
        initiator,
        object_name AS object,
        to_char(request_date, 'DD.MM.YYYY HH24:MI') AS request_date,
        constructive_name AS constructive,
        group_name,
        material_name AS tmc_name,
        unit,
        approved_qty AS qty,
        applicant,
        trusted_person AS mol,
        supplier_name AS supplier_tmc,
        receive_qty AS qty_receive,
        invoice_pdf_url AS invoice_pdf,
        to_char(submitted_at, 'DD.MM.YYYY HH24:MI') AS trust_request_datetime,
        prepared_number,
        to_char(prepared_date, 'DD.MM.YYYY HH24:MI') AS prepared_date,
        deadline_days,
        CASE WHEN received_status THEN 'Да' ELSE '' END AS received_status,
        received_by AS received_name,
        to_char(received_at, 'DD.MM.YYYY HH24:MI') AS received_date,
        to_char(deadline_close_date, 'YYYY-MM-DD') AS deadline_close_date,
        overdue_days,
        closed_qty AS qty_closed,
        CASE WHEN closed_status THEN 'Да' ELSE '' END AS closed_status,
        to_char(closed_at, 'DD.MM.YYYY HH24:MI') AS closed_date
      FROM lzk.trust_requests
      ORDER BY submitted_at DESC NULLS LAST, iddlzk, idzlzk
    `);

    res.json({ success: true, rows: q.rows });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

app.post("/lzk/trust-requests/create", async (req, res) => {
  const client = await pool.connect();

  try {
    const body = req.body || {};
    const items = Array.isArray(body.items) ? body.items : [];

    if (!items.length) throw new Error("Строки заявки не переданы");

    await client.query("BEGIN");

    const iddlzk = await nextLzkTextId(
      client,
      "lzk.trust_requests",
      "iddlzk",
      "DLZK"
    );

    for (const item of items) {
      const idzlzk = lzkText(item.idzlzk || item.id);
      if (!idzlzk) throw new Error("IDZLZK не передан");

      await client.query(`
        INSERT INTO lzk.trust_requests (
          iddlzk,
          idzlzk,
          initiator,
          object_name,
          request_date,
          constructive_name,
          group_name,
          material_name,
          unit,
          approved_qty,
          applicant,
          trusted_person,
          supplier_name,
          receive_qty,
          invoice_pdf_url,
          submitted_at,
          created_at,
          updated_at
        )
        VALUES (
          $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,
          COALESCE($16,NOW()),NOW(),NOW()
        )
      `, [
        iddlzk,
        idzlzk,
        lzkText(item.initiator),
        lzkText(item.object),
        lzkDate(item.request_date),
        lzkText(item.constructive),
        lzkText(item.group_name),
        lzkText(item.tmc_name),
        lzkText(item.unit),
        lzkNum(item.qty),
        lzkText(body.applicant || body.login),
        lzkText(item.mol),
        lzkText(item.supplier_tmc),
        lzkNum(item.qty_receive),
        lzkText(item.invoice_pdf || body.invoice_pdf),
        lzkDate(body.trust_request_datetime)
      ]);
    }

    await client.query("COMMIT");
    res.json({ success: true, iddlzk, created: items.length });
  } catch (e) {
    await client.query("ROLLBACK");
    res.status(500).json({ success: false, error: e.message });
  } finally {
    client.release();
  }
});

app.post("/lzk/trust-requests/manual", async (req, res) => {
  const client = await pool.connect();

  try {
    const body = req.body || {};
    const firstItem =
      Array.isArray(body.items) && body.items.length
        ? body.items[0]
        : body;

    await client.query("BEGIN");

    const iddlzk = await nextLzkTextId(
      client,
      "lzk.trust_requests",
      "iddlzk",
      "DLZK"
    );

    await client.query(`
      INSERT INTO lzk.trust_requests (
        iddlzk,
        idzlzk,
        initiator,
        object_name,
        request_date,
        constructive_name,
        group_name,
        material_name,
        unit,
        approved_qty,
        applicant,
        trusted_person,
        supplier_name,
        receive_qty,
        invoice_pdf_url,
        submitted_at,
        created_at,
        updated_at
      )
      VALUES (
        $1,NULL,$2,$3,NULL,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,
        COALESCE($14,NOW()),NOW(),NOW()
      )
    `, [
      iddlzk,
      lzkText(firstItem.initiator || body.initiator),
      lzkText(firstItem.object || body.object),
      lzkText(firstItem.constructive || body.constructive),
      lzkText(firstItem.group_name || body.group_name),
      lzkText(firstItem.tmc_name || body.tmc_name),
      lzkText(firstItem.unit || body.unit),
      lzkNum(firstItem.qty ?? body.qty),
      lzkText(body.applicant || body.login),
      lzkText(firstItem.mol || body.mol),
      lzkText(firstItem.supplier_tmc || body.supplier_tmc),
      lzkNum(firstItem.qty_receive ?? body.qty_receive),
      lzkText(firstItem.invoice_pdf || body.invoice_pdf),
      lzkDate(body.trust_request_datetime)
    ]);

    await client.query("COMMIT");
    res.json({ success: true, iddlzk, created: 1 });
  } catch (e) {
    await client.query("ROLLBACK");
    res.status(500).json({ success: false, error: e.message });
  } finally {
    client.release();
  }
});

app.post("/lzk/trust-requests/update", async (req, res) => {
  try {
    const body = req.body || {};
    const iddlzk = lzkText(body.iddlzk);

    if (!iddlzk) throw new Error("IDDlzk не передан");

    const q = await pool.query(`
      UPDATE lzk.trust_requests
      SET
        prepared_number = $2,
        prepared_date = $3,
        deadline_days = $4,
        received_status = $5,
        received_by = $6,
        received_at = $7,
        deadline_close_date = $8,
        overdue_days = $9,
        closed_qty = $10,
        closed_status = $11,
        closed_at = $12,
        updated_at = NOW()
      WHERE iddlzk = $1
    `, [
      iddlzk,
      lzkText(body.prepared_number) || null,
      lzkDate(body.prepared_date),
      lzkNum(body.deadline_days),
      lzkYes(body.received_status),
      lzkText(body.received_name) || null,
      lzkDate(body.received_date),
      lzkDate(body.deadline_close_date),
      lzkNum(body.overdue_days),
      lzkNum(body.qty_closed),
      lzkYes(body.closed_status),
      lzkDate(body.closed_date)
    ]);

    res.json({ success: true, updated: q.rowCount });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

app.get("/lzk/trusted-persons", async (req, res) => {
  try {
    const q = await pool.query(`
      SELECT DISTINCT trusted_person AS value
      FROM lzk.trust_requests
      WHERE COALESCE(trim(trusted_person), '') <> ''
      ORDER BY trusted_person
    `);

    res.json({
      success: true,
      rows: q.rows.map(r => r.value)
    });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

app.get("/lzk/suppliers", async (req, res) => {
  try {
    const q = await pool.query(`
      SELECT DISTINCT supplier_name AS value
      FROM lzk.trust_requests
      WHERE COALESCE(trim(supplier_name), '') <> ''
      ORDER BY supplier_name
    `);

    res.json({
      success: true,
      rows: q.rows.map(r => r.value)
    });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

app.get("/lzk/trusted-persons", async (req, res) => {
  try {
    const q = await pool.query(`
      SELECT trusted_person_name
      FROM lzk.spr_trusted_person
      WHERE COALESCE(trim(trusted_person_name), '') <> ''
      ORDER BY trusted_person_name
    `);

    res.json({
      success: true,
      rows: q.rows
    });
  } catch (e) {
    console.error("LZK TRUSTED PERSONS ERROR:", e);

    res.status(500).json({
      success: false,
      error: e.message
    });
  }
});



// =====================================================
// ЛЗК: компоненты в разделе «Лимиты»
// =====================================================
app.get("/lzk/components", async (req, res) => {
  try {
    const login = lzkText(req.query.login).toLowerCase();
    const role = lzkText(req.query.role).toLowerCase();
    const showAll = ["pto", "пто", "editor", "редактор", "admin", "админ", "администратор"].includes(role);
    const q = await pool.query(`
      SELECT
        r.idzlzk,
        s.idplxk,
        r.initiator,
        r.object_name AS object,
        r.material_name AS source_tmc,
        r.material_name AS group_name,
        s.component AS tmc_name,
        r.unit,
        COALESCE(r.fact_qty, 0) * COALESCE(NULLIF(replace(s.recipe, ',', '.'), '')::numeric, 0) AS plan_qty,
        COALESCE(s.ordered_qty, 0) AS ordered_qty,
        GREATEST(
          COALESCE(r.fact_qty, 0) * COALESCE(NULLIF(replace(s.recipe, ',', '.'), '')::numeric, 0)
          - COALESCE(s.ordered_qty, 0),
          0
        ) AS remaining_qty
      FROM lzk.requests r
      JOIN lzk.supply s
        ON s.idzlzk = r.idzlzk
       AND COALESCE(trim(s.idplxk), '') <> ''
      WHERE lower(trim(COALESCE(r.pto_status, ''))) IN ('согласован', 'согласовано')
        AND ($1::boolean OR lower(trim(COALESCE(r.initiator, ''))) = $2)
      ORDER BY
        NULLIF(regexp_replace(r.idzlzk, '\\D', '', 'g'), '')::bigint DESC,
        NULLIF(regexp_replace(s.idplxk, '\\D', '', 'g'), '')::bigint
    `, [showAll, login]);
    res.json({ success: true, rows: q.rows });
  } catch (e) {
    console.error("LZK COMPONENTS ERROR:", e);
    res.status(500).json({ success: false, error: e.message });
  }
});

app.post("/lzk/components/order", async (req, res) => {
  const body = req.body || {};
  const items = Array.isArray(body.items) ? body.items : [];
  if (!items.length) return res.status(400).json({ success:false, error:"Не выбраны компоненты" });
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    for (const item of items) {
      const idzlzk = lzkText(item.idzlzk);
      const idplxk = lzkText(item.idplxk);
      const qty = Number(String(item.qty || 0).replace(',', '.'));
      if (!idzlzk || !idplxk || !Number.isFinite(qty) || qty <= 0) throw new Error("Неверное количество компонента");
      const check = await client.query(`
        SELECT
          COALESCE(r.fact_qty,0) * COALESCE(NULLIF(replace(s.recipe, ',', '.'), '')::numeric,0) AS plan_qty,
          COALESCE(s.ordered_qty,0) AS ordered_qty
        FROM lzk.requests r JOIN lzk.supply s ON s.idzlzk=r.idzlzk
        WHERE r.idzlzk=$1 AND s.idplxk=$2
        FOR UPDATE OF s
      `,[idzlzk,idplxk]);
      if (!check.rowCount) throw new Error(`Компонент ${idplxk} не найден`);
      // Превышение количества компонента относительно плана разрешено.
      // Заказ сохраняется, остаток может быть отрицательным.
      await client.query(`UPDATE lzk.supply SET ordered_qty=COALESCE(ordered_qty,0)+$3, updated_at=NOW() WHERE idzlzk=$1 AND idplxk=$2`,[idzlzk,idplxk,qty]);
    }
    await client.query("COMMIT");
    res.json({success:true,updated:items.length});
  } catch(e) {
    try{await client.query("ROLLBACK");}catch(_){}
    console.error("LZK COMPONENT ORDER ERROR:",e);
    res.status(500).json({success:false,error:e.message});
  } finally { client.release(); }
});



// =====================================================
// ALATAU CITY BANK BUSINESS API: САЛЬДО СЧЕТОВ
// ENV: ALATAU_CLIENT_ID, ALATAU_CLIENT_SECRET
// =====================================================
const ALATAU_API_URL = String(
  process.env.ALATAU_API_URL || "https://business.alataucitybank.kz/jbapi"
).replace(/\/$/, "");

let alatauTokenCache = {
  accessToken: "",
  companyId: "",
  expiresAt: 0
};

function bankDate_(value) {
  const text = String(value || "").trim();
  return /^\d{4}-\d{2}-\d{2}$/.test(text) ? text : "";
}

function bankAmount_(money) {
  const raw = money && typeof money === "object" ? money.amount : money;
  if (raw === null || raw === undefined || raw === "") return null;
  const n = Number(String(raw).replace(/\s/g, "").replace(",", "."));
  return Number.isFinite(n) ? n : null;
}

function bankCurrency_(money) {
  return String(money?.currency || "").trim() || null;
}

async function bankJsonRequest_(url, options = {}) {
  const response = await fetch(url, options);
  const text = await response.text();
  let json = {};

  try {
    json = text ? JSON.parse(text) : {};
  } catch (_) {
    throw new Error(`Банк вернул не JSON. HTTP ${response.status}: ${text.slice(0, 300)}`);
  }

  if (!response.ok) {
    const message =
      json?.error?.description ||
      json?.error?.message ||
      json?.message ||
      `HTTP ${response.status}`;
    const error = new Error(message);
    error.status = response.status;
    error.bankResponse = json;
    throw error;
  }

  return json;
}

async function getAlatauToken_() {
  const now = Date.now();
  if (
    alatauTokenCache.accessToken &&
    alatauTokenCache.companyId &&
    now < alatauTokenCache.expiresAt - 60000
  ) {
    return alatauTokenCache;
  }

  const clientId = String(process.env.ALATAU_CLIENT_ID || "").trim();
  const clientSecret = String(process.env.ALATAU_CLIENT_SECRET || "").trim();

  if (!clientId || !clientSecret) {
    const error = new Error("На Render не заполнены ALATAU_CLIENT_ID и ALATAU_CLIENT_SECRET");
    error.status = 503;
    throw error;
  }

  const json = await bankJsonRequest_(`${ALATAU_API_URL}/v1/oauth/token`, {
    method: "POST",
    headers: {
      Accept: "application/json",
      "Content-Type": "application/json"
    },
    body: JSON.stringify({ clientId, clientSecret })
  });

  if (!json.accessToken || !json.companyId) {
    throw new Error("Банк не вернул accessToken или companyId");
  }

  alatauTokenCache = {
    accessToken: String(json.accessToken),
    companyId: String(json.companyId),
    expiresAt: now + Number(json.expiresIn || 3600) * 1000
  };

  return alatauTokenCache;
}

async function alatauGet_(pathName, query = {}) {
  let auth = await getAlatauToken_();
  const url = new URL(`${ALATAU_API_URL}${pathName}`);
  Object.entries(query).forEach(([key, value]) => {
    if (value !== undefined && value !== null && value !== "") {
      url.searchParams.set(key, String(value));
    }
  });

  try {
    return await bankJsonRequest_(url.toString(), {
      headers: {
        Accept: "application/json",
        Authorization: `Bearer ${auth.accessToken}`
      }
    });
  } catch (error) {
    if (error.status !== 401) throw error;

    alatauTokenCache = { accessToken: "", companyId: "", expiresAt: 0 };
    auth = await getAlatauToken_();

    return bankJsonRequest_(url.toString(), {
      headers: {
        Accept: "application/json",
        Authorization: `Bearer ${auth.accessToken}`
      }
    });
  }
}

function normalizeBankAccounts_(payload) {
  if (Array.isArray(payload)) return payload;
  if (Array.isArray(payload?.accounts)) return payload.accounts;
  if (payload?.iban) return [payload];
  return [];
}

async function saveBankSaldo_(auth, account, saldo) {
  const q = await pool.query(`
    INSERT INTO public.account_saldo (
      company_id, iban, account_type, account_status,
      date_from, date_to, statement_date,
      balance_in, balance_in_currency,
      balance_out, balance_out_currency,
      balance_in_lcy, balance_in_lcy_currency,
      balance_out_lcy, balance_out_lcy_currency,
      received_at, raw_json
    ) VALUES (
      $1,$2,$3,$4,$5,$6,$7,
      $8,$9,$10,$11,$12,$13,$14,$15,
      now(),$16::jsonb
    )
    ON CONFLICT (company_id, iban, date_from, date_to)
    DO UPDATE SET
      account_type = EXCLUDED.account_type,
      account_status = EXCLUDED.account_status,
      statement_date = EXCLUDED.statement_date,
      balance_in = EXCLUDED.balance_in,
      balance_in_currency = EXCLUDED.balance_in_currency,
      balance_out = EXCLUDED.balance_out,
      balance_out_currency = EXCLUDED.balance_out_currency,
      balance_in_lcy = EXCLUDED.balance_in_lcy,
      balance_in_lcy_currency = EXCLUDED.balance_in_lcy_currency,
      balance_out_lcy = EXCLUDED.balance_out_lcy,
      balance_out_lcy_currency = EXCLUDED.balance_out_lcy_currency,
      received_at = now(),
      raw_json = EXCLUDED.raw_json
    RETURNING *
  `, [
    auth.companyId,
    String(saldo.iban || account.iban || "").trim(),
    String(account.accountType || "").trim() || null,
    String(account.status || "").trim() || null,
    saldo.dateFrom,
    saldo.dateTo,
    saldo.statementDate || null,
    bankAmount_(saldo.balanceIn),
    bankCurrency_(saldo.balanceIn),
    bankAmount_(saldo.balanceOut),
    bankCurrency_(saldo.balanceOut),
    bankAmount_(saldo.balanceInLCY),
    bankCurrency_(saldo.balanceInLCY),
    bankAmount_(saldo.balanceOutLCY),
    bankCurrency_(saldo.balanceOutLCY),
    JSON.stringify(saldo)
  ]);

  return q.rows[0];
}

app.get("/bank/saldo", async (req, res) => {
  try {
    const dateFrom = bankDate_(req.query.dateFrom);
    const dateTo = bankDate_(req.query.dateTo);

    let q;

    // Если даты переданы — показываем именно этот период
    if (dateFrom && dateTo) {
      q = await pool.query(`
        SELECT
          id, company_id, iban, account_type, account_status,
          date_from, date_to, statement_date,
          balance_in, balance_in_currency,
          balance_out, balance_out_currency,
          balance_in_lcy, balance_in_lcy_currency,
          balance_out_lcy, balance_out_lcy_currency,
          received_at
        FROM public.account_saldo
        WHERE date_from = $1::date
          AND date_to = $2::date
        ORDER BY iban
      `, [dateFrom, dateTo]);

      return res.json({
        success: true,
        dateFrom,
        dateTo,
        rows: q.rows
      });
    }

    // Если даты не переданы — показываем последний сохраненный запрос
    q = await pool.query(`
      WITH last_period AS (
        SELECT date_from, date_to
        FROM public.account_saldo
        ORDER BY received_at DESC
        LIMIT 1
      )
      SELECT
        s.id, s.company_id, s.iban, s.account_type, s.account_status,
        s.date_from, s.date_to, s.statement_date,
        s.balance_in, s.balance_in_currency,
        s.balance_out, s.balance_out_currency,
        s.balance_in_lcy, s.balance_in_lcy_currency,
        s.balance_out_lcy, s.balance_out_lcy_currency,
        s.received_at
      FROM public.account_saldo s
      JOIN last_period lp
        ON lp.date_from = s.date_from
       AND lp.date_to = s.date_to
      ORDER BY s.iban
    `);

    res.json({
      success: true,
      dateFrom: q.rows[0]?.date_from || null,
      dateTo: q.rows[0]?.date_to || null,
      rows: q.rows
    });
  } catch (error) {
    console.error("BANK SALDO LIST ERROR:", error);
    res.status(500).json({ success: false, error: error.message });
  }
});

// =====================================================
// ALATAU CITY BANK: дневной лимит синхронизации
// 50 нажатий «Получить из банка» в сутки по времени Алматы
// =====================================================
const BANK_SALDO_DAILY_LIMIT = 50;

async function ensureBankSaldoDailyLimitTable_() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS public.bank_saldo_daily_limit (
      limit_date date PRIMARY KEY,
      used_count integer NOT NULL DEFAULT 0,
      updated_at timestamptz NOT NULL DEFAULT now(),
      CHECK (used_count >= 0)
    )
  `);
}

async function getBankSaldoDailyLimitStatus_() {
  await ensureBankSaldoDailyLimitTable_();

  const q = await pool.query(`
    SELECT COALESCE(
      (
        SELECT used_count
        FROM public.bank_saldo_daily_limit
        WHERE limit_date = (now() AT TIME ZONE 'Asia/Almaty')::date
      ),
      0
    )::integer AS used
  `);

  const used = Number(q.rows[0]?.used || 0);

  return {
    success: true,
    date: null,
    used,
    limit: BANK_SALDO_DAILY_LIMIT,
    remaining: Math.max(0, BANK_SALDO_DAILY_LIMIT - used),
    reached: used >= BANK_SALDO_DAILY_LIMIT
  };
}

async function takeBankSaldoDailyLimit_() {
  await ensureBankSaldoDailyLimitTable_();

  const q = await pool.query(`
    INSERT INTO public.bank_saldo_daily_limit
      (limit_date, used_count, updated_at)
    VALUES (
      (now() AT TIME ZONE 'Asia/Almaty')::date,
      1,
      now()
    )
    ON CONFLICT (limit_date)
    DO UPDATE SET
      used_count = public.bank_saldo_daily_limit.used_count + 1,
      updated_at = now()
    WHERE public.bank_saldo_daily_limit.used_count < $1
    RETURNING limit_date, used_count
  `, [BANK_SALDO_DAILY_LIMIT]);

  if (!q.rowCount) {
    return {
      allowed: false,
      ...(await getBankSaldoDailyLimitStatus_())
    };
  }

  const used = Number(q.rows[0].used_count || 0);

  return {
    allowed: true,
    success: true,
    date: q.rows[0].limit_date,
    used,
    limit: BANK_SALDO_DAILY_LIMIT,
    remaining: Math.max(0, BANK_SALDO_DAILY_LIMIT - used),
    reached: used >= BANK_SALDO_DAILY_LIMIT
  };
}

app.get("/bank/saldo/limit", async (req, res) => {
  try {
    const status = await getBankSaldoDailyLimitStatus_();
    res.json(status);
  } catch (error) {
    console.error("BANK SALDO LIMIT ERROR:", error);
    res.status(500).json({
      success: false,
      error: error.message
    });
  }
});

app.post("/bank/saldo/sync", async (req, res) => {
  try {
    const dateFrom = bankDate_(req.body?.dateFrom);
    const dateTo = bankDate_(req.body?.dateTo);

    if (!dateFrom || !dateTo) {
      return res.status(400).json({
        success: false,
        error: "dateFrom и dateTo обязательны в формате YYYY-MM-DD"
      });
    }

    if (dateFrom > dateTo) {
      return res.status(400).json({
        success: false,
        error: "Дата начала позже даты окончания"
      });
    }

    const limitStatus = await takeBankSaldoDailyLimit_();

    if (!limitStatus.allowed) {
      return res.status(429).json({
        success: false,
        error: "Дневной лимит исчерпан: 50 запросов в день",
        limitStatus
      });
    }

    const auth = await getAlatauToken_();

    const accountPayload = await alatauGet_(
      `/v1/companies/${encodeURIComponent(auth.companyId)}/accounts`
    );

    const accounts = normalizeBankAccounts_(accountPayload)
      .filter(a => String(a?.iban || "").trim())
      .filter(a => !a.accountType || String(a.accountType).toUpperCase() === "ACCOUNT");

    const result = [];

    for (const account of accounts) {
      const iban = String(account.iban).trim();

      try {
        const saldo = await alatauGet_(
          `/v1/companies/${encodeURIComponent(auth.companyId)}/accounts/${encodeURIComponent(iban)}/saldo`,
          { dateFrom, dateTo }
        );

        const saved = await saveBankSaldo_(auth, account, saldo);

        result.push({
          success: true,
          iban,
          row: saved
        });

      } catch (error) {
        result.push({
          success: false,
          iban,
          error: error.message,
          bankResponse: error.bankResponse || null
        });
      }
    }

    const savedRows = result
      .filter(x => x.success && x.row)
      .map(x => x.row);

    if (savedRows.length) {
      // Оставляем только последний успешно полученный период.
      // Все старые периоды удаляются.
      await pool.query(`
        DELETE FROM public.account_saldo
        WHERE NOT (
          date_from = $1::date
          AND date_to = $2::date
        )
      `, [dateFrom, dateTo]);
    }

    res.json({
      success: true,
      dateFrom,
      dateTo,
      accountsFound: accounts.length,
      saved: result.filter(x => x.success).length,
      failed: result.filter(x => !x.success).length,
      limitStatus,
      rows: savedRows,
      result
    });

  } catch (error) {
    console.error("BANK SALDO SYNC ERROR:", error);

    let limitStatus = null;

    try {
      limitStatus = await getBankSaldoDailyLimitStatus_();
    } catch (_) {}

    res.status(error.status || 500).json({
      success: false,
      error: error.message,
      bankResponse: error.bankResponse || null,
      limitStatus
    });
  }
});



// =====================================================
// FORTE BANK BUSINESS API: ТЕКУЩИЙ БАЛАНС СЧЕТОВ
// ENV:
// FORTE_CLIENT_ID
// FORTE_CLIENT_SECRET
// FORTE_GRAVITEE_API_KEY
// FORTE_API_URL=https://gravitee-api-gateway.forte.kz
// FORTE_ACCOUNTS=KZ...,KZ...   (можно оставить пустым до добавления IBAN)
// =====================================================
const FORTE_API_URL = String(
  process.env.FORTE_API_URL || "https://gravitee-api-gateway.forte.kz"
).replace(/\/$/, "");

let forteTokenCache = {
  token: "",
  expiresAt: 0
};

function forteConfiguredAccounts_() {
  return String(process.env.FORTE_ACCOUNTS || "")
    .split(/[;,\n]/)
    .map(v => v.trim().replace(/\s+/g, "").toUpperCase())
    .filter(Boolean);
}

async function forteJsonRequest_(url, options = {}) {
  const response = await fetch(url, options);
  const text = await response.text();
  let json = {};

  try {
    json = text ? JSON.parse(text) : {};
  } catch (_) {
    const error = new Error(`Forte вернул не JSON. HTTP ${response.status}: ${text.slice(0, 300)}`);
    error.status = response.status;
    throw error;
  }

  if (!response.ok) {
    const message = json?.message || json?.error?.message || json?.error || `HTTP ${response.status}`;
    const error = new Error(typeof message === "string" ? message : JSON.stringify(message));
    error.status = response.status;
    error.bankResponse = json;
    throw error;
  }

  return json;
}

async function getForteToken_(force = false) {
  const now = Date.now();
  if (!force && forteTokenCache.token && now < forteTokenCache.expiresAt - 30000) {
    return forteTokenCache.token;
  }

  const clientIdRaw = String(process.env.FORTE_CLIENT_ID || "").trim();
  const clientSecret = String(process.env.FORTE_CLIENT_SECRET || "").trim();
  const apiKey = String(process.env.FORTE_GRAVITEE_API_KEY || "").trim();

  if (!clientIdRaw || !clientSecret || !apiKey) {
    const error = new Error("На Render не заполнены FORTE_CLIENT_ID, FORTE_CLIENT_SECRET и FORTE_GRAVITEE_API_KEY");
    error.status = 503;
    throw error;
  }

  const json = await forteJsonRequest_(`${FORTE_API_URL}/fincore/auth/login`, {
    method: "POST",
    headers: {
      Accept: "application/json",
      "Content-Type": "application/json",
      "x-gravitee-api-key": apiKey
    },
    // В Postman Forte clientId передается без кавычек.
    // Поэтому цифровой id (например 623) отправляем как number.
    body: JSON.stringify({
      clientId: /^\d+$/.test(clientIdRaw) ? Number(clientIdRaw) : clientIdRaw,
      clientSecret
    })
  });

  // В разных версиях документации ответ может быть token
  // либо token внутри data. Поддерживаем оба варианта.
  const token = String(
    json?.token ||
    json?.accessToken ||
    json?.data?.token ||
    json?.data?.accessToken ||
    ""
  ).trim();

  if (!token) {
    const error = new Error("Forte Bank авторизация успешна, но token не найден в ответе");
    error.bankResponse = json;
    throw error;
  }

  // По документации Forte токен живет 10 минут.
  forteTokenCache = {
    token,
    expiresAt: now + 10 * 60 * 1000
  };

  return token;
}

async function forteGet_(pathName, query = {}) {
  const apiKey = String(process.env.FORTE_GRAVITEE_API_KEY || "").trim();
  let token = await getForteToken_();
  const url = new URL(`${FORTE_API_URL}${pathName}`);

  Object.entries(query).forEach(([key, value]) => {
    if (value !== undefined && value !== null && value !== "") {
      url.searchParams.set(key, String(value));
    }
  });

  const doRequest = currentToken => forteJsonRequest_(url.toString(), {
    headers: {
      Accept: "application/json",
      Authorization: `Bearer ${currentToken}`,
      "x-gravitee-api-key": apiKey
    }
  });

  try {
    return await doRequest(token);
  } catch (error) {
    if (error.status !== 401) throw error;
    forteTokenCache = { token: "", expiresAt: 0 };
    token = await getForteToken_(true);
    return doRequest(token);
  }
}

async function ensureForteBalanceTable_() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS public.forte_account_balance (
      id bigserial PRIMARY KEY,
      iban text NOT NULL,
      balance numeric(20,2),
      currency text DEFAULT 'KZT',
      received_at timestamptz NOT NULL DEFAULT now(),
      raw_json jsonb,
      UNIQUE (iban)
    )
  `);
}

async function saveForteBalance_(payload, fallbackIban) {
  await ensureForteBalanceTable_();

  const iban = String(payload?.accountNumber || fallbackIban || "")
    .trim().replace(/\s+/g, "").toUpperCase();
  const balance = bankAmount_(payload?.balance);

  const q = await pool.query(`
    INSERT INTO public.forte_account_balance (iban, balance, currency, received_at, raw_json)
    VALUES ($1,$2,'KZT',now(),$3::jsonb)
    ON CONFLICT (iban)
    DO UPDATE SET
      balance = EXCLUDED.balance,
      currency = EXCLUDED.currency,
      received_at = now(),
      raw_json = EXCLUDED.raw_json
    RETURNING *
  `, [iban, balance, JSON.stringify(payload || {})]);

  return q.rows[0];
}

app.get("/forte/balance", async (req, res) => {
  try {
    await ensureForteBalanceTable_();
    const q = await pool.query(`
      SELECT id, iban, balance, currency, received_at
      FROM public.forte_account_balance
      ORDER BY iban
    `);

    res.json({ success: true, rows: q.rows });
  } catch (error) {
    console.error("FORTE BALANCE LIST ERROR:", error);
    res.status(500).json({ success: false, error: error.message });
  }
});

app.post("/forte/balance/sync", async (req, res) => {
  try {
    const accounts = forteConfiguredAccounts_();

    // Пока IBAN Forte не добавлены — это нормальное состояние.
    if (!accounts.length) {
      return res.json({
        success: true,
        configured: false,
        accountsFound: 0,
        saved: 0,
        failed: 0,
        rows: [],
        message: "Счета Forte пока не добавлены"
      });
    }

    const result = [];

    for (const iban of accounts) {
      try {
        const payload = await forteGet_("/fincore/account-balance", { accountNumber: iban });
        const row = await saveForteBalance_(payload, iban);
        result.push({ success: true, iban, row });
      } catch (error) {
        result.push({
          success: false,
          iban,
          error: error.message,
          bankResponse: error.bankResponse || null
        });
      }
    }

    const rows = result.filter(x => x.success && x.row).map(x => x.row);
    const failedRows = result.filter(x => !x.success);

    // Раньше даже если ВСЕ счета Forte завершались ошибкой,
    // endpoint возвращал success:true. Из-за этого интерфейс молча
    // показывал только Alatau. Теперь реальная ошибка будет видна.
    if (!rows.length && failedRows.length) {
      return res.status(502).json({
        success: false,
        configured: true,
        accountsFound: accounts.length,
        saved: 0,
        failed: failedRows.length,
        error: failedRows[0]?.error || "Forte: не удалось получить баланс ни по одному счету",
        firstBankResponse: failedRows[0]?.bankResponse || null,
        result
      });
    }

    res.json({
      success: true,
      configured: true,
      accountsFound: accounts.length,
      saved: rows.length,
      failed: failedRows.length,
      rows,
      result
    });
  } catch (error) {
    console.error("FORTE BALANCE SYNC ERROR:", error);
    res.status(error.status || 500).json({
      success: false,
      error: error.message,
      bankResponse: error.bankResponse || null
    });
  }
});

// =====================================================
// ЛЗК — создание нового лимита из интерфейса
// Вставить в server.js ПОСЛЕ функций lzkText/lzkNum/nextLzkTextId
// и ДО app.listen(...)
// =====================================================

app.get("/lzk/limit-create/refs", async (req, res) => {
  try {
    const [objects, constructives, groups, materials, units] =
      await Promise.all([
        pool.query(`
          SELECT object_id, object_name
          FROM lzk.spr_objects
          ORDER BY object_name
        `),

        pool.query(`
          SELECT constructive_id, constructive_name
          FROM lzk.spr_constructive
          ORDER BY constructive_name
        `),

        pool.query(`
          SELECT group_id, group_name
          FROM lzk.spr_material_groups
          ORDER BY group_name
        `),

        pool.query(`
          SELECT
            m.material_id,
            m.material_name,
            m.unit_id,
            u.unit_name
          FROM lzk.spr_materials m
          LEFT JOIN lzk.spr_units u
            ON u.unit_id = m.unit_id
          ORDER BY m.material_name
        `),

        pool.query(`
          SELECT unit_id, unit_name
          FROM lzk.spr_units
          ORDER BY unit_name
        `)
      ]);

    return res.json({
      success: true,
      objects: objects.rows,
      constructives: constructives.rows,
      groups: groups.rows,
      materials: materials.rows,
      units: units.rows
    });

  } catch (e) {
    console.error("LZK LIMIT CREATE REFS ERROR:", e);

    return res.status(500).json({
      success: false,
      error: e.message
    });
  }
});

app.post('/lzk/limit-create', async (req, res) => {
  const client = await pool.connect();

  try {
    const body = req.body || {};
    const objectName = lzkText(body.object_name);
    const constructiveName = lzkText(body.constructive_name);
    const groupName = lzkText(body.group_name);
    const materialName = lzkText(body.material_name);
    const unitName = lzkText(body.unit_name);
    const login = lzkText(body.login).toLowerCase();

    if (!objectName) throw new Error('Объект не заполнен');
    if (!constructiveName) throw new Error('Конструктив не заполнен');
    if (!groupName) throw new Error('Группа не заполнена');
    if (!materialName) throw new Error('ТМЦ по факту не заполнено');
    if (!unitName) throw new Error('Ед.изм. не заполнена');
    if (!login) throw new Error('Логин пользователя не передан');

    // Роль определяем на сервере из public.users, а не доверяем роли из браузера.
    const userRoleResult = await client.query(`
      SELECT role_lzk
      FROM public.users
      WHERE lower(trim(login)) = $1
      LIMIT 1
    `, [login]);

    if (!userRoleResult.rows.length) {
      throw new Error('Пользователь не найден: ' + login);
    }

    const roleLzk = lzkText(userRoleResult.rows[0].role_lzk).toLowerCase();
    const canSetPlanPrice = login === 'z_karlygash';

    // Создать лимит может любой активный пользователь.
    // Кол-во по плану и Цена без НДС задаются только z_karlygash.
    // Для остальных сервер принудительно сохраняет 0.
    const planQty = canSetPlanPrice ? lzkNum(body.plan_qty) : 0;
    const priceWithoutVat = canSetPlanPrice ? lzkNum(body.price_without_vat) : 0;

    if (planQty === null || planQty < 0) {
      throw new Error('Кол-во по плану заполнено неправильно');
    }
    if (priceWithoutVat === null || priceWithoutVat < 0) {
      throw new Error('Цена без НДС заполнена неправильно');
    }

    await client.query('BEGIN');

    // Защищает одновременную выдачу одинаковых ID.
    await client.query(`SELECT pg_advisory_xact_lock(hashtext('lzk_limit_create'))`);

    async function findByName(table, idCol, nameCol, name) {
      const q = await client.query(
        `SELECT ${idCol} AS id, ${nameCol} AS name
           FROM ${table}
          WHERE lower(trim(${nameCol})) = lower(trim($1))
          ORDER BY ${idCol}
          LIMIT 1`,
        [name]
      );
      return q.rows[0] || null;
    }

    let objectRow = await findByName('lzk.spr_objects', 'object_id', 'object_name', objectName);
    if (!objectRow) {
      const q = await client.query(`
        SELECT COALESCE(MAX(NULLIF(regexp_replace(object_id::text, '\\D', '', 'g'), '')::bigint), 100000000) + 1 AS next_id
        FROM lzk.spr_objects
      `);
      const objectId = String(q.rows[0].next_id);
      await client.query(
        `INSERT INTO lzk.spr_objects (object_id, object_name) VALUES ($1, $2)`,
        [objectId, objectName]
      );
      objectRow = { id: objectId, name: objectName };
    }

    let constructiveRow = await findByName('lzk.spr_constructive', 'constructive_id', 'constructive_name', constructiveName);
    if (!constructiveRow) {
      const id = await nextLzkTextId(client, 'lzk.spr_constructive', 'constructive_id', 'kt');
      await client.query(
        `INSERT INTO lzk.spr_constructive (constructive_id, constructive_name) VALUES ($1, $2)`,
        [id, constructiveName]
      );
      constructiveRow = { id, name: constructiveName };
    }

    let groupRow = await findByName('lzk.spr_material_groups', 'group_id', 'group_name', groupName);
    if (!groupRow) {
      const id = await nextLzkTextId(client, 'lzk.spr_material_groups', 'group_id', 'gr');
      await client.query(
        `INSERT INTO lzk.spr_material_groups (group_id, group_name) VALUES ($1, $2)`,
        [id, groupName]
      );
      groupRow = { id, name: groupName };
    }

    let unitRow = await findByName('lzk.spr_units', 'unit_id', 'unit_name', unitName);
    if (!unitRow) {
      const id = await nextLzkTextId(client, 'lzk.spr_units', 'unit_id', 'ed');
      await client.query(
        `INSERT INTO lzk.spr_units (unit_id, unit_name) VALUES ($1, $2)`,
        [id, unitName]
      );
      unitRow = { id, name: unitName };
    }

    let materialRow = await findByName('lzk.spr_materials', 'material_id', 'material_name', materialName);
    if (!materialRow) {
      const id = await nextLzkTextId(client, 'lzk.spr_materials', 'material_id', 'NTMC');
      await client.query(
        `INSERT INTO lzk.spr_materials (material_id, material_name, unit_id)
         VALUES ($1, $2, $3)`,
        [id, materialName, unitRow.id]
      );
      materialRow = { id, name: materialName };
    }

    const importNoResult = await client.query(`
      SELECT COALESCE(MAX(import_no), 0) + 1 AS next_no
      FROM lzk.limits_import
    `);
    const importNo = Number(importNoResult.rows[0].next_no);

    await client.query(`
      INSERT INTO lzk.limits_import (
        import_no,
        object_name,
        constructive_name,
        group_name,
        material_name,
        unit_name,
        plan_qty_text,
        price_text
      ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
    `, [
      importNo,
      objectName,
      constructiveName,
      groupName,
      materialName,
      unitName,
      String(planQty),
      String(priceWithoutVat)
    ]);

    const idlzk = await nextLzkTextId(client, 'lzk.limits', 'idlzk', 'LZK');
    const amount = Number((planQty * priceWithoutVat).toFixed(2));

    await client.query(`
      INSERT INTO lzk.limits (
        idlzk,
        object_id,
        object_name,
        constructive_id,
        constructive_name,
        group_id,
        group_name,
        material_id,
        material_name,
        unit_id,
        unit_name,
        plan_qty,
        price_without_vat,
        amount,
        created_by,
        created_at
      ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,now())
    `, [
      idlzk,
      objectRow.id,
      objectName,
      constructiveRow.id,
      constructiveName,
      groupRow.id,
      groupName,
      materialRow.id,
      materialName,
      unitRow.id,
      unitName,
      planQty,
      priceWithoutVat,
      amount,
      login
    ]);

    await client.query('COMMIT');

    res.json({
      success: true,
      idlzk,
      import_no: importNo,
      object_id: objectRow.id,
      constructive_id: constructiveRow.id,
      group_id: groupRow.id,
      material_id: materialRow.id,
      unit_id: unitRow.id,
      amount
    });
  } catch (e) {
    await client.query('ROLLBACK');
    console.error('LZK LIMIT CREATE ERROR:', e);
    res.status(500).json({ success: false, error: e.message });
  } finally {
    client.release();
  }
});



// =====================================================
// ДО ФТ — экономное распознавание счетов через OpenAI
// 1) Имя файла разбирается здесь, на backend, бесплатно.
// 2) В OpenAI НЕ отправляется справочник контрагентов/объектов/ДДС.
// 3) OpenAI только читает документ и возвращает короткий JSON.
// 4) Контрагент сопоставляется со справочником здесь, бесплатно.
// Render env: OPENAI_API_KEY
// Опционально: OPENAI_MODEL (по умолчанию gpt-5-nano)
// Опционально: OPENAI_IMAGE_DETAIL=low|high|auto (по умолчанию low)
// =====================================================
function doFtExtractOutputText_(json) {
  if (!json) return "";
  if (typeof json.output_text === "string" && json.output_text.trim()) return json.output_text.trim();
  const out = Array.isArray(json.output) ? json.output : [];
  for (const item of out) {
    const content = Array.isArray(item && item.content) ? item.content : [];
    for (const part of content) {
      if (part && typeof part.text === "string" && part.text.trim()) return part.text.trim();
    }
  }
  return "";
}

function doFtNorm_(v) {
  return String(v || "")
    .toLowerCase()
    .replace(/[«»„“”"'`]/g, " ")
    .replace(/поставщик/giu, " ")
    .replace(/товарищество\s+с\s+ограниченной\s+ответственностью/giu, " ")
    .replace(/индивидуальн(?:ый|ого)\s+предпринимател(?:ь|я)/giu, " ")
    .replace(/(?:^|[^a-zа-яё0-9])(тоо|too|llp|ао|ao|ип|ip)(?=$|[^a-zа-яё0-9])/giu, " ")
    .replace(/бин\s*\/?\s*иин/giu, " ")
    .replace(/(?:бин|иин)/giu, " ")
    .replace(/\d{12}/g, " ")
    .replace(/[^a-zа-яё0-9]+/giu, " ")
    .replace(/\s+/g, " ")
    .trim();
}
function doFtUniqueStrings_(arr) {
  const seen = new Set();
  const out = [];
  for (const x of Array.isArray(arr) ? arr : []) {
    const s = String(x || "").trim();
    if (!s) continue;
    const k = s.toLowerCase();
    if (seen.has(k)) continue;
    seen.add(k);
    out.push(s);
  }
  return out;
}

function doFtParseFilenameBackend_(fileName, legalRows, objects, dds) {
  const base = String(fileName || "")
    .replace(/\.(pdf|png|jpe?g|webp)$/i, "")
    .trim();

  const p = base.split("-").map(x => String(x || "").trim());

  function leadingDigits(v) {
    const m = String(v || "").match(/^\s*(\d+)/);
    return m ? m[1] : "";
  }

  // ВАЖНО:
  // ЮрЛицо из имени файла НЕ определяем — оно приходит только из «Покупатель» в PDF.
  //
  // Формат имени файла:
  // p[0] = Объект
  // p[1] = Статья ДДС
  // p[2] = Механизация (1 = Да, если сегмента нет — пусто)
  //
  // Примеры:
  // 5-136.pdf   -> Объект 5, ДДС 136, Механизация пусто
  // 5-136-1.pdf -> Объект 5, ДДС 136, Механизация Да
  const objectCode = leadingDigits(p[0]);
  const ddsCode    = leadingDigits(p[1]);
  const mechCode   = leadingDigits(p[2]);

  let object = "";
  if (objectCode) {
    const n = String(Number(objectCode));
    object = (Array.isArray(objects) ? objects : []).find(v => {
      const m = String(v || "").trim().match(/^(\d+)/);
      return m && String(Number(m[1])) === n;
    }) || "";
  }

  let ddsArticle = "";
  if (ddsCode) {
    const n = String(Number(ddsCode));
    ddsArticle = (Array.isArray(dds) ? dds : []).find(v => {
      const m = String(v || "").trim().match(/^(\d+)\s*\./);
      return m && String(Number(m[1])) === n;
    }) || "";
  }

  return {
    // Заполняется ниже ТОЛЬКО из Покупателя внутри PDF.
    legal_entity: "",
    mechanization: mechCode === "1" ? "Да" : "",
    object_code: objectCode,
    object: object,
    dds_code: ddsCode,
    dds_article: ddsArticle
  };
}

function doFtLegalMatchKey_(v) {
  // GPT/скан иногда смешивает визуально одинаковые латинские и кириллические буквы:
  // "CEpBИC HC" и "СЕрВИС НС". Приводим их к одному виду для сравнения.
  const visualMap = {
    a:"а", b:"в", c:"с", e:"е", h:"н", k:"к", m:"м",
    o:"о", p:"р", t:"т", x:"х", y:"у"
  };

  const fixed = String(v || "")
    .toLowerCase()
    .replace(/[abcehkmoptxy]/g, ch => visualMap[ch] || ch);

  return doFtNorm_(fixed);
}

function doFtMatchLegalEntityBackend_(buyerRaw, legalRows) {
  const raw = String(buyerRaw || "")
    .replace(/\u00A0/g, " ")
    .replace(/\s+/g, " ")
    .trim();

  if (!raw) return "";

  // Канонические значения из листа + резерв из интерфейса.
  // Резерв нужен, чтобы ЮрЛицо не стало пустым, если в листе временно
  // отсутствует код/строка или справочник загрузился не полностью.
  const fallbackNames = [
    "Сервис НС",
    "СК Жилой дом",
    "Sapa asphalt",
    "Smart Estate"
  ];

  const names = [];
  for (const x of (Array.isArray(legalRows) ? legalRows : [])) {
    const name = String(x?.name || "").trim();
    if (name && !names.some(v => v.toLowerCase() === name.toLowerCase())) {
      names.push(name);
    }
  }
  for (const name of fallbackNames) {
    if (!names.some(v => v.toLowerCase() === name.toLowerCase())) {
      names.push(name);
    }
  }

  const canonical = wanted => {
    const wantedKey = doFtLegalMatchKey_(wanted);
    const found = names.find(name => doFtLegalMatchKey_(name) === wantedKey);
    return found || wanted;
  };

  // БИН НЕ используем для определения ЮрЛицо.
  // В разных документах БИН может отличаться, поэтому определяем ЮрЛицо
  // только по названию Покупателя внутри PDF.
  const rawKey = doFtLegalMatchKey_(raw);
  if (!rawKey) return "";

  const prepared = names
    .map(name => ({ name, key: doFtLegalMatchKey_(name) }))
    .filter(x => x.key);

  // 1. Точное совпадение.
  let found = prepared.find(x => x.key === rawKey);
  if (found) return found.name;

  // 2. Покупатель часто содержит БИН, адрес и телефон.
  // Ищем название компании внутри всей строки Покупателя.
  const candidates = prepared
    .filter(x => rawKey.includes(x.key) || x.key.includes(rawKey))
    .sort((a, b) => b.key.length - a.key.length);

  if (candidates.length) return candidates[0].name;

  // 3. Дополнительный резерв для смешения латиницы/кириллицы и OCR:
  // сравниваем значимые слова названия, а не БИН.
  const rawTokens = new Set(rawKey.split(/\s+/).filter(x => x.length >= 2));

  const tokenMatches = prepared
    .map(x => ({
      ...x,
      tokens: x.key.split(/\s+/).filter(t => t.length >= 2)
    }))
    .map(x => ({
      ...x,
      hits: x.tokens.filter(t => rawTokens.has(t)).length
    }))
    .filter(x => x.tokens.length && x.hits === x.tokens.length)
    .sort((a, b) => b.tokens.length - a.tokens.length || b.key.length - a.key.length);

  return tokenMatches.length ? tokenMatches[0].name : "";
}
function doFtMatchContractorBackend_(rawName, contractors) {
  const source = doFtUniqueStrings_(contractors);
  const raw = String(rawName || "").replace(/\s+/g, " ").trim();

  if (!raw) return { contractor:"", matched:false, method:"empty" };

  const bankWords = [
    "банк центркредит", "bank centercredit", "fortebank", "forte bank",
    "halyk bank", "народный банк", "kaspi bank", "bereke bank",
    "евразийский банк", "altyn bank", "jusan bank"
  ];
  const rawBankKey = doFtNorm_(raw);
  if (bankWords.some(x => rawBankKey.includes(doFtNorm_(x)))) {
    return { contractor:"", matched:false, method:"bank_rejected" };
  }

  // Берём название из кавычек, если есть:
  // Индивидуальный предприниматель "JSJ MART" -> JSJ MART
  const quoted = raw.match(/[«"“”]([^«»"“”]+)[»"“”]/);
  const core = quoted && quoted[1] ? quoted[1].trim() : raw;

  const coreKey = doFtNorm_(core);
  const rawKey = doFtNorm_(raw);

  const prepared = source
    .map(original => ({ original, key: doFtNorm_(original) }))
    .filter(x => x.key);

  let found = prepared.find(x => x.key === coreKey || x.key === rawKey);
  if (found) return { contractor:found.original, matched:true, method:"exact_sheet" };

  const candidates = prepared
    .filter(x =>
      (coreKey && (x.key.includes(coreKey) || coreKey.includes(x.key))) ||
      (rawKey && (x.key.includes(rawKey) || rawKey.includes(x.key)))
    )
    .sort((a,b) => b.key.length - a.key.length);

  if (candidates.length) {
    return { contractor:candidates[0].original, matched:true, method:"contain_sheet" };
  }

  return { contractor:"", matched:false, method:"not_found" };
}

function doFtNormalizeContractNumberToken_(v) {
  let raw = String(v || "")
    .trim()
    .toLowerCase()
    .replace(/[–—−]/g, "-")
    .replace(/\s*([\/-])\s*/g, "$1");

  if (!raw) return "";

  // OpenAI/OCR иногда читает знак № как N / No и возвращает, например:
  // "n-01-08/sc-39/2026". Для СОПОСТАВЛЕНИЯ убираем только этот служебный
  // префикс. Финальное значение всё равно берём дословно из листа «Договоры».
  raw = raw.replace(/^(?:№|n|no)[.\s:_-]*(?=\d)/iu, "");

  // Для сравнения 01 == 1 и 08 == 8. Это только ключ поиска:
  // отображаемое значение из листа не меняется и сохраняет ведущие нули/регистр.
  return raw
    .split(/([-/])/)
    .map(part => {
      if (part === "-" || part === "/") return part;
      if (/^\d+$/.test(part)) return String(Number(part));
      return part;
    })
    .join("");
}

function doFtExtractContractPartsBackend_(v) {
  const text = String(v || "")
    .replace(/\u00A0/g, " ")
    .replace(/\s+/g, " ")
    .trim();

  let number = "";

  // Номер после № / No / Номер.
  // Поддерживает:
  // SNS26-MAT-P-20
  // 160426/002
  // 26-0001
  // 020-08
  let m = text.match(
    /(?:№|no\.?|номер)\s*([A-Za-zА-Яа-я0-9]+(?:[-/][A-Za-zА-Яа-я0-9]+)*)/iu
  );

  if (!m) {
    m = text.match(
      /\b([A-Za-zА-Яа-я0-9]+(?:[-/][A-Za-zА-Яа-я0-9]+)+)\b/u
    );
  }

  if (m && m[1]) {
    number = doFtNormalizeContractNumberToken_(m[1]);
  }

  let date = "";
  const dm = text.match(/(\d{1,2})[.\-/](\d{1,2})[.\-/](\d{2,4})/u);

  if (dm) {
    let yyyy = String(dm[3]);

    if (yyyy.length === 2) {
      const yy = Number(yyyy);
      yyyy = String(yy >= 70 ? 1900 + yy : 2000 + yy);
    }

    date =
      String(dm[1]).padStart(2, "0") + "." +
      String(dm[2]).padStart(2, "0") + "." +
      yyyy;
  }

  return { number, date };
}
function doFtFormatContractFromPdf_(rawContract) {
  // Это только fallback, если в листе «Договоры» ничего не найдено.
  // Для отображения НЕ нормализуем номер: не убираем ведущие нули,
  // не меняем регистр SC/sc и не превращаем № в N.
  return String(rawContract || "")
    .replace(/\u00A0/g, " ")
    .replace(/\s+/g, " ")
    .trim();
}

function doFtFindContractRowByRaw_(rawContract, contractRows, contractor) {
  const raw = String(rawContract || "").trim();
  const rows = Array.isArray(contractRows) ? contractRows : [];
  if (!raw || !rows.length) return null;

  const rawParts = doFtExtractContractPartsBackend_(raw);
  if (!rawParts.number) return null;

  const contractorKey = doFtNorm_(contractor || "");

  // Сначала только зависимый список найденного контрагента.
  let scoped = rows.filter(x => {
    const c = String(x?.contractor || "").trim();
    const no = String(x?.contract_no || "").trim();
    if (!c || !no) return false;
    if (contractorKey && doFtNorm_(c) !== contractorKey) return false;
    return true;
  });

  // Главное правило — номер договора.
  // Дата нужна только если у одного контрагента есть несколько строк
  // с одинаковым номером договора.
  let sameNumber = scoped.filter(x => {
    const p = doFtExtractContractPartsBackend_(x.contract_no);
    return p.number && p.number === rawParts.number;
  });

  if (sameNumber.length === 1) {
    return sameNumber[0];
  }

  if (sameNumber.length > 1 && rawParts.date) {
    const sameDate = sameNumber.filter(x => {
      const p = doFtExtractContractPartsBackend_(x.contract_no);
      return p.date && p.date === rawParts.date;
    });

    if (sameDate.length === 1) return sameDate[0];
  }

  // Если OCR слегка исказил номер (например № -> N), но контрагент уже найден
  // и на эту дату у него есть ровно один договор — берём ТОЧНОЕ значение из листа.
  // Это не подмена: дата пришла из текущего PDF, а финальный текст — из справочника.
  if (!sameNumber.length && contractorKey && rawParts.date) {
    const sameDateScoped = scoped.filter(x => {
      const p = doFtExtractContractPartsBackend_(x.contract_no);
      return p.date && p.date === rawParts.date;
    });
    if (sameDateScoped.length === 1) return sameDateScoped[0];
  }

  // Резерв: если GPT не определил контрагента, но по всему листу
  // номер договора встречается ровно один раз — можно восстановить
  // и договор, и контрагента из этой строки.
  if (!contractorKey) {
    sameNumber = rows.filter(x => {
      const p = doFtExtractContractPartsBackend_(x?.contract_no);
      return p.number && p.number === rawParts.number;
    });

    if (sameNumber.length === 1) return sameNumber[0];

    if (sameNumber.length > 1 && rawParts.date) {
      const sameDate = sameNumber.filter(x => {
        const p = doFtExtractContractPartsBackend_(x?.contract_no);
        return p.date && p.date === rawParts.date;
      });
      if (sameDate.length === 1) return sameDate[0];
    }
  }

  return null;
}
function doFtExtractInvoiceNo_(v) {
  const text = String(v || "")
    .replace(/\u00A0/g, " ")
    .replace(/\s+/g, " ")
    .trim();

  if (!text) return "";

  // Примеры:
  // "Счет на оплату № 00000001830" -> "00000001830"
  // "Счет №937" -> "937"
  // "Invoice No 123-45" -> "123-45"
  let m = text.match(/(?:сч[её]т(?:\s+на\s+оплату)?|invoice)?\s*(?:№|no\.?|номер)\s*([A-Za-zА-Яа-я0-9][A-Za-zА-Яа-я0-9._\/-]*)/iu);

  if (m && m[1]) {
    return String(m[1]).trim();
  }

  // Если GPT уже вернул только номер — сохраняем как есть.
  if (/^[A-Za-zА-Яа-я0-9][A-Za-zА-Яа-я0-9._\/-]*$/u.test(text)) {
    return text;
  }

  // Последний резерв: длинный числовой/буквенно-цифровой токен.
  m = text.match(/([A-Za-zА-Яа-я0-9][A-Za-zА-Яа-я0-9._\/-]{2,})/u);
  return m && m[1] ? String(m[1]).trim() : "";
}

function doFtNormalizeInvoiceDateBackend_(v) {
  const s = String(v || "")
    .replace(/\u00A0/g, " ")
    .replace(/,/g, " ")
    .replace(/\s+/g, " ")
    .trim()
    .toLowerCase();

  if (!s) return "";

  const pad = n => String(Number(n)).padStart(2, "0");
  const iso = (y, m, d) => {
    y = Number(y); m = Number(m); d = Number(d);
    if (!Number.isInteger(y) || !Number.isInteger(m) || !Number.isInteger(d)) return "";
    if (y < 1900 || y > 2200 || m < 1 || m > 12 || d < 1 || d > 31) return "";
    const dt = new Date(Date.UTC(y, m - 1, d));
    if (dt.getUTCFullYear() !== y || dt.getUTCMonth() !== m - 1 || dt.getUTCDate() !== d) return "";
    return `${String(y).padStart(4, "0")}-${pad(m)}-${pad(d)}`;
  };

  // Уже ISO / близкий к ISO формат.
  let m = s.match(/(?:^|\D)(\d{4})[.\/-](\d{1,2})[.\/-](\d{1,2})(?:\D|$)/u);
  if (m) return iso(m[1], m[2], m[3]);

  // ДД.ММ.ГГГГ / ДД-ММ-ГГГГ / ДД/ММ/ГГГГ.
  m = s.match(/(?:^|\D)(\d{1,2})[.\/-](\d{1,2})[.\/-](\d{2,4})(?:\D|$)/u);
  if (m) {
    let y = Number(m[3]);
    if (y < 100) y += y >= 70 ? 1900 : 2000;
    return iso(y, m[2], m[1]);
  }

  // Русская текстовая дата: "11 сентября 2026" -> "2026-09-11".
  const months = {
    "января":1,"январь":1,
    "февраля":2,"февраль":2,
    "марта":3,"март":3,
    "апреля":4,"апрель":4,
    "мая":5,"май":5,
    "июня":6,"июнь":6,
    "июля":7,"июль":7,
    "августа":8,"август":8,
    "сентября":9,"сентябрь":9,
    "октября":10,"октябрь":10,
    "ноября":11,"ноябрь":11,
    "декабря":12,"декабрь":12
  };
  m = s.match(/(?:^|\s)(\d{1,2})\s+([а-яё]+)\s+(\d{4})(?:\s*г\.?|$)/iu);
  if (m && months[m[2]]) return iso(m[3], months[m[2]], m[1]);

  return "";
}

app.post("/do-ft/recognize", async (req, res) => {
  try {
    const apiKey = String(process.env.OPENAI_API_KEY || "").trim();
    if (!apiKey) {
      return res.status(500).json({ success:false, error:"OPENAI_API_KEY_NOT_SET" });
    }

    const fileName = String(req.body?.file_name || "document").trim();
    const mimeType = String(req.body?.mime_type || "application/pdf").trim().toLowerCase();
    const base64 = String(req.body?.base64 || "").trim();
    const contractors = doFtUniqueStrings_(req.body?.contractors);
    const contractRows = Array.isArray(req.body?.contract_rows) ? req.body.contract_rows : [];
    const filenameDicts = req.body?.filename_dicts || {};
    const legalRows = Array.isArray(filenameDicts.legal) ? filenameDicts.legal : [];
    const allowedLegalEntities = [
      "Сервис НС",
      "СК Жилой дом",
      "Sapa asphalt",
      "Smart Estate"
    ];
    const objects = doFtUniqueStrings_(filenameDicts.objects);
    const dds = doFtUniqueStrings_(filenameDicts.dds);

    if (!base64) return res.status(400).json({ success:false, error:"FILE_REQUIRED" });

    const allowed = ["application/pdf", "image/png", "image/jpeg", "image/jpg", "image/webp"];
    if (!allowed.includes(mimeType)) {
      return res.status(400).json({ success:false, error:"UNSUPPORTED_FILE_TYPE", mime_type:mimeType });
    }

    // Из имени файла определяем только Объект / Статью ДДС / Механизацию.
    // Формат: Объект-ДДС[-Механизация]. ЮрЛицо из имени файла полностью исключено.
    const filenameInfo = doFtParseFilenameBackend_(fileName, legalRows, objects, dds);

    // Короткий промпт: не передаем справочники в модель — это экономит входные токены.
    const instruction = [
      "Прочитай ТОЛЬКО содержимое PDF. Имя файла полностью игнорируй: оно может содержать служебные коды, номер счета, дату и любой произвольный текст.",
      "Каждый запрос обрабатывай как НОВЫЙ независимый документ. Не переноси номер счета, дату, договор, сумму, поставщика или другие значения из предыдущего PDF.",
      "Сначала определи is_invoice. is_invoice=true ТОЛЬКО если документ по смыслу является счетом/инвойсом на оплату. Слова 'Счет на оплату' могут отсутствовать.",
      "is_invoice=false для договора, акта, накладной, доверенности, письма, банковских реквизитов, коммерческого предложения и любого другого документа, который не является счетом/инвойсом на оплату.",
      "Если is_invoice=false, document_type кратко укажи тип документа, например 'Договор', 'Акт', 'Накладная', 'Не счет'.",
      "contractor_raw: контрагент = именно ПОСТАВЩИК. В первую очередь найди строку 'Поставщик:' и верни название организации из этой строки.",
      "Если в строке 'Поставщик:' написано, например, 'Товарищество с ограниченной ответственностью СтальЦинк' — contractor_raw должен быть 'СтальЦинк' или полное название поставщика.",
      "Банк поставщика/бенефициара НЕ является контрагентом. Никогда не возвращай АО 'Банк ЦентрКредит', ForteBank, Halyk Bank и другие банки, если они указаны только как банк.",
      "Только если отдельной строки 'Поставщик:' действительно нет — используй самого Бенефициара, но не его банк.",
      "buyer_raw: ОБЯЗАТЕЛЬНО найди именно ПОКУПАТЕЛЯ внутри PDF. В первую очередь читай строку/блок 'Покупатель:'. Верни полное наименование покупателя вместе с юрформой. БИН, адрес и телефон можно оставить в buyer_raw.",
      "legal_entity: по НАЗВАНИЮ Покупателя выбери РОВНО одно значение: 'Сервис НС', 'СК Жилой дом', 'Sapa asphalt', 'Smart Estate'. БИН для выбора ЮрЛицо НЕ используй. Если ни одно название не подходит — верни пустую строку.",
      "buyer_raw и legal_entity НЕ бери из имени файла. Не путай Покупателя с Поставщиком, Бенефициаром, банком или получателем денег.",
      "Если строка 'Покупатель:' визуально отделена от реквизитов переносом строки, всё равно свяжи реквизиты сразу после неё с Покупателем.",
      "contract_no: ОБЯЗАТЕЛЬНО проверь строку 'Договор:' в счете. Если после неё указан договор — верни его номер И дату.",
      "Если строка 'Договор:' заполнена, скопируй номер и дату именно из текущего PDF; не используй значения из инструкции или предыдущего документа.",
      "contract_no также найди по смыслу, если рядом НЕТ точного слова 'Договор'.",
      "Если это счет на оплату, но договор в документе НЕ указан, строка 'Договор:' пустая или номера договора нет — верни contract_no пустой строкой. Backend сам поставит финальное значение 'Без договора'.",
      "Ищи варианты с маркерами 'Договор', 'Основание', 'No', '№', 'N', а также строки, где сразу указан номер вида букв/цифр с дефисами или слешами и рядом есть дата.",
      "Верни ТОЛЬКО номер договора и дату из PDF, без описания услуги/товара.",
      "Поддерживай номера с буквами, цифрами, дефисами и слешами: SNS26-MAT-P-20, 160426/002, 26-0001, 020-08.",
      "Пример: 'No 160426/002 от 16.04.2026 Хостинг' -> contract_no='160426/002 от 16.04.2026г.'.",
      "Пример: 'Договор поставки товара No 26-0001 от 09.01.2026г.' -> contract_no='26-0001 от 09.01.2026г.'.",
      "Пример: 'Договор №020-08 техническое обслуживание и ремонта автомобилей от 20.08.25 г.' -> contract_no='020-08 от 20.08.25 г.'.",
      "Пример: 'Договор SNS26-MAT-P-20 от 13.05.2026' -> contract_no='SNS26-MAT-P-20 от 13.05.2026г.'.",
      "Если строка выглядит просто как 'SNS26-MAT-P-20 от 13.05.2026' без слова Договор — тоже верни 'SNS26-MAT-P-20 от 13.05.2026г.'.",
      "invoice_no: найди именно ЗАГОЛОВОК ТЕКУЩЕГО счета. Обычно он выглядит как 'Счет на оплату № <номер> от <дата>'.",
      "Скопируй invoice_no ТОЧНО из текущего PDF: только значение сразу после №/No и до слова 'от' или даты.",
      "НИКОГДА не используй номер из примеров/инструкции и не переноси номер из другого документа.",
      "Не добавляй к номеру год, дату или другие цифры. Если в PDF написано № 664 — invoice_no должен быть ровно '664'.",
      "Не бери invoice_no из договора, таблицы товаров, кода товара, БИН, ИИК, КБе, суммы, цены или количества.",
      "invoice_date: бери дату именно из заголовка ТЕКУЩЕГО счета и верни YYYY-MM-DD. Не используй дату договора.",
      "sum_ft: бери ТОЛЬКО итоговую сумму к оплате из 'Итого', 'Всего', 'Всего к оплате', 'Total'. Не бери НДС, цену позиции или сумму одной строки.",
      "pay_purpose: сформируй деловое Назначение платежа на русском языке по содержимому документа.",
      "Сначала определи характер операции по документу/договору: поставка товаров, услуги, работы, аренда и т.п.",
      "Если в документе написано 'Договор поставки' или счет содержит товары — начинай назначение со слова 'Поставка'.",
      "После этого перечисли наименования материалов/товаров из таблицы. Одинаковые модели и размеры объединяй в общую группу.",
      "Если разных групп немного (до 5) — перечисли все основные группы. Если позиций много или они однотипные — дай понятное общее название без потери смысла.",
      "Пример для позиций 'Секция балки СБ-1', 'Секция балки СБ', 'Стойка дорожная СД-4', 'элемент световозвращающий ЭС': pay_purpose='Поставка секций балок, дорожных стоек и световозвращающих элементов'.",
      "Не пиши 'и др.', 'позиции из таблицы', 'товары по счету', 'согласно счету'. Не добавляй номер счета, договор, количество, цену или сумму.",
      "Для услуг используй формулировку 'Оплата услуг ...', для работ — 'Выполнение работ ...', для аренды — 'Аренда ...', если это прямо следует из документа.",
      "Если поле реально невозможно прочитать — верни пустую строку. Не пиши 'Not specified clearly' и не придумывай значения."
    ].join("\n");

    const imageDetailRaw = String(process.env.OPENAI_IMAGE_DETAIL || "low").trim().toLowerCase();
    const imageDetail = ["low","high","auto"].includes(imageDetailRaw) ? imageDetailRaw : "low";

    const filePart = mimeType === "application/pdf"
      ? { type:"input_file", filename:"document.pdf", file_data:`data:${mimeType};base64,${base64}` }
      : { type:"input_image", image_url:`data:${mimeType};base64,${base64}`, detail:imageDetail };

    const model = String(process.env.OPENAI_MODEL || "gpt-5-nano").trim();

    const response = await fetch("https://api.openai.com/v1/responses", {
      method: "POST",
      headers: {
        "Authorization": `Bearer ${apiKey}`,
        "Content-Type": "application/json"
      },
      body: JSON.stringify({
        model,
        store:false,
        reasoning:{ effort:"minimal" },
        max_output_tokens:500,
        input:[{
          role:"user",
          content:[
            { type:"input_text", text:instruction },
            filePart
          ]
        }],
        text:{
          format:{
            type:"json_schema",
            name:"do_ft_invoice",
            strict:true,
            schema:{
              type:"object",
              additionalProperties:false,
              properties:{
                status:{type:"string",enum:["ok","needs_clarification","error"]},
                is_invoice:{type:"boolean"},
                document_type:{type:"string"},
                contractor_raw:{type:"string"},
                buyer_raw:{type:"string"},
                legal_entity:{
                  type:"string",
                  enum:["","Сервис НС","СК Жилой дом","Sapa asphalt","Smart Estate"]
                },
                pay_purpose:{type:"string"},
                contract_no:{type:"string"},
                invoice_no:{type:"string"},
                invoice_date:{type:"string"},
                sum_ft:{type:["number","null"]},
                reason:{type:"string"}
              },
              required:["status","is_invoice","document_type","contractor_raw","buyer_raw","legal_entity","pay_purpose","contract_no","invoice_no","invoice_date","sum_ft","reason"]
            }
          }
        }
      })
    });

    const raw = await response.text();
    let openai;
    try { openai = JSON.parse(raw); } catch (_) { openai = null; }

    if (!response.ok) {
      console.error("OpenAI /do-ft/recognize error:", response.status, raw);
      return res.status(502).json({
        success:false,
        error:"OPENAI_ERROR",
        status:response.status,
        message:openai?.error?.message || raw.slice(0,1000)
      });
    }

    const outputText = doFtExtractOutputText_(openai);
    let extracted;
    try { extracted = JSON.parse(outputText); }
    catch (_) {
      return res.status(502).json({ success:false, error:"OPENAI_BAD_JSON", raw:outputText.slice(0,1000) });
    }

    // ЮрЛицо определяем ТОЛЬКО по Покупателю из PDF.
    let buyerRaw = String(extracted.buyer_raw || "").trim();
    let legalEntity = allowedLegalEntities.includes(String(extracted.legal_entity || "").trim())
      ? String(extracted.legal_entity || "").trim()
      : "";

    if (!legalEntity) {
      legalEntity = doFtMatchLegalEntityBackend_(buyerRaw, legalRows);
    }

    let extractedContractorRaw = String(extracted.contractor_raw || "").trim();
    let extractedContract = String(extracted.contract_no || "").trim();
    let extractedInvoiceNo = doFtExtractInvoiceNo_(extracted.invoice_no);
    let extractedInvoiceDate = doFtNormalizeInvoiceDateBackend_(extracted.invoice_date);
    let extractedPayPurpose = String(extracted.pay_purpose || "").trim();

    // Поставщика, Покупателя, договор, счет и Назначение платежа
    // проверяем отдельным focused-pass ВСЕГДА.
    // Это нужно, чтобы пустую строку "Договор:" не перепутать
    // с суммами/ценами/кодами из таблицы.
    {
      try {
        const focusInstruction = [
          "Посмотри на счет на оплату и извлеки Поставщика, Покупателя, Договор, номер/дату счета и сформируй Назначение платежа.",
          "Работай только с текущим PDF. Не используй значения из предыдущих документов и не повторяй числа из инструкции.",
          "СНАЧАЛА найди строку 'Поставщик:'. contractor_raw = название организации именно из этой строки.",
          "Например: 'Поставщик: БИН ..., Товарищество с ограниченной ответственностью СтальЦинк, ...' -> contractor_raw='СтальЦинк'.",
          "Не путай Поставщика с его банком. Строки 'Банк поставщика', 'Банк бенефициара', БИК, ИИК не являются контрагентом.",
          "АО 'Банк ЦентрКредит', ForteBank, Halyk Bank и другие банки нельзя возвращать как contractor_raw, если они указаны только как банк.",
          "Только если строки 'Поставщик:' нет — используй самого Бенефициара, но НЕ банк бенефициара.",
          "Найди строку 'Покупатель:'. legal_entity выбери ТОЛЬКО по названию Покупателя, БИН игнорируй.",
          "Допустимые legal_entity: Сервис НС; СК Жилой дом; Sapa asphalt; Smart Estate.",
          "Если видишь ТОО/товарищество 'СЕрВИС НС' — legal_entity='Сервис НС'.",
          "Найди именно строку/поле 'Договор:' или 'Основание:'.",
          "Если после 'Договор:' указаны номер и/или дата договора — contract_present=true и contract_no верни как 'номер от ДД.ММ.ГГГГг.'.",
          "Если договор заполнен, скопируй его номер и дату именно из текущего PDF; не используй значения из инструкции или предыдущего документа.",
          "ВАЖНО: если поле 'Договор:' ПУСТОЕ — contract_present=false и contract_no=''.",
          "При пустом поле Договор НЕ бери числа из таблицы товаров, цены, суммы, количество, коды товаров, номер счета, ИИК, БИН или телефон.",
          "Найди ЗАГОЛОВОК именно ТЕКУЩЕГО счета. Номер счета — это значение сразу после №/No в заголовке 'Счет на оплату'.",
          "Скопируй номер буквально из PDF. Если в текущем документе стоит № 664, верни invoice_no='664'.",
          "Не копируй номера и даты из текста инструкции, другого PDF или предыдущего распознавания.",
          "invoice_no верни без слова Счет, без №, без даты и без года.",
          "invoice_date возьми из того же заголовка текущего счета, а не из строки Договор. Верни строго YYYY-MM-DD только цифрами, например 2026-09-11.",
          "Теперь сформируй pay_purpose по типу договора/операции и строкам Наименование.",
          "Если указано 'Договор поставки' или в таблице перечислены товары — pay_purpose обязательно начинай со слова 'Поставка'.",
          "Объединяй одинаковые товары разных размеров/моделей в общие группы и убирай размеры, коды, количество и цену.",
          "Если основных групп до 5 — перечисли их все. Если позиций много и они однотипные — используй понятное общее название.",
          "Для этого типа таблицы: 'Секция балки СБ-1', 'Секция балки СБ-1820', 'Секция балки СБ', 'Стойка дорожная СД-4', 'элемент световозвращающий ЭС' -> pay_purpose='Поставка секций балок, дорожных стоек и световозвращающих элементов'.",
          "Не используй формулировки 'и др.', 'позиции из таблицы', 'товары по счету', 'согласно счету'.",
          "Если это услуги — 'Оплата услуг ...'; работы — 'Выполнение работ ...'; аренда — 'Аренда ...', только если это видно из документа.",
          "Не придумывай значения. Не используй имя файла."
        ].join("\n");

        const focusResponse = await fetch("https://api.openai.com/v1/responses", {
          method: "POST",
          headers: {
            "Authorization": `Bearer ${apiKey}`,
            "Content-Type": "application/json"
          },
          body: JSON.stringify({
            model,
            store:false,
            reasoning:{ effort:"minimal" },
            max_output_tokens:220,
            input:[{
              role:"user",
              content:[
                { type:"input_text", text:focusInstruction },
                filePart
              ]
            }],
            text:{
              format:{
                type:"json_schema",
                name:"do_ft_buyer_contract_focus",
                strict:true,
                schema:{
                  type:"object",
                  additionalProperties:false,
                  properties:{
                    contractor_raw:{type:"string"},
                    buyer_raw:{type:"string"},
                    legal_entity:{
                      type:"string",
                      enum:["","Сервис НС","СК Жилой дом","Sapa asphalt","Smart Estate"]
                    },
                    contract_present:{type:"boolean"},
                    contract_no:{type:"string"},
                    invoice_no:{type:"string"},
                    invoice_date:{type:"string"},
                    pay_purpose:{type:"string"}
                  },
                  required:["contractor_raw","buyer_raw","legal_entity","contract_present","contract_no","invoice_no","invoice_date","pay_purpose"]
                }
              }
            }
          })
        });

        if (focusResponse.ok) {
          const focusRaw = await focusResponse.text();
          let focusOpenAi = null;
          try { focusOpenAi = JSON.parse(focusRaw); } catch (_) {}

          const focusText = doFtExtractOutputText_(focusOpenAi);
          let focus = null;
          try { focus = JSON.parse(focusText); } catch (_) {}

          if (focus) {
            const focusContractorRaw = String(focus.contractor_raw || "").trim();
            const focusBuyer = String(focus.buyer_raw || "").trim();
            const focusLegal = String(focus.legal_entity || "").trim();
            const focusContract = String(focus.contract_no || "").trim();
            const focusInvoiceNo = doFtExtractInvoiceNo_(focus.invoice_no);
            const focusInvoiceDate = doFtNormalizeInvoiceDateBackend_(focus.invoice_date);
            const focusPayPurpose = String(focus.pay_purpose || "").trim();

            // Focused-pass является окончательной проверкой Поставщика.
            // Это не дает банку поставщика попасть в поле Контрагент.
            if (focusContractorRaw) {
              extractedContractorRaw = focusContractorRaw;
            }

            if (!buyerRaw && focusBuyer) buyerRaw = focusBuyer;

            if (!legalEntity && allowedLegalEntities.includes(focusLegal)) {
              legalEntity = focusLegal;
            }
            if (!legalEntity && focusBuyer) {
              legalEntity = doFtMatchLegalEntityBackend_(focusBuyer, legalRows);
            }

            // Focused-pass является окончательной проверкой договора.
            // Если поле "Договор:" пустое, стираем ошибочно найденные
            // в первом проходе суммы/числа — далее backend поставит "Без договора".
            if (focus.contract_present === true && focusContract) {
              extractedContract = focusContract;
            } else if (focus.contract_present === false) {
              extractedContract = "";
            }

            // Focused-pass является окончательной проверкой номера и даты счета.
            // Берём только значение из заголовка "Счет на оплату № ...".
            if (focusInvoiceNo) {
              extractedInvoiceNo = focusInvoiceNo;
            }
            if (focusInvoiceDate) {
              extractedInvoiceDate = focusInvoiceDate;
            }

            // Для Назначения платежа focused-pass имеет приоритет,
            // потому что он специально анализирует тип операции и весь список товаров/услуг.
            if (focusPayPurpose) {
              extractedPayPurpose = focusPayPurpose;
            }
          }
        } else {
          console.error(
            "OpenAI focused buyer/contract pass error:",
            focusResponse.status,
            await focusResponse.text()
          );
        }
      } catch (focusErr) {
        console.error("Focused buyer/contract recognition error:", focusErr);
      }
    }

    // 1) Контрагент = Поставщик из PDF.
    // Используем результат focused-pass, который специально отделяет поставщика от его банка.
    let contractorMatch = doFtMatchContractorBackend_(extractedContractorRaw, contractors);

    // 2) Договор ищем по номеру + дате.
    // Если договор однозначно найден в листе «Договоры»,
    // его строка также является надежным источником контрагента.
    let contractRow = doFtFindContractRowByRaw_(
      extractedContract,
      contractRows,
      contractorMatch.contractor
    );

    // 3) Договор может восстановить контрагента ТОЛЬКО если Поставщик
    // вообще не был найден по строке "Поставщик:".
    // Если Поставщик уже найден, договор не имеет права заменить его банком
    // или другим контрагентом из справочника.
    if (contractRow && !contractorMatch.matched) {
      contractorMatch = {
        contractor: String(contractRow.contractor || "").trim(),
        matched: true,
        method: "contract_row_sheet_fallback"
      };
    }

    // 4) После восстановления контрагента еще раз ищем договор только
    // среди договоров этого контрагента.
    if (!contractRow && contractorMatch.matched) {
      contractRow = doFtFindContractRowByRaw_(
        extractedContract,
        contractRows,
        contractorMatch.contractor
      );
    }

    const data = {
      ...filenameInfo,
      // Перезаписываем пустое filenameInfo.legal_entity значением из Покупателя PDF.
      legal_entity: legalEntity,
      buyer_raw: buyerRaw,
      legal_match_source: legalEntity ? "buyer_pdf" : "",
      status: String(extracted.status || "ok"),
      is_invoice: extracted.is_invoice === true,
      document_type: String(extracted.document_type || "").trim(),
      contractor_raw: extractedContractorRaw,
      contractor: contractorMatch.contractor || "",
      contractor_matched: !!contractorMatch.matched,
      contractor_match_method: contractorMatch.method || "",
      pay_purpose: extractedPayPurpose,

      // raw = то, что модель прочитала из PDF, включая focused-pass.
      contract_no_raw: extractedContract,

      // Финальный договор:
      // 1) найден в листе «Договоры» -> точное значение из листа;
      // 2) есть в PDF, но нет точного совпадения в листе -> сохраняем договор из PDF;
      // 3) Если focused-pass подтвердил, что поле "Договор:" пустое,
      //    extractedContract = "" и здесь строго получаем "Без договора".
      contract_no: contractRow
        ? String(contractRow.contract_no || "").trim()
        : (doFtFormatContractFromPdf_(extractedContract) || "Без договора"),
      contract_matched: !!contractRow,
      contract_match_method: contractRow
        ? "number_date_sheet"
        : (extractedContract ? "pdf" : "no_contract"),

      invoice_no: extractedInvoiceNo,
      invoice_date: extractedInvoiceDate,
      sum_ft: extracted.sum_ft == null ? null : Number(extracted.sum_ft),
      reason: String(extracted.reason || "").trim()
    };

    if (data.is_invoice && !data.legal_entity) {
      data.status = "needs_clarification";
      data.reason = [data.reason, "ЮрЛицо не найдено по Покупателю из PDF"].filter(Boolean).join("; ");
    }

    if (data.is_invoice && !data.contractor) {
      data.status = "needs_clarification";
      data.reason = [data.reason, "Контрагент не найден в листе Договоры"].filter(Boolean).join("; ");
    }

    if (!data.is_invoice) {
      data.status = "ok";
      data.legal_entity = "";
      data.buyer_raw = "";
      data.contractor = "";
      data.contractor_matched = false;
      data.contract_no = "";
      data.contract_matched = false;
    }
    return res.json({ success:true, model, image_detail:imageDetail, data });
  } catch (e) {
    console.error("/do-ft/recognize:", e);
    return res.status(500).json({ success:false, error:"DO_FT_RECOGNIZE_ERROR", message:e.message || String(e) });
  }
});

// =====================================================
// КОНТРАКТЫ / АРХИТЕКТУРА
// =====================================================


// -----------------------------------------------------
// ОБЪЕКТЫ
// GET /contracts/objects
// -----------------------------------------------------

// =====================================================
// СПИСОК ОБЪЕКТОВ
// ИСТОЧНИК: architecture.v_architecture_join
// =====================================================

app.get("/contracts/objects", async (req, res) => {
  try {

    const result = await pool.query(`
      SELECT DISTINCT ON (ob_id)

        ob_id,
        object_no,
        division,
        region,
        customer_type,

        object_name,
        object_location,
        object_description,
        customer_name,

        start_date,
        end_date,

        google_map_link,

        contract_no,
        contract_date,
        contract_link

      FROM architecture.v_architecture_join

      WHERE ob_id IS NOT NULL

      ORDER BY
        ob_id,
        object_no NULLS LAST
    `);

    result.rows.sort((a, b) => {
      return Number(a.object_no || 0) -
             Number(b.object_no || 0);
    });

    return res.json({
      success: true,
      rows: result.rows
    });

  } catch (error) {

    console.error(
      "CONTRACT OBJECTS GET ERROR:",
      error
    );

    return res.status(500).json({
      success: false,
      error: error.message
    });
  }
});


// -----------------------------------------------------
// СОЗДАТЬ ОБЪЕКТ
// POST /contracts/objects
// -----------------------------------------------------

app.post("/contracts/objects", async (req, res) => {

  const client = await pool.connect();


  try {

    const body = req.body || {};


    const text = value => {

      const s =
        String(
          value === null ||
          value === undefined
            ? ""
            : value
        ).trim();


      return s || null;

    };


    const number = value => {

      if (
        value === null ||
        value === undefined ||
        value === ""
      ) {
        return null;
      }


      const n =
        Number(
          String(value)
            .replace(/\s/g, "")
            .replace(",", ".")
        );


      return Number.isFinite(n)
        ? n
        : null;

    };


    const objectName =
      text(body.object_name);


    if (!objectName) {

      return res.status(400).json({
        success: false,
        error: "Объект не заполнен"
      });

    }


    await client.query("BEGIN");


    /*
     * Чтобы два пользователя одновременно
     * не получили одинаковый OB.
     */

    await client.query(`
      SELECT pg_advisory_xact_lock(
        hashtext('architecture_objects_ob_id')
      )
    `);


    const nextResult =
      await client.query(`
        SELECT
          COALESCE(
            MAX(
              NULLIF(
                regexp_replace(
                  ob_id,
                  '\\D',
                  '',
                  'g'
                ),
                ''
              )::bigint
            ),
            0
          ) + 1 AS next_no

        FROM architecture.objects
      `);


    const nextNo =
      Number(
        nextResult.rows[0].next_no
      );


    const obId =
      "OB" + nextNo;


    const result =
      await client.query(
        `
        INSERT INTO architecture.objects (

          ob_id,
          object_no,
          division,
          region,
          customer_type,

          object_name,
          object_location,
          object_description,
          customer_name,

          start_date,
          end_date,

          google_map_link,

          contract_no,
          contract_date,
          contract_link,
          contract_sum

        )
        VALUES (

          $1,$2,$3,$4,$5,
          $6,$7,$8,$9,
          $10,$11,$12,
          $13,$14,$15,$16

        )

        RETURNING *
        `,
        [

          obId,

          number(body.object_no),

          text(body.division),

          text(body.region),

          text(body.customer_type),

          objectName,

          text(body.object_location),

          text(body.object_description),

          text(body.customer_name),

          text(body.start_date),

          text(body.end_date),

          text(body.google_map_link),

          text(body.contract_no),

          text(body.contract_date),

          text(body.contract_link),

          number(body.contract_sum)

        ]
      );


    await client.query("COMMIT");


    return res.json({
      success: true,
      row: result.rows[0]
    });


  } catch (error) {

    try {
      await client.query("ROLLBACK");
    } catch (_) {}


    console.error(
      "CONTRACT OBJECT CREATE ERROR:",
      error
    );


    return res.status(500).json({
      success: false,
      error: error.message
    });


  } finally {

    client.release();

  }

});



// -----------------------------------------------------
// ВСЕ ДАННЫЕ ОДНОГО ОБЪЕКТА
//
// OB -> documents
// DS -> year_amounts
// DS -> guarantees
//
// OB -> object_status
// OB -> commissioning_acts
// OB -> subcontracts
//
// GET /contracts/object/OB1
// -----------------------------------------------------
 

app.get("/contracts/debug-db", async (req, res) => {
  try {
    const info = await pool.query(`
      SELECT
        current_database() AS database_name,
        current_user AS user_name,
        inet_server_addr() AS server_ip,
        inet_server_port() AS server_port
    `);

    const columns = await pool.query(`
      SELECT
        ordinal_position,
        column_name,
        data_type
      FROM information_schema.columns
      WHERE table_schema = 'architecture'
        AND table_name = 'v_architecture_join'
      ORDER BY ordinal_position
    `);

    res.json({
      success: true,
      database: info.rows[0],
      columns: columns.rows
    });

  } catch (error) {
    res.status(500).json({
      success: false,
      error: error.message
    });
  }
});

// =====================================================
// ДАННЫЕ ОДНОГО ОБЪЕКТА
// ИСТОЧНИК: architecture.v_architecture_join
// =====================================================

app.get(
  "/contracts/object/:obId",

  async (req, res) => {
    try {

      const obId =
        String(req.params.obId || "").trim();

      if (!obId) {
        return res.status(400).json({
          success: false,
          error: "obId пустой"
        });
      }


      const result = await pool.query(
        `
        SELECT *
        FROM architecture.v_architecture_join
        WHERE ob_id = $1
        ORDER BY
          ds_id NULLS LAST,
          amount_year NULLS LAST,
          sg_id NULLS LAST,
          bg_id NULLS LAST,
          st_id NULLS LAST,
          akt_id NULLS LAST,
          sp_id NULLS LAST
        `,
        [obId]
      );


      const rows = result.rows || [];

      if (!rows.length) {
        return res.status(404).json({
          success: false,
          error: "Объект не найден"
        });
      }


      // -------------------------
      // УНИКАЛЬНЫЕ СТРОКИ
      // -------------------------

      function uniqueBy(list, key) {

        const map = new Map();

        for (const row of list) {

          const value = row[key];

          if (
            value === null ||
            value === undefined ||
            value === ""
          ) {
            continue;
          }

          if (!map.has(String(value))) {
            map.set(String(value), row);
          }
        }

        return Array.from(map.values());
      }


      // -------------------------
      // ОБЪЕКТ
      // -------------------------

      const first = rows[0];

      const object = {
        ob_id: first.ob_id,
        object_no: first.object_no,
        division: first.division,
        region: first.region,
        customer_type: first.customer_type,

        object_name: first.object_name,
        object_location: first.object_location,
        object_description: first.object_description,
        customer_name: first.customer_name,

        start_date: first.start_date,
        end_date: first.end_date,

        google_map_link: first.google_map_link,

        contract_no: first.contract_no,
        contract_date: first.contract_date,
        contract_link: first.contract_link,
        contract_sum: first.contract_sum
      };


      // -------------------------
      // ДОПИКИ
      // -------------------------

      const documents =
        uniqueBy(rows, "ds_id")
          .map(r => ({
            ds_id: r.ds_id,
            ob_id: r.ob_id,

            addendum_no: r.addendum_no,
            addendum_date: r.addendum_date,
            addendum_link: r.addendum_link,

            document_type: r.document_type,
            is_actual_amount: r.is_actual_amount
          }));


      // -------------------------
      // ГОД / СУММА
      // -------------------------

      const year_amounts =
        uniqueBy(rows, "sg_id")
          .map(r => ({
            sg_id: r.sg_id,
            ds_id: r.ds_id,

            amount_year: r.amount_year,
            amount: r.amount
          }));


      // -------------------------
      // ГАРАНТИИ
      // -------------------------

      const guarantees =
        uniqueBy(rows, "bg_id")
          .map(r => ({
            bg_id: r.bg_id,
            ds_id: r.ds_id,

            security_subject:
              r.security_subject ?? r["Предмет обеспечения"],

            rate:
              r.rate ?? r["Ставка"],

            amount:
              r.security_amount ?? r["Сумма обеспечения"],

            guarantee_type:
              r.guarantee_type ?? r["Вид обеспечения"] ?? r["Вид"],

            premium:
              r.premium ?? r["Премия"],

            security_status:
              r.security_status ?? r["Статус Обеспечения"],

            effective_date:
              r.effective_date ?? r["Дата вступления в силу"],

            term_workdays:
              r.term_workdays ?? r["Срок, раб.дней"],

            deadline_date:
              r.deadline_date ?? r["Дедлайн Дата"],

            deadline_days:
              r.deadline_days ?? r["Дедлайн Дней"],

            guarantor:
              r.guarantor ?? r["Гарант"],

            pdf_link:
              r.pdf_link ?? r["PDF"],

            actual_security_date:
              r.actual_security_date ?? r["Факт дата обеспеч"] ?? r["Факт дата"],

            security_days_delta:
              r.security_days_delta ?? r["Обеспечено (+)раньше/(-)позже"] ?? r["Обеспечено"],

            comments:
              r.comments ?? r["Комменты"] ?? r["Комментарий"]
          }));


      // -------------------------
      // СТАТУС
      // -------------------------

      const object_status =
        uniqueBy(rows, "st_id")
          .map(r => ({
            st_id: r.st_id,
            ob_id: r.ob_id,

            status: r.status,
            project_manager: r.project_manager,
            pto_engineer: r.pto_engineer,
            has_subcontract: r.has_subcontract,

            psd_link: r.psd_link,
            approved_vdc_estimate:
              r.approved_vdc_estimate,

            expert_conclusion:
              r.expert_conclusion,

            approved_gpr_gp:
              r.approved_gpr_gp,

            approved_ppr:
              r.approved_ppr,

            responsible_order:
              r.responsible_order,

            construction_ticket:
              r.construction_ticket,

            work_permit:
              r.work_permit,

            avr_accumulator_gp:
              r.avr_accumulator_gp,

            changed_date:
              r.changed_date
          }));


      // -------------------------
      // АКТ ВВОДА
      // -------------------------

      const commissioning_acts =
        uniqueBy(rows, "akt_id")
          .map(r => ({
            akt_id: r.akt_id,
            ob_id: r.ob_id,

            commissioning_status:
              r.commissioning_status,

            commissioning_act:
              r.commissioning_act,

            in_depository:
              r.in_depository
          }));


      // -------------------------
      // СУБПОДРЯД
      // -------------------------

      const subcontracts =
        uniqueBy(rows, "sp_id")
          .map(r => ({
            sp_id: r.sp_id,
            ob_id: r.ob_id,

            subcontractor:
              r.subcontractor,

            contract_no:
              r.contract_no_sp,

            contract_date:
              r.contract_date_sp,

            contract_link:
              r.contract_link_sp,

            estimate:
              r.estimate,

            general_contractor_pct:
              r.general_contractor_pct,

            contract_sum:
              r.contract_sum_sp,

            approved_gpr_sp:
              r.approved_gpr_sp,

            avr_accumulator_sp:
              r.avr_accumulator_sp,

            role_name:
              r.role_name,

            group_name:
              r.group_name,

            subcontract_contract_1:
              r.subcontract_contract_1,

            subcontract_contract_2:
              r.subcontract_contract_2,

            subcontract_contract_3:
              r.subcontract_contract_3
          }));


      return res.json({
        success: true,

        object,
        documents,
        year_amounts,
        guarantees,
        object_status,
        commissioning_acts,
        subcontracts,

        // полный JOIN тоже оставляем,
        // если потом понадобится
        rows
      });


    } catch (error) {

      console.error(
        "CONTRACT OBJECT DETAIL ERROR:",
        error
      );

      return res.status(500).json({
        success: false,
        error: error.message
      });
    }
  }
);

// -----------------------------------------------------
// ОТЧЕТ
// ТОЛЬКО v_big_table
// -----------------------------------------------------

// =====================================================
// ОТЧЕТ
// ИСТОЧНИК: architecture.v_architecture_join
// =====================================================

app.get("/contracts/report", async (req, res) => {
  try {

    const result = await pool.query(`
      SELECT *
      FROM architecture.v_architecture_join
    `);

    return res.json({
      success: true,
      rows: result.rows
    });

  } catch (error) {

    console.error(
      "CONTRACT REPORT ERROR:",
      error
    );

    return res.status(500).json({
      success: false,
      error: error.message
    });
  }
});

// =====================================================
// ЛЗК — страница "Заявка на ТМЦ"
// ДОБАВИТЬ В server.js ПЕРЕД app.listen(...)
// =====================================================


// -----------------------------------------------------
// 1. Справочники для страницы:
//    - список объектов
//    - список сотрудников ПТО
// -----------------------------------------------------
app.get("/lzk/request-print/refs", async (req, res) => {
  try {
    const [objectsQ, ptoQ] = await Promise.all([

      /*
        Проекты для страницы "Заявка на ТМЦ".

        ВАЖНО:
        - берем только СОГЛАСОВАННЫЕ заявки IDZLZK;
        - название объекта берем ТОЛЬКО из lzk.limits.object_name
          через связь по IDLZK;
        - r.object_name НЕ используем вообще.

        Поэтому старое ручное значение "жем" из lzk.requests
        больше не может попасть в выпадающий список.
      */
      pool.query(`
        SELECT DISTINCT trim(l.object_name) AS object_name
        FROM lzk.requests r
        JOIN lzk.limits l
          ON l.idlzk = r.idlzk
        WHERE lower(trim(COALESCE(r.pto_status, '')))
              IN ('согласован', 'согласовано')
          AND COALESCE(trim(l.object_name), '') <> ''
        ORDER BY trim(l.object_name)
      `),

      pool.query(`
        SELECT
          login,
          trim(
            concat_ws(
              ' ',
              NULLIF(trim(last_name), ''),
              NULLIF(trim(first_name), ''),
              NULLIF(trim(middle_name), '')
            )
          ) AS full_name
        FROM public.users
        WHERE COALESCE(is_active, true) = true
          AND lower(trim(COALESCE(role_lzk, ''))) IN ('pto', 'пто')
        ORDER BY last_name, first_name, middle_name, login
      `)

    ]);

    return res.json({
      success: true,
      objects: objectsQ.rows.map(r => r.object_name),
      pto: ptoQ.rows
    });

  } catch (e) {
    console.error("LZK REQUEST PRINT REFS ERROR:", e);

    return res.status(500).json({
      success: false,
      error: e.message
    });
  }
});


// -----------------------------------------------------
// 2. Данные таблицы печатной заявки
//
// ОСНОВНАЯ СТРОКА = IDLZK
//
// Одобрено без ЛЗК
// = lzk.limits.fact_received
// = ваше поле "Фактически одобрено склад"
//
// Одобрено через ЛЗК до выбранной даты
// = сумма fact_qty всех согласованных ZLZK
//   по этому IDLZK, где pto_date <= выбранной даты
// -----------------------------------------------------
app.get("/lzk/request-print/data", async (req, res) => {
  try {
    const objectName = lzkText(req.query.object);
    const dateFrom = lzkText(req.query.date_from);
    const dateTo = lzkText(req.query.date_to);

    if (!objectName) {
      return res.status(400).json({
        success: false,
        error: "Не выбран проект"
      });
    }

    if (!dateFrom || !dateTo) {
      return res.status(400).json({
        success: false,
        error: "Не указан период"
      });
    }

    /*
      ВАЖНО:
      1 строка отчета = 1 отдельная заявка IDZLZK.
      IDLZK используется только для связи заявки с лимитом.

      "Срок поставки" берем из lzk.requests.deadline —
      это дедлайн, который инициатор указал при создании заявки
      на странице ЛЗК / Лимиты.
    */
    const q = await pool.query(`
      WITH approved_requests AS (
        SELECT
          r.idzlzk,
          r.idlzk,
          r.object_name,
          r.constructive_name,
          r.material_name,
          r.unit,
          COALESCE(r.fact_qty, 0) AS fact_qty,
          r.pto_date,
          r.deadline,
          r.note,

          COALESCE(l.plan_qty, 0) AS plan_qty,
          COALESCE(l.fact_received, 0) AS fact_received

        FROM lzk.requests r

        JOIN lzk.limits l
          ON l.idlzk = r.idlzk

        WHERE lower(trim(r.object_name)) = lower(trim($1))
          AND lower(trim(COALESCE(r.pto_status, '')))
              IN ('согласован', 'согласовано')
      ),

      period_rows AS (
        SELECT
          a.*,

          -- Накопительно согласовано через ЛЗК ДО начала периода.
          COALESCE((
            SELECT SUM(x.fact_qty)
            FROM approved_requests x
            WHERE x.idlzk = a.idlzk
              AND x.pto_date < $2::date
          ), 0) AS approved_via_lzk,

          -- Накопительно внутри текущего периода
          -- до конкретной заявки IDZLZK включительно.
          COALESCE((
            SELECT SUM(x.fact_qty)
            FROM approved_requests x
            WHERE x.idlzk = a.idlzk
              AND x.pto_date >= $2::date
              AND x.pto_date < ($3::date + INTERVAL '1 day')
              AND (
                x.pto_date < a.pto_date
                OR (
                  x.pto_date = a.pto_date
                  AND NULLIF(regexp_replace(x.idzlzk, '\\D', '', 'g'), '')::bigint
                      <= NULLIF(regexp_replace(a.idzlzk, '\\D', '', 'g'), '')::bigint
                )
              )
          ), 0) AS approved_period_running

        FROM approved_requests a

        WHERE a.pto_date >= $2::date
          AND a.pto_date < ($3::date + INTERVAL '1 day')
      )

      SELECT
        p.idzlzk,
        p.idlzk,

        p.object_name AS object,
        p.constructive_name AS constructive,
        p.material_name AS tmc_name,
        p.unit,

        p.plan_qty AS plan,
        p.fact_received AS approved_without_lzk,

        p.approved_via_lzk,

        -- Количество именно этой отдельной заявки IDZLZK.
        p.fact_qty AS approved_via_lzk_period,

        (
          p.plan_qty
          - p.fact_received
          - p.approved_via_lzk
          - p.approved_period_running
        ) AS remaining,

        to_char(p.deadline, 'YYYY-MM-DD') AS deadline,
        COALESCE(p.note, '') AS note

      FROM period_rows p

      ORDER BY
        p.pto_date,
        NULLIF(regexp_replace(p.idzlzk, '\\D', '', 'g'), '')::bigint,
        p.idzlzk
    `, [
      objectName,
      dateFrom,
      dateTo
    ]);

    return res.json({
      success: true,
      rows: q.rows
    });

  } catch (e) {
    console.error("LZK REQUEST PRINT DATA ERROR:", e);

    return res.status(500).json({
      success: false,
      error: e.message
    });
  }
});


// Отчет по пулам: только чтение. Суммы привязаны к allocations, а не ко всей заявке.
app.get('/draft-funding-report', async (req, res) => {
  try {
    res.set('Cache-Control', 'no-store');
    const login = String(req.query.login || '').trim().toLowerCase();
    if (!login) return res.status(401).json({success:false,error:'Укажите логин'});
    const user = await pool.query("SELECT role_ft FROM public.users WHERE lower(trim(login))=$1 LIMIT 1", [login]);
    if (!user.rowCount) return res.status(403).json({success:false,error:'Пользователь не найден'});
    const all = ['s_zhasulan','a_zaitova','v_shevchenko','k_marat','k_ermek','b_erkin','k_arailym'].includes(login)
      || ['admin','админ','администратор'].includes(String(user.rows[0].role_ft || '').trim().toLowerCase());
    const result = await pool.query(`
      WITH heads AS (
        SELECT DISTINCT ON (i.zvk_row_id) i.zvk_row_id, h.*
        FROM public.request_items i JOIN public.request_head h ON h.id=i.request_id
        WHERE i.zvk_row_id IS NOT NULL
        ORDER BY i.zvk_row_id, h.id DESC
      ), bindings AS (
        SELECT a.funding_pool_id, a.zvk_row_id, a.amount
        FROM public.zvk_funding_pool_allocations a
        UNION ALL
        SELECT zs.funding_pool_id, cur.zvk_row_id, COALESCE(cur.to_pay,0)
        FROM public.zvk_status zs JOIN public.ft_zvk_current_v2 cur ON cur.zvk_row_id=zs.zvk_row_id
        WHERE zs.funding_pool_id IS NOT NULL AND NOT EXISTS (
          SELECT 1 FROM public.zvk_funding_pool_allocations a WHERE a.zvk_row_id=zs.zvk_row_id
        )
      ), states AS (
        SELECT a.*, cur.zvk_row_id IS NULL AS missing,
          lower(trim(COALESCE(cur.is_paid,'')))='да' AS paid,
          lower(trim(COALESCE(cur.request_flag,'')))='обнуление'
            OR lower(trim(COALESCE(cur.registry_flag,'')))='обнуление' AS reset,
          lower(trim(COALESCE(h.approve_ermek_status,''))) IN ('да','согласовано','утверждено') AS approved,
          'отклонено' IN (lower(trim(COALESCE(h.acc_zhas_status,''))),
            lower(trim(COALESCE(h.acc_zhasulan_status,''))),lower(trim(COALESCE(h.acc_zaitova_status,''))),
            lower(trim(COALESCE(h.acc_ermek_status,''))),lower(trim(COALESCE(h.approve_ermek_status,'')))) AS rejected,
          lower(trim(COALESCE(cur.registry_flag,'')))='да' OR h.id IS NOT NULL
            OR EXISTS(SELECT 1 FROM public.registry_items gi WHERE gi.zvk_row_id=a.zvk_row_id) AS in_registry
        FROM bindings a LEFT JOIN public.ft_zvk_current_v2 cur ON cur.zvk_row_id=a.zvk_row_id
        LEFT JOIN heads h ON h.zvk_row_id=a.zvk_row_id
      ), usage AS (
        SELECT funding_pool_id,
          COALESCE(sum(amount) FILTER(WHERE paid),0) AS paid,
          COALESCE(sum(amount) FILTER(WHERE NOT paid AND NOT reset AND NOT rejected AND in_registry AND NOT missing),0) AS registry,
          COALESCE(sum(amount) FILTER(WHERE NOT paid AND NOT reset AND NOT rejected AND in_registry AND approved AND NOT missing),0) AS approved,
          count(*) FILTER(WHERE missing) AS missing
        FROM states GROUP BY funding_pool_id
      ), children AS (
        SELECT parent_pool_id, sum(amount) AS amount FROM public.draft_funding_pool
        WHERE is_active=true AND parent_pool_id IS NOT NULL GROUP BY parent_pool_id
      ), balances AS (
        SELECT p.id, p.legal_entity,p.source_name,p.money_type,p.beneficiary_login,p.object_name,
          CASE WHEN p.parent_pool_id IS NULL AND COALESCE(trim(p.object_name),'')='' THEN 'Нет' ELSE 'Да' END AS distributed,
          p.amount - CASE WHEN p.parent_pool_id IS NULL AND COALESCE(trim(p.object_name),'')='' THEN COALESCE(c.amount,0) ELSE 0 END
            - COALESCE(u.paid,0) AS balance,
          COALESCE(u.registry,0) AS registry, COALESCE(u.approved,0) AS approved,
          COALESCE(u.missing,0) AS missing
        FROM public.draft_funding_pool p LEFT JOIN children c ON c.parent_pool_id=p.id
        LEFT JOIN usage u ON u.funding_pool_id=p.id
        WHERE p.is_active=true AND ($1::boolean OR lower(trim(COALESCE(p.beneficiary_login,'')))=$2)
      )
      SELECT *, balance-approved AS after_approved, balance-registry AS free
      FROM balances WHERE distributed='Да' OR balance<>0 OR registry<>0 OR missing<>0
      ORDER BY legal_entity,source_name,money_type,beneficiary_login,object_name,id
    `,[all,login]);
    res.json({success:true,rows:result.rows,scope:all?'all':'own',updated_at:new Date().toISOString()});
  } catch(e) {
    console.error('POOLS REPORT ERROR',e);
    res.status(500).json({success:false,error:'Не удалось получить отчет по пулам. Проверьте журнал сервера.'});
  }
});

app.get("/draft-funding-pools", async (req, res) => {
  try {
    const result = await pool.query(`
      SELECT *
      FROM public.draft_funding_pool
      WHERE is_active = true
      ORDER BY legal_entity, source_name, money_type, object_name
    `);

    res.json({
      success: true,
      rows: result.rows
    });

  } catch (e) {
    console.error("DRAFT FUNDING POOLS ERROR:", e);

    res.status(500).json({
      success: false,
      error: e.message
    });
  }
});



// =====================================================
// ПУЛЫ ДЛЯ ВЫБОРА В ФИНАНСОВОЙ ТАБЛИЦЕ
// Фильтр: ЮрЛицо + Объект.
// Возвращаются только реально распределённые дочерние пулы.
// =====================================================

app.get("/draft-funding-pools/options", async (req, res) => {
  try {
    const legalEntity = String(req.query.legal_entity || "").trim();
    const objectName = String(req.query.object || "").trim();
    const login = String(req.query.login || "").trim();
    const rowId = Number(req.query.zvk_row_id || 0) || null;

    if (!legalEntity || !objectName || !login) {
      return res.json({ success:true, rows:[] });
    }

    const q = await pool.query(`
      SELECT
        p.id,
        p.parent_pool_id,
        p.legal_entity,
        p.source_name,
        p.money_type,
        p.object_name,
        p.beneficiary_login,
        p.amount::numeric AS amount,

        COALESCE((
          SELECT SUM(a.amount)
          FROM public.zvk_funding_pool_allocations a
          WHERE a.funding_pool_id = p.id
            AND ($3::bigint IS NULL OR a.zvk_row_id <> $3::bigint)
        ), 0)::numeric AS used_other,

        GREATEST(
          p.amount
          - COALESCE((
              SELECT SUM(a.amount)
              FROM public.zvk_funding_pool_allocations a
              WHERE a.funding_pool_id = p.id
                AND ($3::bigint IS NULL OR a.zvk_row_id <> $3::bigint)
            ), 0),
          0
        )::numeric AS available_amount,

        COALESCE((
          SELECT a.amount
          FROM public.zvk_funding_pool_allocations a
          WHERE a.funding_pool_id = p.id
            AND a.zvk_row_id = $3::bigint
          LIMIT 1
        ), 0)::numeric AS current_amount,

        EXISTS(
          SELECT 1
          FROM public.zvk_funding_pool_allocations a
          WHERE a.funding_pool_id = p.id
            AND a.zvk_row_id = $3::bigint
        ) AS is_selected

      FROM public.draft_funding_pool p
      WHERE p.is_active = true
        AND p.parent_pool_id IS NOT NULL
        AND lower(trim(COALESCE(p.legal_entity, ''))) = lower(trim($1))
        AND lower(trim(COALESCE(p.object_name, ''))) = lower(trim($2))
        AND lower(trim(COALESCE(p.beneficiary_login, ''))) = lower(trim($4))
      ORDER BY p.amount ASC, p.source_name, p.money_type, p.id
    `, [legalEntity, objectName, rowId, login]);

    return res.json({ success:true, rows:q.rows });
  } catch (e) {
    console.error("DRAFT FUNDING OPTIONS ERROR:", e);
    return res.status(500).json({ success:false, error:e.message });
  }
});

// Сохраняет распределение одной строки ZFT по нескольким пулам.
// Пользователь только отмечает пулы. Система сама берёт сначала меньший остаток
// полностью, а последний пул использует частично.
app.post("/zvk-funding-pools/save", async (req, res) => {
  const client = await pool.connect();

  try {
    const rid = Number(req.body?.zvk_row_id || 0);
    const actor = String(req.body?.login || "").trim();
    const requestedIds = Array.isArray(req.body?.pool_ids)
      ? [...new Set(req.body.pool_ids.map(Number).filter(x => Number.isInteger(x) && x > 0))]
      : [];

    if (!rid) {
      return res.status(400).json({ success:false, error:"zvk_row_id required" });
    }

    if (!actor) {
      return res.status(400).json({ success:false, error:"login required" });
    }

    const adminOk =
      isTruthy(req.body?.is_admin) ||
      isTruthy(req.body?.is_all) ||
      isTruthy(req.body?.can_edit_all) ||
      ["b_erkin", "s_zhasulan", "k_ermek", "a_zaitova", "t_serik"].includes(actor.toLowerCase());

    if (!adminOk) {
      const ok = await canEditRowByLogin(client, rid, actor);
      if (!ok) {
        return res.status(403).json({ success:false, error:"NO_RIGHTS_THIS_ROW" });
      }
    }

    await client.query("BEGIN");

    const rowQ = await client.query(`
      SELECT
        z.id,
        z.to_pay,
        z.request_flag,
        f.legal_entity,
        f."object" AS object_name
      FROM public.zvk z
      JOIN public.ft f ON f.id_ft = z.id_ft
      WHERE z.id = $1
      FOR UPDATE
    `, [rid]);

    if (!rowQ.rowCount) {
      throw new Error("ZVK_ROW_NOT_FOUND");
    }

    const ftRow = rowQ.rows[0];
    const requestFlag = String(ftRow.request_flag || "").trim();
    const toPay = Number(ftRow.to_pay || 0);

    // Заявка выключена/обнулена — освобождаем все пулы.
    if (requestFlag !== "Да" || toPay <= 0) {
      await client.query(
        `DELETE FROM public.zvk_funding_pool_allocations WHERE zvk_row_id = $1`,
        [rid]
      );
      await client.query("COMMIT");
      return res.json({ success:true, rows:[], allocated_total:0 });
    }

    if (!requestedIds.length) {
      await client.query("ROLLBACK");
      return res.status(400).json({
        success:false,
        error:"Выберите хотя бы один денежный пул"
      });
    }

    const poolsQ = await client.query(`
      SELECT
        p.id,
        p.legal_entity,
        p.source_name,
        p.money_type,
        p.object_name,
        p.beneficiary_login,
        p.amount::numeric AS pool_amount,

        GREATEST(
          p.amount
          - COALESCE((
              SELECT SUM(a.amount)
              FROM public.zvk_funding_pool_allocations a
              WHERE a.funding_pool_id = p.id
                AND a.zvk_row_id <> $2
            ), 0),
          0
        )::numeric AS available_amount

      FROM public.draft_funding_pool p
      WHERE p.id = ANY($1::bigint[])
        AND p.is_active = true
        AND p.parent_pool_id IS NOT NULL
      ORDER BY p.amount ASC, p.id ASC
      FOR UPDATE
    `, [requestedIds, rid]);

    if (poolsQ.rowCount !== requestedIds.length) {
      await client.query("ROLLBACK");
      return res.status(400).json({
        success:false,
        error:"Один из выбранных пулов не найден или уже не активен"
      });
    }

    const legalKey = String(ftRow.legal_entity || "").trim().toLowerCase();
    const objectKey = String(ftRow.object_name || "").trim().toLowerCase();

    for (const p of poolsQ.rows) {
      if (
        String(p.legal_entity || "").trim().toLowerCase() !== legalKey ||
        String(p.object_name || "").trim().toLowerCase() !== objectKey ||
        String(p.beneficiary_login || "").trim().toLowerCase() !== actor.toLowerCase()
      ) {
        await client.query("ROLLBACK");
        return res.status(400).json({
          success:false,
          error:"Выбранный пул не соответствует ЮрЛицу, Объекту или логину инициатора"
        });
      }
    }

    // Сначала используем меньшие доступные суммы полностью.
    const poolsSorted = [...poolsQ.rows].sort((a,b) => {
      const av = Number(a.available_amount || 0);
      const bv = Number(b.available_amount || 0);
      if (av !== bv) return av - bv;
      return Number(a.id) - Number(b.id);
    });

    const totalAvailable = poolsSorted.reduce(
      (s,p) => s + Number(p.available_amount || 0),
      0
    );

    if (totalAvailable + 0.000001 < toPay) {
      await client.query("ROLLBACK");
      return res.status(400).json({
        success:false,
        error:
          "Недостаточно суммы в выбранных пулах. Доступно: " +
          totalAvailable.toLocaleString("ru-RU", {
            minimumFractionDigits:2,
            maximumFractionDigits:2
          })
      });
    }

    let remaining = toPay;
    const allocations = [];

    for (const p of poolsSorted) {
      if (remaining <= 0.000001) break;

      const available = Number(p.available_amount || 0);
      const take = Math.min(available, remaining);

      if (take > 0.000001) {
        allocations.push({
          funding_pool_id: Number(p.id),
          source_name: p.source_name,
          money_type: p.money_type,
          amount: Math.round((take + Number.EPSILON) * 100) / 100
        });

        remaining -= take;
      }
    }

    if (remaining > 0.009) {
      await client.query("ROLLBACK");
      return res.status(400).json({
        success:false,
        error:"Не удалось полностью распределить сумму К оплате"
      });
    }

    await client.query(
      `DELETE FROM public.zvk_funding_pool_allocations WHERE zvk_row_id = $1`,
      [rid]
    );

    for (const a of allocations) {
      await client.query(`
        INSERT INTO public.zvk_funding_pool_allocations
          (zvk_row_id, funding_pool_id, amount, created_by, created_at, updated_at)
        VALUES
          ($1, $2, $3, $4, NOW(), NOW())
      `, [rid, a.funding_pool_id, a.amount, actor]);
    }

    // Источник Объект и Тип сохраняем отдельно.
    const actualSourceNames = [
      ...new Set(
        allocations
          .map(a => String(a.source_name || "").trim())
          .filter(Boolean)
      )
    ];

    const actualMoneyTypes = [
      ...new Set(
        allocations
          .map(a => String(a.money_type || "").trim())
          .filter(Boolean)
      )
    ];

    const sourceObjectValue = actualSourceNames.length
      ? actualSourceNames.join(" + ")
      : null;

    const moneyTypeValue = actualMoneyTypes.length
      ? actualMoneyTypes.join(" + ")
      : null;

    await client.query(`
      INSERT INTO public.zvk_status
        (zvk_row_id, status_time, src_d, src_o, money_type)
      VALUES
        ($1, NOW(), $2, $3, $4)
      ON CONFLICT (zvk_row_id)
      DO UPDATE SET
        status_time = NOW(),
        src_d = EXCLUDED.src_d,
        src_o = EXCLUDED.src_o,
        money_type = EXCLUDED.money_type
    `, [
      rid,
      String(ftRow.legal_entity || "").trim() || null,
      sourceObjectValue,
      moneyTypeValue
    ]);

    await client.query("COMMIT");

    return res.json({
      success:true,
      allocated_total:toPay,
      rows:allocations
    });

  } catch (e) {
    try { await client.query("ROLLBACK"); } catch (_) {}
    console.error("ZVK FUNDING POOLS SAVE ERROR:", e);
    return res.status(500).json({ success:false, error:e.message });
  } finally {
    client.release();
  }
});

app.get("/draft-funding-summary", async (req, res) => {
  try {
    const result = await pool.query(`
      WITH alloc AS (
        SELECT
          a.funding_pool_id,

          COALESCE(SUM(a.amount) FILTER (
            WHERE lower(trim(COALESCE(cur.request_flag, ''))) <> lower('Обнуление')
          ), 0)::numeric AS ft_amount,

          COALESCE(SUM(a.amount) FILTER (
            WHERE trim(COALESCE(cur.is_paid, '')) = 'Да'
              AND lower(trim(COALESCE(cur.request_flag, ''))) <> lower('Обнуление')
          ), 0)::numeric AS paid_since_launch,

          COALESCE(SUM(a.amount) FILTER (
            WHERE (trim(COALESCE(cur.registry_flag, '')) = 'Да'
              OR EXISTS (SELECT 1 FROM public.request_items ri WHERE ri.zvk_row_id = cur.zvk_row_id)
              OR EXISTS (SELECT 1 FROM public.registry_items gi WHERE gi.zvk_row_id = cur.zvk_row_id))
              AND trim(COALESCE(cur.is_paid, '')) <> 'Да'
              AND lower(trim(COALESCE(cur.request_flag, ''))) <> lower('Обнуление')
          ), 0)::numeric AS registry_amount,

          COALESCE(SUM(a.amount) FILTER (
            WHERE trim(COALESCE(cur.request_flag, '')) = 'Да'
              AND trim(COALESCE(cur.registry_flag, '')) <> 'Да'
              AND trim(COALESCE(cur.is_paid, '')) <> 'Да'
          ), 0)::numeric AS request_amount

        FROM public.zvk_funding_pool_allocations a
        JOIN public.ft_zvk_current_v2 cur
          ON cur.zvk_row_id = a.zvk_row_id
        GROUP BY a.funding_pool_id
      ),

      ops AS (
        SELECT
          o.pool_id,

          COALESCE(SUM(o.amount) FILTER (
            WHERE o.operation_type = 'RESERVE'
          ), 0)::numeric AS reserved_amount,

          COALESCE(SUM(o.amount) FILTER (
            WHERE o.operation_type = 'PAYMENT'
          ), 0)::numeric AS paid_amount,

          COALESCE(SUM(o.amount) FILTER (
            WHERE o.operation_type = 'RELEASE'
          ), 0)::numeric AS released_amount,

          COALESCE(SUM(o.amount) FILTER (
            WHERE o.operation_type = 'IN'
          ), 0)::numeric AS incoming_amount,

          COALESCE(SUM(o.amount) FILTER (
            WHERE o.operation_type = 'ADJUST'
          ), 0)::numeric AS adjust_amount

        FROM public.draft_funding_operation o
        GROUP BY o.pool_id
      )

      SELECT
        p.id,
        p.legal_entity,
        p.source_name,
        p.money_type,
        p.object_name,
        p.beneficiary_login,
        p.amount AS pool_amount,

        COALESCE(a.ft_amount, 0)::numeric AS ft_amount,

        (
          p.amount - COALESCE(a.ft_amount, 0)
        )::numeric AS ft_balance,

        COALESCE(a.paid_since_launch, 0)::numeric AS paid_since_launch,
        COALESCE(a.registry_amount, 0)::numeric AS registry_amount,
        COALESCE(a.request_amount, 0)::numeric AS request_amount,

        COALESCE(o.reserved_amount, 0)::numeric AS reserved_amount,
        COALESCE(o.paid_amount, 0)::numeric AS paid_amount,
        COALESCE(o.released_amount, 0)::numeric AS released_amount,
        COALESCE(o.incoming_amount, 0)::numeric AS incoming_amount,
        COALESCE(o.adjust_amount, 0)::numeric AS adjust_amount,

        (
          p.amount
          + COALESCE(o.incoming_amount, 0)
          + COALESCE(o.adjust_amount, 0)
          + COALESCE(o.released_amount, 0)
          - COALESCE(o.reserved_amount, 0)
          - COALESCE(o.paid_amount, 0)
        )::numeric AS available_amount

      FROM public.draft_funding_pool p

      LEFT JOIN alloc a
        ON a.funding_pool_id = p.id

      LEFT JOIN ops o
        ON o.pool_id = p.id

      WHERE p.is_active = true

      ORDER BY
        p.legal_entity,
        p.source_name,
        p.money_type,
        p.object_name
    `);

    return res.json({
      success: true,
      rows: result.rows
    });

  } catch (e) {
    console.error("DRAFT FUNDING SUMMARY ERROR:", e);

    return res.status(500).json({
      success: false,
      error: e.message
    });
  }
});

app.get("/draft-funding-objects", async (req, res) => {
  try {

    const result = await pool.query(`
      SELECT
        p.object_name,

        SUM(
          p.amount

          + COALESCE((
              SELECT SUM(
                CASE
                  WHEN o.operation_type = 'IN'
                    THEN o.amount

                  WHEN o.operation_type = 'ADJUST'
                    THEN o.amount

                  WHEN o.operation_type = 'RELEASE'
                    THEN o.amount

                  WHEN o.operation_type = 'RESERVE'
                    THEN -o.amount

                  WHEN o.operation_type = 'PAYMENT'
                    THEN -o.amount

                  ELSE 0
                END
              )
              FROM public.draft_funding_operation o
              WHERE o.pool_id = p.id
            ), 0)

        ) AS available_amount

      FROM public.draft_funding_pool p

      WHERE p.is_active = true

      GROUP BY p.object_name

      HAVING SUM(
        p.amount

        + COALESCE((
            SELECT SUM(
              CASE
                WHEN o.operation_type = 'IN'
                  THEN o.amount

                WHEN o.operation_type = 'ADJUST'
                  THEN o.amount

                WHEN o.operation_type = 'RELEASE'
                  THEN o.amount

                WHEN o.operation_type = 'RESERVE'
                  THEN -o.amount

                WHEN o.operation_type = 'PAYMENT'
                  THEN -o.amount

                ELSE 0
              END
            )
            FROM public.draft_funding_operation o
            WHERE o.pool_id = p.id
          ), 0)

      ) > 0

      ORDER BY p.object_name
    `);

    return res.json({
      success: true,
      rows: result.rows
    });

  } catch (e) {

    console.error("DRAFT FUNDING OBJECTS ERROR:", e);

    return res.status(500).json({
      success: false,
      error: e.message
    });
  }
});


// =====================================================
// DRAFT FUNDING — СОЗДАНИЕ ОБЩИХ ПУЛОВ И РАСПРЕДЕЛЕНИЕ
// =====================================================


// =====================================================
// ЛОГИНЫ ДЛЯ РАСПРЕДЕЛЕНИЯ ДЕНЕЖНЫХ ПУЛОВ
// Источник: public.users.login
// =====================================================
app.get("/draft-funding-logins", async (req, res) => {
  try {
    const q = await pool.query(`
      SELECT DISTINCT trim(login) AS login
      FROM public.users
      WHERE COALESCE(is_active, true) = true
        AND login IS NOT NULL
        AND trim(login) <> ''
      ORDER BY trim(login)
    `);

    return res.json({
      success: true,
      rows: q.rows
    });
  } catch (e) {
    console.error("DRAFT FUNDING LOGINS ERROR:", e);
    return res.status(500).json({
      success: false,
      error: e.message
    });
  }
});

// =====================================================
// ИСТОРИЯ ОПЕРАТИВКИ ПО ПУЛАМ
// GET /draft-funding-pools/history?login=...
// Возвращает существующие распределения и сохранённые переводы.
// Данные, удалённые до включения журнала, восстановить невозможно.
// =====================================================
app.get("/draft-funding-pools/history", async (req, res) => {
  try {
    const login = String(req.query.login || "").trim().toLowerCase();
    const allowed = ["b_erkin", "s_zhasulan", "k_ermek", "a_zaitova"];
    if (!allowed.includes(login)) {
      return res.status(403).json({ success: false, error: "Нет доступа к истории денежных пулов" });
    }

    const result = await pool.query(`
      SELECT * FROM (
        SELECT
          'Распределение'::text AS event_type,
          child.created_at,
          child.created_by AS actor_login,
          child.beneficiary_login,
          child.legal_entity,
          child.source_name,
          child.money_type,
          child.object_name,
          child.amount,
          child.id AS event_id,
          1 AS event_order
        FROM public.draft_funding_pool child
        WHERE child.parent_pool_id IS NOT NULL

        UNION ALL

        SELECT
          'Перевод между пулами'::text AS event_type,
          tr.created_at,
          tr.created_by AS actor_login,
          tr.beneficiary_login,
          COALESCE(tr.to_legal_entity, tr.from_legal_entity) AS legal_entity,
          COALESCE(source_pool.source_name, target_pool.source_name) AS source_name,
          COALESCE(source_pool.money_type, target_pool.money_type) AS money_type,
          CONCAT_WS(' → ', NULLIF(tr.from_object_name, ''), NULLIF(tr.to_object_name, '')) AS object_name,
          tr.amount,
          tr.id AS event_id,
          2 AS event_order
        FROM public.draft_funding_pool_transfer tr
        LEFT JOIN public.draft_funding_pool source_pool ON source_pool.id = tr.from_pool_id
        LEFT JOIN public.draft_funding_pool target_pool ON target_pool.id = tr.to_pool_id
      ) history
      ORDER BY created_at DESC NULLS LAST, event_order DESC, event_id DESC
      LIMIT 2000
    `);

    res.set("Cache-Control", "no-store");
    return res.json({ success: true, rows: result.rows });
  } catch (e) {
    console.error("DRAFT FUNDING HISTORY ERROR:", e);
    return res.status(500).json({ success: false, error: e.message });
  }
});

app.get("/draft-funding-pools/manage", async (req, res) => {
  try {
    const q = await pool.query(`
      SELECT
        p.id,
        p.legal_entity,
        p.source_name,
        p.money_type,
        p.amount AS total_amount,
        COALESCE(SUM(CASE WHEN c.is_active = true THEN c.amount ELSE 0 END), 0) AS allocated_amount,
        (
          p.amount
          - COALESCE(SUM(CASE WHEN c.is_active = true THEN c.amount ELSE 0 END), 0)
        ) AS unallocated_amount,
        p.created_at
      FROM public.draft_funding_pool p
      LEFT JOIN public.draft_funding_pool c
        ON c.parent_pool_id = p.id
      WHERE p.is_active = true
        AND p.parent_pool_id IS NULL
        AND COALESCE(trim(p.object_name), '') = ''
      GROUP BY
        p.id,
        p.legal_entity,
        p.source_name,
        p.money_type,
        p.amount,
        p.created_at
      ORDER BY p.created_at DESC, p.id DESC
    `);

    return res.json({ success: true, rows: q.rows });
  } catch (e) {
    console.error("DRAFT FUNDING MANAGE ERROR:", e);
    return res.status(500).json({ success: false, error: e.message });
  }
});

app.post("/draft-funding-pools/create", async (req, res) => {
  const client = await pool.connect();

  try {
    const body = req.body || {};

    const legalEntity = String(body.legal_entity || "").trim();
    const sourceName = String(body.source_name || "").trim();
    const moneyType = String(body.money_type || body.source_type || "").trim();
    const createdBy = String(body.created_by || body.login || "").trim();
    const amount = Number(body.amount);

    if (!legalEntity) {
      return res.status(400).json({ success: false, error: "ЮрЛицо не заполнено" });
    }
    if (!sourceName) {
      return res.status(400).json({ success: false, error: "Источник не заполнен" });
    }
    if (!moneyType) {
      return res.status(400).json({ success: false, error: "Тип не заполнен" });
    }
    if (!Number.isFinite(amount) || amount <= 0) {
      return res.status(400).json({ success: false, error: "Сумма должна быть больше 0" });
    }

    await client.query("BEGIN");

    // Один общий пул на комбинацию:
    // ЮрЛицо + Источник + Тип.
    // Если такой пул уже есть, новую сумму ДОБАВЛЯЕМ к нему,
    // а не создаём вторую одинаковую строку.
    const existing = await client.query(`
      SELECT id, amount
      FROM public.draft_funding_pool
      WHERE parent_pool_id IS NULL
        AND is_active = true
        AND COALESCE(trim(object_name), '') = ''
        AND lower(trim(legal_entity)) = lower(trim($1))
        AND lower(trim(source_name)) = lower(trim($2))
        AND lower(trim(money_type)) = lower(trim($3))
      ORDER BY id
      LIMIT 1
      FOR UPDATE
    `, [legalEntity, sourceName, moneyType]);

    let row;

    if (existing.rowCount) {
      const poolId = Number(existing.rows[0].id);

      const upd = await client.query(`
        UPDATE public.draft_funding_pool
        SET
          amount = COALESCE(amount, 0) + $2,
          created_by = COALESCE(NULLIF($3, ''), created_by)
        WHERE id = $1
        RETURNING *
      `, [poolId, amount, createdBy]);

      row = upd.rows[0];
    } else {
      const ins = await client.query(`
        INSERT INTO public.draft_funding_pool (
          legal_entity,
          source_name,
          money_type,
          object_name,
          amount,
          parent_pool_id,
          is_active,
          created_by,
          created_at
        )
        VALUES (
          $1, $2, $3, '', $4, NULL, true, NULLIF($5, ''), NOW()
        )
        RETURNING *
      `, [legalEntity, sourceName, moneyType, amount, createdBy]);

      row = ins.rows[0];
    }

    await client.query("COMMIT");
    kedoFinanceOnPoolChange_("/draft-funding-pools/create");

    return res.json({
      success: true,
      row,
      merged_with_existing: !!existing.rowCount
    });

  } catch (e) {
    try { await client.query("ROLLBACK"); } catch (_) {}
    console.error("DRAFT FUNDING CREATE ERROR:", e);
    return res.status(500).json({ success: false, error: e.message });
  } finally {
    client.release();
  }
});


// Изменение общего денежного пула.
// Доступ: b_erkin, s_zhasulan, k_ermek.
app.put("/draft-funding-pools/:poolId", async (req, res) => {
  const client = await pool.connect();

  try {
    const poolId = Number(req.params.poolId);
    const body = req.body || {};
    const login = String(body.login || body.created_by || "").trim().toLowerCase();
    const allowed = ["b_erkin", "s_zhasulan", "k_ermek"];

    if (!allowed.includes(login)) {
      return res.status(403).json({ success:false, error:"Нет доступа к изменению пула" });
    }

    if (!Number.isInteger(poolId) || poolId <= 0) {
      return res.status(400).json({ success:false, error:"Неверный pool_id" });
    }

    const legalEntity = String(body.legal_entity || "").trim();
    const sourceName = String(body.source_name || "").trim();
    const moneyType = String(body.money_type || body.source_type || "").trim();
    const amount = Number(body.amount);

    if (!legalEntity || !sourceName || !moneyType) {
      return res.status(400).json({ success:false, error:"Заполните ЮрЛицо, Источник и Тип" });
    }

    if (!Number.isFinite(amount) || amount <= 0) {
      return res.status(400).json({ success:false, error:"Сумма должна быть больше 0" });
    }

    await client.query("BEGIN");

    const parentQ = await client.query(`
      SELECT id
      FROM public.draft_funding_pool
      WHERE id = $1
        AND parent_pool_id IS NULL
        AND is_active = true
      FOR UPDATE
    `, [poolId]);

    if (!parentQ.rowCount) {
      await client.query("ROLLBACK");
      return res.status(404).json({ success:false, error:"Общий пул не найден" });
    }

    const allocatedQ = await client.query(`
      SELECT COALESCE(SUM(amount), 0)::numeric AS allocated_amount
      FROM public.draft_funding_pool
      WHERE parent_pool_id = $1
        AND is_active = true
    `, [poolId]);

    const allocated = Number(allocatedQ.rows[0]?.allocated_amount || 0);

    if (amount + 0.000001 < allocated) {
      await client.query("ROLLBACK");
      return res.status(400).json({
        success:false,
        error:
          "Общая сумма не может быть меньше уже распределенной суммы: " +
          allocated.toLocaleString("ru-RU", {
            minimumFractionDigits:2,
            maximumFractionDigits:2
          })
      });
    }

    const upd = await client.query(`
      UPDATE public.draft_funding_pool
      SET
        legal_entity = $2,
        source_name = $3,
        money_type = $4,
        amount = $5
      WHERE id = $1
      RETURNING *
    `, [poolId, legalEntity, sourceName, moneyType, amount]);

    // Дочерние распределения принадлежат этому же общему пулу,
    // поэтому справочные поля синхронизируем с родителем.
    await client.query(`
      UPDATE public.draft_funding_pool
      SET
        legal_entity = $2,
        source_name = $3,
        money_type = $4
      WHERE parent_pool_id = $1
    `, [poolId, legalEntity, sourceName, moneyType]);

    await client.query("COMMIT");
    kedoFinanceOnPoolChange_("/draft-funding-pools/:poolId");
    return res.json({ success:true, row:upd.rows[0] });

  } catch (e) {
    try { await client.query("ROLLBACK"); } catch (_) {}
    console.error("DRAFT FUNDING UPDATE ERROR:", e);
    return res.status(500).json({ success:false, error:e.message });
  } finally {
    client.release();
  }
});

// Полное удаление общего денежного пула.
// Удаляются родитель, дочерние распределения и связи этих пулов с ZFT.
app.delete("/draft-funding-pools/:poolId", async (req, res) => {
  const client = await pool.connect();

  try {
    const poolId = Number(req.params.poolId);
    const login = String(req.body?.login || "").trim().toLowerCase();
    const allowed = ["b_erkin", "s_zhasulan", "k_ermek"];

    if (!allowed.includes(login)) {
      return res.status(403).json({ success:false, error:"Нет доступа к удалению пула" });
    }

    if (!Number.isInteger(poolId) || poolId <= 0) {
      return res.status(400).json({ success:false, error:"Неверный pool_id" });
    }

    await client.query("BEGIN");

    const parentQ = await client.query(`
      SELECT id
      FROM public.draft_funding_pool
      WHERE id = $1
        AND parent_pool_id IS NULL
      FOR UPDATE
    `, [poolId]);

    if (!parentQ.rowCount) {
      await client.query("ROLLBACK");
      return res.status(404).json({ success:false, error:"Общий пул не найден" });
    }

    const childQ = await client.query(`
      SELECT id
      FROM public.draft_funding_pool
      WHERE parent_pool_id = $1
    `, [poolId]);

    const childIds = childQ.rows.map(r => Number(r.id)).filter(Boolean);
    const allIds = [poolId, ...childIds];

    // Удаляем связи ZFT с дочерними пулами.
    await client.query(`
      DELETE FROM public.zvk_funding_pool_allocations
      WHERE funding_pool_id = ANY($1::bigint[])
    `, [allIds]);

    // Старое одиночное поле funding_pool_id больше не должно ссылаться на удаленный пул.
    await client.query(`
      UPDATE public.zvk_status
      SET funding_pool_id = NULL
      WHERE funding_pool_id = ANY($1::bigint[])
    `, [allIds]);

    // Если есть старые операции по этим пулам — удаляем их тоже.
    await client.query(`
      DELETE FROM public.draft_funding_operation
      WHERE pool_id = ANY($1::bigint[])
    `, [allIds]);

    await client.query(`
      DELETE FROM public.draft_funding_pool
      WHERE parent_pool_id = $1
    `, [poolId]);

    await client.query(`
      DELETE FROM public.draft_funding_pool
      WHERE id = $1
    `, [poolId]);

    await client.query("COMMIT");

    return res.json({
      success:true,
      deleted_pool_id:poolId,
      deleted_child_pools:childIds.length
    });

  } catch (e) {
    try { await client.query("ROLLBACK"); } catch (_) {}
    console.error("DRAFT FUNDING DELETE ERROR:", e);
    return res.status(500).json({ success:false, error:e.message });
  } finally {
    client.release();
  }
});



// Вернуть свободную сумму дочернего пула обратно в общий родительский пул.
// Фактически уменьшаем amount дочернего пула.
// Общая сумма родителя не меняется, поэтому его "Не распределено" автоматически увеличивается.
app.post("/draft-funding-pools/:poolId/return", async (req, res) => {
  const client = await pool.connect();

  try {
    const poolId = Number(req.params.poolId);
    const amount = Number(req.body?.amount);
    const login = String(req.body?.login || "").trim().toLowerCase();
    const allowed = ["b_erkin", "s_zhasulan", "a_zaitova", "k_ermek"];

    if (!allowed.includes(login)) {
      return res.status(403).json({
        success:false,
        error:"Нет доступа к возврату суммы"
      });
    }

    if (!Number.isInteger(poolId) || poolId <= 0) {
      return res.status(400).json({
        success:false,
        error:"Неверный pool_id"
      });
    }

    if (!Number.isFinite(amount) || amount <= 0) {
      return res.status(400).json({
        success:false,
        error:"Сумма возврата должна быть больше 0"
      });
    }

    await client.query("BEGIN");

    const childQ = await client.query(`
      SELECT
        id,
        parent_pool_id,
        amount
      FROM public.draft_funding_pool
      WHERE id = $1
        AND parent_pool_id IS NOT NULL
        AND is_active = true
      FOR UPDATE
    `, [poolId]);

    if (!childQ.rowCount) {
      await client.query("ROLLBACK");
      return res.status(404).json({
        success:false,
        error:"Распределенный пул не найден"
      });
    }

    const child = childQ.rows[0];
    const childAmount = Number(child.amount || 0);

    // Использовано в ФТ: считаем только действующие распределения,
    // точно так же как в сводке пулов.
    const usedQ = await client.query(`
      SELECT COALESCE(SUM(a.amount), 0)::numeric AS used_amount
      FROM public.zvk_funding_pool_allocations a
      LEFT JOIN public.ft_zvk_current_v2 cur
        ON cur.zvk_row_id = a.zvk_row_id
      WHERE a.funding_pool_id = $1
        AND (
          cur.zvk_row_id IS NULL
          OR lower(trim(COALESCE(cur.request_flag, ''))) <> lower('Обнуление')
        )
    `, [poolId]);

    const usedAmount = Number(usedQ.rows[0]?.used_amount || 0);
    const freeAmount = Math.max(0, childAmount - usedAmount);

    if (amount > freeAmount + 0.009) {
      await client.query("ROLLBACK");
      return res.status(400).json({
        success:false,
        error:
          "Можно вернуть не больше свободного остатка: " +
          freeAmount.toLocaleString("ru-RU", {
            minimumFractionDigits:2,
            maximumFractionDigits:2
          })
      });
    }

    const newAmount = Math.max(0, childAmount - amount);

    if (newAmount <= 0.009 && usedAmount <= 0.009) {
      // Полный возврат неиспользованного дочернего пула:
      // удаляем строку распределения целиком.
      await client.query(`
        DELETE FROM public.draft_funding_pool
        WHERE id = $1
      `, [poolId]);
    } else {
      await client.query(`
        UPDATE public.draft_funding_pool
        SET amount = $2
        WHERE id = $1
      `, [poolId, newAmount]);
    }

    await client.query("COMMIT");
    kedoFinanceOnPoolChange_("/draft-funding-pools/:poolId/return");

    return res.json({
      success:true,
      pool_id:poolId,
      returned_amount:amount,
      old_amount:childAmount,
      used_amount:usedAmount,
      new_amount:newAmount,
      parent_pool_id:Number(child.parent_pool_id)
    });

  } catch (e) {
    try { await client.query("ROLLBACK"); } catch (_) {}
    console.error("DRAFT FUNDING RETURN ERROR:", e);
    return res.status(500).json({
      success:false,
      error:e.message
    });
  } finally {
    client.release();
  }
});



// =====================================================
// ПЕРЕВОД СВОБОДНОГО ОСТАТКА ИНИЦИАТОРА МЕЖДУ ДОЧЕРНИМИ ПУЛАМИ
// - обычный инициатор может переводить только свой beneficiary_login;
// - b_erkin / s_zhasulan / k_ermek могут переводить любой дочерний пул;
// - уже использованная в ФТ сумма не переносится;
// - Источник, Тип и parent_pool_id сохраняются;
// - меняются ЮрЛицо / Объект и amount дочерних строк.
// =====================================================
app.post("/draft-funding-pools/:poolId/transfer", async (req, res) => {
  const client = await pool.connect();

  try {
    const poolId = Number(req.params.poolId);
    const amount = Number(req.body?.amount);
    const login = String(req.body?.login || "").trim().toLowerCase();
    const targetLegalEntity = String(req.body?.target_legal_entity || "").trim();
    const targetObjectName = String(
      req.body?.target_object_name || req.body?.target_object || req.body?.object_name || ""
    ).trim();
    const admins = ["b_erkin", "s_zhasulan", "k_ermek"];
    const allowedOwnTransfer = ["r_gulnur", "a_zaitova"];

    if (!login) {
      return res.status(400).json({ success:false, error:"Не определён логин пользователя" });
    }
    if (!Number.isInteger(poolId) || poolId <= 0) {
      return res.status(400).json({ success:false, error:"Неверный pool_id" });
    }
    if (!targetLegalEntity) {
      return res.status(400).json({ success:false, error:"Новое ЮрЛицо не заполнено" });
    }
    if (!targetObjectName) {
      return res.status(400).json({ success:false, error:"Новый объект не заполнен" });
    }
    if (!Number.isFinite(amount) || amount <= 0) {
      return res.status(400).json({ success:false, error:"Сумма перевода должна быть больше 0" });
    }

    // Страховка для старых баз/деплоев: таблица истории могла ещё не быть создана.
    // CREATE TABLE IF NOT EXISTS безопасен и ничего не удаляет.
    await client.query(`
      CREATE TABLE IF NOT EXISTS public.draft_funding_pool_transfer (
        id bigserial PRIMARY KEY,
        from_pool_id bigint NOT NULL,
        to_pool_id bigint,
        beneficiary_login text NOT NULL,
        from_legal_entity text,
        from_object_name text,
        to_legal_entity text,
        to_object_name text,
        amount numeric(18,2) NOT NULL CHECK (amount > 0),
        created_by text,
        created_at timestamptz DEFAULT now()
      )
    `);

    await client.query(`
      CREATE INDEX IF NOT EXISTS draft_funding_pool_transfer_from_idx
      ON public.draft_funding_pool_transfer (from_pool_id, created_at DESC)
    `);

    await client.query(`
      CREATE INDEX IF NOT EXISTS draft_funding_pool_transfer_login_idx
      ON public.draft_funding_pool_transfer (lower(trim(beneficiary_login)), created_at DESC)
    `);

    await client.query("BEGIN");

    const sourceQ = await client.query(`
      SELECT
        id,
        parent_pool_id,
        legal_entity,
        source_name,
        money_type,
        object_name,
        beneficiary_login,
        amount
      FROM public.draft_funding_pool
      WHERE id = $1
        AND parent_pool_id IS NOT NULL
        AND is_active = true
      FOR UPDATE
    `, [poolId]);

    if (!sourceQ.rowCount) {
      await client.query("ROLLBACK");
      return res.status(404).json({ success:false, error:"Распределенный пул не найден" });
    }

    const source = sourceQ.rows[0];
    const beneficiaryLogin = String(source.beneficiary_login || "").trim();
    const ownerLogin = beneficiaryLogin.toLowerCase();
    const isAdmin = admins.includes(login);

    if (!beneficiaryLogin) {
      await client.query("ROLLBACK");
      return res.status(400).json({ success:false, error:"У пула не указан инициатор" });
    }
    if (!isAdmin) {
      if (!allowedOwnTransfer.includes(login)) {
        await client.query("ROLLBACK");
        return res.status(403).json({ success:false, error:"Нет доступа к переводу пулов" });
      }
      if (ownerLogin !== login) {
        await client.query("ROLLBACK");
        return res.status(403).json({ success:false, error:"Можно переводить только свой свободный остаток" });
      }
    }

    const sameLegal = String(source.legal_entity || "").trim().toLowerCase() === targetLegalEntity.toLowerCase();
    const sameObject = String(source.object_name || "").trim().toLowerCase() === targetObjectName.toLowerCase();
    if (sameLegal && sameObject) {
      await client.query("ROLLBACK");
      return res.status(400).json({ success:false, error:"Выберите другое ЮрЛицо или другой объект" });
    }

    // Сумма, уже использованная строками ZFT, остаётся в исходном пуле.
    const usedQ = await client.query(`
      SELECT COALESCE(SUM(a.amount), 0)::numeric AS used_amount
      FROM public.zvk_funding_pool_allocations a
      LEFT JOIN public.ft_zvk_current_v2 cur
        ON cur.zvk_row_id = a.zvk_row_id
      WHERE a.funding_pool_id = $1
        AND (
          cur.zvk_row_id IS NULL
          OR lower(trim(COALESCE(cur.request_flag, ''))) <> lower('Обнуление')
        )
    `, [poolId]);

    const sourceAmount = Number(source.amount || 0);
    const usedAmount = Number(usedQ.rows[0]?.used_amount || 0);
    const sourceCents = Math.round(sourceAmount * 100);
    const usedCents = Math.round(usedAmount * 100);
    const amountCents = Math.round(amount * 100);
    const freeCents = Math.max(0, sourceCents - usedCents);

    if (amountCents > freeCents) {
      await client.query("ROLLBACK");
      return res.status(400).json({
        success:false,
        error:
          "Можно перевести не больше свободного остатка: " +
          (freeCents / 100).toLocaleString("ru-RU", {
            minimumFractionDigits:2,
            maximumFractionDigits:2
          })
      });
    }

    // Ищем уже существующий целевой дочерний пул того же общего источника.
    const targetQ = await client.query(`
      SELECT id, amount
      FROM public.draft_funding_pool
      WHERE is_active = true
        AND parent_pool_id = $1
        AND lower(trim(COALESCE(legal_entity, ''))) = lower(trim($2))
        AND lower(trim(COALESCE(source_name, ''))) = lower(trim($3))
        AND lower(trim(COALESCE(money_type, ''))) = lower(trim($4))
        AND lower(trim(COALESCE(object_name, ''))) = lower(trim($5))
        AND lower(trim(COALESCE(beneficiary_login, ''))) = lower(trim($6))
        AND id <> $7
      ORDER BY id
      LIMIT 1
      FOR UPDATE
    `, [
      source.parent_pool_id,
      targetLegalEntity,
      source.source_name,
      source.money_type,
      targetObjectName,
      beneficiaryLogin,
      poolId
    ]);

    let targetPoolId;
    if (targetQ.rowCount) {
      const targetPool = targetQ.rows[0];
      const newTargetAmount = Number(targetPool.amount || 0) + amountCents / 100;
      await client.query(`
        UPDATE public.draft_funding_pool
        SET amount = $2
        WHERE id = $1
      `, [targetPool.id, newTargetAmount]);
      targetPoolId = Number(targetPool.id);
    } else {
      const insQ = await client.query(`
        INSERT INTO public.draft_funding_pool (
          legal_entity,
          source_name,
          money_type,
          object_name,
          beneficiary_login,
          amount,
          parent_pool_id,
          is_active,
          created_by,
          created_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, true, $8, NOW())
        RETURNING id
      `, [
        targetLegalEntity,
        source.source_name,
        source.money_type,
        targetObjectName,
        beneficiaryLogin,
        amountCents / 100,
        source.parent_pool_id,
        login
      ]);
      targetPoolId = Number(insQ.rows[0].id);
    }

    const newSourceCents = sourceCents - amountCents;
    const newSourceAmount = newSourceCents / 100;

    // При полном переводе полностью свободного пула строка больше не нужна.
    if (newSourceCents <= 0 && usedCents <= 0) {
      await client.query(`
        DELETE FROM public.draft_funding_pool
        WHERE id = $1
      `, [poolId]);
    } else {
      await client.query(`
        UPDATE public.draft_funding_pool
        SET amount = $2
        WHERE id = $1
      `, [poolId, newSourceAmount]);
    }

    await client.query(`
      INSERT INTO public.draft_funding_pool_transfer (
        from_pool_id,
        to_pool_id,
        beneficiary_login,
        from_legal_entity,
        from_object_name,
        to_legal_entity,
        to_object_name,
        amount,
        created_by,
        created_at
      )
      VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,NOW())
    `, [
      poolId,
      targetPoolId,
      beneficiaryLogin,
      source.legal_entity,
      source.object_name,
      targetLegalEntity,
      targetObjectName,
      amountCents / 100,
      login
    ]);

    await client.query("COMMIT");
    kedoFinanceOnPoolChange_("/draft-funding-pools/:poolId/transfer");

    return res.json({
      success:true,
      from_pool_id:poolId,
      to_pool_id:targetPoolId,
      beneficiary_login:beneficiaryLogin,
      transferred_amount:amountCents / 100,
      used_amount:usedCents / 100,
      source_old_amount:sourceCents / 100,
      source_new_amount:newSourceCents / 100,
      target_legal_entity:targetLegalEntity,
      target_object_name:targetObjectName
    });

  } catch (e) {
    try { await client.query("ROLLBACK"); } catch (_) {}
    console.error("DRAFT FUNDING TRANSFER ERROR:", e);
    return res.status(500).json({ success:false, error:e.message });
  } finally {
    client.release();
  }
});


// =====================================================
// ПЕРЕВОД НЕРАСПРЕДЕЛЁННОЙ СУММЫ МЕЖДУ ЮРЛИЦАМИ
// ВАЖНО:
// - Это именно перевод общего пула, а не дочернее распределение.
// - У исходного общего пула уменьшается Общая сумма.
// - У целевого общего пула (ЮрЛицо + Источник + Тип) сумма увеличивается.
// - Если целевого общего пула ещё нет — создаётся новый parent_pool_id = NULL.
// - Благодаря этому целевое ЮрЛицо сразу появляется в списке «Общие денежные пулы».
// - Источник и Тип сохраняются.
// =====================================================
app.post("/draft-funding-pools/:poolId/transfer-unallocated-legal-entity", async (req, res) => {
  const client = await pool.connect();

  try {
    const poolId = Number(req.params.poolId);
    const body = req.body || {};

    const targetLegalEntity = String(body.target_legal_entity || "").trim();
    const actor = String(body.login || body.created_by || "").trim();
    const actorLogin = actor.toLowerCase();
    const amount = Number(body.amount);

    const allowed = ["b_erkin", "s_zhasulan", "k_ermek"];

    if (!allowed.includes(actorLogin)) {
      return res.status(403).json({
        success:false,
        error:"Нет доступа к переводу между ЮрЛицами"
      });
    }

    if (!Number.isInteger(poolId) || poolId <= 0) {
      return res.status(400).json({ success:false, error:"Неверный pool_id" });
    }

    if (!targetLegalEntity) {
      return res.status(400).json({ success:false, error:"Выберите новое ЮрЛицо" });
    }

    if (!Number.isFinite(amount) || amount <= 0) {
      return res.status(400).json({ success:false, error:"Сумма должна быть больше 0" });
    }

    await client.query("BEGIN");

    const sourceQ = await client.query(`
      SELECT
        p.id,
        p.legal_entity,
        p.source_name,
        p.money_type,
        p.amount
      FROM public.draft_funding_pool p
      WHERE p.id = $1
        AND p.is_active = true
        AND p.parent_pool_id IS NULL
        AND COALESCE(trim(p.object_name), '') = ''
      FOR UPDATE
    `, [poolId]);

    if (!sourceQ.rows.length) {
      throw new Error("Общий пул не найден");
    }

    const source = sourceQ.rows[0];

    if (
      String(source.legal_entity || "").trim().toLowerCase() ===
      targetLegalEntity.toLowerCase()
    ) {
      throw new Error("Выберите другое ЮрЛицо");
    }

    // Распределено по объектам из исходного общего пула.
    const allocatedQ = await client.query(`
      SELECT COALESCE(SUM(c.amount), 0)::numeric AS allocated_amount
      FROM public.draft_funding_pool c
      WHERE c.parent_pool_id = $1
        AND c.is_active = true
    `, [poolId]);

    const totalAmount = Number(source.amount || 0);
    const allocatedAmount = Number(allocatedQ.rows[0]?.allocated_amount || 0);

    const totalCents = Math.round(totalAmount * 100);
    const allocatedCents = Math.round(allocatedAmount * 100);
    const availableCents = totalCents - allocatedCents;
    const transferCents = Math.round(amount * 100);

    if (transferCents > availableCents) {
      await client.query("ROLLBACK");
      return res.status(400).json({
        success:false,
        error:
          "Нельзя перевести больше «Не распределено». Доступно: " +
          (availableCents / 100).toLocaleString("ru-RU", {
            minimumFractionDigits:2,
            maximumFractionDigits:2
          })
      });
    }

    // Ищем отдельный ОБЩИЙ пул у целевого ЮрЛица с тем же Источником и Типом.
    const targetQ = await client.query(`
      SELECT id, amount
      FROM public.draft_funding_pool
      WHERE is_active = true
        AND parent_pool_id IS NULL
        AND COALESCE(trim(object_name), '') = ''
        AND lower(trim(legal_entity)) = lower(trim($1))
        AND lower(trim(source_name)) = lower(trim($2))
        AND lower(trim(money_type)) = lower(trim($3))
      ORDER BY id
      LIMIT 1
      FOR UPDATE
    `, [
      targetLegalEntity,
      source.source_name,
      source.money_type
    ]);

    let targetRow;

    if (targetQ.rows.length) {
      const updTarget = await client.query(`
        UPDATE public.draft_funding_pool
        SET
          amount = COALESCE(amount, 0) + $2,
          created_by = COALESCE(NULLIF($3, ''), created_by)
        WHERE id = $1
        RETURNING *
      `, [targetQ.rows[0].id, transferCents / 100, actor]);

      targetRow = updTarget.rows[0];
    } else {
      const insTarget = await client.query(`
        INSERT INTO public.draft_funding_pool (
          legal_entity,
          source_name,
          money_type,
          object_name,
          beneficiary_login,
          amount,
          parent_pool_id,
          is_active,
          created_by,
          created_at
        )
        VALUES ($1,$2,$3,'','',$4,NULL,true,NULLIF($5,''),NOW())
        RETURNING *
      `, [
        targetLegalEntity,
        source.source_name,
        source.money_type,
        transferCents / 100,
        actor
      ]);

      targetRow = insTarget.rows[0];
    }

    // У исходного общего пула уменьшаем Общую сумму.
    const newSourceTotalCents = totalCents - transferCents;

    if (newSourceTotalCents < allocatedCents) {
      throw new Error("После перевода общая сумма исходного пула станет меньше уже распределённой суммы");
    }

    await client.query(`
      UPDATE public.draft_funding_pool
      SET amount = $2
      WHERE id = $1
    `, [poolId, newSourceTotalCents / 100]);

    await client.query("COMMIT");
    kedoFinanceOnPoolChange_("/draft-funding-pools/:poolId/transfer-unallocated-legal-entity");

    return res.json({
      success:true,
      transferred_amount:transferCents / 100,
      source:{
        pool_id:Number(source.id),
        legal_entity:source.legal_entity,
        old_total_amount:totalAmount,
        new_total_amount:newSourceTotalCents / 100,
        allocated_amount:allocatedCents / 100,
        unallocated_amount:(newSourceTotalCents - allocatedCents) / 100
      },
      target:targetRow
    });

  } catch (e) {
    try { await client.query("ROLLBACK"); } catch (_) {}
    console.error("DRAFT FUNDING LEGAL TRANSFER ERROR:", e);
    return res.status(500).json({ success:false, error:e.message });
  } finally {
    client.release();
  }
});


app.get("/draft-funding-pools/:poolId/allocations", async (req, res) => {
  try {
    const poolId = Number(req.params.poolId);

    if (!Number.isInteger(poolId) || poolId <= 0) {
      return res.status(400).json({ success: false, error: "Неверный pool_id" });
    }

    const parentQ = await pool.query(`
      SELECT
        p.id,
        p.legal_entity,
        p.source_name,
        p.money_type,
        p.amount AS total_amount,
        COALESCE((
          SELECT SUM(c.amount)
          FROM public.draft_funding_pool c
          WHERE c.parent_pool_id = p.id
            AND c.is_active = true
        ), 0) AS allocated_amount,
        (
          p.amount
          - COALESCE((
              SELECT SUM(c.amount)
              FROM public.draft_funding_pool c
              WHERE c.parent_pool_id = p.id
                AND c.is_active = true
            ), 0)
        ) AS unallocated_amount
      FROM public.draft_funding_pool p
      WHERE p.id = $1
        AND p.is_active = true
        AND p.parent_pool_id IS NULL
      LIMIT 1
    `, [poolId]);

    if (!parentQ.rows.length) {
      return res.status(404).json({ success: false, error: "Общий пул не найден" });
    }

    const rowsQ = await pool.query(`
      SELECT
        c.id,
        c.parent_pool_id,
        c.legal_entity,
        c.source_name,
        c.money_type,
        c.object_name,
        c.beneficiary_login,
        c.amount,
        c.created_by,
        c.created_at
      FROM public.draft_funding_pool c
      WHERE c.parent_pool_id = $1
        AND c.is_active = true
      ORDER BY c.created_at, c.id
    `, [poolId]);

    return res.json({
      success: true,
      pool: parentQ.rows[0],
      rows: rowsQ.rows
    });
  } catch (e) {
    console.error("DRAFT FUNDING ALLOCATIONS ERROR:", e);
    return res.status(500).json({ success: false, error: e.message });
  }
});

app.post("/draft-funding-pools/:poolId/allocate", async (req, res) => {
  const client = await pool.connect();

  try {
    const poolId = Number(req.params.poolId);
    const body = req.body || {};

    const objectName = String(body.object_name || body.object || "").trim();
    const beneficiaryLogin = String(body.beneficiary_login || "").trim();
    const createdBy = String(body.created_by || body.login || "").trim();
    const amount = Number(body.amount);

    const allocatorLogin = createdBy.toLowerCase();
    const allowedAllocators = ["b_erkin", "s_zhasulan", "a_zaitova", "k_ermek"];

    if (!allowedAllocators.includes(allocatorLogin)) {
      return res.status(403).json({
        success: false,
        error: "Нет доступа к распределению сумм"
      });
    }

    if (!Number.isInteger(poolId) || poolId <= 0) {
      return res.status(400).json({ success: false, error: "Неверный pool_id" });
    }
    if (!objectName) {
      return res.status(400).json({ success: false, error: "Объект не выбран" });
    }
    if (!beneficiaryLogin) {
      return res.status(400).json({
        success: false,
        error: "Выберите логин инициатора"
      });
    }

    const userQ = await pool.query(`
      SELECT trim(login) AS login
      FROM public.users
      WHERE COALESCE(is_active, true) = true
        AND lower(trim(login)) = lower(trim($1))
      LIMIT 1
    `, [beneficiaryLogin]);

    if (!userQ.rows.length) {
      return res.status(400).json({
        success: false,
        error: "Логин не найден в public.users"
      });
    }

    const normalizedBeneficiaryLogin = String(userQ.rows[0].login || "").trim();
    if (!Number.isFinite(amount) || amount <= 0) {
      return res.status(400).json({
        success: false,
        error: "Сумма распределения должна быть больше 0"
      });
    }

    await client.query("BEGIN");

    const parentQ = await client.query(`
      SELECT
        id,
        legal_entity,
        source_name,
        money_type,
        amount
      FROM public.draft_funding_pool
      WHERE id = $1
        AND is_active = true
        AND parent_pool_id IS NULL
      FOR UPDATE
    `, [poolId]);

    if (!parentQ.rows.length) {
      throw new Error("Общий пул не найден");
    }

    const parent = parentQ.rows[0];

    const allocatedQ = await client.query(`
      SELECT COALESCE(SUM(amount), 0) AS allocated_amount
      FROM public.draft_funding_pool
      WHERE parent_pool_id = $1
        AND is_active = true
    `, [poolId]);

    const totalAmount = Number(parent.amount || 0);
    const allocatedAmount = Number(allocatedQ.rows[0].allocated_amount || 0);

    // ВАЖНО: денежные суммы сравниваем в тиынах, а не как JS float.
    // Иначе 446118.32 может внутри JS стать, например, 446118.31999999995
    // и сумма ровно в остаток ошибочно считается превышением.
    const totalCents = Math.round(totalAmount * 100);
    const allocatedCents = Math.round(allocatedAmount * 100);
    const amountCents = Math.round(amount * 100);
    const unallocatedCents = totalCents - allocatedCents;
    const unallocatedAmount = unallocatedCents / 100;

    if (amountCents > unallocatedCents) {
      await client.query("ROLLBACK");

      return res.status(400).json({
        success: false,
        error:
          "Нельзя распределить больше остатка. Доступно: " +
          unallocatedAmount.toLocaleString("ru-RU", {
            minimumFractionDigits: 2,
            maximumFractionDigits: 2
          })
      });
    }

    const insertQ = await client.query(`
      INSERT INTO public.draft_funding_pool (
        legal_entity,
        source_name,
        money_type,
        object_name,
        beneficiary_login,
        amount,
        parent_pool_id,
        is_active,
        created_by,
        created_at
      )
      VALUES (
        $1, $2, $3, $4, $5, $6, $7, true, NULLIF($8, ''), NOW()
      )
      RETURNING *
    `, [
      parent.legal_entity,
      parent.source_name,
      parent.money_type,
      objectName,
      normalizedBeneficiaryLogin,
      amount,
      poolId,
      createdBy
    ]);

    await client.query("COMMIT");
    kedoFinanceOnPoolChange_("/draft-funding-pools/:poolId/allocate");

    return res.json({
      success: true,
      row: insertQ.rows[0],
      total_amount: totalAmount,
      allocated_amount: allocatedAmount + amount,
      unallocated_amount: unallocatedAmount - amount
    });

  } catch (e) {
    try {
      await client.query("ROLLBACK");
    } catch (_) {}

    console.error("DRAFT FUNDING ALLOCATE ERROR:", e);
    return res.status(500).json({ success: false, error: e.message });

  } finally {
    client.release();
  }
});

// =====================================================
// ДО РЕЕСТР
// Гулнур -> Ермек -> Жасулан
// =====================================================

function normalizeLogin_(v) {
  return String(v || "").trim().toLowerCase();
}

function isPreRegistryAllViewer_(login) {
  return [
    "admin",
    "s_zhasulan",
    "a_zaitova",
    "k_ermek",
    "b_erkin"
  ].includes(normalizeLogin_(login));
}


// =====================================================
// 1. СОХРАНИТЬ ПРЕДВАРИТЕЛЬНУЮ СУММУ В ФТ
// НЕ МЕНЯЕТ:
// request_flag
// to_pay
// src_o
// =====================================================
app.post("/pre-registry/amount-save", async (req, res) => {
  try {
    const {
      zvk_row_id,
      amount,
      login
    } = req.body || {};

    const rowId = Number(zvk_row_id);
    const actor = normalizeLogin_(login);

    if (!rowId) {
      return res.status(400).json({
        success: false,
        error: "zvk_row_id required"
      });
    }

    // r_gulnur сохраняет прежний полный доступ.
    // Остальные пользователи могут менять ДоРеестр только по своей строке ФТ.
    if (actor !== "r_gulnur" && actor !== "s_zhasulan" && actor !== "k_ermek") {
      const ownRow = await canEditRowByLogin(pool, rowId, actor);
      if (!ownRow) {
        return res.status(403).json({
          success: false,
          error: "NO_RIGHTS_THIS_ROW"
        });
      }
    }

    const amountNum = Number(
      String(amount ?? "")
        .replace(/\s/g, "")
        .replace(",", ".")
    );

    if (!Number.isFinite(amountNum) || amountNum < 0) {
      return res.status(400).json({
        success: false,
        error: "INVALID_AMOUNT"
      });
    }

    // Проверяем, существует ли строка ZFT.
    const qRow = await pool.query(`
      SELECT
        z.id,
        z.id_ft,
        z.id_zvk,
        z.request_flag,
        z.to_pay,
        f.sum_ft
      FROM public.zvk z
      JOIN public.ft f
        ON f.id_ft = z.id_ft
      WHERE z.id = $1
      LIMIT 1
    `, [rowId]);

    if (!qRow.rows.length) {
      return res.status(404).json({
        success: false,
        error: "ZVK_ROW_NOT_FOUND"
      });
    }

    const row = qRow.rows[0];

    // Предварительная сумма не должна быть больше доступного остатка FT.
    const balance = await getFtAvailableAmount(
      pool,
      row.id_ft,
      rowId
    );

    if (
      amountNum > 0 &&
      balance.exists &&
      amountNum > Number(balance.available || 0) + 0.000001
    ) {
      return res.status(400).json({
        success: false,
        error: "PRE_REGISTRY_AMOUNT_EXCEEDS_REMAINING",
        message: "Сумма ДоРеестра больше остатка FT",
        remaining: balance.available,
        requested: amountNum
      });
    }

    const upd = await pool.query(`
      UPDATE public.zvk
      SET pre_registry_amount =
        CASE
          WHEN $1::numeric = 0 THEN NULL
          ELSE $1::numeric
        END
      WHERE id = $2
      RETURNING
        id,
        id_ft,
        id_zvk,
        pre_registry_amount
    `, [
      amountNum,
      rowId
    ]);

    return res.json({
      success: true,
      row: upd.rows[0]
    });

  } catch (e) {
    console.error("PRE REGISTRY AMOUNT SAVE ERROR:", e);

    return res.status(500).json({
      success: false,
      error: e.message
    });
  }
});


// =====================================================
// 2. СОЗДАТЬ ДО РЕЕСТР
// Только r_gulnur.
// Берём сумму из zvk.pre_registry_amount.
// Заявка остаётся как есть.
// =====================================================
app.post("/pre-registry/create", async (req, res) => {
  const client = await pool.connect();

  try {
    const {
      row_ids,
      login
    } = req.body || {};

    const actor = normalizeLogin_(login);

    const ids = Array.isArray(row_ids)
      ? [...new Set(
          row_ids.map(Number).filter(Boolean)
        )]
      : [];

    if (!actor) {
      return res.status(403).json({
        success: false,
        error: "LOGIN_REQUIRED"
      });
    }

    if (!ids.length) {
      return res.status(400).json({
        success: false,
        error: "row_ids required"
      });
    }

    await client.query("BEGIN");

    // Проверяем выбранные ZFT.
    const rowsQ = await client.query(`
      SELECT
        z.id AS zvk_row_id,
        z.id_ft,
        z.id_zvk,
        z.pre_registry_amount,

        f."object" AS object,
        f.contractor,
        f.pay_purpose

      FROM public.zvk z

      JOIN public.ft f
        ON f.id_ft = z.id_ft

      WHERE z.id = ANY($1::bigint[])
    `, [ids]);

    if (rowsQ.rows.length !== ids.length) {
      throw new Error("Некоторые выбранные строки ZFT не найдены");
    }

    // r_gulnur сохраняет прежний полный доступ.
    // Любой другой инициатор может создать ДоРеестр только по своим строкам.
    if (actor !== "r_gulnur" && actor !== "s_zhasulan" && actor !== "k_ermek") {
      for (const rowId of ids) {
        const ownRow = await canEditRowByLogin(client, rowId, actor);
        if (!ownRow) {
          await client.query("ROLLBACK");
          return res.status(403).json({
            success: false,
            error: "NO_RIGHTS_THIS_ROW",
            message: "ДоРеестр можно создавать только по своим строкам ФТ"
          });
        }
      }
    }

    for (const row of rowsQ.rows) {
      const amount = Number(row.pre_registry_amount || 0);

      if (!(amount > 0)) {
        throw new Error(
          `${row.id_zvk || row.id_ft}: не заполнена сумма ДоРеестра`
        );
      }
    }

    // Нельзя одну и ту же ZFT второй раз отправлять
    // в незавершенный ДоРеестр.
    const existsQ = await client.query(`
      SELECT
        i.zvk_row_id,
        z.id_zvk
      FROM public.pre_registry_items i

      LEFT JOIN public.zvk z
        ON z.id = i.zvk_row_id

      WHERE i.zvk_row_id = ANY($1::bigint[])
        AND COALESCE(i.approval_status, '') NOT IN (
          'Отменено',
          'Отклонено'
        )
    `, [ids]);

    if (existsQ.rows.length) {
      const names = existsQ.rows
        .map(r => r.id_zvk || r.zvk_row_id)
        .join(", ");

      throw new Error(
        "Уже находятся в ДоРеестре: " + names
      );
    }

    // Создаём шапку.
    const headQ = await client.query(`
      INSERT INTO public.pre_registry_head
        (
          created_by,
          status,
          created_at
        )
      VALUES
        ($1, 'На согласовании', NOW())

      RETURNING
        id,
        created_by,
        status,
        created_at
    `, [actor]);

    const preRegistryId = headQ.rows[0].id;

    // Копируем строки.
    const insertedQ = await client.query(`
      INSERT INTO public.pre_registry_items
      (
        pre_registry_id,
        zvk_row_id,
        proposed_amount,
        approved_amount,
        approval_status,
        approved_by,
        approved_at,
        distributed_by,
        distributed_at,
        created_by,
        created_at,
        updated_at
      )

      SELECT
        $1,
        z.id,
        z.pre_registry_amount,
        NULL,
        'Ожидает',
        NULL,
        NULL,
        NULL,
        NULL,
        $2,
        NOW(),
        NOW()

      FROM public.zvk z

      WHERE z.id = ANY($3::bigint[])

      RETURNING *
    `, [
      preRegistryId,
      actor,
      ids
    ]);

    await client.query("COMMIT");

    return res.json({
      success: true,
      pre_registry_id: preRegistryId,
      count: insertedQ.rows.length,
      items: insertedQ.rows
    });

  } catch (e) {
    try {
      await client.query("ROLLBACK");
    } catch (_) {}

    console.error("PRE REGISTRY CREATE ERROR:", e);

    return res.status(500).json({
      success: false,
      error: e.message
    });

  } finally {
    client.release();
  }
});


// =====================================================
// 3. ПОЛУЧИТЬ ВСЕ СТРОКИ ДО РЕЕСТРА
// r_gulnur
// k_ermek
// s_zhasulan
// =====================================================
app.get("/pre-registry", async (req, res) => {
  try {
    const login = normalizeLogin_(req.query.login);

    if (!login) {
      return res.status(403).json({
        success: false,
        error: "LOGIN_REQUIRED"
      });
    }

    const canSeeAll = isPreRegistryAllViewer_(login);

    const params = [];
    let whereSql = "";

    // s_zhasulan и a_zaitova видят все заявки.
    // admin, k_ermek и b_erkin сохраняют служебный полный доступ.
    // Все остальные пользователи видят только свои ДоРеестр-заявки.
    if (!canSeeAll) {
      params.push(login);
      whereSql = `
        WHERE lower(trim(COALESCE(i.created_by, ''))) = $1
      `;
    }

    const q = await pool.query(`
      SELECT
        i.id AS item_id,
        i.pre_registry_id,
        i.zvk_row_id,

        z.id_ft,
        z.id_zvk,

        f."object" AS object,
        f.legal_entity AS legal_entity,
        f.contractor,
        f.pay_purpose,

        i.proposed_amount,
        i.approved_amount,
        i.approval_status,

        i.approved_by,
        i.approved_at,

        i.distributed_by,
        i.distributed_at,

        i.created_by,
        i.created_at,

        h.status AS pre_registry_status

      FROM public.pre_registry_items i

      JOIN public.pre_registry_head h
        ON h.id = i.pre_registry_id

      JOIN public.zvk z
        ON z.id = i.zvk_row_id

      JOIN public.ft f
        ON f.id_ft = z.id_ft

      ${whereSql}

      ORDER BY
        i.created_at DESC,
        i.id DESC
    `, params);

    return res.json({
      success: true,
      rows: q.rows
    });

  } catch (e) {
    console.error("PRE REGISTRY LIST ERROR:", e);

    return res.status(500).json({
      success: false,
      error: e.message
    });
  }
});


// =====================================================
// 4. ЕРМЕК СОХРАНЯЕТ СУММУ
// Пока НЕ утвердил — может менять сколько угодно.
// =====================================================
app.post("/pre-registry/save-approval-amount", async (req, res) => {
  try {
    const {
      item_id,
      amount,
      login
    } = req.body || {};

    const actor = normalizeLogin_(login);
    const itemId = Number(item_id);

    if (actor !== "k_ermek") {
      return res.status(403).json({
        success: false,
        error: "ONLY_K_ERMEK"
      });
    }

    if (!itemId) {
      return res.status(400).json({
        success: false,
        error: "item_id required"
      });
    }

    const amountNum = Number(
      String(amount ?? "")
        .replace(/\s/g, "")
        .replace(",", ".")
    );

    if (!Number.isFinite(amountNum) || amountNum < 0) {
      return res.status(400).json({
        success: false,
        error: "INVALID_AMOUNT"
      });
    }

    const oldQ = await pool.query(`
      SELECT *
      FROM public.pre_registry_items
      WHERE id = $1
      LIMIT 1
    `, [itemId]);

    if (!oldQ.rows.length) {
      return res.status(404).json({
        success: false,
        error: "ITEM_NOT_FOUND"
      });
    }

    const oldRow = oldQ.rows[0];

    if (oldRow.approval_status === "Утверждено") {
      return res.status(400).json({
        success: false,
        error: "ALREADY_APPROVED"
      });
    }

    if (
      amountNum >
      Number(oldRow.proposed_amount || 0) + 0.000001
    ) {
      return res.status(400).json({
        success: false,
        error: "APPROVED_AMOUNT_EXCEEDS_PROPOSED",
        message:
          "Сумма Ермека не может быть больше суммы, отправленной Гулнур"
      });
    }

    const upd = await pool.query(`
      UPDATE public.pre_registry_items

      SET
        approved_amount = $1,
        approval_status = 'Ожидает',
        updated_at = NOW()

      WHERE id = $2

      RETURNING *
    `, [
      amountNum,
      itemId
    ]);

    return res.json({
      success: true,
      row: upd.rows[0]
    });

  } catch (e) {
    console.error("PRE REGISTRY SAVE AMOUNT ERROR:", e);

    return res.status(500).json({
      success: false,
      error: e.message
    });
  }
});


// =====================================================
// 5. ЕРМЕК УТВЕРЖДАЕТ
//
// ВАЖНО:
// НЕ меняем request_flag.
// НЕ меняем zvk.to_pay.
// НЕ меняем Источник.
// =====================================================
app.post('/pre-registry/reject', async (req, res) => {
  try {
    const actor = normalizeLogin_(req.body?.login);
    const itemId = Number(req.body?.item_id);
    if (actor !== 'k_ermek') {
      return res.status(403).json({ success: false, error: 'ONLY_K_ERMEK' });
    }
    if (!Number.isSafeInteger(itemId) || itemId <= 0) {
      return res.status(400).json({ success: false, error: 'INVALID_ITEM_ID' });
    }
    // Условие UPDATE проверяется атомарно: утверждённую или распределённую
    // запись нельзя отклонить даже при устаревших данных на странице.
    const result = await pool.query(`
      UPDATE public.pre_registry_items
      SET approval_status = 'Отклонено',
          approved_amount = 0,
          approved_by = NULL,
          approved_at = NULL,
          updated_at = NOW()
      WHERE id = $1
        AND approval_status = 'Ожидает'
        AND distributed_at IS NULL
        AND COALESCE(distributed_by, '') = ''
      RETURNING *
    `, [itemId]);
    if (!result.rows.length) {
      return res.status(409).json({
        success: false,
        error: 'ITEM_NOT_PENDING',
        message: 'Запись не найдена либо уже обработана. Обновите ДоРеестр.'
      });
    }
    return res.json({ success: true, row: result.rows[0] });
  } catch (e) {
    console.error('PRE REGISTRY REJECT ERROR:', e);
    return res.status(500).json({ success: false, error: e.message });
  }
});


app.post("/pre-registry/approve", async (req, res) => {
  try {
    const {
      item_id,
      login
    } = req.body || {};

    const actor = normalizeLogin_(login);
    const itemId = Number(item_id);

    if (actor !== "k_ermek") {
      return res.status(403).json({
        success: false,
        error: "ONLY_K_ERMEK"
      });
    }

    if (!itemId) {
      return res.status(400).json({
        success: false,
        error: "item_id required"
      });
    }

    const q = await pool.query(`
      SELECT *
      FROM public.pre_registry_items
      WHERE id = $1
      LIMIT 1
    `, [itemId]);

    if (!q.rows.length) {
      return res.status(404).json({
        success: false,
        error: "ITEM_NOT_FOUND"
      });
    }

    const row = q.rows[0];

    // Если Ермек отдельно сумму не вводил,
    // автоматически утверждаем всю сумму Гулнур.
    const finalApprovedAmount =
      Number(row.approved_amount || 0) > 0
        ? Number(row.approved_amount)
        : Number(row.proposed_amount || 0);

    if (!(finalApprovedAmount > 0)) {
      return res.status(400).json({
        success: false,
        error: "APPROVED_AMOUNT_REQUIRED",
        message: "Сумма для утверждения должна быть больше 0"
      });
    }

    const upd = await pool.query(`
      UPDATE public.pre_registry_items

      SET
        approved_amount = $1,
        approval_status = 'Утверждено',
        approved_by = $2,
        approved_at = NOW(),
        updated_at = NOW()

      WHERE id = $3

      RETURNING *
    `, [
      finalApprovedAmount,
      actor,
      itemId
    ]);

    return res.json({
      success: true,
      row: upd.rows[0]
    });

  } catch (e) {
    console.error("PRE REGISTRY APPROVE ERROR:", e);

    return res.status(500).json({
      success: false,
      error: e.message
    });
  }
});


// =====================================================
// 6. ЖАСУЛАН: ОТМЕТИТЬ ЧТО РАСПРЕДЕЛЕНИЕ ВЫПОЛНЕНО
//
// Пока только статус.
// На следующем этапе подключим реальные денежные пулы.
// =====================================================
app.post("/pre-registry/distributed", async (req, res) => {
  try {
    const {
      item_id,
      login
    } = req.body || {};

    const actor = normalizeLogin_(login);
    const itemId = Number(item_id);

    if (actor !== "s_zhasulan") {
      return res.status(403).json({
        success: false,
        error: "ONLY_S_ZHASULAN"
      });
    }

    if (!itemId) {
      return res.status(400).json({
        success: false,
        error: "item_id required"
      });
    }

    const q = await pool.query(`
      SELECT *
      FROM public.pre_registry_items
      WHERE id = $1
      LIMIT 1
    `, [itemId]);

    if (!q.rows.length) {
      return res.status(404).json({
        success: false,
        error: "ITEM_NOT_FOUND"
      });
    }

    if (q.rows[0].approval_status !== "Утверждено") {
      return res.status(400).json({
        success: false,
        error: "NOT_APPROVED_BY_ERMEK",
        message: "Сначала сумму должен утвердить Ермек"
      });
    }

    const upd = await pool.query(`
      UPDATE public.pre_registry_items

      SET
        distributed_by = $1,
        distributed_at = NOW(),
        updated_at = NOW()

      WHERE id = $2

      RETURNING *
    `, [
      actor,
      itemId
    ]);

    return res.json({
      success: true,
      row: upd.rows[0]
    });

  } catch (e) {
    console.error("PRE REGISTRY DISTRIBUTED ERROR:", e);

    return res.status(500).json({
      success: false,
      error: e.message
    });
  }
});


// =====================================================
// КАЗНАЧЕЙСТВО
// =====================================================

function treasuryLoginNorm_(v) {
  return String(v || "").trim().toLowerCase();
}

function treasuryRoleNorm_(v) {
  return String(v || "").trim().toLowerCase();
}

function canManageTreasury_(login, roleFt) {
  const lg = treasuryLoginNorm_(login);
  const role = treasuryRoleNorm_(roleFt);

  return (
    lg === "k_ermek" ||
    lg === "b_erkin" ||
    lg === "s_zhasulan" ||
    lg === "a_zaitova" ||
    ["admin", "админ", "administrator", "администратор"].includes(role)
  );
}

function canPayTreasury_(login, roleFt) {
  const lg = treasuryLoginNorm_(login);
  const role = treasuryRoleNorm_(roleFt);

  return (
    lg === "k_arailym" ||
    ["admin", "админ", "administrator", "администратор"].includes(role)
  );
}

function canChangeTreasuryPaymentPerson_(login) {
  return treasuryLoginNorm_(login) === "r_gulnur";
}

app.get("/treasury-list", async (req, res) => {
  try {
    const login = treasuryLoginNorm_(req.query.login);
    const roleFt = String(req.query.role_ft || "").trim();

    const canManage = canManageTreasury_(login, roleFt);
    const canPay = canPayTreasury_(login, roleFt);
    const canChangePaymentPerson = canChangeTreasuryPaymentPerson_(login);

    const q = await pool.query(`
      SELECT
        i.id AS request_item_id,
        i.request_id,
        h.request_no,
        i.zvk_row_id,

        COALESCE(i.object, '') AS object,
        COALESCE(NULLIF(trim(f.legal_entity), ''), NULLIF(trim(i.src_d), ''), '') AS division,
        COALESCE(i.input_name, '') AS input_name,
        COALESCE(i.id_zvk, '') AS id_zvk,
        COALESCE(i.contractor, '') AS contractor,
        COALESCE(i.to_pay, 0) AS to_pay,
        COALESCE(i.pay_purpose, '') AS pay_purpose,
        COALESCE(i.src_o, '') AS src_o,
        COALESCE(i.money_type, '') AS money_type,
        COALESCE(i.dds_article, '') AS dds_article,
        COALESCE(i.contract_no, '') AS contract_no,
        COALESCE(i.invoice_no, '') AS invoice_no,
        i.invoice_date,
        COALESCE(i.invoice_pdf, '') AS invoice_pdf,

        COALESCE(NULLIF(trim(tq.payment_status), ''), 'Стандарт') AS payment_status,
        COALESCE(tq.sort_order, 1000000 + i.id) AS sort_order,
        COALESCE(tq.payment_person, '') AS payment_person,

        COALESCE(i.aray_paid, '') AS aray_paid,
        i.aray_pay_time,
        COALESCE(p.is_paid, '') AS is_paid,
        p.pay_time,

        h.approve_ermek_status,
        h.approve_ermek_time

      FROM public.request_items i
      JOIN public.request_head h
        ON h.id = i.request_id

      LEFT JOIN public.zvk z
        ON z.id = i.zvk_row_id

      LEFT JOIN public.ft f
        ON f.id_ft = COALESCE(i.id_ft, z.id_ft)

      LEFT JOIN public.zvk_pay p
        ON p.zvk_row_id = i.zvk_row_id

      LEFT JOIN public.treasury_queue tq
        ON tq.zvk_row_id = i.zvk_row_id

      WHERE i.zvk_row_id IS NOT NULL
        AND lower(trim(COALESCE(h.approve_ermek_status, '')))
            IN ('согласовано', 'утверждено', 'да')

      ORDER BY
        CASE COALESCE(NULLIF(trim(tq.payment_status), ''), 'Стандарт')
          WHEN 'Грос' THEN 1
          WHEN 'Стандарт' THEN 2
          WHEN 'Пауза' THEN 3
          ELSE 4
        END,
        COALESCE(tq.sort_order, 1000000 + i.id),
        i.id
    `);

    return res.json({
      success: true,
      rows: q.rows,
      can_manage_priority: canManage,
      can_mark_paid: canPay,
      can_change_payment_person: canChangePaymentPerson
    });

  } catch (e) {
    console.error("treasury-list error:", e);
    return res.status(500).json({ success: false, error: e.message });
  }
});

app.post("/treasury-status", async (req, res) => {
  const client = await pool.connect();

  try {
    const login = treasuryLoginNorm_(req.body?.login);
    const roleFt = String(req.body?.role_ft || "").trim();
    const zvkRowId = Number(req.body?.zvk_row_id);
    const paymentStatus = String(req.body?.payment_status || "").trim();

    if (!canManageTreasury_(login, roleFt)) {
      return res.status(403).json({
        success: false,
        error: "Нет прав менять статус платежа"
      });
    }

    if (!zvkRowId) {
      return res.status(400).json({ success: false, error: "zvk_row_id required" });
    }

    if (!["Грос", "Стандарт", "Пауза"].includes(paymentStatus)) {
      return res.status(400).json({ success: false, error: "Некорректный статус платежа" });
    }

    await client.query("BEGIN");

    const exists = await client.query(`
      SELECT 1
      FROM public.request_items i
      JOIN public.request_head h ON h.id = i.request_id
      WHERE i.zvk_row_id = $1
        AND lower(trim(COALESCE(h.approve_ermek_status, '')))
            IN ('согласовано', 'утверждено', 'да')
      LIMIT 1
    `, [zvkRowId]);

    if (!exists.rowCount) {
      await client.query("ROLLBACK");
      return res.status(404).json({
        success: false,
        error: "Утвержденная строка Реестра не найдена"
      });
    }

    const maxOrder = await client.query(`
      SELECT COALESCE(MAX(sort_order), 0) AS max_order
      FROM public.treasury_queue
      WHERE payment_status = $1
    `, [paymentStatus]);

    const nextOrder = Number(maxOrder.rows[0]?.max_order || 0) + 10;

    await client.query(`
      INSERT INTO public.treasury_queue
        (zvk_row_id, payment_status, sort_order, updated_by, updated_at)
      VALUES
        ($1, $2, $3, $4, NOW())
      ON CONFLICT (zvk_row_id)
      DO UPDATE SET
        payment_status = EXCLUDED.payment_status,
        sort_order = EXCLUDED.sort_order,
        updated_by = EXCLUDED.updated_by,
        updated_at = NOW()
    `, [zvkRowId, paymentStatus, nextOrder, login]);

    await client.query("COMMIT");

    return res.json({
      success: true,
      zvk_row_id: zvkRowId,
      payment_status: paymentStatus,
      sort_order: nextOrder
    });

  } catch (e) {
    try { await client.query("ROLLBACK"); } catch (_) {}
    console.error("treasury-status error:", e);
    return res.status(500).json({ success: false, error: e.message });
  } finally {
    client.release();
  }
});

app.post("/treasury-payment-person", async (req, res) => {
  try {
    const login = treasuryLoginNorm_(req.body?.login);
    const zvkRowId = Number(req.body?.zvk_row_id);
    const paymentPerson = String(req.body?.payment_person || "").trim();
    if (!canChangeTreasuryPaymentPerson_(login)) {
      return res.status(403).json({
        success:false,
        error:"Поле «Платеж» может менять только Гулнур"
      });
    }
    if (!zvkRowId) return res.status(400).json({success:false,error:"zvk_row_id required"});
    if (!["", "Ардак", "Касымхан"].includes(paymentPerson)) return res.status(400).json({success:false,error:"Некорректное значение Платеж"});

    const exists = await pool.query(`
      SELECT i.id FROM public.request_items i
      JOIN public.request_head h ON h.id = i.request_id
      WHERE i.zvk_row_id = $1
        AND lower(trim(COALESCE(h.approve_ermek_status, ''))) IN ('согласовано', 'утверждено', 'да')
      LIMIT 1
    `,[zvkRowId]);
    if(!exists.rowCount) return res.status(404).json({success:false,error:"Утвержденная строка Реестра не найдена"});
    const fallbackOrder=1000000+Number(exists.rows[0].id||0);
    await pool.query(`
      INSERT INTO public.treasury_queue (zvk_row_id,payment_status,sort_order,payment_person,updated_by,updated_at)
      VALUES ($1,'Стандарт',$2,NULLIF($3,''),$4,NOW())
      ON CONFLICT (zvk_row_id) DO UPDATE SET
        payment_person=NULLIF(EXCLUDED.payment_person,''),updated_by=EXCLUDED.updated_by,updated_at=NOW()
    `,[zvkRowId,fallbackOrder,paymentPerson,login]);
    return res.json({success:true,zvk_row_id:zvkRowId,payment_person:paymentPerson});
  } catch(e) {
    console.error("treasury-payment-person error:",e);
    return res.status(500).json({success:false,error:e.message});
  }
});

app.post("/treasury-reorder", async (req, res) => {
  const client = await pool.connect();

  try {
    const login = treasuryLoginNorm_(req.body?.login);
    const roleFt = String(req.body?.role_ft || "").trim();
    const paymentStatus = String(req.body?.payment_status || "").trim();

    const rowIds = Array.isArray(req.body?.row_ids)
      ? [...new Set(req.body.row_ids.map(Number).filter(Boolean))]
      : [];

    if (!canManageTreasury_(login, roleFt)) {
      return res.status(403).json({
        success: false,
        error: "Только Ермек может менять приоритет"
      });
    }

    if (!["Грос", "Стандарт", "Пауза"].includes(paymentStatus)) {
      return res.status(400).json({
        success: false,
        error: "Некорректный статус платежа"
      });
    }

    if (!rowIds.length) {
      return res.status(400).json({ success: false, error: "row_ids required" });
    }

    await client.query("BEGIN");

    const valid = await client.query(`
      SELECT DISTINCT i.zvk_row_id
      FROM public.request_items i
      JOIN public.request_head h ON h.id = i.request_id
      WHERE i.zvk_row_id = ANY($1::bigint[])
        AND lower(trim(COALESCE(h.approve_ermek_status, '')))
            IN ('согласовано', 'утверждено', 'да')
    `, [rowIds]);

    const validSet = new Set(valid.rows.map(r => Number(r.zvk_row_id)));
    const invalid = rowIds.filter(id => !validSet.has(id));

    if (invalid.length) {
      await client.query("ROLLBACK");
      return res.status(400).json({
        success: false,
        error: "Есть строки, которых нет в утвержденном Реестре: " + invalid.join(", ")
      });
    }

    for (let index = 0; index < rowIds.length; index++) {
      const rowId = rowIds[index];
      const orderValue = (index + 1) * 10;

      await client.query(`
        INSERT INTO public.treasury_queue
          (zvk_row_id, payment_status, sort_order, updated_by, updated_at)
        VALUES
          ($1, $2, $3, $4, NOW())
        ON CONFLICT (zvk_row_id)
        DO UPDATE SET
          payment_status = EXCLUDED.payment_status,
          sort_order = EXCLUDED.sort_order,
          updated_by = EXCLUDED.updated_by,
          updated_at = NOW()
      `, [rowId, paymentStatus, orderValue, login]);
    }

    await client.query("COMMIT");

    return res.json({
      success: true,
      payment_status: paymentStatus,
      updated: rowIds.length
    });

  } catch (e) {
    try { await client.query("ROLLBACK"); } catch (_) {}
    console.error("treasury-reorder error:", e);
    return res.status(500).json({ success: false, error: e.message });
  } finally {
    client.release();
  }
});



// =====================================================
// КАЗНАЧЕЙСТВО: возврат оплаты в течение того же дня
// =====================================================
app.post("/treasury-return-paid", async (req, res) => {
  const client = await pool.connect();

  try {
    const requestId = Number(req.body?.request_id);
    const rowIds = Array.isArray(req.body?.row_ids)
      ? req.body.row_ids.map(Number).filter(Boolean)
      : [];
    const login = String(req.body?.login || "").trim().toLowerCase();

    if (!requestId) {
      return res.status(400).json({ success:false, error:"request_id required" });
    }

    if (!rowIds.length) {
      return res.status(400).json({ success:false, error:"row_ids required" });
    }

    const allowed = ["k_arailym", "admin", "b_erkin"].includes(login);
    if (!allowed) {
      return res.status(403).json({
        success:false,
        error:"Нет прав возвращать оплату"
      });
    }

    await client.query("BEGIN");

    const check = await client.query(`
      SELECT
        i.zvk_row_id,
        i.aray_paid,
        i.aray_pay_time,
        p.is_paid,
        p.pay_time
      FROM public.request_items i
      LEFT JOIN public.zvk_pay p
        ON p.zvk_row_id = i.zvk_row_id
      WHERE i.request_id = $1
        AND i.zvk_row_id = ANY($2::bigint[])
    `, [requestId, rowIds]);

    if (check.rowCount !== rowIds.length) {
      throw new Error("Не все строки найдены");
    }

    // Возвращать можно только в тот же календарный день по времени БД.
    const expired = check.rows.filter(r => {
      const paidAt = r.aray_pay_time || r.pay_time;
      if (!paidAt) return true;

      const d = new Date(paidAt);
      const now = new Date();

      return (
        d.getFullYear() !== now.getFullYear() ||
        d.getMonth() !== now.getMonth() ||
        d.getDate() !== now.getDate()
      );
    });

    if (expired.length) {
      await client.query("ROLLBACK");

      return res.status(400).json({
        success:false,
        error:"Возврат оплаты разрешён только до 23:59 дня оплаты"
      });
    }

    await client.query(`
      UPDATE public.request_items
      SET
        aray_paid = NULL,
        aray_pay_time = NULL,
        aray_paid_by = NULL
      WHERE request_id = $1
        AND zvk_row_id = ANY($2::bigint[])
    `, [requestId, rowIds]);

    await client.query(`
      UPDATE public.zvk_pay
      SET
        is_paid = NULL,
        pay_time = NULL
      WHERE zvk_row_id = ANY($1::bigint[])
    `, [rowIds]);

    await client.query("COMMIT");

    return res.json({
      success:true,
      request_id:requestId,
      returned:rowIds.length
    });

  } catch (e) {
    try { await client.query("ROLLBACK"); } catch (_) {}

    console.error("treasury-return-paid error:", e);

    return res.status(500).json({
      success:false,
      error:e.message
    });
  } finally {
    client.release();
  }
});



// ============================================================
// HR / Командировки (PostgreSQL schema hr)
// ВНИМАНИЕ: X-HR-API-KEY защищает вызовы от посторонних клиентов,
// но login от старого GAS-приложения не доказывает личность.
// До появления проверяемой сессии НЕ использовать боевые персональные данные.
// ============================================================
function hrApiGuard_(req,res,next) {
  const expected=process.env.HR_API_KEY;
  const received=req.get('X-HR-API-KEY') || '';
  if(!expected || expected.length<24) return res.status(503).json({success:false,error:'HR_API_KEY_NOT_CONFIGURED'});
  const crypto=require('crypto');
  const a=Buffer.from(expected),b=Buffer.from(received);
  if(a.length!==b.length || !crypto.timingSafeEqual(a,b))return res.status(401).json({success:false,error:'HR_UNAUTHORIZED'});
  next();
}
// Локальные заявки на командировку. Dudocs не используется.
const hrStatusLabel_ = s => ({draft:'Черновик',submitted:'Ожидает подписи',approved:'Согласовано',rejected:'Отклонено',signing:'На подписании',signed:'Подписан',cancelled:'Отозвана',hr_confirmed:'Подтверждено кадровиком'}[s]||s);
const hrClean_ = (v,max=300)=>String(v??'').trim().slice(0,max);
const hrLogin_ = v=>hrClean_(v,80).toLowerCase();
const hrRequired_ = (v,name,max=300)=>{const s=hrClean_(v,max);if(!s)throw Object.assign(new Error('Не заполнено: '+name),{status:400});return s;};
const hrPublic_ = r=>({
  id:r.request_no || String(r.id), owner_login:r.employee_login, created_by_login:r.created_by_login, employee:r.employee_name,
  employee_number:r.personnel_no||'',position:r.job_title||'',department:r.department||'',category:r.employee_category||'',
  legal_entity:r.legal_entity||'',destination:[r.destination_city,r.destination_country].filter(Boolean).join(', '),
  date_from:r.date_from instanceof Date?r.date_from.toISOString().slice(0,10):String(r.date_from||'').slice(0,10),
  date_to:r.date_to instanceof Date?r.date_to.toISOString().slice(0,10):String(r.date_to||'').slice(0,10),
  city_type:r.city_category||'',travel_route:r.travel_route||'',lodging_days:r.lodging_days??null,stays:r.lodging_stays||[],funding_source:r.funding_source||'',basis:r.basis_document||'',purpose:r.purpose||'',
  deputy_approved:r.deputy_action==='deputy_approve',deputy_approved_at:r.deputy_action==='deputy_approve'?r.deputy_action_at:null,
  deputy_assigned:hrDeputyCanSee_(r.employee_name),raw_status:r.status,status:r.signature_status==='crypto_verified_pending_trust'?'Подпись получена (проверка)':hrStatusLabel_(r.status),signature_status:r.signature_status||'',created_at:r.created_at,updated_at:r.updated_at,
  reviewer:r.director_decided_at?r.director_login:'',reviewed_at:r.director_decided_at||'',review_comment:r.director_comment||'',
  order_number:r.order_number||'',order_date:r.order_date instanceof Date?r.order_date.toISOString().slice(0,10):String(r.order_date||'').slice(0,10),order_pdf_url:r.order_pdf_url||'',
  days_count:r.days_count,per_diem_amount:r.per_diem_amount,lodging_amount:r.lodging_amount,
  travel_amount:r.travel_amount,other_amount:r.other_amount,daily_rate:r.daily_rate,total_amount:r.total_amount
});
const hrError_ = (res,e)=>{const code=e.status||500;if(code>=500)console.error('HR API:',e);return res.status(code).json({success:false,error:code>=500?'HR_SERVER_ERROR':e.message});};

app.get('/hr/trips',hrApiGuard_,async(req,res)=>{
 try{
  const verified=await getAuthenticatedFtUser(req);
  if(!verified)return res.status(401).json({success:false,error:'HR_SESSION_REQUIRED'});
  const login=hrLogin_(verified.login);
  if(req.query.login && hrLogin_(req.query.login)!==login)return res.status(403).json({success:false,error:'HR_SESSION_REQUIRED'});
  const director=login==='k_ermek',personnel=login==='h_r',deputy=login==='v_shevchenko';
  const viewAll=['b_erkin','s_zhasulan','k_ermek','h_r','a_symbat'].includes(login);
  // Restricted users see only trips they initiated, not trips assigned to an employee.
  // No deputy exception for list visibility; privileged logins are checked above.
  const where=viewAll?'':' WHERE lower(btrim(r.created_by_login))=$1';
  const q=`SELECT r.*,NULL::text AS signature_status,a.action AS deputy_action,a.occurred_at AS deputy_action_at
    FROM hr.trip_requests r LEFT JOIN LATERAL (
      SELECT action,occurred_at FROM hr.trip_approval_log
      WHERE trip_id=r.id AND action IN ('deputy_approve','edit','withdraw')
      ORDER BY occurred_at DESC,id DESC LIMIT 1
    ) a ON true`+where+' ORDER BY r.created_at DESC,r.id DESC LIMIT 2000';
  const out=await pool.query(q,viewAll?[]:[login]);
  res.json({success:true,is_director:director,is_hr:personnel,is_deputy:deputy,rows:out.rows.map(hrPublic_)});
 }catch(e){hrError_(res,e)}
});

// Справочник по списку от 23.10.2026. Различающиеся должности сохранены отдельно.
const hrEmployeeDirectory_ = [["Абданов Аңсар Талғатұлы", "Техник-геодезист", "Специалисты", "k_ermek", ""], ["Абдухалық Баян", "Юрист", "Специалисты", "k_ermek", ""], ["Аблаев Руслан Умарбекович", "Водитель Миксера", "Специалисты", "k_ermek", ""], ["Агзамов Родислав Гиффатович", "Водитель легкового автотранспррта", "Специалисты", "k_ermek", ""], ["Айжамбаева Айгерим Нурмуханбетовна", "Инженер ПТО", "Специалисты", "k_ermek", ""], ["Аканов Нуржан Бахтиярович", "Юрист", "Специалисты", "k_ermek", ""], ["Алдияров Шадияр Даулетдиярұлы", "Геодезист", "Специалисты", "k_ermek", ""], ["Алибек Дидар Ғайдарұлы", "Геодезист", "Специалисты", "k_ermek", "v_shevchenko"], ["Альжанов Касымбек Гинаятович", "Инженер ПТО", "Специалисты", "k_ermek", "v_shevchenko"], ["Альжанова Алтынгуль Алпамысовна", "Специалист по оперучету", "Специалисты", "k_ermek", ""], ["Анашова Алия Жумакуловна", "Бухгалтер-материалист", "Специалисты", "k_ermek", ""], ["Арзаматов Ержан Борангазиевич", "Заведующий складом", "Специалисты", "k_ermek", ""], ["Асқарбай Құлыбек Ерболатұлы", "Мастер участка", "Специалисты", "k_ermek", ""], ["Асыкбеков Ерсултан Казыханович", "Инженер ПТО", "Специалисты", "k_ermek", "v_shevchenko"], ["Асылбек Сағындық Сәкенұлы", "Аналитик", "Специалисты", "k_ermek", ""], ["Аяпбергенов Нургамит Нургалиевич", "Дорожный рабочий", "Специалисты", "k_ermek", ""], ["Аяпов Болат Рспаевич", "Механик", "Специалисты", "k_ermek", ""], ["Әбдірахман Сымбат Жексенқұлқызы", "Менеджер по развитию", "Специалисты", "k_ermek", ""], ["Әбдуәли Айдәулет Нұрланұлы", "Подсобный рабочий", "Специалисты", "k_ermek", ""], ["Баймагамбетов Еркин Дукетбаевич", "Начальник планово-экономического отдела", "Начальники", "k_ermek", ""], ["Баймолдин Куаныш Маратович", "Менеджер отдела снабжения", "Специалисты", "k_ermek", "v_shevchenko"], ["Баукенов Ардак Мейрамулы", "Менеджер отдела снабжения", "Специалисты", "k_ermek", ""], ["Баянбек Тимур", "Производитель работ", "Специалисты", "k_ermek", ""], ["Бибик Людмила Сергеевна", "Заведующий складом", "Специалисты", "k_ermek", ""], ["Бижуманова Зарина Есканатовна", "Начальник производственно-технического отдела", "Начальники", "k_ermek", ""], ["Бодягин Сергей Павлович", "Машинист погрузчика", "Специалисты", "k_ermek", ""], ["Болысов Ракымжан Естемесович", "Машинист автогрейдера", "Специалисты", "k_ermek", ""], ["Булатов Алмаз Аманжолович", "Специалист по учету ГСМ", "Специалисты", "k_ermek", ""], ["Габаев Малик Борисович", "Механик", "Специалисты", "k_ermek", ""], ["Гатовский Михаил Евгеньевич", "Руководитель проекта", "Специалисты", "k_ermek", "v_shevchenko"], ["Гишкелюк Сергей Иосифович", "Руководитель проекта", "Специалисты", "k_ermek", "v_shevchenko"], ["Губская Наталья Ивановна", "HR-Специалист", "Специалисты", "k_ermek", ""], ["Днишев Темирлан Алманович", "Специалист АХЧ", "Специалисты", "k_ermek", ""], ["Дорж Омиртай", "Сторож", "Специалисты", "k_ermek", ""], ["Елеуғазиев Бақытжан Айтқазыұлы", "Геодезист", "Специалисты", "k_ermek", ""], ["Ерджанов Нуртаза Нурджанович", "Машинист экскаватора", "Специалисты", "k_ermek", ""], ["Ерисковский Виталий Евгеньевич", "Производитель работ", "Специалисты", "k_ermek", "v_shevchenko"], ["Ерлік Расул Қанатұлы", "Специалист СБ", "Специалисты", "k_ermek", ""], ["Ермагамбетова Валентина Саиновна", "Инженер ПТО", "Специалисты", "k_ermek", ""], ["Ермаганбетов Мухтар Баяндыевич", "Бухгалтер-материалист", "Специалисты", "k_ermek", ""], ["Жаишібек Елнұр Илинарұлы", "Руководитель проекта", "Специалисты", "k_ermek", "v_shevchenko"], ["Жакаева Алима Абилкановна", "Менеджер по развитию", "Специалисты", "k_ermek", ""], ["Жалмаганова Маржан Кошкимбаевна", "Специалист по государственным закупкам", "Специалисты", "k_ermek", ""], ["Жарқымбаева Қарлығаш Талғатқызы", "Ведущий инженер ПТО", "Специалисты", "k_ermek", ""], ["Жунусов Жуматай Жумашович", "Машинист автогрейдера", "Специалисты", "k_ermek", ""], ["Жұмабекұлы Айболат", "Инженер ПТО", "Специалисты", "k_ermek", "v_shevchenko"], ["Заитова Алия Исмагиловна", "Главный бухгалтер", "Начальники", "k_ermek", ""], ["Ибрашев Жомарт Бактыбаевич", "Машинист гусеничного крана", "Специалисты", "k_ermek", ""], ["Игизбаева Мадина Елюбаевна", "Офис-менеджер", "Специалисты", "k_ermek", ""], ["Ильина Галина Николаевна", "Подсобный рабочий", "Специалисты", "k_ermek", ""], ["Искаков Ерлан Муратович", "Специалист по снабжению", "Специалисты", "k_ermek", ""], ["Кайраханов Досан Бекенович", "Механик", "Специалисты", "k_ermek", "v_shevchenko"], ["Кайроллаев Темирлан Нуртаевич", "Оператор фрезы", "Специалисты", "k_ermek", ""], ["Калиев Серик Маликович", "Начальник отдела геодезии", "Начальники", "k_ermek", ""], ["Капитоненко Алексей Викторович", "Главный механик", "Начальники", "k_ermek", ""], ["Касенов Ермек Ергазыевич", "Управляющий директор", "Руководство", "k_ermek", ""], ["Касенова Арайлым Бакытбековна", "Бухгалтер", "Специалисты", "k_ermek", ""], ["Касенова Жанар Амантаевна", "Финансовый аналитик", "Специалисты", "k_ermek", ""], ["Катвалян Вардан Коляевич", "Водитель легкового автотранспррта", "Специалисты", "k_ermek", ""], ["Кенжалина Булбул Бакытжановна", "Инженер-сметчик", "Специалисты", "k_ermek", ""], ["Кенжебаева Самал Мухтаровна", "Бухгалтер-материалист", "Специалисты", "k_ermek", ""], ["Кеңесбай Дәулет Рүстемұлы", "Дорожный рабочий", "Специалисты", "k_ermek", ""], ["Койлибаев Марат Ерланович", "Директор по строительству", "Руководство", "k_ermek", ""], ["Колесников Александр Иванович", "Инженер ПТО", "Специалисты", "k_ermek", "v_shevchenko"], ["Колесниченко Владимир Борисович", "Машинист катка", "Специалисты", "k_ermek", ""], ["Комар Михаил Юрьевич", "Слесарь", "Специалисты", "k_ermek", ""], ["Кузнецов Сергей Александрович", "Начальник участка", "Начальники", "k_ermek", "v_shevchenko"], ["Локшина Нина Федоровна", "Инженер-сметчик", "Специалисты", "k_ermek", ""], ["Лопухов Александр Сергеевич", "Помощник оператора БСУ", "Специалисты", "k_ermek", ""], ["Лосев Олег Аркадьевич", "Инженер по ОТ и ТБ", "Специалисты", "k_ermek", ""], ["Майрамбаев Канат Жанкелдиулы", "Дорожный рабочий", "Специалисты", "k_ermek", ""], ["Максимов Павел Валерьевич", "Прораб (производитель работ)", "Специалисты", "k_ermek", "v_shevchenko"], ["Малгаждар Саят Зиятулы", "Заместитель начальника отдела снабжения", "Специалисты", "k_ermek", ""], ["Матолинец Дмитрий Валерьевич", "Дорожный рабочий", "Специалисты", "k_ermek", ""], ["Мешитбаева Куралай Махамбетовна", "уборщица помещений", "Специалисты", "k_ermek", ""], ["Моисеева Нина Петровна", "Инженер-сметчик", "Специалисты", "k_ermek", ""], ["Мустафин Сагдат Шахматович", "Машинист экскаватора", "Специалисты", "k_ermek", ""], ["Нагметжанов Биржан Камалович", "начальник участка", "Специалисты", "k_ermek", ""], ["Наурызов Диас Сарсенбекұлы", "Дорожный рабочий", "Специалисты", "k_ermek", ""], ["Ниязалы Әлібек Берікұлы", "Руководитель проектов", "Специалисты", "k_ermek", "v_shevchenko"], ["Ногай Василий Дмитриевич", "Руководитель проекта", "Специалисты", "k_ermek", ""], ["Омаров Мереке Оразович", "Координатор проекта", "Специалисты", "k_ermek", ""], ["Оспанов Бакытжан Султангалиевич", "Начальник отдела снабжения", "Начальники", "k_ermek", ""], ["Рахимова Гульнур Акылбаевна", "Менеджер отдела снабжения", "Специалисты", "k_ermek", ""], ["Рахманов Канат Усенбаевич", "Оператор автогрейдера", "Специалисты", "k_ermek", ""], ["Рахматуллаев Хамид Акбаралиевич", "Лаборант", "Специалисты", "k_ermek", ""], ["Рахпанов Касымхан Алпысбайулы", "Начальник отдела снабжения", "Начальники", "k_ermek", ""], ["Рыбалкин Илья Геннадьевич", "Машинист экскаватора", "Специалисты", "k_ermek", ""], ["Рыбалкина Ольга Викторовна", "Подсобный рабочий", "Специалисты", "k_ermek", ""], ["Сағат Заңгар Дінмухамедұлы", "Подсобный рабочий", "Специалисты", "k_ermek", ""], ["Сағатов Нуртөре Дінмухамедұлы", "Учетчик", "Специалисты", "k_ermek", "v_shevchenko"], ["Садуакасов Орынбасар Ардақұлы", "машинист фрезы", "Специалисты", "k_ermek", ""], ["Салкенова Молдргоз Айдаркеновна", "Инженер ПТО", "Специалисты", "k_ermek", ""], ["Сапуанов Тельман Гайсинович", "Водитель Миксера", "Специалисты", "k_ermek", ""], ["Сейткапаров Аслан Жексебаевич", "Инженер ПТО", "Специалисты", "k_ermek", ""], ["Селин Илья Александрович", "Охранник", "Специалисты", "k_ermek", ""], ["Симаков Александр Николаевич", "Мастер участка", "Специалисты", "k_ermek", "v_shevchenko"], ["Сулейменов Алмаз Омурзакович", "Инженер по ОТ и ТБ", "Специалисты", "k_ermek", ""], ["Сыздыкова Ольга Васильевна", "уборщица помещений", "Специалисты", "k_ermek", ""], ["Таймуханбетов Серик Келмуханбетович", "Сторож", "Специалисты", "k_ermek", ""], ["Танкиев Серик Орунбасович", "Финансовый менеджер", "Специалисты", "k_ermek", ""], ["Танкиева Анар Нурболатовна", "Менеджер", "Специалисты", "k_ermek", ""], ["Тасимов Еркебулан Серикович", "Прораб (производитель работ)", "Специалисты", "k_ermek", ""], ["Тасимов Ислам Серикович", "Дорожный рабочий", "Специалисты", "k_ermek", ""], ["Таубаев Жалгасбай Ахылбаевич", "Дорожный рабочий", "Специалисты", "k_ermek", ""], ["Теберіков Мадияр Сардарбекұлы", "Помошник геодезиста", "Специалисты", "k_ermek", ""], ["Тен Виталий Юрьевич", "Юрист", "Специалисты", "k_ermek", ""], ["Тлеулесов Ануар Баянбекович", "Начальник дорожной лаборатории", "Специалисты", "k_ermek", "v_shevchenko"], ["Торебеков Ержигит Муратбекович", "Начальник участка по строительству дорог", "Специалисты", "k_ermek", ""], ["Тохсанбаев Танат Толейбекулы", "Водитель легкового автотранспррта", "Специалисты", "k_ermek", ""], ["Төлеуов Рустем Наурзбайұлы", "Машинист катка", "Специалисты", "k_ermek", ""], ["Төлеухан Алмаз Амантайұлы", "Юрист", "Специалисты", "k_ermek", ""], ["Уразметов Мухаммат Жиянбаевич", "Мастер участка", "Специалисты", "k_ermek", "v_shevchenko"], ["Утегенов Даулет Мурзагалиевич", "Геодезист", "Специалисты", "k_ermek", "v_shevchenko"], ["Утельбаева Динара Бауржановна", "Менеджер по развитию", "Специалисты", "k_ermek", ""], ["Хусаинов Алмас Абдулхасенович", "и.о. начальника участка", "Специалисты", "k_ermek", "v_shevchenko"], ["Шаймерденов Зейнур Куснуллаевич", "Водитель Миксера", "Специалисты", "k_ermek", ""], ["Шалманов Бауыржан Талапович", "Начальник участка", "Специалисты", "k_ermek", ""], ["Шарипов Амангельди Нургабылович", "Начальник участка", "Специалисты", "k_ermek", ""], ["Шәріпбай Ақкенже Шәріпбайқызы", "Инженер ПТО", "Специалисты", "k_ermek", ""], ["Шевченко Владимир Викторович", "Заместитель директора по строительству", "Начальники", "k_ermek", ""], ["Шишкин Юрий Геннадьевич", "Производитель работ", "Специалисты", "k_ermek", "v_shevchenko"], ["Шіркінбай Алтынбек Еркінбекұлы", "Машинист экскаватора", "Специалисты", "k_ermek", ""], ["Шохшин Бекзат Сейсембекович", "Водитель легкового автотранспррта", "Специалисты", "k_ermek", ""], ["Шохшин Жандос Сарсенбекович", "Директор", "Руководство", "k_ermek", ""], ["Шохшина Айзат Жексенкуловна", "Бухгалтер", "Специалисты", "k_ermek", ""], ["Юкасканов Бауыржан Бекенович", "Машинист бульдозера", "Специалисты", "k_ermek", ""], ["Альжанов Жусуп Эрбатырович", "Водитель автобуса", "Специалисты", "k_ermek", ""], ["Аслан-оглы Рашид Асланович", "Оператор буровой установки", "Оператор", "k_ermek", ""], ["Аслан-оглы Хусейн Асланович", "Помощник оператора буровой установки", "Оператор", "k_ermek", ""], ["Аубакиров Ансаган Казанбаевич", "Оператор асфальтоукладчика", "Специалисты", "k_ermek", ""], ["Аубакиров Бекзат Берикович", "Оператор асфальтоукладчика", "Специалисты", "k_ermek", ""], ["Әбілкаиров Нұрбек Бейсенбайұлы", "Оператор асфальтоукладчика", "Специалисты", "k_ermek", ""], ["Байтасов Турар Керимбайулы", "Водитель грузового автомобиля", "Специалисты", "k_ermek", ""], ["Бедельбаев Канат Рафикович", "Водитель грузового автомобиля Тонар", "Специалисты", "k_ermek", ""], ["Безлер Евгений Викторович", "Водитель грузового автомобиля", "Специалисты", "k_ermek", ""], ["Беккалиев Сагындык Султанович", "Водитель грузового автомобиля Тонар", "Специалисты", "k_ermek", ""], ["Бекмагамбетов Казиз Турсунович", "Водитель грузового автомобиля", "Специалисты", "k_ermek", ""], ["Боярский Антон Петрович", "Машинист катка", "Специалисты", "k_ermek", ""], ["Бурнашов Виктор Сергеевич", "Водитель грузового автомобиля", "Специалисты", "k_ermek", ""], ["Винокуров Владимир Васильевич", "Водитель манипулятора", "Специалисты", "k_ermek", ""], ["Ескараев Нурлан Дуйсенгазиевич", "Водитель грузового автомобиля", "Специалисты", "k_ermek", ""], ["Ефименко Николай Николаевич", "Водитель грузового автомобиля Самосвал", "Специалисты", "k_ermek", ""], ["Избасаров Бауржан Тыништыкович", "Водитель грузового автомобиля", "Специалисты", "k_ermek", ""], ["Избасаров Канат Тынштыкпаевич", "Механик", "Специалисты", "k_ermek", ""], ["Илгамов Наил Нагимзянович", "Водитель грузового автомобиля Самосвал", "Специалисты", "k_ermek", ""], ["Искаков Ерлан Муратович", "Специалист отдела снабжения", "Специалисты", "k_ermek", ""], ["Карин Канат Асланович", "Диспетчер", "Специалисты", "k_ermek", ""], ["Кармажаков Сергей Львович", "Водитель грузового автомобиля", "Тралист", "k_ermek", ""], ["Кисамиденов Кожахмет Рахметоллаевич", "Оператор асфальтоукладчика", "Специалисты", "k_ermek", ""], ["Комар Владислав Юрьевич", "Слесарь", "Специалисты", "k_ermek", ""], ["Косов Асет Суюндыкович", "Водитель грузового автомобиля", "Специалисты", "k_ermek", ""], ["Крыкбаев Талимжан Амантаевич", "менеджер отдела механизации", "Специалисты", "k_ermek", ""], ["Кульсаринов Куаныш Мажитович", "Водитель грузового автомобиля Тонар", "Специалисты", "k_ermek", ""], ["Кумакбаев Амангильды Калиевич", "Водитель грузового автомобиля", "Тралист", "k_ermek", ""], ["Кучеренков Игорь Викторович", "Водитель грузового автомобиля", "Специалисты", "k_ermek", ""], ["Қасенбек Нұрбол", "оператор погрузчика", "Специалисты", "k_ermek", ""], ["Қинаят Жалғас Асхатұлы", "Машинист катка", "Специалисты", "k_ermek", ""], ["Маргун Валентина Васильевна", "медицинская сестра", "Специалисты", "k_ermek", ""], ["Машенов Бауыржан Джуматаевич", "Водитель грузового автомобиля Тонар", "Специалисты", "k_ermek", ""], ["Мельников Вадим Андреевич", "Оператор буровой установки", "Оператор", "k_ermek", ""], ["Мухаев Нурали Турсунбаевич", "Водитель грузового автомобиля", "Специалисты", "k_ermek", ""], ["Осимов Серикбек Оспанович", "Водитель грузового автомобиля", "Специалисты", "k_ermek", ""], ["Өтепберген Абзал Есқожаұлы", "Руководитель транспортной логистики", "Специалисты", "k_ermek", ""], ["Рысбаев Бекзатгали Абдирахимбаевич", "Водитель грузового автомобиля Самосвал", "Специалисты", "k_ermek", ""], ["Садыбеков Аскар Чапаевич", "Водитель грузового автомобиля", "Специалисты", "k_ermek", ""], ["Сатпеков Ансаган Ерсинович", "Машинист катка", "Специалисты", "k_ermek", ""], ["Сериков Азамат Аскарович", "Механик", "Специалисты", "k_ermek", ""], ["Серікбол Ерасыл Еркінұлы", "Машинист катка", "Специалисты", "k_ermek", ""], ["Сизихин Аркадий Валериевич", "Машинист погрузчика", "Специалисты", "k_ermek", ""], ["Сулейменов Жасулан Муратович", "Главный бухгалтер", "Начальники", "k_ermek", ""], ["Текебаев Данияр Кайратович", "Оператор асфальтоукладчика", "Специалисты", "k_ermek", ""], ["Тлеубаев Арман Азаматұлы", "Оператор асфальтоукладчика", "Специалисты", "k_ermek", ""], ["Токин Ислам Асылбекович", "Машинист катка", "Специалисты", "k_ermek", ""], ["Тукеев Асхат Амангельдаевич", "Машинист катка", "Специалисты", "k_ermek", ""], ["Тылик Константин Константинович", "Водитель грузового автомобиля", "Специалисты", "k_ermek", ""], ["Чимирюк Виктор Николаевич", "Водитель грузового автомобиля Самосвал", "Специалисты", "k_ermek", ""], ["Чимирюк Николай Иванович", "Водитель топливозаправщика", "Специалисты", "k_ermek", ""], ["Шаруда Николай Николаевич", "Водитель грузового автомобиля", "Специалисты", "k_ermek", ""], ["Шойбалсан Бәйдібек Талғатұлы", "Водитель грузового автомобиля Самосвал", "Специалисты", "k_ermek", ""], ["Шумилов Александр Владимирович", "Водитель автобуса", "Специалисты", "k_ermek", ""], ["Щучкин Александр Владимирович", "Водитель грузового автомобиля", "Тралист", "k_ermek", ""]];
const hrEmployeeName_ = v=>String(v||'').normalize('NFC').replace(/\s+/g,' ').trim().toLocaleLowerCase('ru-RU');
const hrDeputyEmployeeNames_ = [...new Set(hrEmployeeDirectory_.filter(r=>r[4]==='v_shevchenko').map(r=>hrEmployeeName_(r[0])))];
const hrDeputyCanSee_ = name=>hrDeputyEmployeeNames_.includes(hrEmployeeName_(name));
function hrDirectoryRecord_(b){
 const matches=hrEmployeeDirectory_.filter(r=>hrEmployeeName_(r[0])===hrEmployeeName_(b.employee)
  &&hrEmployeeName_(r[1])===hrEmployeeName_(b.position)&&hrEmployeeName_(r[2])===hrEmployeeName_(b.category));
 if(!matches.length)throw Object.assign(new Error('Выберите сотрудника и его должность из актуального списка'),{status:400});
 return matches[0];
}

function hrTripValidatedData_(b){
  const entry=hrDirectoryRecord_(b);
  b={...b,employee:entry[0],position:entry[1],category:entry[2]};
  const employee=hrRequired_(b.employee,'employee');
  const position=hrRequired_(b.position,'position');
  const category=hrRequired_(b.category,'category');
  const legal=hrRequired_(b.legal_entity,'legal_entity');
  const stays=Array.isArray(b.stays)?b.stays:[];
  if(stays.length<1||stays.length>30)throw Object.assign(new Error('Укажите от 1 до 30 городов'),{status:400});
  const allowedTypes=new Set(['major','regional','district','rural']);
  const cleanedStays=stays.map((item,i)=>{
   const city=hrRequired_(item.city,'город '+(i+1),200);
   const type=hrClean_(item.type,30);
   const nights=Number(item.nights);
   if(!allowedTypes.has(type)||!Number.isInteger(nights)||nights<0||nights>366)
     throw Object.assign(new Error('Неверный тип города или число ночей в строке '+(i+1)),{status:400});
   return {city,type,nights};
  });
  const destination=cleanedStays.map(x=>x.city).join(' – ');
  const cityType=cleanedStays.length===1?cleanedStays[0].type:'Несколько типов';
  const purpose=hrRequired_(b.purpose,'purpose',3000);
  const from=hrRequired_(b.date_from,'date_from',10),to=hrRequired_(b.date_to,'date_to',10);
  const iso=/^\d{4}-\d{2}-\d{2}$/;
  const d1=new Date(from+'T00:00:00Z'),d2=new Date(to+'T00:00:00Z');
  if(!iso.test(from)||!iso.test(to)||Number.isNaN(d1.getTime())||Number.isNaN(d2.getTime())||d1.toISOString().slice(0,10)!==from||d2.toISOString().slice(0,10)!==to||d2<d1)throw Object.assign(new Error('Неверный период командировки'),{status:400});
  const periodDays=Math.round((d2-d1)/86400000)+1;
  const days=periodDays;
  const overnight=cleanedStays.reduce((n,x)=>n+x.nights,0);
  if(!Number.isInteger(days)||days<1||days>366||!Number.isInteger(overnight)||overnight<0||overnight>days)
    throw Object.assign(new Error('Неверное количество суток или дней проживания'),{status:400});
  const route=hrRequired_(b.travel_route,'travel_route',1000);
  // Ставки по принятой модели: 1 МРП = 4325 тг (параметр для 2026 г.).
  // Проживание предварительно считаем по ночам, а суточные — по календарным дням.
  const baseRate=4325;
  // Категории и типы городов строго по формулам кадровой Google-таблицы.
  const categoryKey=/^(оператор|тралист)$/i.test(category)?'specialist':/руковод/i.test(category)?'leader':/началь/i.test(category)?'head':/специал/i.test(category)?'specialist':null;
  const dailyCoefficients={leader:4,head:3,specialist:2};
  const hotelCoefficients={leader:{major:10,regional:7,district:5,rural:3},
    head:{major:7,regional:4,district:4,rural:3},
    specialist:{major:4,regional:3,district:3,rural:3}};
  if(!categoryKey)throw Object.assign(new Error('Неверная категория сотрудника или тип города'),{status:400});
  const amountNumber=(v,label)=>{
    const value=Number(String(v??'0').replace(/\s/g,'').replace(',','.'));
    if(!Number.isFinite(value)||value<0||value>1000000000)
      throw Object.assign(new Error('Неверная сумма: '+label),{status:400});
    return Math.round(value*100)/100;
  };
  const dailyRate=baseRate*(/^(оператор|тралист)$/i.test(category)?4:dailyCoefficients[categoryKey]);
  const perDiem=days*dailyRate;
  const lodging=cleanedStays.reduce((sum,x)=>sum+x.nights*baseRate*hotelCoefficients[categoryKey][x.type],0);

  if(days>366)throw Object.assign(new Error('Период превышает 366 дней'),{status:400});
  const parts=destination.split(',');const city=parts.shift().trim();const country=parts.join(',').trim()||'Казахстан';
  return {employee,position,category,legal,city,country,cityType,from,to,purpose,days,dailyRate,perDiem,lodging,route,overnight,cleanedStays};
}

app.post('/hr/trips',hrApiGuard_,async(req,res)=>{
 const client=await pool.connect();
 try{
  const user=await getAuthenticatedFtUser(req,client);
  if(!user)throw Object.assign(new Error('HR_SESSION_REQUIRED'),{status:401});
  const b=req.body||{},login=hrLogin_(user.login);
  if(b.login && hrLogin_(b.login)!==login)throw Object.assign(new Error('HR_SESSION_REQUIRED'),{status:403});
  const {employee,position,category,legal,city,country,cityType,from,to,purpose,days,dailyRate,perDiem,lodging,route,overnight,cleanedStays}=hrTripValidatedData_(b);
  await client.query('BEGIN');
  // В форме оставлены только поля Google Формы. Старые колонки в БД
  // сохраняются для совместимости с историческими заявками.
  const q=await client.query(`INSERT INTO hr.trip_requests
    (created_by_login,employee_login,employee_name,job_title,employee_category,legal_entity,
     destination_city,destination_country,city_category,date_from,date_to,purpose,
     days_count,daily_rate,per_diem_amount,lodging_amount,total_amount,travel_route,lodging_days,lodging_stays,status)
    VALUES ($1,$1,$2,$3,$4,$5,$6,$7,$8,$9::date,$10::date,$11,$12,$13,$14,$15,$16,$17,$18,$19::jsonb,'submitted') RETURNING id`,
    [login,employee,position,category,legal,city,country,cityType,from,to,purpose,
     days,dailyRate,perDiem,lodging,perDiem+lodging,route,overnight,JSON.stringify(cleanedStays)]);
  await client.query('INSERT INTO hr.trip_approval_log(trip_id,actor_login,action,new_status) VALUES($1,$2,$3,$4)',[q.rows[0].id,login,'submitted','submitted']);
  const after=await client.query('SELECT request_no FROM hr.trip_requests WHERE id=$1',[q.rows[0].id]);
  await client.query('COMMIT');
  res.status(201).json({success:true,id:after.rows[0].request_no});
 }catch(e){try{await client.query('ROLLBACK')}catch(_){}hrError_(res,e)}finally{client.release()}
});
// Инициатор может отозвать только свою ещё не подписанную заявку.
app.post('/hr/trips/withdraw',hrApiGuard_,async(req,res)=>{
 const client=await pool.connect();
 try{
  const user=await getAuthenticatedFtUser(req,client);
  const login=hrLogin_(user && user.login);
  if(!login)throw Object.assign(new Error('Войдите в Service NS заново'),{status:401});
  const id=hrClean_((req.body||{}).id,80);
  if(!/^\d+$/.test(id))throw Object.assign(new Error('Неверный номер заявки'),{status:400});
  await client.query('BEGIN');
  // UPDATE блокирует строку: одновременное подписание и отзыв не могут пройти оба.
  const updated=await client.query(`UPDATE hr.trip_requests
    SET status='cancelled',updated_at=now()
    WHERE request_no=$1 AND lower(btrim(created_by_login))=$2
      AND status='submitted' AND director_decided_at IS NULL
    RETURNING id`,[id,login]);
  if(updated.rowCount!==1)throw Object.assign(new Error('Можно отозвать только свою заявку, которая ещё не подписана и не обработана'),{status:409});
  await client.query(`INSERT INTO hr.trip_approval_log
    (trip_id,actor_login,action,previous_status,new_status,comment_text)
    VALUES($1,$2,'withdraw','submitted','cancelled','Заявка отозвана инициатором')`,[updated.rows[0].id,login]);
  await client.query('COMMIT');
  res.json({success:true,status:hrStatusLabel_('cancelled')});
 }catch(e){try{await client.query('ROLLBACK')}catch(_){}hrError_(res,e)}finally{client.release()}
});


// Только кадровик h_r: изменение данных без изменения автора и статуса.
app.post('/hr/trips/update',hrApiGuard_,async(req,res)=>{
 const client=await pool.connect();
 try{
  const user=await getAuthenticatedFtUser(req,client);
  if(!user||hrLogin_(user.login)!=='h_r')
    throw Object.assign(new Error('Редактирование доступно только кадровику h_r'),{status:403});
  const b=req.body||{},id=hrClean_(b.id,80);
  if(!/^\d+$/.test(id))throw Object.assign(new Error('Неверный номер заявки'),{status:400});
  const {employee,position,category,legal,city,country,cityType,from,to,purpose,days,dailyRate,perDiem,lodging,route,overnight,cleanedStays}=hrTripValidatedData_(b);
  await client.query('BEGIN');
  const found=await client.query('SELECT * FROM hr.trip_requests WHERE request_no=$1 FOR UPDATE',[id]);
  const trip=found.rows[0];
  if(!trip)throw Object.assign(new Error('Заявка не найдена'),{status:404});
  if(!['draft','submitted','rejected','cancelled'].includes(trip.status)||trip.order_pdf_url)
    throw Object.assign(new Error('После подписания изменение данных запрещено'),{status:409});
  const currentTime=new Date(trip.updated_at||trip.created_at).getTime();
  const expectedTime=new Date(b.expected_updated_at).getTime();
  if(!Number.isFinite(expectedTime)||expectedTime!==currentTime)
    throw Object.assign(new Error('Заявка уже изменена. Обновите список и откройте её заново'),{status:409});
  await client.query(`UPDATE hr.trip_requests SET
    employee_name=$2,job_title=$3,employee_category=$4,legal_entity=$5,
    destination_city=$6,destination_country=$7,city_category=$8,date_from=$9::date,date_to=$10::date,
    purpose=$11,days_count=$12,daily_rate=$13,per_diem_amount=$14,lodging_amount=$15,
    total_amount=$16,travel_route=$17,lodging_days=$18,lodging_stays=$19::jsonb,updated_at=now()
    WHERE id=$1`,[trip.id,employee,position,category,legal,city,country,cityType,from,to,purpose,
     days,dailyRate,perDiem,lodging,perDiem+lodging+Number(trip.travel_amount||0)+Number(trip.other_amount||0),route,overnight,JSON.stringify(cleanedStays)]);
  await client.query(`INSERT INTO hr.trip_approval_log
    (trip_id,actor_login,action,previous_status,new_status,comment_text)
    VALUES($1,$2,'edit',$3,$3,'Данные заявки изменены кадровиком до подписания')`,[trip.id,user.login,trip.status]);
  await client.query('COMMIT');
  res.json({success:true,id:id});
 }catch(e){try{await client.query('ROLLBACK')}catch(_){}hrError_(res,e)}finally{client.release()}
});


// Необязательное согласование Шевченко: статус submitted сохраняется.
// Подпись k_ermek никогда не зависит от этого согласования.
app.post('/hr/trips/deputy-approve',hrApiGuard_,async(req,res)=>{
 const client=await pool.connect();
 try{
  const user=await getAuthenticatedFtUser(req,client);
  if(!user||hrLogin_(user.login)!=='v_shevchenko')
    throw Object.assign(new Error('Согласование доступно только v_shevchenko'),{status:403});
  const id=hrClean_((req.body||{}).id,80);
  if(!/^\d+$/.test(id))throw Object.assign(new Error('Неверный номер заявки'),{status:400});
  await client.query('BEGIN');
  const q=await client.query('SELECT * FROM hr.trip_requests WHERE request_no=$1 FOR UPDATE',[id]);
  const trip=q.rows[0];
  if(!trip||!hrDeputyCanSee_(trip.employee_name))throw Object.assign(new Error('Нет доступа к этой заявке'),{status:403});
  if(trip.status!=='submitted'||trip.director_decided_at)
    throw Object.assign(new Error('Согласование возможно только до подписания, пока заявка ожидает подписи'),{status:409});
  const latest=await client.query(`SELECT action FROM hr.trip_approval_log
    WHERE trip_id=$1 AND action IN ('deputy_approve','edit','withdraw')
    ORDER BY occurred_at DESC,id DESC LIMIT 1`,[trip.id]);
  if(latest.rows[0]?.action!=='deputy_approve'){
   await client.query(`INSERT INTO hr.trip_approval_log(trip_id,actor_login,action,previous_status,new_status,comment_text)
    VALUES($1,$2,'deputy_approve','submitted','submitted','Согласовано Шевченко. Подпись директора независима')`,[trip.id,user.login]);
  }
  await client.query('COMMIT');
  res.json({success:true,deputy_approved:true});
 }catch(e){try{await client.query('ROLLBACK')}catch(_){}hrError_(res,e)}finally{client.release()}
});

app.post('/hr/trips/review',hrApiGuard_,async(req,res)=>{
 const client=await pool.connect();
 try{
  const b=req.body||{}, id=hrClean_(b.id,80),decision=hrClean_(b.decision,20),comment=hrClean_(b.comment,1000);
  // Проверяем реальную сессию Render, а не логин из URL / тела запроса.
  const user=await getAuthenticatedFtUser(req,client);
  if(!user||hrLogin_(user.login)!=='k_ermek')
    throw Object.assign(new Error('Требуется вход в систему под k_ermek'),{status:403});
  if(!['sign','reject'].includes(decision))throw Object.assign(new Error('Недопустимое действие'),{status:400});
  if(decision==='reject'&&!comment)throw Object.assign(new Error('Укажите причину отказа'),{status:400});
  if(!/^\d+$/.test(id))throw Object.assign(new Error('Неверный номер заявки'),{status:400});
  const next=decision==='sign'?'signed':'rejected';
  await client.query('BEGIN');
  const updated=await client.query(`UPDATE hr.trip_requests
    SET status=$1,director_decided_at=now(),director_comment=$2,director_login=$4,updated_at=now()
    WHERE request_no=$3 AND status='submitted'
    RETURNING id,director_decided_at`,[next,comment||null,id,user.login]);
  if(updated.rowCount!==1)throw Object.assign(new Error('Заявка не найдена или уже обработана'),{status:409});
  await client.query(`INSERT INTO hr.trip_approval_log(trip_id,actor_login,action,previous_status,new_status,comment_text)
    VALUES($1,$2,$3,'submitted',$4,$5)`,[updated.rows[0].id,user.login,decision,next,comment||null]);
  await client.query('COMMIT');
  res.json({success:true,status:hrStatusLabel_(next),director_login:user.login,
    director_decided_at:updated.rows[0].director_decided_at});
 }catch(e){try{await client.query('ROLLBACK')}catch(_){}hrError_(res,e)}finally{client.release()}
});

// ============================================================


// =====================================================

// =====================================================
// LOCAL HR: кадровик -> финальный PDF Drive -> ФТ -> пул -> Реестр.
// Отдельно от KEDO. Кнопка директора = внутреннее подтверждение, НЕ ЭЦП.
// =====================================================
const hrOrderFolderId_ = String(process.env.GOOGLE_DRIVE_FOLDER_ID || '').trim();
const hrOrderEsc_ = v => String(v??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
function hrOrderDate_(d) {
  const x=String(d instanceof Date?d.toISOString().slice(0,10):d||'').slice(0,10);
  return /^\d{4}-\d\d-\d\d$/.test(x)?x.slice(8)+'.'+x.slice(5,7)+'.'+x.slice(0,4):x;
}
function hrOrderDateValid_(value){
 if(!/^\d{4}-\d{2}-\d{2}$/.test(value)||Number(value.slice(0,4))<1)return false;
 const parsed=new Date(value+'T00:00:00Z');
 return Number.isFinite(parsed.getTime())&&parsed.toISOString().slice(0,10)===value;
}
function hrOrderDefaultNumber_(r){
  const year=String(r.created_at instanceof Date?r.created_at.toISOString():r.created_at||new Date().toISOString()).slice(0,4);
  return 'КМ-'+year+'-'+String(r.request_no).padStart(6,'0');
}
function hrOrderHtml_(r,orderNo,orderDate){
 const e=hrOrderEsc_,n=v=>Number(v||0).toLocaleString('ru-RU',{minimumFractionDigits:0,maximumFractionDigits:2});
 const stays=Array.isArray(r.lodging_stays)?r.lodging_stays:[];
 const types={major:'город республиканского значения (тип 1)',regional:'город областного значения (тип 2)',district:'районный центр (тип 3)',rural:'сельский населённый пункт (тип 4)'};
 const placeRows=stays.map(x=>'<li>'+e(x.city)+' — '+e(types[x.type]||x.type)+' — '+e(x.nights)+' ночей</li>').join('');
 const org=String(r.legal_entity||'').trim();
 const isHome=/жилой\s*дом/i.test(org);
 const head=isHome
  ? '<div style="text-align:center;font-size:11px"><b><span class="hr-company-name">«СК Жилой дом»</span> Жауапкершілігі Шектеулі Серіктестігі</b><br><b>Товарищество с ограниченной ответственностью <span class="hr-company-name">«СК Жилой дом»</span></b></div>'
  : '<div style="text-align:center;font-size:11px"><b><span class="hr-company-name">«СЕрВИС НС»</span> Жауапкершілігі Шектеулі Серіктестігі</b><br><b>Товарищество с ограниченной ответственностью <span class="hr-company-name">«СЕрВИС НС»</span></b></div>';
 return '<!DOCTYPE html><html><head><meta charset="utf-8"><style>body{font-family:Arial,sans-serif;color:#171717;font-size:12pt;line-height:1.45;margin:45px 50px}.hr-company-name{font-family:Georgia,"Times New Roman",serif;font-size:15px;font-weight:800;letter-spacing:.3px}h2{text-align:center;font-size:15pt;margin:36px 0 2px}h3{text-align:center;font-size:12pt;margin:0 0 30px}p{margin:9px 0}li{margin:4px 0}</style></head><body>'+head+
 '<h2>ПРИКАЗ</h2><h3>«О направлении в служебную командировку»</h3><p>Номер приказа: <b>'+e(orderNo)+'</b><br>Дата приказа: <b>'+hrOrderDate_(orderDate)+'</b></p>'+
 '<p>В соответствии со статьёй 127 Трудового кодекса Республики Казахстан и в связи с производственной необходимостью, <b>ПРИКАЗЫВАЮ:</b></p>'+
 '<p><b>1) Направить в служебную командировку:</b></p><p>Ф.И.О.: '+e(r.employee_name)+'<br>Должность: '+e(r.job_title)+'<br>Тип должности: '+e((()=>{const c=String(r.employee_category||'').trim();return c==='Начальники'?'Начальники структурных подразделений (заместители директора, начальники отделов)':c==='Руководство'?'Руководство (директор, исполнительный директор)':c})())+'<br>Период: с '+hrOrderDate_(r.date_from)+' по '+hrOrderDate_(r.date_to)+'<br>Количество дней: '+e(r.days_count)+'<br>Маршрут: '+e(r.travel_route)+'<br>Цель командировки: '+e(r.purpose)+'</p>'+
 '<p>Места пребывания и проживания:</p><ul>'+placeRows+'</ul>'+
 '<p><b>2) Отделу бухгалтерии произвести выплаты в общей сумме '+n(r.total_amount)+' тенге, в том числе:</b></p><ul><li>Суточные: '+n(r.per_diem_amount)+' тенге</li><li>Расходы по найму жилого помещения: '+n(r.lodging_amount)+' тенге</li></ul>'+
 '<p>Основание: заявка работника на командирование.</p><p style="margin-top:38px">Управляющий директор &nbsp;&nbsp;&nbsp;&nbsp; Касенов Е.Е.</p>'+
 '<p style="font-size:9px;color:#555">Согласовано в системе Service NS пользователем '+e(r.director_login)+' '+e(r.director_decided_at?new Date(r.director_decided_at).toLocaleString('ru-RU',{timeZone:'Asia/Almaty'}):'')+'. Электронная цифровая подпись (ЭЦП) отсутствует.</p></body></html>';
}
async function hrDriveJson_(url,opts,code){const r=await fetch(url,{...opts,redirect:'error',signal:AbortSignal.timeout(65000)});if(!r.ok)throw new Error(code+'_HTTP_'+r.status);return r.json()}
async function hrDriveMultipart_(token,name,mimeType,content,asMimeType,parent){
 const b='hr_'+crypto.randomBytes(12).toString('hex');
 const meta={name,mimeType:asMimeType||mimeType};if(parent)meta.parents=[parent];
 const bytes=Buffer.isBuffer(content)?content:Buffer.from(content,'utf8');
 const body=Buffer.concat([Buffer.from('--'+b+'\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n'+JSON.stringify(meta)+'\r\n--'+b+'\r\nContent-Type: '+mimeType+'\r\n\r\n'),bytes,Buffer.from('\r\n--'+b+'--\r\n')]);
 return hrDriveJson_('https://www.googleapis.com/upload/drive/v3/files?uploadType=multipart&fields=id,name',{
   method:'POST',headers:{Authorization:'Bearer '+token,'Content-Type':'multipart/related; boundary='+b},body},'HR_DRIVE_CREATE');
}
async function hrDriveFind_(token,name){
 const q="name = '"+name.replace(/'/g,"\\'")+"' and '"+hrOrderFolderId_.replace(/'/g,'')+"' in parents and trashed = false";
 const res=await hrDriveJson_('https://www.googleapis.com/drive/v3/files?'+new URLSearchParams({q,fields:'files(id,name,mimeType)',pageSize:'100'}),{headers:{Authorization:'Bearer '+token}},'HR_DRIVE_LIST');
 return (res.files||[]).find(x=>x.name===name&&x.mimeType==='application/pdf')?.id||null;
}
async function hrDriveCreatePdf_(trip,number,date){
 if(!hrOrderFolderId_||!process.env.GOOGLE_CLIENT_ID||!process.env.GOOGLE_REFRESH_TOKEN||!process.env.GOOGLE_CLIENT_SECRET)throw new Error('HR_GOOGLE_DRIVE_ENV_MISSING');
 const token=await kedoDriveGoogleToken_(); // общий OAuth-токен Google, НЕ подключение к Dudocs
 const filename='Приказ_'+String(trip.id)+'_'+number.replace(/[^a-zA-Zа-яА-Я0-9_-]/gu,'_')+'.pdf';
 let id=await hrDriveFind_(token,filename);
 if(!id){
   const doc=await hrDriveMultipart_(token,'hr_temp_'+trip.id+'.html','text/html',hrOrderHtml_(trip,number,date),'application/vnd.google-apps.document');
   try {
     const result=await fetch('https://www.googleapis.com/drive/v3/files/'+encodeURIComponent(doc.id)+'/export?mimeType=application%2Fpdf',{
       headers:{Authorization:'Bearer '+token},redirect:'error',signal:AbortSignal.timeout(60000)});
     if(!result.ok)throw new Error('HR_DRIVE_EXPORT_HTTP_'+result.status);
     const pdf=Buffer.from(await result.arrayBuffer());
     if(pdf.length>12*1024*1024||pdf.subarray(0,5).toString()!=='%PDF-')throw new Error('HR_INVALID_PDF');
     const uploaded=await hrDriveMultipart_(token,filename,'application/pdf',pdf,'application/pdf',hrOrderFolderId_);
     id=uploaded.id;
   }finally{await fetch('https://www.googleapis.com/drive/v3/files/'+encodeURIComponent(doc.id),{method:'DELETE',headers:{Authorization:'Bearer '+token}}).catch(()=>{});}
 }
 return 'https://drive.google.com/file/d/'+encodeURIComponent(id)+'/view';
}
async function hrLocalFinanceInit_(){
 await pool.query(`ALTER TABLE hr.trip_requests ADD COLUMN IF NOT EXISTS order_number text`);
 await pool.query(`ALTER TABLE hr.trip_requests ADD COLUMN IF NOT EXISTS order_date date`);
 await pool.query(`ALTER TABLE hr.trip_requests ADD COLUMN IF NOT EXISTS order_pdf_url text`);
 await pool.query(`CREATE UNIQUE INDEX IF NOT EXISTS hr_trip_order_number_uniq ON hr.trip_requests(order_number) WHERE order_number IS NOT NULL`);
 await pool.query(`CREATE TABLE IF NOT EXISTS hr.local_trip_finance_links (
   trip_id bigint PRIMARY KEY REFERENCES hr.trip_requests(id),id_ft text UNIQUE NOT NULL,
   zvk_row_id bigint UNIQUE NOT NULL,registry_id bigint,amount numeric(18,2) NOT NULL,
   created_at timestamptz NOT NULL DEFAULT now())`);
 await pool.query(`CREATE TABLE IF NOT EXISTS hr.local_trip_shortfall_notices (
   trip_id bigint PRIMARY KEY REFERENCES hr.trip_requests(id),
   required numeric(18,2) NOT NULL,available numeric(18,2) NOT NULL,
   sent_at timestamptz,attempts integer NOT NULL DEFAULT 0,last_error text)`);
 console.log('[HR FIN] Local trip tables ready');
}
async function hrLocalRegistry_(c,row,source,entity){
 const head=await c.query(`INSERT INTO public.request_head
   (created_by,total_amount,items_count,approve_ermek_status,approve_ermek_name,approve_ermek_time,workflow_stage,agree_status)
   VALUES('h_r',$1,1,'Согласовано','Внутреннее подтверждение',now(),'Оплата Арай','Согласовано') RETURNING id`,[row.amount]);
 const rid=head.rows[0].id;
 await c.query(`INSERT INTO public.request_items(request_id,zvk_row_id,id_ft,id_zvk,object,contractor,pay_purpose,dds_article,
   contract_no,invoice_no,invoice_date,invoice_pdf,src_d,src_o,money_type,to_pay)
   SELECT $1,$2,f.id_ft,$3,f."object",f.contractor,f.pay_purpose,f.dds_article,f.contract_no,
   f.invoice_no,f.invoice_date,f.invoice_pdf,$4,$5,'Тек',$6 FROM public.ft f WHERE f.id_ft=$7`,
   [rid,row.zvk_row_id,row.id_zvk,entity,source,row.amount,row.id_ft]);
 const registry=await c.query(`INSERT INTO public.registry_head(created_by,workflow_stage,agree_status,archive_flag,total_amount,items_count)
   VALUES('h_r','Оплата Арай','Согласовано','Нет',$1,1) RETURNING id`,[row.amount]);
 await c.query(`INSERT INTO public.registry_items(registry_id,zvk_row_id,id_ft,id_zvk,object,contractor,pay_purpose,dds_article,
   contract_no,invoice_no,invoice_date,invoice_pdf,src_d,src_o,to_pay)
   SELECT $1,$2,f.id_ft,$3,f."object",f.contractor,f.pay_purpose,f.dds_article,f.contract_no,
   f.invoice_no,f.invoice_date,f.invoice_pdf,$4,$5,$6 FROM public.ft f WHERE f.id_ft=$7`,
   [registry.rows[0].id,row.zvk_row_id,row.id_zvk,entity,source,row.amount,row.id_ft]);
 await markRowsAsRegistryCreated(c,[row.zvk_row_id]);
 return registry.rows[0].id;
}
async function hrLocalFund_(c,row,legal){
 // All callers hold the same transaction lock, including new HR confirmations.
 // Separate queues by legal entity: unrelated pools do not block each other.
 const first=await c.query(`SELECT l.trip_id FROM hr.local_trip_finance_links l
   JOIN hr.trip_requests r ON r.id=l.trip_id WHERE l.registry_id IS NULL
   AND lower(btrim(r.legal_entity))=lower(btrim($1))
   ORDER BY CASE WHEN l.id_ft ~ '^FT[0-9]+$' THEN substring(l.id_ft from 3)::numeric END NULLS LAST,
     l.created_at,l.trip_id LIMIT 1`,[legal]);
 if(String(first.rows[0]?.trip_id)!==String(row.trip_id))return null;
 const funds=await c.query(`SELECT p.id,p.source_name,
  p.amount-COALESCE((SELECT SUM(a.amount) FROM public.zvk_funding_pool_allocations a WHERE a.funding_pool_id=p.id),0) AS free
  FROM public.draft_funding_pool p WHERE p.is_active=true AND p.parent_pool_id IS NOT NULL
  AND lower(btrim(p.legal_entity))=lower(btrim($1)) AND lower(btrim(p.object_name))=lower('Командировка')
  AND lower(btrim(p.money_type))=lower('Тек') AND nullif(btrim(p.source_name),'') IS NOT NULL
  ORDER BY free DESC,p.id FOR UPDATE OF p`,[legal]);
 const chosen=funds.rows.find(x=>Number(x.free)>=Number(row.amount));
 if(!chosen){
  const available=Math.max(0,...funds.rows.map(x=>Number(x.free)||0));
  await c.query(`INSERT INTO hr.local_trip_shortfall_notices(trip_id,required,available)
    VALUES($1,$2,$3) ON CONFLICT(trip_id) DO UPDATE
    SET required=EXCLUDED.required,available=EXCLUDED.available`,[row.trip_id,row.amount,available]);
  return null;
 }
 await c.query(`INSERT INTO public.zvk_funding_pool_allocations(zvk_row_id,funding_pool_id,amount,created_by)
 VALUES($1,$2,$3,'HR') ON CONFLICT(zvk_row_id,funding_pool_id) DO NOTHING`,[row.zvk_row_id,chosen.id,row.amount]);
 await c.query(`UPDATE public.zvk_status SET src_o=$2,src_d=$3 WHERE zvk_row_id=$1`,[row.zvk_row_id,chosen.source_name,legal]);
 const registryId=await hrLocalRegistry_(c,row,chosen.source_name,legal);
 await c.query(`UPDATE hr.local_trip_finance_links SET registry_id=$2 WHERE trip_id=$1`,[row.trip_id,registryId]);
 return registryId;
}
let hrLocalShortfallBusy_=false;
async function hrLocalShortfallDispatch_(){
 if(hrLocalShortfallBusy_||!TELEGRAM_TOKEN_NS_)return;
 hrLocalShortfallBusy_=true;
 try{
  const pending=await pool.query(`SELECT n.trip_id FROM hr.local_trip_shortfall_notices n
    JOIN hr.local_trip_finance_links l USING(trip_id)
    WHERE n.sent_at IS NULL AND l.registry_id IS NULL ORDER BY n.trip_id LIMIT 30`);
  for(const item of pending.rows){
   const c=await pool.connect();
   try{
    await c.query('BEGIN');
    const q=await c.query(`SELECT n.*,l.id_ft,r.employee_name,r.legal_entity
      FROM hr.local_trip_shortfall_notices n
      JOIN hr.local_trip_finance_links l USING(trip_id)
      JOIN hr.trip_requests r ON r.id=n.trip_id
      WHERE n.trip_id=$1 AND n.sent_at IS NULL AND l.registry_id IS NULL
      FOR UPDATE OF n SKIP LOCKED`,[item.trip_id]);
    if(q.rows.length){
     const n=q.rows[0];
     const msg='Недостаточно денег в пуле командировок\nФТ: '+n.id_ft+
       '\nОрганизация: '+n.legal_entity+'\nСотрудник: '+n.employee_name+
       '\nТребуется: '+n.required+' ₸\nДоступно в одном подходящем пуле: '+n.available+
       ' ₸\nФТ ожидает финансирования в очереди.';
     const result=await telegramNsSendToLogin_('h_r',msg);
     await c.query(`UPDATE hr.local_trip_shortfall_notices SET attempts=attempts+1,
       sent_at=CASE WHEN $2 THEN now() ELSE sent_at END,last_error=$3 WHERE trip_id=$1`,
       [n.trip_id,!!result?.sent,result?.sent?null:(result?.reason||'NOT_SENT')]);
    }
    await c.query('COMMIT');
   }catch(e){await c.query('ROLLBACK').catch(()=>{});console.error('[HR FIN] Telegram shortage',item.trip_id,e.message)}
   finally{c.release()}
  }
 }finally{hrLocalShortfallBusy_=false}
}
let hrLocalReconBusy_=false;
async function hrLocalFinanceReconcile_(){
 if(hrLocalReconBusy_)return;hrLocalReconBusy_=true;
 try{
  const pending=await pool.query(`SELECT l.trip_id,l.id_ft,l.zvk_row_id,l.amount,z.id_zvk,r.legal_entity
   FROM hr.local_trip_finance_links l JOIN hr.trip_requests r ON r.id=l.trip_id
   JOIN public.zvk z ON z.id=l.zvk_row_id WHERE l.registry_id IS NULL
   ORDER BY CASE WHEN l.id_ft ~ '^FT[0-9]+$' THEN substring(l.id_ft from 3)::numeric END NULLS LAST,
     l.created_at,l.trip_id`);
  for(const row of pending.rows){const c=await pool.connect();try{
    await c.query('BEGIN');await c.query("SELECT pg_advisory_xact_lock(hashtext('HR_LOCAL_FINANCE_FIFO'))");await c.query('SELECT pg_advisory_xact_lock($1::bigint)',[row.trip_id]);
    const fresh=await c.query('SELECT registry_id FROM hr.local_trip_finance_links WHERE trip_id=$1 FOR UPDATE',[row.trip_id]);
    if(fresh.rows[0]?.registry_id){await c.query('ROLLBACK');continue;}
    const registry=await hrLocalFund_(c,row,row.legal_entity);
    await c.query('COMMIT'); // Also persist a pending shortage notice; no funds are deducted on failure.
  }catch(e){await c.query('ROLLBACK').catch(()=>{});console.error('[HR FIN] Reconcile',row.trip_id,e.message)}finally{c.release()}}
 }finally{hrLocalReconBusy_=false;void hrLocalShortfallDispatch_().catch(e=>console.error('[HR FIN] Notice',e.message));}
}
app.post('/hr/trips/hr-confirm',hrApiGuard_,async(req,res)=>{
 const c=await pool.connect();
 try{
  await hrLocalEnsureReady_();
  const user=await getAuthenticatedFtUser(req,c);
  if(!user||hrLogin_(user.login)!=='h_r')throw Object.assign(new Error('Доступ только кадровику h_r'),{status:403});
  const id=Number(req.body?.id);
  const number=String(req.body?.order_number??'').trim();
  const date=String(req.body?.order_date??'').trim();
  if(!Number.isSafeInteger(id)||id<1)
    throw Object.assign(new Error('Некорректный номер заявки'),{status:400});
  if(!number||number.length>60||/[\u0000-\u001f\u007f]/.test(number))
    throw Object.assign(new Error('Укажите номер приказа: от 1 до 60 символов, без переноса строки'),{status:400});
  if(!hrOrderDateValid_(date))
    throw Object.assign(new Error('Укажите корректную дату приказа'),{status:400});
  await c.query('BEGIN');await c.query("SELECT pg_advisory_xact_lock(hashtext('HR_LOCAL_FINANCE_FIFO'))");await c.query('SELECT pg_advisory_xact_lock($1::bigint)',[id]);
  const q=await c.query(`SELECT * FROM hr.trip_requests WHERE request_no=$1 FOR UPDATE`,[id]);
  if(!q.rowCount)throw Object.assign(new Error('Заявка не найдена'),{status:404});
  const trip=q.rows[0];
  if(trip.status==='hr_confirmed'){
    const existing=await c.query('SELECT id_ft FROM hr.local_trip_finance_links WHERE trip_id=$1',[trip.id]);
    await c.query('COMMIT');return res.json({success:true,already:true,id_ft:existing.rows[0]?.id_ft,pdf_url:trip.order_pdf_url});
  }
  if(trip.status!=='signed'||hrLogin_(trip.director_login)!=='k_ermek')throw Object.assign(new Error('Сначала требуется внутреннее подтверждение директора'),{status:409});
  const unique=await c.query('SELECT id FROM hr.trip_requests WHERE order_number=$1 AND id<>$2',[number,trip.id]);
  if(unique.rowCount)throw Object.assign(new Error('Этот номер приказа уже используется'),{status:409});
  const pdfUrl=await hrDriveCreatePdf_(trip,number,date); // сначала PDF на Google Drive
  const ft=await c.query(`INSERT INTO public.ft
   (id_ft,input_date,input_name,legal_entity,"object",contractor,pay_purpose,dds_article,contract_no,invoice_no,invoice_date,invoice_pdf,sum_ft,source_type)
   VALUES('FT'||nextval('public.ft_id_seq'),now(),'e_gulsara',$1,'Командировка',$2,$3,'103. Командировочные','Без договора',$4,$5::date,$6,$7,'HR_TRIP') RETURNING id_ft`,
   [trip.legal_entity,trip.employee_name,'Служебная командировка: '+String(trip.travel_route||trip.destination_city||'').trim()+' с '+hrOrderDate_(trip.date_from)+' по '+hrOrderDate_(trip.date_to),number,date,pdfUrl,trip.total_amount]);
  const idFt=ft.rows[0].id_ft;
  const z=await c.query(`INSERT INTO public.zvk(id_ft,id_zvk,zvk_date,zvk_name,to_pay,request_flag)
   VALUES($1,'ZFT'||nextval('public.zvk_id_seq'),now(),'h_r',$2,'Да') RETURNING id,id_zvk`,[idFt,trip.total_amount]);
  await c.query(`INSERT INTO public.zvk_status(zvk_row_id,status_time,src_d,money_type)
   VALUES($1,now(),$2,'Тек')`,[z.rows[0].id,trip.legal_entity]);
  await c.query(`INSERT INTO hr.local_trip_finance_links(trip_id,id_ft,zvk_row_id,amount)
   VALUES($1,$2,$3,$4)`,[trip.id,idFt,z.rows[0].id,trip.total_amount]);
  const registry=await hrLocalFund_(c,{trip_id:trip.id,id_ft:idFt,zvk_row_id:z.rows[0].id,id_zvk:z.rows[0].id_zvk,amount:trip.total_amount},trip.legal_entity);
  await c.query(`UPDATE hr.trip_requests SET status='hr_confirmed',order_number=$2,order_date=$3::date,
    order_pdf_url=$4,updated_at=now() WHERE id=$1`,[trip.id,number,date,pdfUrl]);
  await c.query(`INSERT INTO hr.trip_approval_log(trip_id,actor_login,action,previous_status,new_status,comment_text)
    VALUES($1,'h_r','hr_confirm','signed','hr_confirmed',$2)`,[trip.id,'Приказ '+number]);
  await c.query('COMMIT');
  setImmediate(()=>void hrLocalFinanceReconcile_().catch(e=>console.error('[HR FIN] Confirm retry',e.message)));
  console.log('[HR FIN] Confirmed',trip.id,idFt,'registry',registry||'awaiting funds');
  res.json({success:true,id_ft:idFt,registry_id:registry,pdf_url:pdfUrl,pending_funds:!registry});
 }catch(e){await c.query('ROLLBACK').catch(()=>{});hrError_(res,e)}finally{c.release()}
});
let hrLocalFinReady_=false;
async function hrLocalEnsureReady_(){if(hrLocalFinReady_)return;await hrLocalFinanceInit_();hrLocalFinReady_=true;}
setTimeout(()=>void hrLocalEnsureReady_().then(()=>hrLocalFinanceReconcile_()).catch(e=>console.error('[HR FIN] Init',e.message)),6500);
setInterval(()=>void hrLocalEnsureReady_().then(()=>hrLocalFinanceReconcile_()).catch(e=>console.error('[HR FIN] Retry',e.message)),60000).unref?.();


// KEDO ORDERS SOURCE — 2026-10-28. Read-only, no finance writes.
// This route family is separate from the disabled legacy applications API.
let hrKedoOrdersCache_ = null;
let hrKedoOrdersLoading_ = null;
const hrKedoOrderAllReaders_ = new Set(['b_erkin','s_zhasulan','k_ermek','h_r','a_symbat']);
async function hrKedoOrdersAccess_(req,res,next){
  try {
    const user=await getAuthenticatedFtUser(req);
    if(!user)return res.status(401).json({success:false,error:'HR_SESSION_REQUIRED'});
    req.hrKedoLogin=String(user.login||'').trim().toLowerCase();
    req.hrKedoViewAll=hrKedoOrderAllReaders_.has(req.hrKedoLogin);
    next();
  } catch(e){res.status(500).json({success:false,error:'HR_AUTH_FAILED'});}
}
// Configure only after identifying the actual initiator LOGIN field in KEDO.
// Example path syntax: document_values.<confirmed_field_name>.
// Never infer ownership from the travelling employee's name or client login.
function hrKedoOrderInitiator_(doc){
  const path=String(process.env.KEDO_ORDER_INITIATOR_PATH||'').trim();
  if(!path)return '';
  let value=doc;
  for(const key of path.split('.')){
    if(!key || ['__proto__','prototype','constructor'].includes(key) ||
       !value || typeof value!=='object' || !Object.prototype.hasOwnProperty.call(value,key))return '';
    value=value[key];
  }
  return typeof value==='string'?value.trim().toLowerCase():'';
}
function hrKedoOrderVisible_(row,req){
  return req.hrKedoViewAll===true || Boolean(req.hrKedoLogin && row._initiator_login && row._initiator_login===req.hrKedoLogin);
}
function hrKedoOrderPublic_(row){
  const {_initiator_login,...out}=row;return out;
}
async function hrKedoOrderPages_(endpoint){
  const elements=[];
  let offset=0;
  for(let page=0;page<1000;page++){
    const data=await kedoDriveRequestJson_(endpoint+'&limit=100&offset='+offset);
    elements.push(...data.elements);offset+=data.elements.length;
    if(!data.elements.length || (Number.isFinite(Number(data.total)) && offset>=Number(data.total)))return elements;
  }
  throw new Error('KEDO_TOO_MANY_PAGES');
}
// Adapter for the original trip UI and its unchanged 2026 calculation rates.
function hrKedoOrderRow_(doc){
  const v=doc.document_values && typeof doc.document_values==='object'?doc.document_values:{};
  const pick=(...keys)=>{for(const key of keys){if(v[key]!==null && v[key]!==undefined && v[key]!=='')return v[key];}return null;};
  const text=x=>typeof x==='string'||typeof x==='number'?String(x):'';
  const number=x=>{if(x===null||x===undefined||String(x).trim()==='')return null;const n=Number(String(x).replace(/\s/g,'').replace(',','.'));return Number.isFinite(n)?n:null;};
  const date=x=>{const raw=text(x).trim();const match=/^(\d{2})\.(\d{2})\.(\d{4})$/.exec(raw);const iso=match?match[3]+'-'+match[2]+'-'+match[1]:raw.slice(0,10);if(!/^\d{4}-\d{2}-\d{2}$/.test(iso))return '';const d=new Date(iso+'T00:00:00Z');return Number.isFinite(d.getTime())&&d.toISOString().slice(0,10)===iso?iso:'';};
  const employee=text(v.employee_full_name_nominative||doc.employee_full_name);
  const directory=hrEmployeeDirectory_.filter(r=>hrEmployeeName_(r[0])===hrEmployeeName_(employee));
  const entry=directory.length===1?directory[0]:null;
  const category=text(pick('position_type','position_category','employee_category','category','job_type')||entry?.[2]);
  const position=text(pick('position','job_title','employee_position')||entry?.[1]);
  const from=date(pick('mission_start_date','trip_start_date')),to=date(pick('mission_end_date','trip_end_date'));
  const days=from&&to?Math.round((Date.parse(to)-Date.parse(from))/86400000)+1:null;
  const issues=[];
  const stated=number(pick('mission_days_count','trip_days_count','days_count'));
  const validDays=Number.isInteger(days)&&days>0&&days<=366;
  if(!validDays)issues.push('Не указан корректный период командировки');
  if(validDays&&stated!==null&&stated!==days)issues.push('Количество суток в API отличается от периода; расчёт выполнен по датам');
  const categoryKey=/^(оператор|тралист)$/i.test(category)?'specialist':/руковод/i.test(category)?'leader':/началь/i.test(category)?'head':/специал/i.test(category)?'specialist':null;
  if(!categoryKey)issues.push('Не определена категория сотрудника');
  const types={major:'major',regional:'regional',district:'district',rural:'rural','1':'major','2':'regional','3':'district','4':'rural'};
  const stayType=x=>types[text(x).trim().toLowerCase().replace(/^тип\s*/, '')]||'';
  const stays=[];let invalidStay=false,invalidNights=false;
  const addStay=(city,type,nights)=>{
    const row={city:text(city).trim(),type:stayType(type),nights:number(nights)};
    const validNights=Number.isInteger(row.nights)&&row.nights>=0&&row.nights<=366;
    if(!validNights)invalidNights=true;
    if(!row.city||!row.type||!validNights)invalidStay=true;
    stays.push(row);
  };
  // KEDO trip_locations: every element is one city; days is its night count.
  const hasTripLocations=v.trip_locations!==undefined && v.trip_locations!==null;
  let structured=hasTripLocations?v.trip_locations:pick('stays','lodging_stays');
  if(typeof structured==='string'){
    try{structured=JSON.parse(structured);}catch(_){structured=undefined;invalidStay=true;invalidNights=true;}
  }
  if(hasTripLocations || structured!==null){
    if(Array.isArray(structured)){
      for(const row of structured){
        if(!row||typeof row!=='object'||Array.isArray(row)){invalidStay=true;invalidNights=true;continue;}
        addStay(row.city,row.type,hasTripLocations?row.days:row.nights);
      }
    }else {invalidStay=true;invalidNights=true;}
  }else {
    const ordinal=['first','second','third','fourth','fifth'];
    for(let i=1;i<=5;i++){
      const city=pick('type'+i,'city'+i,'city_'+i),type=pick('living_'+i,'living'+i,'city_type'+i),nights=pick(ordinal[i-1],i===4?'forth':'__unused__','days'+i,'nights'+i);
      if(city!==null||type!==null||nights!==null)addStay(city,type,nights);
    }
  }
  const nights=stays.reduce((sum,x)=>sum+(x.nights??0),0);
  const staysComplete=stays.length>0&&!invalidStay&&validDays&&nights<=days;
  if(!staysComplete)issues.push('Для расчёта проживания нужны города, типы городов и количество ночей');
  const baseRate=4325;
  const dailyCoefficients={leader:4,head:3,specialist:2};
  const hotelCoefficients={leader:{major:10,regional:7,district:5,rural:3},head:{major:7,regional:4,district:4,rural:3},specialist:{major:4,regional:3,district:3,rural:3}};
  const dailyRate=categoryKey?baseRate*(/^(оператор|тралист)$/i.test(category)?4:dailyCoefficients[categoryKey]):null;
  const perDiem=validDays&&dailyRate!==null?days*dailyRate:null;
  const lodgingByRate=new Map();
  if(categoryKey && staysComplete){
    for(const stay of stays){
      const rate=baseRate*hotelCoefficients[categoryKey][stay.type];
      if(stay.nights) lodgingByRate.set(rate,(lodgingByRate.get(rate)||0)+stay.nights);
    }
  }
  const lodging=categoryKey && staysComplete
    ? Array.from(lodgingByRate).reduce((sum,[rate,count])=>sum+rate*count,0)
    : null;
  const owner=hrKedoOrderInitiator_(doc);
  const destination=text(pick('mission_destination'))||stays.map(x=>x.city).join(' – ');
  return {id:String(doc.id),status:'Подписан в КЭДО',raw_status:'COMPLETED',kedo_source:true,
    _initiator_login:owner,created_by_login:owner,
    order_number:v.order_number??doc.document_number??'',order_date:v.order_date??doc.document_date??'',
    employee,author:text(pick('employee')),mission_person:text(pick('mission_person')),position,category,legal_entity:doc.organization_title||'',organization:doc.organization_title||'',
    destination,travel_route:text(pick('misstion_route','travel_route','route'))||destination,purpose:text(pick('mission_purpose','trip_purpose','purpose')),
    date_from:from,date_to:to,days_count:validDays?days:null,stays,lodging_days:stays.length>0&&!invalidNights?nights:null,
    lodging_by_rate:Array.from(lodgingByRate),
    daily_rate:dailyRate,per_diem_amount:perDiem,lodging_amount:lodging,
    // 'Суммы' is the amount provided by KEDO; do not overwrite it with a partial estimate.
    total_amount:number(pick('Суммы','суммы','sum_amount','total_amount')) ?? (perDiem!==null&&lodging!==null?perDiem+lodging:null),
    calculation_message:issues.join('. '),values:v};
}
function kedoOrderPaymentPurpose_(order){
  const format=value=>Number(value).toLocaleString('ru-RU',{maximumFractionDigits:2}).replace(/[\u00a0\u202f]/g,' ');
  const route=String(order.travel_route||'').trim().replace(/\.+$/,'');
  const parts=[route?'Служебная командировка: '+route:'Служебная командировка'];
  if(order.per_diem_amount!=null){
    parts.push('Суточные: '+order.days_count+' дн. × '+format(order.daily_rate)+' = '+format(order.per_diem_amount)+' тг');
  }
  if(order.lodging_amount!=null){
    const terms=order.lodging_by_rate.map(([rate,nights])=>nights+' ноч. × '+format(rate));
    parts.push('Проживание: '+(terms.length?terms.join(' + ')+' = ':'0 ноч. = ')+format(order.lodging_amount)+' тг');
  }
  if(order.per_diem_amount!=null && order.lodging_amount!=null){
    const calculated=order.per_diem_amount+order.lodging_amount;
    if(order.total_amount!==calculated) parts.push('Итого по расчёту: '+format(calculated)+' тг');
  }
  if(order.total_amount!=null){
    const matches=order.per_diem_amount!=null && order.lodging_amount!=null &&
      order.total_amount===order.per_diem_amount+order.lodging_amount;
    parts.push((matches?'Итого: ':'Сумма по приказу: ')+format(order.total_amount)+' тг');
  }
  return parts.join('. ')+'.';
}
async function hrKedoOrderRows_(){
  if(!KEDO_ROOT_||!KEDO_TOKEN_)throw new Error('KEDO_NOT_CONFIGURED');
  if(!/^https:\/\//i.test(KEDO_ROOT_))throw new Error('KEDO_HTTPS_REQUIRED');
  if(hrKedoOrdersCache_ && Date.now()-hrKedoOrdersCache_.at<60000)return hrKedoOrdersCache_.rows;
  if(hrKedoOrdersLoading_)return hrKedoOrdersLoading_;
  hrKedoOrdersLoading_=(async()=>{
    const from=String(process.env.KEDO_SYNC_FROM||'').trim();
    if(from && !/^\d{4}-\d{2}-\d{2}$/.test(from))throw new Error('INVALID_KEDO_SYNC_FROM');
    // Actual type confirmed in the user's KEDO catalog (2 completed documents).
    const types=await hrKedoOrderPages_('/ext/document-types?title='+encodeURIComponent('Командировка'));
    const typeIds=new Set(['31453663-dfb7-4450-b613-dc4c5e8e5c7e']);
    for(const type of types){
      const title=String(type.title||'').normalize('NFC').trim().toLowerCase();
      if(type.id && title==='командировка')typeIds.add(String(type.id));
    }
    const docs=await hrKedoOrderPages_('/ext/documents?status=COMPLETED'+(from?'&created_at_start='+encodeURIComponent(from):''));
    const unique=new Map();
    for(const doc of docs){
      if(!doc || !KEDO_DRIVE_UUID_RE_.test(String(doc.id||'')) || doc.status!=='COMPLETED' || !typeIds.has(String(doc.document_type_id)))continue;
      unique.set(String(doc.id),hrKedoOrderRow_(doc));
    }
    const rows=[...unique.values()];
    const counts=new Map();
    for(const doc of docs){const id=String(doc.document_type_id||'');counts.set(id,(counts.get(id)||0)+1);}
    const diagnostics={from:from||null,received:docs.length,matched:rows.length,
      selected_type_ids:[...typeIds],
      document_types:types.map(t=>({id:String(t.id||''),title:String(t.title||''),received:counts.get(String(t.id))||0})),
      received_type_counts:[...counts].map(([id,count])=>({id,count}))};
    console.log('[KEDO ORDER TYPES]',JSON.stringify(diagnostics));
    hrKedoOrdersCache_={at:Date.now(),rows,diagnostics};return rows;
  })();
  try{return await hrKedoOrdersLoading_;}finally{hrKedoOrdersLoading_=null;}
}
app.get('/hr/kedo-document-orders/summary',hrApiGuard_,hrKedoOrdersAccess_,async(req,res)=>{
  try{
    const rows=await hrKedoOrderRows_();
    const visible=rows.filter(r=>hrKedoOrderVisible_(r,req)).map(hrKedoOrderPublic_);
    const d=hrKedoOrdersCache_?.diagnostics;
    let message='';
    if(!req.hrKedoViewAll){
      if(!String(process.env.KEDO_ORDER_INITIATOR_PATH||'').trim() || rows.some(r=>!r._initiator_login))
        message='Не все приказы доступны: не определён логин инициатора в КЭДО.';
      else if(!visible.length)message='Приказы, привязанные к вашему логину, не найдены.';
    }else if(!visible.length){
      if(!d?.selected_type_ids?.length)message='В КЭДО не найден тип «Командировка».';
      else if(!d.received)message='КЭДО вернул 0 документов со статусом COMPLETED'+(d.from?' с '+d.from:' без ограничения даты')+'. Проверьте статус приказов и доступ пользователя токена к организации.';
      else message='В КЭДО не найдены завершённые документы типа «Командировка» за выбранный период.';
    }
    res.set('Cache-Control','no-store');
    res.json({success:true,view_all:req.hrKedoViewAll,message,rows:visible});
  }
  catch(e){console.error('[KEDO ORDERS]',e.message);res.status(502).json({success:false,error:e.message});}
});
app.get('/ft/kedo-order-pdf', async (req, res) => {
  res.set('Cache-Control', 'private, no-store');
  try {
    const user = await getAuthenticatedFtUser(req);
    if (!user) return res.status(401).json({error: 'Войдите в систему повторно'});
    const idFt = String(req.query.id_ft || '').trim().toUpperCase();
    if (!/^FT[0-9]{1,12}$/.test(idFt)) {
      return res.status(400).json({error: 'Некорректный номер ФТ'});
    }

    const result = await pool.query(`
      SELECT l.document_id, f.input_name, f."object" AS object_name
      FROM public.ft f
      JOIN hr.kedo_order_finance_links l ON l.id_ft = f.id_ft
      WHERE f.id_ft = $1 AND f.source_type = 'KEDO_ORDER'
    `, [idFt]);
    const row = result.rows[0];
    if (!row) return res.status(404).json({error: 'Приказ не найден'});

    const login = String(user.login).trim().toLowerCase();
    const role = String(user.role_ft || '').trim().toLowerCase();
    const own = String(row.input_name || '').trim().toLowerCase() === login;
    const objectName = String(row.object_name || '').trim().toLowerCase();
    const mayReadOthers = login === 'zh_elnur'
      ? ['67-м-акт. жем', '33-д-пвл. ленинский'].includes(objectName)
      : ['admin', 'operator', 'supervisor'].includes(role)
        || ['a_zaitova', 't_serik'].includes(login);
    if (!own && !mayReadOthers) return res.status(404).json({error: 'Приказ не найден'});

    const pdf = await kedoDriveGetPdf_(row.document_id);
    res.set('Content-Disposition', 'attachment; filename="' + idFt + '_KEDO.pdf"');
    res.type('application/pdf').send(pdf);
  } catch (error) {
    console.error('[FT KEDO PDF]', error.message);
    res.status(502).json({error: 'Не удалось получить приказ. Повторите позже.'});
  }
});

app.get('/hr/kedo-document-orders/pdf',hrApiGuard_,hrKedoOrdersAccess_,async(req,res)=>{
  try{
    const id=String(req.query.id||'');
    if(!KEDO_DRIVE_UUID_RE_.test(id))return res.status(400).json({success:false,error:'INVALID_DOCUMENT_ID'});
    const rows=await hrKedoOrderRows_();
    if(!rows.some(r=>r.id===id && hrKedoOrderVisible_(r,req)))return res.status(404).json({success:false,error:'COMPLETED_ORDER_NOT_FOUND'});
    const bytes=await kedoDriveGetPdf_(id);
    res.set('Cache-Control','no-store');
    res.json({success:true,filename:'KEDO_order_'+id+'.pdf',base64:bytes.toString('base64')});
  }catch(e){console.error('[KEDO ORDERS PDF]',e.message);res.status(502).json({success:false,error:e.message});}
});


// KEDO DOCUMENT ORDERS -> FT: separate from legacy KEDO applications.
// Explicitly opt in on Render after reviewing existing documents and funding pools.
const KEDO_ORDER_FINANCE_ENABLED_ = process.env.KEDO_ORDER_FINANCE_ENABLED === 'true';
let kedoOrderFinanceBusy_ = false;
async function kedoOrderFinanceInit_(){
  await pool.query(`CREATE SCHEMA IF NOT EXISTS hr`);
  await pool.query(`CREATE TABLE IF NOT EXISTS hr.kedo_order_finance_links (
    document_id uuid PRIMARY KEY, id_ft text UNIQUE, zvk_row_id bigint UNIQUE,
    registry_id bigint, amount numeric(18,2) NOT NULL,
    legal_entity text NOT NULL, employee text NOT NULL,
    missing_amount numeric(18,2) NOT NULL DEFAULT 0,
    notice_sent boolean NOT NULL DEFAULT false, created_at timestamptz DEFAULT now())`);
}
// Сопоставление юрлица КЭДО с ФАКТИЧЕСКИМИ значениями public.ft.legal_entity.
// Не используем захардкоженный список: результат совпадает со значениями ФТ.
function kedoOrderFinanceEntityKey_(value){
  return String(value||'')
    .normalize('NFKC').toLowerCase().replace(/ё/g,'е')
    .replace(/[«»"'`“”„]/g,' ')
    .replace(/[^\p{L}\p{N}]+/gu,' ')
    .replace(/^товарищество с ограниченной ответственностью\s+/u,'')
    .replace(/^тоо\s+/u,'')
    .replace(/\s+/g,' ').trim();
}
async function kedoOrderFinanceLegalEntities_(){
  const {rows}=await pool.query(`SELECT DISTINCT trim(legal_entity) AS name
    FROM public.ft WHERE legal_entity IS NOT NULL AND trim(legal_entity)<>''`);
  const grouped=new Map();
  for(const row of rows){
    const name=String(row.name||'').trim();
    const key=kedoOrderFinanceEntityKey_(name);
    if(!key)continue;
    if(!grouped.has(key))grouped.set(key,[]);
    if(!grouped.get(key).includes(name))grouped.get(key).push(name);
  }
  return grouped;
}
function kedoOrderFinanceEntity_(name,ftLegalEntities){
  const key=kedoOrderFinanceEntityKey_(name);
  const matches=ftLegalEntities.get(key)||[];
  // Если несколько разных значений ФТ дают один ключ, не выбираем случайное.
  if(matches.length!==1)return null;
  return matches[0];
}
async function kedoOrderFinanceTryFund_(c,link){
  const pools=await c.query(`SELECT p.id,p.source_name,p.money_type,
    p.amount-COALESCE((SELECT SUM(a.amount) FROM public.zvk_funding_pool_allocations a WHERE a.funding_pool_id=p.id),0) AS free
    FROM public.draft_funding_pool p
    WHERE p.is_active=true AND p.parent_pool_id IS NOT NULL
      AND lower(trim(p.legal_entity))=lower(trim($1))
      AND lower(trim(p.object_name))=lower('Командировка')
      AND NULLIF(trim(p.source_name),'') IS NOT NULL
    ORDER BY free DESC,p.id FOR UPDATE OF p`,[link.legal_entity]);
  const amount=Number(link.amount);
  const selected=pools.rows.find(x=>Number(x.free)>=amount);
  if(!selected)return {funded:false,available:Math.max(0,...pools.rows.map(x=>Number(x.free)||0))};
  await c.query(`INSERT INTO public.zvk_funding_pool_allocations(zvk_row_id,funding_pool_id,amount,created_by)
    VALUES($1,$2,$3,'KEDO_ORDER') ON CONFLICT DO NOTHING`,[link.zvk_row_id,selected.id,amount]);
  await c.query(`UPDATE public.zvk_status SET src_d=$2,src_o=$3,money_type=$4 WHERE zvk_row_id=$1`,[link.zvk_row_id,link.legal_entity,selected.source_name,selected.money_type]);
  const zvk=await c.query('SELECT id_zvk FROM public.zvk WHERE id=$1',[link.zvk_row_id]);
  if(!zvk.rowCount)throw new Error('KEDO_ORDER_ZVK_MISSING');
  // Reuse the existing funded-registry routine, now parameterized by legal entity.
  const registryId=link.registry_id || await kedoCreateFundedRegistry_(c,link.zvk_row_id,link.id_ft,zvk.rows[0].id_zvk,selected.source_name,amount,link.legal_entity,selected.money_type);
  await c.query(`UPDATE hr.kedo_order_finance_links SET registry_id=$2,missing_amount=0
    WHERE document_id=$1::uuid`,[link.document_id,registryId]);
  return {funded:true,registryId};
}
// Сверка ранее созданных КЭДО-платежей: тип определяется уже выделенным пулом.
// Затрагиваются только ZFT, связанные с hr.kedo_order_finance_links.
// При неоднозначном распределении тип не меняем и пишем предупреждение.
async function kedoOrderFinanceReconcileMoneyTypes_(){
  const {rows}=await pool.query(`
    SELECT l.document_id,l.zvk_row_id,
           array_agg(DISTINCT p.money_type) FILTER (WHERE nullif(trim(p.money_type),'') IS NOT NULL) AS types
    FROM hr.kedo_order_finance_links l
    JOIN public.zvk_funding_pool_allocations a ON a.zvk_row_id=l.zvk_row_id
    JOIN public.draft_funding_pool p ON p.id=a.funding_pool_id
    GROUP BY l.document_id,l.zvk_row_id`);
  for(const row of rows){
    const types=row.types||[];
    if(types.length!==1){
      console.warn('[KEDO ORDER FIN] MONEY_TYPE_AMBIGUOUS',row.document_id,types);
      continue;
    }
    const moneyType=types[0];
    await pool.query(`UPDATE public.zvk_status
      SET money_type=$2,status_time=now()
      WHERE zvk_row_id=$1 AND money_type IS DISTINCT FROM $2`,[row.zvk_row_id,moneyType]);
    // Для существующих строк реестра обновляем копию денежного типа.
    await pool.query(`UPDATE public.request_items
      SET money_type=$2 WHERE zvk_row_id=$1 AND money_type IS DISTINCT FROM $2`,[row.zvk_row_id,moneyType]);
  }
}
async function kedoOrderFinanceRun_(){
  if(!KEDO_ORDER_FINANCE_ENABLED_ || kedoOrderFinanceBusy_)return;
  kedoOrderFinanceBusy_=true;
  try{
    await kedoOrderFinanceInit_();
    await kedoOrderFinanceReconcileMoneyTypes_();
    // Recover orders already inserted but waiting for the pool.
    const pending=await pool.query(`SELECT * FROM hr.kedo_order_finance_links
      WHERE registry_id IS NULL ORDER BY created_at LIMIT 100`);
    for(const row of pending.rows){
      const c=await pool.connect();let notice=null;
      try{
        await c.query('BEGIN');
        const locked=await c.query(`SELECT * FROM hr.kedo_order_finance_links WHERE document_id=$1 FOR UPDATE`,[row.document_id]);
        const link=locked.rows[0];if(!link||link.registry_id){await c.query('ROLLBACK');continue;}
        const result=await kedoOrderFinanceTryFund_(c,link);
        if(!result.funded){
          await c.query(`UPDATE hr.kedo_order_finance_links SET missing_amount=$2 WHERE document_id=$1`,[link.document_id,Math.max(0,Number(link.amount)-result.available)]);
          if(!link.notice_sent)notice={id:link.document_id,employee:link.employee,amount:Number(link.amount),available:result.available};
        }
        await c.query('COMMIT');
      }catch(e){await c.query('ROLLBACK').catch(()=>{});console.error('[KEDO ORDER FIN] pending',row.document_id,e.message)}finally{c.release()}
      if(notice)await kedoOrderNotify_(notice);
    }
    // The very same COMPLETED documents exposed by /hr/kedo-document-orders/summary.
    const rows=await hrKedoOrderRows_();
    const ftLegalEntities=await kedoOrderFinanceLegalEntities_();
    for(const order of rows){
      if(order.raw_status!=='COMPLETED'||!KEDO_DRIVE_UUID_RE_.test(order.id))continue;
      // В ФТ контрагент — командированный (mission_person), а не автор employee.
      const missionPerson=String(order.mission_person||'').trim();
      if(!missionPerson){console.warn('[KEDO ORDER FIN] MISSING_MISSION_PERSON',order.id);continue;}
      // Исправляем уже созданные ФТ по стабильной связи документа КЭДО с FT.
      // Новые ФТ здесь НЕ создаются; чужие/ручные строки не затрагиваются.
      const purpose=kedoOrderPaymentPurpose_(order);
      const oldPurpose='Служебная командировка: '+(order.travel_route||'');
      const corrected=await pool.query(`UPDATE public.ft f SET contractor=$2,
          pay_purpose=CASE WHEN f.pay_purpose=$3 AND f.sum_ft=$5 THEN $4 ELSE f.pay_purpose END
        FROM hr.kedo_order_finance_links l
        WHERE l.document_id=$1::uuid AND l.id_ft=f.id_ft
          AND f.source_type='KEDO_ORDER'
          AND (f.contractor IS DISTINCT FROM $2 OR (f.pay_purpose=$3 AND f.sum_ft=$5 AND f.pay_purpose IS DISTINCT FROM $4))
          RETURNING f.id_ft`,[order.id,missionPerson,oldPurpose,purpose,order.total_amount]);
      if(corrected.rowCount)console.log('[KEDO ORDER FIN] CONTRACTOR_FIXED',order.id,corrected.rows[0].id_ft);
      const entity=kedoOrderFinanceEntity_(order.legal_entity,ftLegalEntities);
      const amount=Number(order.total_amount);
      if(!entity){console.warn('[KEDO ORDER FIN] UNKNOWN_ENTITY',order.id,order.legal_entity);continue;}
      if(!Number.isFinite(amount)||amount<=0){console.warn('[KEDO ORDER FIN] NO_PAYMENT',order.id);continue;}
      const c=await pool.connect();let notice=null;
      try{
        await c.query('BEGIN');
        await c.query('SELECT pg_advisory_xact_lock(hashtext($1))',[order.id]);
        if((await c.query('SELECT 1 FROM hr.kedo_order_finance_links WHERE document_id=$1::uuid',[order.id])).rowCount){await c.query('ROLLBACK');continue;}
        const ft=await c.query(`INSERT INTO public.ft
          (id_ft,input_date,input_name,legal_entity,"object",contractor,pay_purpose,dds_article,contract_no,invoice_no,invoice_date,sum_ft,source_type)
          VALUES('FT'||nextval('public.ft_id_seq'),now(),'e_gulsara',$1,'Командировка',$2,$3,'103. Командировочные','Без договора',$4,(now() AT TIME ZONE 'Asia/Almaty')::date,$5,'KEDO_ORDER') RETURNING id_ft`,
          [entity,missionPerson,purpose,String(order.order_number||'Приказ'),amount]);
        const idFt=ft.rows[0].id_ft;
        const z=await c.query(`INSERT INTO public.zvk(id_ft,id_zvk,zvk_date,zvk_name,to_pay,request_flag)
          VALUES($1,'ZFT'||nextval('public.zvk_id_seq'),now(),'a_zaitova',$2,'Да') RETURNING id`,[idFt,amount]);
        const zid=z.rows[0].id;
        await c.query(`INSERT INTO public.zvk_status(zvk_row_id,status_time,src_d,money_type)
          VALUES($1,now(),$2,NULL)`,[zid,entity]);
        await c.query(`INSERT INTO hr.kedo_order_finance_links(document_id,id_ft,zvk_row_id,amount,legal_entity,employee)
          VALUES($1::uuid,$2,$3,$4,$5,$6)`,[order.id,idFt,zid,amount,entity,order.employee]);
        const result=await kedoOrderFinanceTryFund_(c,{document_id:order.id,id_ft:idFt,zvk_row_id:zid,registry_id:null,amount,legal_entity:entity,employee:order.employee});
        if(!result.funded){
          await c.query(`UPDATE hr.kedo_order_finance_links SET missing_amount=$2 WHERE document_id=$1::uuid`,[order.id,Math.max(0,amount-result.available)]);
          notice={id:order.id,employee:order.employee,amount,available:result.available};
        }
        await c.query('COMMIT');
        console.log('[KEDO ORDER FIN] CREATED',order.id,idFt,result.funded?'FUNDED':'WAITING');
      }catch(e){await c.query('ROLLBACK').catch(()=>{});console.error('[KEDO ORDER FIN] create',order.id,e.message)}finally{c.release()}
      if(notice)await kedoOrderNotify_(notice);
    }
  }catch(e){console.error('[KEDO ORDER FIN] run',e.message)}
  finally{kedoOrderFinanceBusy_=false;}
}
async function kedoOrderNotify_(n){
  try{
    const sent=await telegramNsTripShortfall_(n.employee,n.amount,n.available);
    if(sent?.sent)await pool.query(`UPDATE hr.kedo_order_finance_links SET notice_sent=true WHERE document_id=$1::uuid`,[n.id]);
  }catch(e){console.warn('[KEDO ORDER FIN] notice',n.id,e.message)}
}
if(KEDO_ORDER_FINANCE_ENABLED_){
  setTimeout(()=>void kedoOrderFinanceRun_(),15000).unref?.();
  setInterval(()=>void kedoOrderFinanceRun_(),60000).unref?.();
}

// LOCAL_TRIPS_ONLY: отключены все KEDO HR endpoints.
app.use('/hr/kedo-', (req,res)=>res.status(410).json({success:false,error:'KEDO_INTEGRATION_DISABLED'}));

// KEDO: заявления «Служебная командировка» -> схема hr.
// Новый API: /api/v1/hr/applications/management
// Работает независимо от удалённого старого модуля HR/ЭЦП.
// Все произвольные переменные и 1–5 мест проживания хранятся как JSONB.
// ENV: KEDO_BASE_URL, KEDO_USER_TOKEN, KEDO_SYNC_FROM,
//      KEDO_SYNC_INTERVAL_MINUTES, KEDO_APPLICATION_TYPE_IDS (необязательно).
// =====================================================

// FINANCIAL IMPORT IS OPT-IN. Writes to FT and Registry when explicitly enabled
// using KEDO_FINANCE_AUTO_SYNC=true. Never auto-create an uncalculable payment.
function kedoFinanceCompute_(v,raw){
  const pick=(...keys)=>{for(const k of keys){if(v[k]!==null&&v[k]!==undefined&&String(v[k]).trim()!=='')return v[k]}return null};
  const category=String(pick('position_type','position_category','employee_category','category','job_type')||'').toLowerCase();
  const rank=/началь|заместител|руководител[ьи] структурн|руководител[ьи] подразделен/.test(category)?'head':
    /специал|аналитик|инженер/.test(category)?'specialist':
    /руководств|^директор|генеральн.*директор|исполнительн.*директор|управляющ.*директор/.test(category)?'leader':null;
  const start=String(pick('trip_start_date','mission_start_date')||raw.start_date||'');
  const end=String(pick('trip_end_date','mission_end_date')||raw.end_date||'');
  const date=s=>/^\d{2}\.\d{2}\.\d{4}$/.test(s)?s.slice(6)+'-'+s.slice(3,5)+'-'+s.slice(0,2):s.slice(0,10);
  const date1=date(start),date2=date(end);
  const from=Date.parse(date1+'T00:00:00Z'),to=Date.parse(date2+'T00:00:00Z');
  const n=x=>{if(x===null||x===undefined||String(x).trim()==='')return null;const out=Number(String(x).replace(/\s/g,'').replace(',','.'));return Number.isFinite(out)?out:null};
  const stated=n(pick('trip_days_count','mission_days_count','gen_days','days_count'));
  const days=stated===null?Math.round((to-from)/86400000)+1:stated;
  if(!rank||!Number.isInteger(days)||days<=0||!Number.isFinite(from)||!Number.isFinite(to)||to<from) return null;
  const daily={leader:4,head:3,specialist:2};
  const hotel={leader:[10,7,5,3],head:[7,4,4,3],specialist:[4,3,3,3]};
  const ordinal=['first','second','third','fourth','fifth'];
  let nightsTotal=0,lodging=0,found=false;
  for(let i=1;i<=5;i++){
    const city=pick('type'+i,'city'+i,'city_'+i);
    const rawType=pick('living_'+i,'living'+i,'city_type'+i);
    const night=n(pick(ordinal[i-1],i===4?'forth':'__none__','days'+i,'nights'+i));
    if(city===null&&rawType===null&&night===null)continue;
    const match=String(rawType||'').trim().toLowerCase().match(/^(?:тип\s*)?([1-4])$/);
    if(!city||!match||!Number.isInteger(night)||night<0)return null;
    lodging+=night*hotel[rank][Number(match[1])-1]*4325;
    nightsTotal+=night;found=true;
  }
  if(!found||nightsTotal>days)return null;
  const total=days*daily[rank]*4325+lodging;
  if(!Number.isSafeInteger(total)||total<=0)return null;
  return {total,start:date1,end:date2};
}

// Реестр создаётся ТОЛЬКО после полного выделения денег из пула.
// Обе операции (выделение и создание Реестра) выполняются в одной транзакции.
async function kedoCreateFundedRegistry_(client, zid, idFt, idZvk, sourceName, amount, legalEntity = 'Сервис НС', moneyType = 'Тек'){
  if (!sourceName || !String(sourceName).trim()) throw new Error('KEDO: Источник Объект пустой, создание Реестра запрещено');
  const data = {total: amount};
  const adequate = {source_name: sourceName};
  const z = {rows:[{id_zvk:idZvk}]};
  const head=await client.query(`INSERT INTO public.request_head
   (created_by,total_amount,items_count,approve_ermek_status,approve_ermek_name,approve_ermek_time,
    workflow_stage,agree_status)
   VALUES('a_zaitova',$1,1,'Согласовано','Авто KEDO',now(),'Оплата Арай','Согласовано') RETURNING id`,[data.total]);
  const requestId=head.rows[0].id;
  await client.query(`INSERT INTO public.request_items
   (request_id,zvk_row_id,id_ft,id_zvk,object,contractor,pay_purpose,dds_article,
    contract_no,invoice_no,invoice_date,invoice_pdf,src_d,src_o,money_type,to_pay)
   SELECT $1,$2,id_ft,$7,"object",contractor,pay_purpose,dds_article,
    contract_no,invoice_no,invoice_date,invoice_pdf,$3,$4,$8,$5
   FROM public.ft WHERE id_ft=$6`,[requestId,zid,legalEntity,adequate?.source_name||null,data.total,idFt,z.rows[0].id_zvk,moneyType]);
  const registry=await client.query(`INSERT INTO public.registry_head
   (created_by,workflow_stage,agree_status,archive_flag,total_amount,items_count)
   VALUES('a_zaitova','Оплата Арай','Согласовано','Нет',$1,1) RETURNING id`,[data.total]);
  const registryId=registry.rows[0].id;
  await client.query(`INSERT INTO public.registry_items
   (registry_id,zvk_row_id,id_ft,id_zvk,object,contractor,pay_purpose,dds_article,
    contract_no,invoice_no,invoice_date,invoice_pdf,src_d,src_o,to_pay)
   SELECT $1,$2,id_ft,$3,"object",contractor,pay_purpose,dds_article,
    contract_no,invoice_no,invoice_date,invoice_pdf,$4,$5,$6 FROM public.ft WHERE id_ft=$7`,
   [registryId,zid,z.rows[0].id_zvk,legalEntity,adequate?.source_name||null,data.total,idFt]);
  await markRowsAsRegistryCreated(client,[zid]);
  return registryId;
}

let kedoFinanceReconcileInFlight_ = null;
function kedoFinanceReconcile_(){
  if (kedoFinanceReconcileInFlight_) return kedoFinanceReconcileInFlight_;
  const task = kedoFinanceReconcileCore_();
  kedoFinanceReconcileInFlight_ = task;
  void task.finally(() => {
    if (kedoFinanceReconcileInFlight_ === task) kedoFinanceReconcileInFlight_ = null;
  }).catch(() => {});
  return task;
}

// Once a funding pool mutation has COMMITTED, reconcile without waiting for Dudocs.
// Never interfere with the success response or roll back an already committed change.
function kedoFinanceOnPoolChange_(context){
  setImmediate(() => { void hrLocalFinanceReconcile_().catch(e=>console.error('[HR FIN] Pool retry:',context,e.message)); });
  if(KEDO_ORDER_FINANCE_ENABLED_)setImmediate(()=>void kedoOrderFinanceRun_());
  return; // LOCAL_TRIPS_ONLY: KEDO financial auto-sync disabled
  setImmediate(() => {
    void kedoFinanceReconcile_().catch(e =>
      console.error('[KEDO FIN] INSTANT RECONCILE ERROR', context, e.message)
    );
  });
}

async function kedoFinanceReconcileCore_(){
 const pending=await pool.query(`SELECT l.application_id::text AS id,l.zvk_row_id,l.id_ft,l.registry_id,z.id_zvk,l.amount
   FROM hr.kedo_finance_links l
   JOIN public.zvk z ON z.id=l.zvk_row_id WHERE l.missing_amount>0 ORDER BY l.created_at LIMIT 100`);
 for(const row of pending.rows){
  const c=await pool.connect();
  try{
   await c.query('BEGIN');
   await c.query('SELECT pg_advisory_xact_lock(hashtext($1))',[row.id]);
   const current=await c.query(`SELECT missing_amount,registry_id,zvk_row_id,amount
     FROM hr.kedo_finance_links WHERE application_id=$1::uuid FOR UPDATE`,[row.id]);
   if (!current.rowCount || Number(current.rows[0].missing_amount) <= 0) {
     await c.query('ROLLBACK'); continue;
   }
   row.registry_id = current.rows[0].registry_id;
   row.zvk_row_id = current.rows[0].zvk_row_id;
   row.amount = current.rows[0].amount;
   const pools=await c.query(`SELECT p.id,p.source_name,
     p.amount-COALESCE((SELECT SUM(a.amount) FROM public.zvk_funding_pool_allocations a WHERE a.funding_pool_id=p.id),0) AS free
     FROM public.draft_funding_pool p
     WHERE p.is_active=true AND p.parent_pool_id IS NOT NULL
       AND lower(trim(p.legal_entity))=lower('Сервис НС')
       AND lower(trim(p.object_name))=lower('Командировка')
       AND lower(trim(p.money_type))=lower('Тек')
       AND NULLIF(btrim(p.source_name), '') IS NOT NULL
     ORDER BY free DESC,p.id FOR UPDATE OF p`);
   const chosen=pools.rows.find(p=>Number(p.free)>=Number(row.amount));
   if(!chosen){await c.query('ROLLBACK');continue;}
   await c.query(`INSERT INTO public.zvk_funding_pool_allocations(zvk_row_id,funding_pool_id,amount,created_by)
     VALUES($1,$2,$3,'KEDO') ON CONFLICT(zvk_row_id,funding_pool_id) DO NOTHING`,[row.zvk_row_id,chosen.id,row.amount]);
   await c.query(`UPDATE public.zvk_status SET src_o=$2,src_d='Сервис НС'
     WHERE zvk_row_id=$1`,[row.zvk_row_id,chosen.source_name]);
   await c.query(`UPDATE public.request_items SET src_o=$2,src_d='Сервис НС'
     WHERE zvk_row_id=$1`,[row.zvk_row_id,chosen.source_name]);
   await c.query(`UPDATE public.registry_items SET src_o=$2,src_d='Сервис НС'
     WHERE zvk_row_id=$1`,[row.zvk_row_id,chosen.source_name]);
   // До появления финансирования registry_id должен оставаться NULL.
   // Когда источник определён, создаём Реестр в той же транзакции.
   if (!row.registry_id) {
     const newRegistryId=await kedoCreateFundedRegistry_(c,row.zvk_row_id,row.id_ft,row.id_zvk,chosen.source_name,Number(row.amount));
     await c.query(`UPDATE hr.kedo_finance_links SET registry_id=$2 WHERE application_id=$1::uuid`,[row.id,newRegistryId]);
   }
   await c.query(`UPDATE hr.kedo_finance_links SET missing_amount=0 WHERE application_id=$1::uuid`,[row.id]);
   await c.query('COMMIT');
   console.log('[KEDO FIN] FUNDED',row.id,chosen.id);
  }catch(e){await c.query('ROLLBACK').catch(()=>{});console.error('[KEDO FIN] RECONCILE',row.id,e.message)}
  finally{c.release()}
 }
}

async function kedoFinanceSync_(){
  await kedoFinanceReconcile_();
  // Retry an undelivered shortfall alert without sending duplicates after success.
  const unsent=await pool.query(`SELECT f.application_id::text AS id,f.amount,
      f.missing_amount,a.employee_full_name
    FROM hr.kedo_finance_links f JOIN hr.kedo_applications a USING(application_id)
    WHERE f.missing_amount>0 AND f.notice_sent=false ORDER BY f.created_at LIMIT 30`);
  for(const n of unsent.rows){
    try{
      const result=await telegramNsTripShortfall_(n.employee_full_name,Number(n.amount),Number(n.amount)-Number(n.missing_amount));
      if(result?.sent) await pool.query('UPDATE hr.kedo_finance_links SET notice_sent=true WHERE application_id=$1::uuid',[n.id]);
    }catch(e){console.warn('[KEDO FIN] Notice pending',n.id,e.message)}
  }
  const applications=await pool.query(`SELECT application_id::text AS id, employee_full_name,
     application_values, start_date, end_date, status, files_metadata
     FROM hr.kedo_applications a WHERE status='COMPLETED'
       AND a.sent_at >= $1::timestamptz
       AND a.application_id = $2::uuid
       AND NOT EXISTS(SELECT 1 FROM hr.kedo_finance_links f WHERE f.application_id=a.application_id)
     ORDER BY sent_at, application_id LIMIT 50`,
    [process.env.KEDO_FINANCE_START_DATE || '2099-01-01', process.env.KEDO_FINANCE_ONLY_APPLICATION_ID]);
  for(const a of applications.rows){
    const data=kedoFinanceCompute_(a.application_values||{},a);
    if(!data){console.warn('[KEDO FIN] SKIP_NO_CALC',a.id);continue;}
    const employee=String(a.employee_full_name||a.application_values?.employee||'').trim();
    if(!employee){console.warn('[KEDO FIN] SKIP_NO_EMPLOYEE',a.id);continue;}
    const client=await pool.connect();let notice=null;
    try{
      await client.query('BEGIN');
      await client.query('SELECT pg_advisory_xact_lock(hashtext($1))',[a.id]);
      const exists=await client.query('SELECT 1 FROM hr.kedo_finance_links WHERE application_id=$1::uuid',[a.id]);
      if(exists.rowCount){await client.query('ROLLBACK');continue;}
      // Conservative free balance: never allocate a pool that does not cover full amount.
      // Paid historical allocations are counted too: this avoids accidental overspending.
      const funds=await client.query(`SELECT p.id,p.source_name,
          (p.amount-COALESCE((SELECT SUM(a.amount) FROM public.zvk_funding_pool_allocations a WHERE a.funding_pool_id=p.id),0)) AS free
        FROM public.draft_funding_pool p
        WHERE p.is_active=true AND p.parent_pool_id IS NOT NULL
          AND lower(trim(p.legal_entity))=lower('Сервис НС')
          AND lower(trim(p.object_name))=lower('Командировка')
          AND lower(trim(p.money_type))=lower('Тек')
          AND NULLIF(btrim(p.source_name), '') IS NOT NULL
        ORDER BY free DESC,p.id FOR UPDATE OF p`);
      const adequate=funds.rows.find(p=>Number(p.free)>=data.total)||null;
      const available=Math.max(0,...funds.rows.map(p=>Number(p.free)||0));
      const missing=adequate?0:Math.max(0,data.total-available);
      const pdfs=Array.isArray(a.files_metadata)?a.files_metadata:[];
      const pdf=pdfs.find(f=>String(f.key||'').endsWith('/print_form.pdf')&&f.link)
        ||pdfs.find(f=>f.type==='application/pdf'&&f.link);
      const pdfLink=pdf&&typeof pdf.link==='string'&&pdf.link.startsWith('https://sns.doodocs.kz/')?pdf.link:null;
      const ft=await client.query(`INSERT INTO public.ft
       (id_ft,input_date,input_name,legal_entity,"object",contractor,pay_purpose,dds_article,contract_no,invoice_no,invoice_date,invoice_pdf,sum_ft,source_type)
       VALUES ('FT'||nextval('public.ft_id_seq'),now(),'e_gulsara','Сервис НС','Командировка',
         $1,$2,'103. Командировочные','Без договора','Приказ',(now() AT TIME ZONE 'Asia/Almaty')::date,$3,$4,'KEDO')
       RETURNING id_ft`,[employee,'Служебная командировка с '+data.start+' по '+data.end,null,data.total]);
      const idFt=ft.rows[0].id_ft;
      const z=await client.query(`INSERT INTO public.zvk(id_ft,id_zvk,zvk_date,zvk_name,to_pay,request_flag)
       VALUES($1,'ZFT'||nextval('public.zvk_id_seq'),now(),'a_zaitova',$2,'Да') RETURNING id,id_zvk`,[idFt,data.total]);
      const zid=z.rows[0].id;
      await client.query(`INSERT INTO public.zvk_status(zvk_row_id,status_time,src_d,src_o,money_type)
       VALUES($1,now(),'Сервис НС',$2,'Тек')`,[zid,adequate?.source_name||null]);
      if(adequate){await client.query(`INSERT INTO public.zvk_funding_pool_allocations
       (zvk_row_id,funding_pool_id,amount,created_by) VALUES($1,$2,$3,'KEDO')`,[zid,adequate.id,data.total]);}
      // Без источника финансирования оставляем заявку только в ФТ.
      // Создание Реестра перенесено в kedoFinanceReconcile_ после поступления денег.
      const registryId = adequate
        ? await kedoCreateFundedRegistry_(client,zid,idFt,z.rows[0].id_zvk,adequate.source_name,data.total)
        : null;
      await client.query(`INSERT INTO hr.kedo_finance_links
       (application_id,id_ft,zvk_row_id,registry_id,amount,missing_amount)
       VALUES($1::uuid,$2,$3,$4,$5,$6)`,[a.id,idFt,zid,registryId,data.total,missing]);
      await client.query('COMMIT');
      if(missing>0)notice={employee,amount:data.total,available,applicationId:a.id};
      console.log('[KEDO FIN] CREATED',a.id,idFt,z.rows[0].id_zvk,'missing',missing);
    }catch(e){await client.query('ROLLBACK').catch(()=>{});console.error('[KEDO FIN] ERROR',a.id,e.message)}
    finally{client.release()}
    if(notice){try{
       const sent=await telegramNsTripShortfall_(notice.employee,notice.amount,notice.available);
       if(sent?.sent)await pool.query('UPDATE hr.kedo_finance_links SET notice_sent=true WHERE application_id=$1::uuid',[notice.applicationId]);
    }catch(e){console.warn('[KEDO FIN] Telegram failed',e.message)}}
  }
}

const KEDO_ROOT_ = String(process.env.KEDO_BASE_URL || '').trim().replace(/\/+$/, '');
const KEDO_TOKEN_ = String(process.env.KEDO_USER_TOKEN || '').trim();
let kedoSyncBusy_ = false;

async function kedoRequest_(endpoint) {
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), 25000);
  try {
    const response = await fetch(KEDO_ROOT_ + '/api/v1/hr/applications/management' + endpoint, {
      headers: { Authorization: 'User-Token ' + KEDO_TOKEN_, Accept: 'application/json' },
      signal: controller.signal
    });
    if (!response.ok) throw new Error('KEDO HTTP ' + response.status + ' (' + endpoint.split('?')[0] + ')');
    const data = await response.json();
    if (!data || !Array.isArray(data.elements)) throw new Error('KEDO: elements[] не найден в ' + endpoint.split('?')[0]);
    return data;
  } finally { clearTimeout(timeout); }
}

// KEDO -> FT link: stable and unique, payment status read from zvk_pay.
async function kedoFinanceEnsure_(){
  await pool.query(`CREATE TABLE IF NOT EXISTS hr.kedo_finance_links (
    application_id uuid PRIMARY KEY REFERENCES hr.kedo_applications(application_id),
    id_ft text UNIQUE,
    zvk_row_id bigint UNIQUE,
    registry_id bigint,
    amount numeric(18,2),
    missing_amount numeric(18,2) NOT NULL DEFAULT 0,
    notice_sent boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now()
  )`);
}

async function kedoEnsureDb_() {
  await pool.query(`CREATE SCHEMA IF NOT EXISTS hr`);
  await pool.query(`CREATE TABLE IF NOT EXISTS hr.kedo_application_types (
    type_id uuid PRIMARY KEY,
    title text,
    variables jsonb NOT NULL DEFAULT '[]'::jsonb,
    raw_data jsonb NOT NULL DEFAULT '{}'::jsonb,
    synced_at timestamptz NOT NULL DEFAULT now()
  )`);
  await pool.query(`CREATE TABLE IF NOT EXISTS hr.kedo_applications (
    application_id uuid PRIMARY KEY,
    type_id uuid NOT NULL,
    type_title text,
    status text,
    sent_at timestamptz,
    start_date timestamptz,
    end_date timestamptz,
    employee_full_name text,
    external_employee_id text,
    department_title text,
    external_department_id text,
    organization_title text,
    external_organization_id text,
    doodocs_hr_link text,
    variables jsonb NOT NULL DEFAULT '[]'::jsonb,
    application_values jsonb NOT NULL DEFAULT '{}'::jsonb,
    raw_data jsonb NOT NULL DEFAULT '{}'::jsonb,
    print_form_key text,
    print_form_link text,
    files_metadata jsonb NOT NULL DEFAULT '[]'::jsonb,
    synced_at timestamptz NOT NULL DEFAULT now()
  )`);
  await pool.query(`CREATE INDEX IF NOT EXISTS kedo_applications_type_idx ON hr.kedo_applications(type_id)`);
  await pool.query(`CREATE INDEX IF NOT EXISTS kedo_applications_status_idx ON hr.kedo_applications(status)`);
  await pool.query(`CREATE INDEX IF NOT EXISTS kedo_applications_values_gin ON hr.kedo_applications USING GIN(application_values)`);
  await kedoFinanceEnsure_();
}

async function kedoSync_() {
  if (!KEDO_ROOT_ || !KEDO_TOKEN_ || kedoSyncBusy_) return;
  kedoSyncBusy_ = true;
  try {
    if (!/^https:\/\//i.test(KEDO_ROOT_)) throw new Error('KEDO_BASE_URL должен начинаться с https://');
    const from = String(process.env.KEDO_SYNC_FROM || '2026-10-01').trim();
    if (!/^\d{4}-\d{2}-\d{2}$/.test(from)) throw new Error('Неверный KEDO_SYNC_FROM');
    await kedoEnsureDb_();

    // API не поддерживает поиск типов по названию, поэтому читаем все страницы.
    const typeIds = new Set(String(process.env.KEDO_APPLICATION_TYPE_IDS || '')
      .split(',').map(v => v.trim()).filter(v => /^[0-9a-f-]{36}$/i.test(v)));
    let typeOffset = 0;
    for (let page = 0; page < 200; page++) {
      const data = await kedoRequest_('/ext/application-types?limit=100&offset=' + typeOffset);
      for (const type of data.elements) {
        if (!type || !type.id || String(type.title || '').trim().toLowerCase() !== 'служебная командировка') continue;
        typeIds.add(String(type.id));
        await pool.query(`INSERT INTO hr.kedo_application_types(type_id,title,variables,raw_data,synced_at)
          VALUES($1,$2,$3::jsonb,$4::jsonb,now()) ON CONFLICT(type_id) DO UPDATE SET
          title=EXCLUDED.title,variables=EXCLUDED.variables,raw_data=EXCLUDED.raw_data,synced_at=now()`,
          [type.id, type.title || null, JSON.stringify(type.variables || []), JSON.stringify(type)]);
      }
      typeOffset += data.elements.length;
      if (!data.elements.length || typeOffset >= Number(data.total || 0) || data.elements.length < 100) break;
    }
    if (!typeIds.size) {
      console.warn('[KEDO] Тип заявления «Служебная командировка» не найден');
      return;
    }

    let saved = 0;
    for (const typeId of typeIds) {
      let offset = 0;
      for (let page = 0; page < 10000; page++) {
        const params = new URLSearchParams({
          type_id: typeId, status: 'COMPLETED', created_at_start: from,
          limit: '50', offset: String(offset)
        });
        const data = await kedoRequest_('/ext/applications?' + params.toString());
        console.log('[KEDO] Тип:', typeId, 'всего заявлений API:', data.total ?? data.elements.length);
        for (const doc of data.elements) {
          if (!doc || !doc.id || String(doc.type_id) !== typeId) continue;
          const vars = doc.values && typeof doc.values === 'object' ? doc.values : {};
          // Если вложенное значение location/multiple_text объект или массив, сохраняем его без преобразования.
          let files = [];
          let print = null;
          try {
            const result = await kedoRequest_('/applications/' + encodeURIComponent(String(doc.id)) + '/ext/files');
            files = result.elements;
            print = files.find(f => typeof f.key === 'string' && f.key.endsWith('/print_form.pdf')) || null;
          } catch (fileErr) {
            console.warn('[KEDO] Не удалось получить список файлов заявления:', String(doc.id), fileErr.message);
          }
          await pool.query(`INSERT INTO hr.kedo_applications (
            application_id,type_id,type_title,status,sent_at,start_date,end_date,
            employee_full_name,external_employee_id,department_title,external_department_id,
            organization_title,external_organization_id,doodocs_hr_link,variables,
            application_values,raw_data,print_form_key,print_form_link,files_metadata,synced_at
          ) VALUES (
            $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,
            $15::jsonb,$16::jsonb,$17::jsonb,$18,$19,$20::jsonb,now()
          ) ON CONFLICT(application_id) DO UPDATE SET
            type_id=EXCLUDED.type_id,type_title=EXCLUDED.type_title,status=EXCLUDED.status,
            sent_at=EXCLUDED.sent_at,start_date=EXCLUDED.start_date,end_date=EXCLUDED.end_date,
            employee_full_name=EXCLUDED.employee_full_name,external_employee_id=EXCLUDED.external_employee_id,
            department_title=EXCLUDED.department_title,external_department_id=EXCLUDED.external_department_id,
            organization_title=EXCLUDED.organization_title,external_organization_id=EXCLUDED.external_organization_id,
            doodocs_hr_link=EXCLUDED.doodocs_hr_link,variables=EXCLUDED.variables,
            application_values=EXCLUDED.application_values,raw_data=EXCLUDED.raw_data,
            print_form_key=COALESCE(EXCLUDED.print_form_key,hr.kedo_applications.print_form_key),
            print_form_link=COALESCE(EXCLUDED.print_form_link,hr.kedo_applications.print_form_link),
            files_metadata=CASE WHEN EXCLUDED.files_metadata = '[]'::jsonb
              THEN hr.kedo_applications.files_metadata ELSE EXCLUDED.files_metadata END,
            synced_at=now()`, [
              doc.id, doc.type_id, doc.type_title || null, doc.status || null,
              doc.sent_at || null, doc.start_date || null, doc.end_date || null,
              doc.employee_full_name || null, doc.external_employee_id || null,
              doc.department_title || null, doc.external_department_id || null,
              doc.organization_title || null, doc.external_organization_id || null,
              doc.link || null, JSON.stringify(doc.variables || []), JSON.stringify(vars),
              JSON.stringify(doc), print?.key || null, print?.link || null, JSON.stringify(files)
            ]);
          saved++;
        }
        offset += data.elements.length;
        if (!data.elements.length || offset >= Number(data.total || 0) || data.elements.length < 50) break;
      }
    }
    console.log('[KEDO] Синхронизация заявлений завершена, обработано:', saved);
    const finEnabled = false; // LOCAL_TRIPS_ONLY
    const finDateSet = Boolean(process.env.KEDO_FINANCE_START_DATE);
    const finIdValid = /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i.test(String(process.env.KEDO_FINANCE_ONLY_APPLICATION_ID || ''));
    console.log('[KEDO FIN] GATE', JSON.stringify({enabled:finEnabled,dateSet:finDateSet,applicationIdValid:finIdValid,build:SERVICE_NS_BUILD_ID}));
    if (finEnabled && finDateSet && finIdValid) {
      console.log('[KEDO FIN] SYNC START');
      await kedoFinanceSync_();
      console.log('[KEDO FIN] SYNC DONE');
    }
    try { await kedoDriveSyncSignedOrders_(); }
    catch(e) { console.error('[KEDO DRIVE] SYNC ERROR', e.message); }
  } catch (error) {
    console.error('[KEDO] Ошибка синхронизации заявлений:', error.message);
  } finally { kedoSyncBusy_ = false; }
}

if (false && KEDO_ROOT_ && KEDO_TOKEN_) { // LOCAL_TRIPS_ONLY: KEDO sync disabled
  setTimeout(() => { void kedoSync_(); }, 12000);
  const configuredMinutes = Number(process.env.KEDO_SYNC_INTERVAL_MINUTES || 30);
  const minutes = Number.isFinite(configuredMinutes) ? Math.max(5, configuredMinutes) : 30;
  setInterval(() => { void kedoSync_(); }, minutes * 60000);
} else {
  console.log('[KEDO] Синхронизация выключена: задайте KEDO_BASE_URL и KEDO_USER_TOKEN');
}

// =====================================================
// KEDO COMPLETED приказ -> Google Drive -> FT.invoice_pdf
// Только фактически найденный связанный приказ. Без дублирования и
// без изменений сумм/статусов/финансирования.
// =====================================================
let kedoDriveBusy_ = false;
const KEDO_DRIVE_UUID_RE_ = /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i;
const KEDO_DRIVE_FOLDER_ = String(process.env.GOOGLE_DRIVE_FOLDER_ID||'').trim();
function kedoDriveConfigured_(){
  return Boolean(KEDO_ROOT_ && KEDO_TOKEN_ && (kedoGasBridgeEnabled_() || (
    process.env.GOOGLE_CLIENT_ID && process.env.GOOGLE_CLIENT_SECRET &&
    process.env.GOOGLE_REFRESH_TOKEN && KEDO_DRIVE_FOLDER_)));
}
// Optional Apps Script bridge for KEDO PDF storage, without Google OAuth on Render.
function kedoGasBridgeEnabled_(){
  return Boolean(String(process.env.KEDO_GAS_URL||'').trim() && String(process.env.KEDO_GAS_SECRET||'').length>=32 && KEDO_DRIVE_FOLDER_);
}
async function kedoGasUpload_(documentId,bytes){
  if(!KEDO_DRIVE_UUID_RE_.test(documentId))throw new Error('KEDO_INVALID_DOCUMENT_ID');
  const url=new URL(String(process.env.KEDO_GAS_URL||''));
  if(url.origin!=='https://script.google.com'||!/^\/macros\/s\/[A-Za-z0-9_-]+\/exec$/.test(url.pathname)||url.search||url.hash||url.username||url.password)throw new Error('KEDO_GAS_URL_INVALID');
  const timestamp=String(Date.now());
  const base64=bytes.toString('base64');
  const digest=crypto.createHash('sha256').update(base64,'utf8').digest('hex');
  const signature=crypto.createHmac('sha256',process.env.KEDO_GAS_SECRET).update([timestamp,documentId,KEDO_DRIVE_FOLDER_,digest].join('\n')).digest('hex');
  const r=await fetch(url,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({timestamp,documentId,folderId:KEDO_DRIVE_FOLDER_,base64,signature}),redirect:'manual',signal:AbortSignal.timeout(90000)});
  let response=r;
  if([301,302,303].includes(r.status)){
    const next=new URL(r.headers.get('location')||'');
    if(next.origin!=='https://script.googleusercontent.com'||next.username||next.password)throw new Error('KEDO_GAS_REDIRECT_INVALID');
    response=await fetch(next,{redirect:'error',signal:AbortSignal.timeout(30000)});
  }
  if(!response.ok)throw new Error('KEDO_GAS_HTTP_'+response.status);
  const j=await response.json();
  if(!j.ok||! /^[A-Za-z0-9_-]{10,200}$/.test(String(j.fileId||'')))throw new Error('KEDO_GAS_'+String(j.error||'INVALID_RESPONSE').replace(/[^A-Z0-9_]/g,'').slice(0,80));
  return j.fileId;
}
async function kedoDriveGoogleToken_(){
  const form = new URLSearchParams({
    client_id:process.env.GOOGLE_CLIENT_ID,
    client_secret:process.env.GOOGLE_CLIENT_SECRET,
    refresh_token:process.env.GOOGLE_REFRESH_TOKEN,
    grant_type:'refresh_token'
  });
  const r=await fetch('https://oauth2.googleapis.com/token',{
    method:'POST',headers:{'Content-Type':'application/x-www-form-urlencoded'},
    body:form,signal:AbortSignal.timeout(20000),redirect:'error'
  });
  if(!r.ok)throw new Error('GOOGLE_REFRESH_HTTP_'+r.status+' (проверьте срок действия refresh token)');
  const j=await r.json();
  if(!j.access_token)throw new Error('GOOGLE_ACCESS_TOKEN_MISSING');
  return j.access_token;
}
async function kedoDriveRequestJson_(endpoint){
  const origin=new URL(KEDO_ROOT_).origin;
  const r=await fetch(origin+'/api/v1/hr/documents/management'+endpoint,{
    headers:{Authorization:'User-Token '+KEDO_TOKEN_,Accept:'application/json'},
    redirect:'error',signal:AbortSignal.timeout(30000)
  });
  if(!r.ok)throw new Error('KEDO_ORDER_HTTP_'+r.status);
  const data=await r.json();
  if(!Array.isArray(data.elements))throw new Error('KEDO_ORDER_ELEMENTS_MISSING');
  return data;
}
async function kedoDriveGetPdf_(documentId){
  const origin=new URL(KEDO_ROOT_).origin;
  const files=await kedoDriveRequestJson_('/documents/'+encodeURIComponent(documentId)+'/ext/files');
  const file=files.elements.find(f=>String(f.key||'').endsWith('/print_form.pdf'));
  if(!file)throw new Error('ORDER_PRINT_FORM_NOT_FOUND');
  let url;
  try{url=new URL(String(file.link||''));}catch(_){throw new Error('ORDER_PDF_LINK_MISSING')}
  const expected='/api/v1/hr/documents/management/documents/'+documentId+'/files';
  if(url.origin!==origin||url.protocol!=='https:'||url.pathname!==expected||
     url.username||url.password||url.hash||url.searchParams.size!==1||
     url.searchParams.getAll('file_key').length!==1||
     url.searchParams.get('file_key')!==file.key)
    throw new Error('ORDER_PDF_LINK_UNEXPECTED');
  const r=await fetch(url,{headers:{Authorization:'User-Token '+KEDO_TOKEN_,Accept:'application/pdf'},
    redirect:'error',signal:AbortSignal.timeout(35000)});
  if(!r.ok)throw new Error('KEDO_PRINT_PDF_HTTP_'+r.status);
  if(Number(r.headers.get('content-length')||0)>8*1024*1024)
    throw new Error('ORDER_PDF_TOO_LARGE');
  const bytes=Buffer.from(await r.arrayBuffer());
  if(bytes.length>8*1024*1024 || bytes.subarray(0,5).toString('latin1')!=='%PDF-')
    throw new Error('ORDER_PDF_INVALID');
  return bytes;
}
async function kedoDriveUpload_(token,documentId,bytes){
  if(kedoGasBridgeEnabled_())return kedoGasUpload_(documentId,bytes);
  // Поиск по имени защищает от дубликатов при сбое между загрузкой и записью БД.
  const fileName='KEDO_prikaz_'+documentId+'.pdf';
  const q="name = '"+fileName+"' and '"+KEDO_DRIVE_FOLDER_.replace(/'/g,'')+"' in parents and trashed = false";
  const listing=await fetch('https://www.googleapis.com/drive/v3/files?'+new URLSearchParams({
    q,fields:'files(id,name,mimeType),nextPageToken',page_size:'100',spaces:'drive'}),{
      headers:{Authorization:'Bearer '+token},redirect:'error',signal:AbortSignal.timeout(25000)
    });
  if(!listing.ok)throw new Error('GOOGLE_DRIVE_LIST_HTTP_'+listing.status);
  const existing=await listing.json();
  const found=(existing.files||[]).find(x=>x.name===fileName&&x.mimeType==='application/pdf');
  if(found)return found.id;
  const boundary='kedo_drive_'+require('crypto').randomBytes(12).toString('hex');
  const metadata=JSON.stringify({name:fileName,mimeType:'application/pdf',parents:[KEDO_DRIVE_FOLDER_]});
  const body=Buffer.concat([
    Buffer.from('--'+boundary+'\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n'+metadata+'\r\n'),
    Buffer.from('--'+boundary+'\r\nContent-Type: application/pdf\r\n\r\n'),
    bytes,Buffer.from('\r\n--'+boundary+'--\r\n')
  ]);
  const uploaded=await fetch('https://www.googleapis.com/upload/drive/v3/files?uploadType=multipart&fields=id,name,webViewLink',{
    method:'POST',headers:{Authorization:'Bearer '+token,'Content-Type':'multipart/related; boundary='+boundary},
    body,redirect:'error',signal:AbortSignal.timeout(60000)
  });
  if(!uploaded.ok)throw new Error('GOOGLE_DRIVE_UPLOAD_HTTP_'+uploaded.status+
    ' (при 403/404 проверьте доступ OAuth к выбранной папке)');
  const json=await uploaded.json();
  if(!json.id)throw new Error('GOOGLE_DRIVE_FILE_ID_MISSING');
  return json.id;
}
async function kedoDriveSyncSignedOrders_(){
  if(!kedoDriveConfigured_()||kedoDriveBusy_)return;
  kedoDriveBusy_=true;
  try{
    await pool.query(`CREATE TABLE IF NOT EXISTS hr.kedo_drive_orders (
      application_id uuid PRIMARY KEY,
      document_id uuid NOT NULL UNIQUE,
      file_id text NOT NULL,
      file_url text NOT NULL,
      id_ft text NOT NULL,
      uploaded_at timestamptz NOT NULL DEFAULT now()
    )`);
    const targets=await pool.query(`SELECT l.application_id::text AS application_id,l.id_ft
      FROM hr.kedo_finance_links l
      JOIN hr.kedo_applications a ON a.application_id=l.application_id
      LEFT JOIN hr.kedo_drive_orders d ON d.application_id=l.application_id
      WHERE l.id_ft IS NOT NULL AND a.status='COMPLETED' AND d.application_id IS NULL
      ORDER BY a.sent_at DESC NULLS LAST LIMIT 100`);
    if(!targets.rows.length)return;
    const targetMap=new Map(targets.rows.map(x=>[x.application_id.toLowerCase(),x.id_ft]));
    let docs=[];
    for(let offset=0,page=0;page<20;offset+=100,page++){
      const d=await kedoDriveRequestJson_('/ext/documents?limit=100&offset='+offset);
      docs.push(...d.elements);
      if(d.elements.length<100||docs.length>=Number(d.total||Infinity))break;
    }
    const selected=new Map();
    for(const d of docs){
      const appId=String(d.application_id||'').toLowerCase();
      const documentId=String(d.id||'');
      if(!targetMap.has(appId)||!KEDO_DRIVE_UUID_RE_.test(documentId) ||
         String(d.status||'').toUpperCase()!=='COMPLETED')continue;
      if(!selected.has(appId))selected.set(appId,[]);
      selected.get(appId).push(d);
    }
    if(!selected.size){console.log('[KEDO DRIVE] Пока нет подписанных приказов для ФТ');return;}
    let googleToken;
    for(const [appId,matches] of selected){
      if(matches.length!==1){console.warn('[KEDO DRIVE] multiple completed orders',appId);continue;}
      const documentId=matches[0].id;
      try{
        if(!kedoGasBridgeEnabled_()&&!googleToken)googleToken=await kedoDriveGoogleToken_();
        const bytes=await kedoDriveGetPdf_(documentId);
        const fileId=await kedoDriveUpload_(googleToken,documentId,bytes);
        const fileUrl='https://drive.google.com/file/d/'+encodeURIComponent(fileId)+'/view';
        // Ссылку и подтверждение загрузки записываем одним коммитом.
        const c=await pool.connect();
        try{
          await c.query('BEGIN');
          await c.query(`INSERT INTO hr.kedo_drive_orders(application_id,document_id,file_id,file_url,id_ft)
            VALUES($1::uuid,$2::uuid,$3,$4,$5) ON CONFLICT(application_id) DO NOTHING`,
            [appId,documentId,fileId,fileUrl,targetMap.get(appId)]);
          await c.query(`UPDATE public.ft f SET invoice_pdf=$2
            WHERE f.id_ft=$1 AND f.source_type='KEDO'`,[targetMap.get(appId),fileUrl]);
          await c.query('COMMIT');
          console.log('[KEDO DRIVE] ORDER SAVED',appId,targetMap.get(appId),documentId);
        }catch(e){await c.query('ROLLBACK').catch(()=>{});throw e}finally{c.release()}
      }catch(e){console.error('[KEDO DRIVE] ERROR',appId,e.message)}
    }
  }finally{kedoDriveBusy_=false}
}

// =====================================================
// KEDO DOCUMENT ORDERS -> PDF приказа для существующей FT
// Отдельно от прежних hr.kedo_applications: новые документы связаны
// с FT через hr.kedo_order_finance_links(document_id).
// Только заполняем пустое invoice_pdf. FT/ZFT и реестры не создаём.
// =====================================================
let kedoOrderPdfBusy_ = false;
async function kedoOrderPdfSync_(){
  if(!KEDO_ORDER_FINANCE_ENABLED_ || kedoOrderPdfBusy_)return;
  if(!kedoDriveConfigured_()){
    console.warn('[KEDO ORDER PDF] NOT_CONFIGURED: verify KEDO credentials, GOOGLE_DRIVE_FOLDER_ID and KEDO_GAS_URL/KEDO_GAS_SECRET or Google OAuth');
    return;
  }
  kedoOrderPdfBusy_ = true;
  try{
    // Только документы, по которым финансовая обработка уже создала FT.
    // Ссылку пользователя никогда не перезаписываем.
    const targets=await pool.query(`
      SELECT l.document_id::text AS document_id, l.id_ft
      FROM hr.kedo_order_finance_links l
      JOIN public.ft f ON f.id_ft=l.id_ft
      WHERE f.source_type='KEDO_ORDER'
        AND (f.invoice_pdf IS NULL OR btrim(f.invoice_pdf)='')
      ORDER BY l.created_at ASC
      LIMIT 50`);
    if(!targets.rows.length)return;
    let googleToken=kedoGasBridgeEnabled_()?null:await kedoDriveGoogleToken_();
    for(const row of targets.rows){
      try{
        if(!KEDO_DRIVE_UUID_RE_.test(row.document_id)){
          console.warn('[KEDO ORDER PDF] INVALID_DOCUMENT_ID',row.document_id);
          continue;
        }
        const bytes=await kedoDriveGetPdf_(row.document_id);
        if(!kedoGasBridgeEnabled_()&&!googleToken)googleToken=await kedoDriveGoogleToken_();
        // Название файла зависит от ID КЭДО: повторная проверка не создаёт дубли в Drive.
        const fileId=await kedoDriveUpload_(googleToken,row.document_id,bytes);
        const fileUrl='https://drive.google.com/file/d/'+encodeURIComponent(fileId)+'/view';
        const updated=await pool.query(`
          UPDATE public.ft f SET invoice_pdf=$3
          WHERE f.id_ft=$1 AND f.source_type='KEDO_ORDER'
            AND (f.invoice_pdf IS NULL OR btrim(f.invoice_pdf)='')
            AND EXISTS (
              SELECT 1 FROM hr.kedo_order_finance_links l
              WHERE l.id_ft=f.id_ft AND l.document_id=$2::uuid
            )
          RETURNING f.id_ft`,[row.id_ft,row.document_id,fileUrl]);
        if(updated.rowCount)console.log('[KEDO ORDER PDF] ATTACHED',row.document_id,row.id_ft);
      }catch(e){
        // Не создаём пустой PDF и не подставляем нерабочую ссылку.
        console.error('[KEDO ORDER PDF] ERROR',row.document_id,row.id_ft,String(e.message||e));
      }
    }
  }catch(e){console.error('[KEDO ORDER PDF] SYNC_ERROR',String(e.message||e));}
  finally{kedoOrderPdfBusy_=false;}
}
// Финансовая синхронизация KEDO orders работает самостоятельно; старый
// таймер kedoSync_ отключён, поэтому PDF приказов тоже нужен свой таймер.
if(KEDO_ORDER_FINANCE_ENABLED_){
  setTimeout(()=>void kedoOrderPdfSync_(),45000).unref?.();
  setInterval(()=>void kedoOrderPdfSync_(),5*60000).unref?.();
}

// =====================================================
// КОНЕЦ KEDO
// =====================================================
// КОНЕЦ KEDO
// =====================================================


// =====================================================
// KEDO -> просмотр завершённых заявлений для страницы HR.
// Источник: hr.kedo_applications. Никаких изменений исходных данных.
// Защита: внутренний HR_API_KEY, как и в остальных HR API.
// =====================================================
app.get('/hr/kedo-applications/summary', hrApiGuard_, async(req,res)=>{
  try {
    const login=String(req.query.login||'').trim().toLowerCase();
    if(!/^[a-z0-9_.-]{2,90}$/.test(login))
      return res.status(400).json({success:false,error:'LOGIN_REQUIRED'});
    const user=await pool.query(`SELECT role_hr,role_ft FROM public.users
      WHERE lower(trim(login))=$1 AND is_active=true LIMIT 1`,[login]);
    if(!user.rowCount)return res.status(403).json({success:false,error:'HR_ACCESS_DENIED'});
    // Права конкретного пользователя должны проверяться на уровне сессии при уходе от GAS.
    const q=await pool.query(`SELECT a.application_id::text AS id, a.type_title, a.status,
      a.sent_at,a.start_date,a.end_date,a.employee_full_name,a.department_title,
      a.organization_title,a.application_values,a.raw_data,a.print_form_link,a.doodocs_hr_link,
      f.id_ft AS finance_id_ft, f.zvk_row_id AS finance_zvk_row_id,
      COALESCE(p.is_paid,'Нет') AS finance_paid, p.pay_time AS finance_pay_time
      FROM hr.kedo_applications a
      LEFT JOIN hr.kedo_finance_links f ON f.application_id=a.application_id
      LEFT JOIN public.zvk_pay p ON p.zvk_row_id=f.zvk_row_id
      WHERE a.status='COMPLETED'
      ORDER BY a.sent_at DESC NULLS LAST, a.application_id DESC LIMIT 2000`);
    const rows=q.rows.map(r=>({
      id:r.id,status:r.status,employee:r.employee_full_name,
      organization:r.organization_title,department:r.department_title,
      sent_at:r.sent_at,start_date:r.start_date,end_date:r.end_date,
      values:r.application_values||{},
      // Поля недоступны в отдельном столбце, но могут находиться в оригинальном ответе.
      application_link:r.doodocs_hr_link || r.raw_data?.link || null,
      has_print_form:Boolean(r.print_form_link),
      finance_id_ft:r.finance_id_ft||null,
      finance_paid:r.finance_paid==='Да'?'Да':'Нет',
      finance_pay_time:r.finance_pay_time||null
    }));
    res.set('Cache-Control','no-store');
    res.json({success:true,rows});
  }catch(e){console.error('[KEDO HR VIEW]',e.message);res.status(500).json({success:false,error:'KEDO_HR_VIEW_FAILED'});}
});

// =====================================================
// KEDO: скачать ОРИГИНАЛЬНУЮ печатную форму заявления PDF.
// Через GAS, с внутренним HR_API_KEY; KEDO_USER_TOKEN остаётся на Render.
// =====================================================

// KEDO: PDF печатной формы ПРИКАЗА (отдельно от PDF заявления).
// API /api/v1/hr/documents/management; доступ через GAS HR_API_KEY.
app.get('/hr/kedo-orders/print-pdf', hrApiGuard_, async (req, res) => {
  res.set('Cache-Control', 'no-store');
  try {
    const login=String(req.query.login||'').trim().toLowerCase();
    const applicationId=String(req.query.id||'').trim().toLowerCase();
    if(!/^[a-z0-9_.-]{2,90}$/.test(login)||
       !/^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/.test(applicationId))
      return res.status(400).json({success:false,error:'INVALID_LOGIN_OR_ID'});
    const user=await pool.query(`SELECT 1 FROM public.users
      WHERE lower(trim(login))=$1 AND is_active=true LIMIT 1`,[login]);
    if(!user.rowCount)return res.status(403).json({success:false,error:'HR_ACCESS_DENIED'});
    const aq=await pool.query(`SELECT employee_full_name,organization_title,application_values,start_date,end_date,status
      FROM hr.kedo_applications WHERE application_id=$1::uuid LIMIT 1`,[applicationId]);
    if(!aq.rowCount)return res.status(404).json({success:false,error:'APPLICATION_NOT_FOUND'});
    const appRow=aq.rows[0];
    if(appRow.status!=='COMPLETED')return res.status(409).json({success:false,error:'APPLICATION_NOT_COMPLETED'});
    if(!KEDO_ROOT_||!KEDO_TOKEN_)return res.status(503).json({success:false,error:'KEDO_NOT_CONFIGURED'});
    const origin=new URL(KEDO_ROOT_).origin;
    const root=origin+'/api/v1/hr/documents/management';
    const auth={'Authorization':'User-Token '+KEDO_TOKEN_};
    const fetchJson=async pathname => {
      const r=await fetch(root+pathname,{headers:{...auth,Accept:'application/json'},
        redirect:'error',signal:AbortSignal.timeout(25000)});
      if(!r.ok)throw new Error('KEDO_DOCUMENTS_HTTP_'+r.status);
      const j=await r.json();
      if(!j||!Array.isArray(j.elements))throw new Error('KEDO_DOCUMENTS_INVALID_RESPONSE');
      return j;
    };
    // KEDO: связь приказа с заявлением — только по application_id.
    // ФИО/даты не используются во избежание загрузки чужого документа.
    const fetchDetail=async documentId => {
      const r=await fetch(root+'/documents/'+encodeURIComponent(documentId),{
        headers:{...auth,Accept:'application/json'},redirect:'error',signal:AbortSignal.timeout(25000)});
      if(!r.ok)throw new Error('KEDO_DOCUMENT_DETAIL_HTTP_'+r.status);
      const j=await r.json();
      return j.data||j.document||j;
    };
    let docs=[];
    const limit=100,maxPages=20;
    for(let offset=0,page=0;page<maxPages;offset+=limit,page++){
      // Запрашиваем все статусы, потому что API может возвращать другие статусы,
      // а фильтр application_id ещё не развёрнут у поставщика.
      const resp=await fetchJson('/ext/documents?limit='+limit+'&offset='+offset);
      docs.push(...resp.elements);
      if(resp.elements.length<limit||docs.length>=Number(resp.total||Infinity))break;
    }
    let matches=docs.filter(d=>
      String(d.application_id||'').toLowerCase()===applicationId &&
      String(d.status||'').toUpperCase()==='COMPLETED');
    // Резерв: старые приказы могут содержать связь только в linked_documents
    // карточки, а не в списке документов.
    if(!matches.length){
      for(const doc of docs.filter(d=>String(d.status||'').toUpperCase()==='COMPLETED'&&!d.application_id)){
        const v=await fetchDetail(String(doc.id));
        const linked=v.linked_documents||v.data?.linked_documents||[];
        if(Array.isArray(linked)&&linked.some(l=>
          String(l.entity_type||'').toLowerCase()==='application' &&
          String(l.entity_id||'').toLowerCase()===applicationId))matches.push(doc);
      }
    }
    if(matches.length!==1){
      const pending=docs.some(d=>String(d.application_id||'').toLowerCase()===applicationId &&
        String(d.status||'').toUpperCase()!=='COMPLETED');
      return res.status(matches.length?409:404).json({success:false,
        error:matches.length?'MULTIPLE_SIGNED_ORDERS':pending?'ORDER_NOT_SIGNED':'SIGNED_ORDER_NOT_FOUND',
        message:matches.length?'К заявлению привязано несколько подписанных приказов':
          pending?'Приказ существует, но пока не подписан':'Подписанный приказ к заявлению не найден'});
    }
    const documentId=String(matches[0].id||'');
    if(!/^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i.test(documentId))
      return res.status(502).json({success:false,error:'INVALID_KEDO_DOCUMENT_ID'});
    const files=await fetchJson('/documents/'+encodeURIComponent(documentId)+'/ext/files');
    const file=files.elements.find(f=>String(f.key||'').endsWith('/print_form.pdf'));
    if(!file)return res.status(404).json({success:false,error:'ORDER_PRINT_FORM_NOT_FOUND'});
    const fileKey=String(file.key||'');
    const expectedPath='/api/v1/hr/documents/management/documents/'+documentId+'/files';
    const url=origin+expectedPath+'?file_key='+encodeURIComponent(fileKey);
    // Формируем URL сами: токен никогда не отправляется по произвольному link.
    const pdfRes=await fetch(url,{headers:{...auth,Accept:'application/pdf'},
      redirect:'error',signal:AbortSignal.timeout(35000)});
    if(!pdfRes.ok)return res.status(502).json({success:false,error:'ORDER_PDF_HTTP_'+pdfRes.status});
    const declared=Number(pdfRes.headers.get('content-length')||0);
    if(declared>8*1024*1024)return res.status(413).json({success:false,error:'ORDER_PDF_TOO_LARGE'});
    const bytes=Buffer.from(await pdfRes.arrayBuffer());
    if(bytes.length>8*1024*1024)return res.status(413).json({success:false,error:'ORDER_PDF_TOO_LARGE'});
    if(bytes.subarray(0,5).toString('latin1')!=='%PDF-')
      return res.status(502).json({success:false,error:'KEDO_ORDER_NOT_PDF'});
    res.json({success:true,filename:'Dudocs_prikaz_'+documentId+'.pdf',
      document_id:documentId,base64:bytes.toString('base64')});
  }catch(e){console.error('[KEDO ORDER PDF]',e.message);
    res.status(502).json({success:false,error:'KEDO_ORDER_PDF_ERROR',message:e.message});}
});

app.get('/hr/kedo-applications/print-pdf', hrApiGuard_, async(req,res)=>{
  res.set('Cache-Control','no-store');
  try {
    const login=String(req.query.login||'').trim().toLowerCase();
    const id=String(req.query.id||'').trim().toLowerCase();
    if(!/^[a-z0-9_.-]{2,90}$/.test(login) || !/^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/.test(id))
      return res.status(400).json({success:false,error:'INVALID_LOGIN_OR_ID'});
    const user=await pool.query(`SELECT 1 FROM public.users
      WHERE lower(trim(login))=$1 AND is_active=true LIMIT 1`,[login]);
    if(!user.rowCount)return res.status(403).json({success:false,error:'HR_ACCESS_DENIED'});
    const q=await pool.query(`SELECT application_id,status,print_form_key,print_form_link,files_metadata
      FROM hr.kedo_applications WHERE application_id=$1::uuid LIMIT 1`,[id]);
    if(!q.rowCount)return res.status(404).json({success:false,error:'APPLICATION_NOT_FOUND'});
    if(q.rows[0].status!=='COMPLETED')return res.status(409).json({success:false,error:'APPLICATION_NOT_COMPLETED'});
    if(!KEDO_ROOT_ || !KEDO_TOKEN_)return res.status(503).json({success:false,error:'KEDO_NOT_CONFIGURED'});

    const base='/api/v1/hr/applications/management/applications/'+id;
    const authHeaders={Authorization:'User-Token '+KEDO_TOKEN_};
    const origin=new URL(KEDO_ROOT_).origin;
    // Никогда не запрашиваем произвольные ссылки из БД / Dudocs с серверным токеном.
    function safeFileUrl(link){
      if(typeof link!=='string'||!link.trim()||link.length>4096)return null;
      try {
        const u=new URL(link);
        if(u.protocol!=='https:' || u.origin!==origin || u.username || u.password || u.hash)return null;
        if(u.pathname!==base+'/files')return null;
        const fileKey=u.searchParams.get('file_key');
        if(!fileKey || !fileKey.trim() || u.searchParams.getAll('file_key').length!==1)return null;
        if(!fileKey.toLowerCase().endsWith('.pdf') || fileKey.length>1024)return null;
        if(u.searchParams.size!==1)return null;
        return u.toString();
      } catch(_){return null}
    }
    function entry(f){
      if(!f||typeof f!=='object')return null;
      const key=typeof f.key==='string'?f.key.trim():'';
      const link=typeof f.link==='string'?f.link.trim():'';
      const filename=String(f.name||'');
      const kind=key.endsWith('/print_form.pdf')?'print':
        (key===id+'.pdf'?'original':(/КЭД|ddcard/i.test(filename+' '+key)?'card':'other'));
      let url=safeFileUrl(link);
      if(!url && key && key.length<=1024 && key.toLowerCase().endsWith('.pdf'))
        url=origin+base+'/files?file_key='+encodeURIComponent(key);
      if(!url)return null;
      const rank=kind==='print'?0:kind==='original'?1:kind==='other'?2:3;
      return {url,key,filename,kind,rank};
    }
    const db=q.rows[0];
    let files=[];
    try {
      const resp=await fetch(origin+base+'/ext/files',{
        headers:{...authHeaders,Accept:'application/json'},redirect:'error',signal:AbortSignal.timeout(25000)
      });
      if(resp.ok){
        const json=await resp.json();
        files=Array.isArray(json.elements)?json.elements:[];
      }else console.warn('[KEDO PDF] file list HTTP',resp.status,'application',id);
    }catch(e){console.warn('[KEDO PDF] file list unavailable',id,e.message)}
    const stored=Array.isArray(db.files_metadata)?db.files_metadata:[];
    const candidates=[...files,...stored,{key:db.print_form_key,link:db.print_form_link,name:'print_form.pdf'}]
      .map(entry).filter(Boolean).sort((a,b)=>a.rank-b.rank);
    const unique=candidates.filter((c,i,arr)=>arr.findIndex(x=>x.url===c.url)===i);
    console.log('[KEDO PDF LINK]',id,'listed',files.length,'stored',stored.length,
      'candidates',unique.map(c=>({kind:c.kind,hasKey:Boolean(c.key),hasLink:true})));
    if(!unique.length)return res.status(404).json({success:false,error:'APPLICATION_PDF_NOT_AVAILABLE',
      message:'Dudocs не вернул ссылку на PDF с допустимым адресом'});

    let lastError='';
    for(const chosen of unique){
      try {
        const response=await fetch(chosen.url,{
          headers:{...authHeaders,Accept:'application/pdf'},redirect:'error',signal:AbortSignal.timeout(30000)
        });
        if(!response.ok){
          lastError='HTTP '+response.status;
          console.warn('[KEDO PDF LINK] download HTTP',response.status,'application',id,'kind',chosen.kind);
          continue;
        }
        const declared=Number(response.headers.get('content-length')||0);
        if(declared>8*1024*1024)return res.status(413).json({success:false,error:'PDF_TOO_LARGE_FOR_GAS'});
        const bytes=Buffer.from(await response.arrayBuffer());
        if(bytes.length>8*1024*1024)return res.status(413).json({success:false,error:'PDF_TOO_LARGE_FOR_GAS'});
        if(bytes.subarray(0,5).toString('latin1')!=='%PDF-'){
          lastError='NOT_PDF';
          console.warn('[KEDO PDF LINK] non-PDF response',id,'kind',chosen.kind);
          continue;
        }
        console.log('[KEDO PDF LINK] downloaded',id,chosen.kind,bytes.length);
        return res.json({success:true,filename:'Dudocs_zayavlenie_'+id+'.pdf',
          file_kind:chosen.kind,base64:bytes.toString('base64')});
      }catch(e){
        lastError='FETCH_FAILED';
        console.warn('[KEDO PDF LINK] fetch failed',id,chosen.kind,e.message);
      }
    }
    return res.status(502).json({success:false,error:'KEDO_PDF_DOWNLOAD_FAILED',detail:lastError});
  }catch(e){
    console.error('[KEDO PDF]',e.message);
    return res.status(502).json({success:false,error:'KEDO_PDF_FAILED',message:e.message});
  }
});


// ============================================================
// TELEGRAM SERVICE NS: личные сообщения, Chat ID в PostgreSQL.
// Бот НЕ связывает пользователя с логином автоматически по /start.
// Не передавайте Telegram токен в Google Apps Script или браузер.
// ============================================================
const TELEGRAM_TOKEN_NS_ = String(process.env.TELEGRAM_BOT_TOKEN || '').trim();
const TELEGRAM_PUBLIC_URL_NS_ = String(process.env.TELEGRAM_WEBHOOK_BASE_URL || process.env.RENDER_EXTERNAL_URL || '').trim().replace(/\/+$/, '');
const TELEGRAM_SECRET_NS_ = TELEGRAM_TOKEN_NS_
  ? crypto.createHash('sha256').update('SNS-telegram-webhook-v1:' + TELEGRAM_TOKEN_NS_).digest('hex')
  : '';
const TELEGRAM_HOOK_PATH_NS_ = '/api/telegram/sns-updates';

async function telegramNsQuery_(method, body) {
  if (!TELEGRAM_TOKEN_NS_) throw new Error('TELEGRAM_BOT_TOKEN_NOT_CONFIGURED');
  const resp = await fetch('https://api.telegram.org/bot' + TELEGRAM_TOKEN_NS_ + '/' + method, {
    method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify(body), signal:AbortSignal.timeout(15000)
  });
  const data = await resp.json().catch(()=>null);
  if (!resp.ok || !data?.ok) throw new Error('TELEGRAM_' + method + '_FAILED_HTTP_' + resp.status + (data?.description ? ':' + String(data.description).slice(0,120) : ''));
  return data.result;
}
async function telegramNsSend_(chatId, message) {
  if(!/^\d{1,20}$/.test(String(chatId))) throw new Error('INVALID_TELEGRAM_CHAT_ID');
  return telegramNsQuery_('sendMessage',{chat_id:String(chatId),text:String(message).slice(0,3900),disable_web_page_preview:true});
}
async function telegramNsSendToLogin_(login, message) {
  const rows=await pool.query('SELECT chat_id::text AS chat_id FROM public.telegram_users WHERE login=$1', [String(login).trim().toLowerCase()]);
  if(!rows.rowCount) return {sent:false,reason:'TELEGRAM_CHAT_NOT_LINKED'};
  await telegramNsSend_(rows.rows[0].chat_id,message);
  return {sent:true};
}
// ============================================================
// HR: предупреждение, если свободный остаток пула командировок
// опустился НИЖЕ 300 000 ₸. Одно сообщение за период низкого
// остатка; повтор после восстановления до >=300 000 ₸.
// Каждый активный дочерний пул учитывается отдельно.
// ============================================================
const HR_TRIP_LOW_BALANCE_LIMIT_ = 300000;
let hrTripLowBalanceBusy_ = false;
async function hrTripLowBalanceCheck_() {
  if (hrTripLowBalanceBusy_ || !TELEGRAM_TOKEN_NS_) return;
  hrTripLowBalanceBusy_ = true;
  try {
    await pool.query(`CREATE TABLE IF NOT EXISTS hr.trip_pool_low_balance_alerts (
      funding_pool_id bigint PRIMARY KEY,
      is_low boolean NOT NULL DEFAULT false,
      last_sent_at timestamptz,
      last_checked_at timestamptz NOT NULL DEFAULT now(),
      last_free numeric(18,2),
      attempts integer NOT NULL DEFAULT 0,
      last_error text
    )`);
    const pools = await pool.query(`
      SELECT p.id,p.legal_entity,p.source_name,p.object_name,
        (p.amount - COALESCE((SELECT SUM(a.amount)
          FROM public.zvk_funding_pool_allocations a
          WHERE a.funding_pool_id = p.id),0)) AS free
      FROM public.draft_funding_pool p
      WHERE p.is_active = true AND p.parent_pool_id IS NOT NULL
        AND lower(btrim(p.object_name)) = lower('Командировка')
        AND lower(btrim(p.money_type)) = lower('Тек')
      ORDER BY p.id`);
    for (const p of pools.rows) {
      const free = Number(p.free);
      if (!Number.isFinite(free)) continue;
      const client = await pool.connect();
      try {
        await client.query('BEGIN');
        await client.query(`INSERT INTO hr.trip_pool_low_balance_alerts(funding_pool_id)
          VALUES($1) ON CONFLICT(funding_pool_id) DO NOTHING`,[p.id]);
        const old = await client.query(`SELECT is_low FROM hr.trip_pool_low_balance_alerts
          WHERE funding_pool_id=$1 FOR UPDATE`,[p.id]);
        if (free >= HR_TRIP_LOW_BALANCE_LIMIT_) {
          // Восстановление: новая тревога разрешена при следующем снижении.
          await client.query(`UPDATE hr.trip_pool_low_balance_alerts
            SET is_low=false,last_checked_at=now(),last_free=$2,last_error=NULL
            WHERE funding_pool_id=$1`,[p.id,free]);
        } else if (!old.rows[0]?.is_low) {
          const money=x=>Number(x).toLocaleString('ru-RU',{
            minimumFractionDigits:2,maximumFractionDigits:2})+' ₸';
          const msg='⚠️ Деньги на командировки заканчиваются\n'
            +'Организация: '+String(p.legal_entity||'—')+'\n'
            +'Источник: '+String(p.source_name||'—')+'\n'
            +'Пул: #'+p.id+' (Командировка / Тек)\n'
            +'Свободный остаток: '+money(free)+'\n'
            +'Порог предупреждения: '+money(HR_TRIP_LOW_BALANCE_LIMIT_)+'\n'
            +'Рекомендуется пополнить пул.';
          const result=await telegramNsSendToLogin_('h_r',msg);
          await client.query(`UPDATE hr.trip_pool_low_balance_alerts
            SET is_low=$2,last_sent_at=CASE WHEN $2 THEN now() ELSE last_sent_at END,
                last_checked_at=now(),last_free=$3,attempts=attempts+1,last_error=$4
            WHERE funding_pool_id=$1`,
            [p.id,!!result?.sent,free,result?.sent?null:(result?.reason||'NOT_SENT')]);
        } else {
          await client.query(`UPDATE hr.trip_pool_low_balance_alerts
            SET last_checked_at=now(),last_free=$2 WHERE funding_pool_id=$1`,[p.id,free]);
        }
        await client.query('COMMIT');
      } catch (e) {
        await client.query('ROLLBACK').catch(()=>{});
        console.error('[HR FIN] Low balance notification pool',p.id,e.message);
      } finally { client.release(); }
    }
  } catch (e) { console.error('[HR FIN] Low balance check:',e.message); }
  finally { hrTripLowBalanceBusy_ = false; }
}
setTimeout(()=>void hrTripLowBalanceCheck_(),12000);
setInterval(()=>void hrTripLowBalanceCheck_(),60000).unref?.();

// Вызов для будущей логики проверки денег: сумма дефицита рассчитывается
// из действительного остатка, а не из отправленного пользователем текста.
async function telegramNsTripShortfall_(employee,required,available){
  const need=Number(required),free=Number(available);
  if(!Number.isFinite(need)||!Number.isFinite(free)||need<=free) return {sent:false,reason:'NO_SHORTFALL'};
  const money=x=>x.toLocaleString('ru-RU',{minimumFractionDigits:2,maximumFractionDigits:2})+' ₸';
  const msg='⚠️ Недостаточно денег на командировку\n'
    +'Сотрудник: '+String(employee||'—').slice(0,160)+'\n'
    +'Объект: Командировка\nТип: Тек\n'
    +'Требуется: '+money(need)+'\nДоступно: '+money(free)+'\n'
    +'Не хватает: '+money(need-free);
  return telegramNsSendToLogin_('h_r',msg);
}

app.post(TELEGRAM_HOOK_PATH_NS_,async(req,res)=>{
  if(!TELEGRAM_SECRET_NS_ || req.get('X-Telegram-Bot-Api-Secret-Token')!==TELEGRAM_SECRET_NS_)
    return res.status(403).json({ok:false});
  // Сначала отвечаем Telegram, затем обрабатываем сообщение.
  res.json({ok:true});
  try {
    if(await receiptBotUpdate_(req.body))return;
    const message=req.body?.message;
    if(!message?.chat?.id || message.chat.type!=='private')return;
    const txt=String(message.text||'').trim();
    if(!/^\/(start|id)(?:@\w+)?(?:\s|$)/i.test(txt))return;
    await telegramNsSend_(message.chat.id,
      'Service NS Finance ✅\nВаш Chat ID: '+String(message.chat.id)+'\n'
      +'Передайте этот номер администратору Service NS для привязки к рабочему логину.\n'
      +'Никому не передавайте токен BotFather.');
  }catch(e){console.error('[TELEGRAM SNS] update failed:',e.message)}
});

// Тест отправки конкретному сотруднику. Защищено X-HR-API-KEY.
app.post('/hr/telegram/test',hrApiGuard_,async(req,res)=>{
  try{
    const login=String(req.body?.login||'h_r').trim().toLowerCase();
    if(login!=='h_r')return res.status(400).json({success:false,error:'ONLY_H_R_FOR_TEST'});
    const result=await telegramNsSendToLogin_(login,'✅ Service NS Finance: тестовое уведомление. Подключение Telegram работает.');
    res.status(result.sent?200:404).json({success:result.sent,...result});
  }catch(e){console.error('[TELEGRAM SNS] test failed:',e.message);res.status(502).json({success:false,error:'TELEGRAM_SEND_FAILED'});}
});

// ============================================================
// HR: надёжные Telegram-уведомления по событиям в PostgreSQL.
// Переход 'signed' означает только ВНУТРЕННЕЕ подтверждение, НЕ ЭЦП.
// Триггер не подписывает приказы и не меняет финансы.
// ============================================================
let hrTelegramDispatchBusy_ = false;
async function hrTelegramInit_(){
  await pool.query(`
    CREATE TABLE IF NOT EXISTS hr.trip_telegram_outbox (
      id bigserial PRIMARY KEY,
      trip_id bigint NOT NULL REFERENCES hr.trip_requests(id) ON DELETE CASCADE,
      event_kind text NOT NULL CHECK (event_kind IN ('created','director_signed')),
      recipient_login text NOT NULL,
      created_at timestamptz NOT NULL DEFAULT now(),
      sent_at timestamptz,
      attempts integer NOT NULL DEFAULT 0,
      last_error text,
      UNIQUE(trip_id,event_kind)
    )`);
  // После INSERT submitted ставим письмо директору в очередь.
  // После ФАКТИЧЕСКОГО изменения на signed директором — кадровику.
  await pool.query(`
    CREATE OR REPLACE FUNCTION hr.trip_telegram_enqueue_event()
    RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN
      IF TG_OP = 'INSERT' THEN
        IF NEW.status = 'submitted' THEN
          INSERT INTO hr.trip_telegram_outbox (trip_id,event_kind,recipient_login)
          VALUES (NEW.id,'created','k_ermek')
          ON CONFLICT (trip_id,event_kind) DO NOTHING;
        END IF;
      ELSIF TG_OP = 'UPDATE' THEN
        IF NEW.status = 'signed'
           AND OLD.status IS DISTINCT FROM NEW.status
           AND lower(btrim(COALESCE(NEW.director_login,''))) = 'k_ermek' THEN
          INSERT INTO hr.trip_telegram_outbox (trip_id,event_kind,recipient_login)
          VALUES (NEW.id,'director_signed','h_r')
          ON CONFLICT (trip_id,event_kind) DO NOTHING;
        END IF;
      END IF;
      RETURN NEW;
    END; $$`);
  await pool.query(`DROP TRIGGER IF EXISTS trip_telegram_events ON hr.trip_requests`);
  await pool.query(`CREATE TRIGGER trip_telegram_events
    AFTER INSERT OR UPDATE OF status,director_login ON hr.trip_requests
    FOR EACH ROW EXECUTE FUNCTION hr.trip_telegram_enqueue_event()`);
  console.log('[HR TG] Outbox ready');
}
function hrTelegramText_(r, kind){
  const ruMoney = value => Number(value||0).toLocaleString('ru-RU',{minimumFractionDigits:2,maximumFractionDigits:2}) + ' ₸';
  const fmt = value => { const s=value instanceof Date ? value.toISOString().slice(0,10) : String(value||'').slice(0,10);return /^\d{4}-\d{2}-\d{2}$/.test(s)?s.slice(8)+'.'+s.slice(5,7)+'.'+s.slice(0,4):s; };
  const num = String(r.request_no||r.id);
  const lines = kind==='created'
    ? ['📋 Новая заявка на командировку','На ваше подписание поступил приказ о командировке.']
    : ['✅ Приказ о командировке подписан','Ермек Ергазиевич подтвердил приказ в Service NS (без ЭЦП).'];
  lines.push('', 'Заявка: КМ-'+num,
    'Сотрудник: '+String(r.employee_name||'—'),
    'Организация: '+String(r.legal_entity||'—'),
    'Маршрут: '+String(r.travel_route||r.destination_city||'—'),
    'Период: '+fmt(r.date_from)+' — '+fmt(r.date_to),
    'Сумма: '+ruMoney(r.total_amount), '');
  lines.push(kind==='created'?'Статус: Ожидает подписи директора':'Кадровику: проверить номер и дату приказа, затем подтвердить оформление.');
  return lines.join('\n');
}
async function hrTelegramDispatch_(){
  if(hrTelegramDispatchBusy_ || !TELEGRAM_TOKEN_NS_) return;
  hrTelegramDispatchBusy_=true;
  try{
    const pending=await pool.query(`SELECT o.id,o.event_kind,o.recipient_login,
        r.id AS trip_id,r.request_no,r.employee_name,r.legal_entity,
        r.travel_route,r.destination_city,r.date_from,r.date_to,r.total_amount
      FROM hr.trip_telegram_outbox o JOIN hr.trip_requests r ON r.id=o.trip_id
      WHERE o.sent_at IS NULL AND o.attempts < 30
        AND (o.attempts=0 OR o.created_at < now()-interval '2 minutes')
      ORDER BY o.id LIMIT 20`);
    for(const r of pending.rows){
      // Advisory lock prevents two Render instances sending same message simultaneously.
      const client=await pool.connect();
      try{
        await client.query('BEGIN');
        const locked=await client.query(`SELECT id FROM hr.trip_telegram_outbox
          WHERE id=$1 AND sent_at IS NULL FOR UPDATE SKIP LOCKED`,[r.id]);
        if(!locked.rowCount){await client.query('ROLLBACK');continue;}
        const result=await telegramNsSendToLogin_(r.recipient_login,hrTelegramText_(r,r.event_kind));
        if(result.sent){
          await client.query(`UPDATE hr.trip_telegram_outbox SET sent_at=now(),attempts=attempts+1,last_error=NULL WHERE id=$1`,[r.id]);
          console.log('[HR TG] Sent',r.event_kind,'trip',r.trip_id,'to',r.recipient_login);
        }else{
          await client.query(`UPDATE hr.trip_telegram_outbox SET attempts=attempts+1,last_error=$2 WHERE id=$1`,[r.id,result.reason||'NOT_SENT']);
          console.warn('[HR TG] Not sent',r.event_kind,r.trip_id,result.reason);
        }
        await client.query('COMMIT');
      }catch(err){
        try{await client.query('ROLLBACK')}catch(_){}
        await pool.query(`UPDATE hr.trip_telegram_outbox SET attempts=attempts+1,last_error=$2 WHERE id=$1`,[r.id,String(err.message||err).slice(0,250)]).catch(()=>{});
        console.error('[HR TG] Send failed:',String(err.message||err).slice(0,200));
      }finally{client.release()}
    }
  }catch(e){console.error('[HR TG] Dispatcher:',e.message)}
  finally{hrTelegramDispatchBusy_=false}
}
setTimeout(()=>{void hrTelegramInit_().then(()=>hrTelegramDispatch_()).catch(e=>console.error('[HR TG] Init:',e.message))},5000);
setInterval(()=>{void hrTelegramDispatch_()},60000).unref?.();

async function telegramNsInit_(){
  try{
    await pool.query(`CREATE TABLE IF NOT EXISTS public.telegram_users (
      login text PRIMARY KEY,
      chat_id bigint NOT NULL UNIQUE,
      created_at timestamptz NOT NULL DEFAULT now()
    )`);
    if(!TELEGRAM_TOKEN_NS_){console.log('[TELEGRAM SNS] Bot token not configured');return;}
    if(!TELEGRAM_PUBLIC_URL_NS_ || !/^https:\/\//i.test(TELEGRAM_PUBLIC_URL_NS_)){
      console.warn('[TELEGRAM SNS] Set TELEGRAM_WEBHOOK_BASE_URL to https://service-ns-api.onrender.com');return;
    }
    const url=new URL(TELEGRAM_PUBLIC_URL_NS_);
    if(url.username||url.password||url.search||url.hash)throw new Error('INVALID_TELEGRAM_WEBHOOK_BASE_URL');
    await telegramNsQuery_('setWebhook',{
      url:url.origin+TELEGRAM_HOOK_PATH_NS_,
      secret_token:TELEGRAM_SECRET_NS_,
      allowed_updates:['message','callback_query'],drop_pending_updates:false
    });
    console.log('[TELEGRAM SNS] Webhook ready:',url.origin+TELEGRAM_HOOK_PATH_NS_);
  }catch(e){console.error('[TELEGRAM SNS] Init failed:',e.message)}
}
// Не удалять таблицы при запуске: старый код HR и финансов может на них ссылаться.
setTimeout(()=>{void telegramNsInit_()},3000);

// Приемка ТМЦ: таблицы создаются вручную в PostgreSQL.
function receiptError(message, status=400) { const e=new Error(message); e.status=status; throw e; }
function receiptQty(v, positive=false) { const s=String(v??'').trim().replace(',','.'); if(!/^\d{1,12}(\.\d{1,6})?$/.test(s) || (positive && Number(s)<=0)) receiptError('Некорректное количество'); return s; }
function receiptRoute(fn, write=false) { return async (req,res)=> { let db; try { db=await pool.connect(); const u=await getAuthenticatedFtUser(req,db); if(!u) receiptError('Войдите заново в приложение',401); const login=u.login.trim().toLowerCase(); if(write){await db.query('BEGIN'); await db.query('SELECT pg_advisory_xact_lock(872601)');} const data=await fn(req,db,login); if(write) await db.query('COMMIT');
 const event=data.receiptNotification; delete data.receiptNotification;
 if(event){db.release();db=null;data.telegram=await receiptNotify_(event);}
 res.json({success:true,...data}); } catch(e){if(db&&write) await db.query('ROLLBACK').catch(()=>{}); console.error('RECEIPT',e.message); res.status(e.status||500).json({success:false,error:e.status?e.message:'Ошибка базы приемки ТМЦ'});} finally{if(db)db.release();} }; }
// Telegram отправляется только после COMMIT; сбой Telegram не отменяет акт.
async function receiptNotify_(event){
 try {
  const q=await pool.query(`SELECT a.idakt,a.created_by,a.recipient_login,a.status,a.accepted_at,
   coalesce(nullif(trim(concat_ws(' ',u.last_name,u.first_name,u.middle_name)),''),a.recipient_login) AS recipient_name,
   i.idzlzk,i.idplxk,i.object_name,i.material_name,i.unit,i.issued_qty,i.received_qty,i.difference
   FROM lzk.receipt_acts a JOIN lzk.receipt_act_items i USING(idakt)
   LEFT JOIN public.users u ON lower(trim(u.login))=a.recipient_login
   WHERE a.idakt=$1 ORDER BY i.id`,[event.idakt]);
  if(!q.rowCount)throw Error('ACT_NOT_FOUND');
  const a=q.rows[0], create=event.kind==='created';
  const fmt=v=>v==null?'—':String(v).replace(/(\.\d*?[1-9])0+$|\.0+$/,'$1').replace('.',',');
  const header=[create?'📦 Новый акт приема ТМЦ':a.status==='accepted_difference'?'⚠️ Акт принят с расхождениями':'✅ Акт приема ТМЦ принят',
   'IDAKT: '+a.idakt,'Отправитель: '+a.created_by,'Получатель: '+a.recipient_name,
   ...(create?[]:['Дата приемки: '+new Date(a.accepted_at).toLocaleString('ru-RU',{timeZone:'Asia/Almaty'})])].join('\n');
  const lines=q.rows.map(r=>{
   const label=[r.idzlzk+(r.idplxk?' / '+r.idplxk:''),r.object_name,r.material_name].filter(Boolean).join(' · ').slice(0,350);
   const unit=r.unit?' '+String(r.unit).slice(0,40):'';
   return create?label+'\nВыставлено: '+fmt(r.issued_qty)+unit:label+'\nВыставлено: '+fmt(r.issued_qty)+unit+'; принято: '+fmt(r.received_qty)+unit+(Number(r.difference)!==0?'\n⚠️ '+(Number(r.difference)>0?'Недостача: ':'Излишек: ')+fmt(String(r.difference).replace(/^-/ ,''))+unit+' (разница: '+fmt(r.difference)+')':'');
  });
  const footer=create?'\n\nНачните приемку в боте или на странице «Приемка ТМЦ».':'';
  const login=create?a.recipient_login:a.created_by;
  let message=header, sent=0;
  for(const line of lines){if(message.length+line.length+footer.length+2>3600){const result=await telegramNsSendToLogin_(login,message);if(!result.sent)return {...result,parts_sent:sent};sent++;message=header;}message+='\n\n'+line;}
  const result=create?await receiptBotSendStart_(login,message+footer,event.idakt):await telegramNsSendToLogin_(login,message+footer);
  return {...result,parts_sent:sent+(result.sent?1:0)};
 }catch(e){console.error('[RECEIPT TELEGRAM]',event.idakt,e.message);return {sent:false,reason:'TELEGRAM_SEND_FAILED'};}
}
app.get('/lzk/receipt/recipients',receiptRoute(async(req,db,login)=>{if(login!=='r_gulnur')receiptError('Нет доступа',403); return {rows:(await db.query(`SELECT login, concat_ws(' ',last_name,first_name,middle_name) AS name FROM public.users WHERE is_active=true AND trim(coalesce(login,''))<>'' ORDER BY name,login`)).rows};}));
app.post('/lzk/receipt/create',receiptRoute(async(req,db,login)=>{
 if(login!=='r_gulnur')receiptError('Нет доступа',403);
 const recipient=String(req.body?.recipient||'').trim().toLowerCase(), items=req.body?.items;
 if(!Array.isArray(items)||!items.length||items.length>500)receiptError('Выберите материалы');
 if(!(await db.query('SELECT 1 FROM public.users WHERE lower(trim(login))=$1 AND is_active=true',[recipient])).rowCount)receiptError('Получатель не найден');
 const act=(await db.query('INSERT INTO lzk.receipt_acts(created_by,recipient_login) VALUES($1,$2) RETURNING idakt',[login,recipient])).rows[0];
 const seen=new Set();
 for(const i of items){const z=String(i.idzlzk||'').trim(), p=String(i.idplxk||'').trim(), qty=receiptQty(i.issued_qty,true), key=JSON.stringify([z,p]); if(seen.has(key))receiptError('Повтор строки'); seen.add(key);
 const r=(await db.query(`SELECT r.object_name,r.unit,CASE WHEN $2='' THEN r.material_name ELSE s.component END AS material_name,CASE WHEN $2='' THEN r.fact_qty ELSE s.ordered_qty END AS request_qty FROM lzk.requests r LEFT JOIN lzk.supply s ON s.idzlzk=r.idzlzk AND coalesce(trim(s.idplxk),'')=$2 WHERE r.idzlzk=$1 AND lower(trim(coalesce(r.pto_status,''))) IN ('согласован','согласовано') AND ($2='' OR s.idzlzk IS NOT NULL) AND ($2<>'' OR NOT EXISTS(SELECT 1 FROM lzk.supply x WHERE x.idzlzk=r.idzlzk AND coalesce(trim(x.idplxk),'')<>''))`,[z,p])).rows[0];
 if(!r||Number(r.request_qty)<=0)receiptError('Заявка недоступна: '+z);
 const prev=(await db.query(`SELECT coalesce((SELECT received_qty FROM lzk.supply WHERE idzlzk=$1 AND idplxk=$2),0) AS qty`,[z,p])).rows[0].qty;
 const check=(await db.query(`SELECT $1::numeric <= $2::numeric-$3::numeric-coalesce(sum(i.issued_qty),0) AS ok FROM lzk.receipt_act_items i JOIN lzk.receipt_acts a USING(idakt) WHERE i.idzlzk=$4 AND i.idplxk=$5 AND a.status='pending'`,[qty,r.request_qty,prev,z,p])).rows[0]; if(!check.ok)receiptError('Количество превышает свободный остаток: '+z);
 await db.query(`INSERT INTO lzk.receipt_act_items(idakt,idzlzk,idplxk,object_name,material_name,unit,request_qty,previous_qty,issued_qty) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)`,[act.idakt,z,p,r.object_name,r.material_name,r.unit,r.request_qty,prev,qty]); }
 return {...act,receiptNotification:{kind:"created",idakt:act.idakt}};
},true));
app.get('/lzk/receipt/list',receiptRoute(async(req,db,login)=>{return {login,rows:(await db.query(`SELECT a.*,i.id,i.idzlzk,i.idplxk,i.object_name,i.material_name,i.unit,i.request_qty,i.previous_qty,i.issued_qty,i.received_qty,i.difference,coalesce(s.received_qty,0) AS cumulative_qty,i.request_qty-coalesce(s.received_qty,0) AS remaining_qty FROM lzk.receipt_acts a JOIN lzk.receipt_act_items i USING(idakt) LEFT JOIN lzk.supply s ON s.idzlzk=i.idzlzk AND s.idplxk=i.idplxk WHERE $1='r_gulnur' OR a.recipient_login=$1 ORDER BY a.created_at DESC,i.id`,[login])).rows};}));
// История подтвержденных приемок в Панели снабженца.
app.get('/lzk/receipt/history',receiptRoute(async(req,db,login)=>{
 const z=String(req.query.idzlzk||'').trim(), p=String(req.query.idplxk||'').trim();
 if(!z||z.length>100||p.length>100)receiptError('Некорректная строка');
 const user=(await db.query(`SELECT lower(trim(coalesce(role_lzk,''))) AS role FROM public.users WHERE lower(trim(login))=$1 AND is_active=true`,[login])).rows[0];
 const role=user?.role||'';
 const allowed=['admin','админ','администратор','editor','редактор','operator','оператор','supervisor','супервайзер','supplier','снабженец','pto','пто','initiator','инициатор'];
 if(login!=='r_gulnur'&&!allowed.includes(role))receiptError('Нет доступа',403);
 const q=await db.query(`WITH base AS (
 SELECT r.idzlzk, CASE WHEN $2='' THEN r.fact_qty ELSE s.ordered_qty END AS request_qty,
 coalesce(s.received_qty,0) AS total_qty
 FROM lzk.requests r LEFT JOIN lzk.supply s ON s.idzlzk=r.idzlzk AND coalesce(trim(s.idplxk),'')=$2
 WHERE r.idzlzk=$1 AND lower(trim(coalesce(r.pto_status,''))) IN ('согласован','согласовано')
 AND ($2='' OR s.idzlzk IS NOT NULL)
 AND ($3=false OR lower(trim(coalesce(r.initiator,'')))=$4)
 ), history AS (
 SELECT a.idakt,a.accepted_at,a.accepted_by,a.recipient_login,i.issued_qty,i.received_qty,i.difference,
 coalesce(nullif(trim(concat_ws(' ',u.last_name,u.first_name,u.middle_name)),''),a.recipient_login) AS recipient_name
 FROM lzk.receipt_act_items i JOIN lzk.receipt_acts a USING(idakt)
 LEFT JOIN public.users u ON lower(trim(u.login))=lower(trim(a.recipient_login))
 WHERE i.idzlzk=$1 AND i.idplxk=$2 AND a.status IN ('accepted','accepted_difference') AND i.received_qty IS NOT NULL
 ) SELECT base.*, base.request_qty-base.total_qty AS remaining_qty,
 coalesce((SELECT sum(received_qty) FROM history),0) AS acts_qty,
 base.total_qty-coalesce((SELECT sum(received_qty) FROM history),0) AS legacy_qty,
 coalesce((SELECT json_agg(history ORDER BY accepted_at,idakt) FROM history),'[]'::json) AS rows FROM base`,[z,p,login!=='r_gulnur'&&['initiator','инициатор'].includes(role),login]);
 if(!q.rowCount)receiptError('Строка недоступна',404);
 return q.rows[0];
}));
async function receiptAcceptShared_(req,db,login){const id=String(req.body?.idakt||''),items=req.body?.items; const a=(await db.query('SELECT * FROM lzk.receipt_acts WHERE idakt=$1 FOR UPDATE',[id])).rows[0]; if(!a||a.recipient_login!==login)receiptError('Нет доступа',403); if(a.status!=='pending')receiptError('Акт уже принят',409); const rows=(await db.query('SELECT * FROM lzk.receipt_act_items WHERE idakt=$1 ORDER BY id',[id])).rows; if(!Array.isArray(items)||items.length!==rows.length||new Set(items.map(i=>String(i.id))).size!==rows.length)receiptError('Заполните все строки'); let diff=false;
 for(const r of rows){const i=items.find(x=>String(x.id)===String(r.id)); if(!i)receiptError('Неверная строка');const qty=receiptQty(i.received_qty); if(Number(qty)>Number(r.issued_qty))receiptError("Получено больше выставленного"); if(Number(qty)!==Number(r.issued_qty))diff=true;
 await db.query(`INSERT INTO lzk.supply(idzlzk,idplxk,received_qty,created_at,updated_at) VALUES($1,$2,$3,now(),now()) ON CONFLICT(idzlzk,idplxk) DO UPDATE SET received_qty=coalesce(lzk.supply.received_qty,0)+EXCLUDED.received_qty,updated_at=now()`,[r.idzlzk,r.idplxk,qty]);
 await db.query('UPDATE lzk.receipt_act_items SET received_qty=$1 WHERE id=$2',[qty,r.id]); }
 await db.query('UPDATE lzk.receipt_acts SET status=$1,accepted_by=$2,accepted_at=now() WHERE idakt=$3',[diff?'accepted_difference':'accepted',login,id]); return {idakt:id,receiptNotification:{kind:"accepted",idakt:id}};}
app.post('/lzk/receipt/accept',receiptRoute(receiptAcceptShared_,true));


// Telegram receipt workflow. Existing HR notifications and /start,/id are unchanged.
const receiptBotSessions_=new Map();
const receiptBotLocks_=new Set();
const receiptBotTtl_=30*60*1000;
async function receiptBotSend_(chat,text,buttons){
 return telegramNsQuery_('sendMessage',{chat_id:String(chat),text:String(text).slice(0,3900),...(buttons?{reply_markup:{inline_keyboard:buttons}}:{})});
}
async function receiptBotSendStart_(login,message,id){
 const q=await pool.query('SELECT chat_id::text AS chat_id FROM public.telegram_users WHERE login=$1',[login]);
 if(!q.rowCount)return {sent:false,reason:'TELEGRAM_CHAT_NOT_LINKED'};
 await receiptBotSend_(q.rows[0].chat_id,message,[[{text:'Заполнить приемку',callback_data:'rc:start:'+id}]]);return {sent:true};
}
async function receiptBotLogin_(chat){
 const q=await pool.query(`SELECT lower(trim(t.login)) AS login FROM public.telegram_users t JOIN public.users u ON lower(trim(u.login))=lower(trim(t.login)) WHERE t.chat_id=$1 AND u.is_active=true`,[chat]);return q.rows[0]?.login;
}
function receiptBotButton_(text,action){return {text,callback_data:'rc:'+action};}
async function receiptBotList_(chat,login){
 const q=await pool.query(`SELECT a.idakt,count(*)::int AS n FROM lzk.receipt_acts a JOIN lzk.receipt_act_items i USING(idakt) WHERE a.recipient_login=$1 AND a.status='pending' GROUP BY a.idakt,a.created_at ORDER BY a.created_at DESC LIMIT 50`,[login]);
 await receiptBotSend_(chat,q.rowCount?'Выберите акт приема ТМЦ (последние 50):':'Нет актов, ожидающих приемки.',q.rows.map(r=>[receiptBotButton_(r.idakt+' · строк: '+r.n,'start:'+r.idakt)]));
}
function receiptBotFormatQty_(v){return Number(v).toLocaleString('ru-RU',{maximumFractionDigits:6,useGrouping:false});}
async function receiptBotEditMenu_(chat,state){
 state.expires=Date.now()+receiptBotTtl_;
 state.nonce=crypto.randomBytes(8).toString('hex');
 const start=state.editPage||0, end=Math.min(start+20,state.rows.length);
 const buttons=state.rows.slice(start,end).map((r,i)=>[receiptBotButton_(r.idzlzk+(r.idplxk?' / '+r.idplxk:'')+' — '+receiptBotFormatQty_(state.values[start+i]),'pick:'+state.nonce+':'+(start+i))]);
 const nav=[];if(start>0)nav.push(receiptBotButton_('← Назад','page:'+state.nonce+':'+(start-20)));if(end<state.rows.length)nav.push(receiptBotButton_('Далее →','page:'+state.nonce+':'+end));if(nav.length)buttons.push(nav);
 buttons.push([receiptBotButton_('К подтверждению','review:'+state.nonce)]);
 await receiptBotSend_(chat,'Акт '+state.id+' — выберите позицию для изменения количества:',buttons);
}
async function receiptBotPrompt_(chat,state){
 state.expires=Date.now()+receiptBotTtl_;
 const r=state.rows[state.index];
 if(!r){const lines=state.rows.map((x,i)=>x.idzlzk+(x.idplxk?' / '+x.idplxk:'')+': '+receiptBotFormatQty_(state.values[i])+' из '+receiptBotFormatQty_(x.issued_qty));
 let part='Акт '+state.id+' — проверьте количество:';for(const line of lines){if(part.length+line.length>3500){await receiptBotSend_(chat,part);part='Продолжение '+state.id;}part+='\n'+line;}
 await receiptBotSend_(chat,part+'\nПодтвердить приемку?',[[receiptBotButton_('✓ Принять акт','confirm:'+state.nonce)],[receiptBotButton_('Изменить количество','edit:'+state.nonce),receiptBotButton_('Отмена','cancel:'+state.nonce)]]);return;}
 await receiptBotSend_(chat,`Акт ${state.id}\nМатериал ${state.index+1} из ${state.rows.length}\n${r.idzlzk}${r.idplxk?' / '+r.idplxk:''}\n${String(r.material_name||'').slice(0,500)}\nВыставлено: ${receiptBotFormatQty_(r.issued_qty)} ${r.unit||''}\n${state.editing?'Ранее введено: '+receiptBotFormatQty_(state.values[state.index])+'\nВведите новое количество в поле «Сообщение» и отправьте.':'Введите фактическое количество в поле «Сообщение» и отправьте.'}`,[[receiptBotButton_('Получено полностью','full:'+state.nonce+':'+state.index)],[receiptBotButton_('Не получено — 0','zero:'+state.nonce+':'+state.index)],[receiptBotButton_('Отмена','cancel:'+state.nonce)]]);
}
async function receiptBotConfirm_(chat,login,state){
 let db=await pool.connect(), data;
 try{await db.query('BEGIN');await db.query('SELECT pg_advisory_xact_lock(872601)');
 const current=await db.query(`SELECT 1 FROM public.telegram_users t JOIN public.users u ON lower(trim(u.login))=lower(trim(t.login)) WHERE t.chat_id=$1 AND lower(trim(t.login))=$2 AND u.is_active=true`,[chat,login]);if(!current.rowCount)receiptError('Нет доступа',403);
 data=await receiptAcceptShared_({body:{idakt:state.id,items:state.rows.map((r,i)=>({id:r.id,received_qty:state.values[i]}))}},db,login);await db.query('COMMIT');
 }catch(e){await db.query('ROLLBACK').catch(()=>{});throw e;}finally{db.release();}
 receiptBotSessions_.delete(chat);const notify=await receiptNotify_(data.receiptNotification);
 await receiptBotSend_(chat,'✅ Акт '+state.id+' принят. '+(notify.sent?'Гулнур уведомлена.':'Не удалось доставить уведомление Гулнур.'));
}
async function receiptBotUpdate_(update){
 const cb=update?.callback_query,m=cb?.message||update?.message;
 if(m?.chat?.type!=='private')return false;
 const chat=String(m.chat.id),txt=String(update?.message?.text||'').trim(),action=String(cb?.data||'');
 let st=receiptBotSessions_.get(chat);if(st&&st.expires<Date.now()){receiptBotSessions_.delete(chat);st=null;}
 if(!action.startsWith('rc:')&&!/^\/receipt(?:@\w+)?(?:\s|$)/i.test(txt)&&!(st&&txt&&!txt.startsWith('/')))return false;
 if(String((cb?.from||update?.message?.from)?.id)!==chat)return true;
 if(cb)await telegramNsQuery_('answerCallbackQuery',{callback_query_id:cb.id}).catch(()=>{});
 if(receiptBotLocks_.has(chat)){await receiptBotSend_(chat,'Предыдущая операция еще выполняется.');return true;}
 receiptBotLocks_.add(chat);
 try{
 const login=await receiptBotLogin_(chat);if(!login){await receiptBotSend_(chat,'Ваш Telegram не привязан к действующему рабочему логину.');return true;}
 if(/^\/receipt(?:@\w+)?(?:\s|$)/i.test(txt)){receiptBotSessions_.delete(chat);await receiptBotList_(chat,login);return true;}
 if(action.startsWith('rc:start:')){
 const id=action.split(':')[2];if(!/^AKT\d+$/.test(id))return true;
 const q=await pool.query(`SELECT i.* FROM lzk.receipt_act_items i JOIN lzk.receipt_acts a USING(idakt) WHERE a.idakt=$1 AND a.recipient_login=$2 AND a.status='pending' ORDER BY i.id`,[id,login]);
 if(!q.rowCount){await receiptBotSend_(chat,'Акт уже принят или недоступен.');return true;}
 st={id,login,rows:q.rows,index:0,values:[],nonce:crypto.randomBytes(8).toString('hex')};receiptBotSessions_.set(chat,st);await receiptBotPrompt_(chat,st);return true;}
 if(!st||st.login!==login){await receiptBotSend_(chat,'Сессия завершена. Нажмите «Заполнить приемку» в исходном уведомлении.');return true;}
 const parts=action.split(':');if(cb&&parts[2]!==st.nonce){await receiptBotSend_(chat,'Эта кнопка устарела. Используйте последнее сообщение.');return true;}
 if(parts[1]==='cancel'){receiptBotSessions_.delete(chat);await receiptBotSend_(chat,'Ввод отменен. Акт не изменен.');return true;}
 if(parts[1]==='edit'&&st.index===st.rows.length){st.editPage=0;await receiptBotEditMenu_(chat,st);return true;}
 if(parts[1]==='page'&&st.index===st.rows.length){const n=Number(parts[3]);if(Number.isInteger(n)&&n>=0&&n<st.rows.length&&n%20===0){st.editPage=n;await receiptBotEditMenu_(chat,st);}return true;}
 if(parts[1]==='pick'&&st.index===st.rows.length){const n=Number(parts[3]);if(Number.isInteger(n)&&n>=0&&n<st.rows.length){st.index=n;st.editing=true;st.nonce=crypto.randomBytes(8).toString('hex');await receiptBotPrompt_(chat,st);}return true;}
 if(parts[1]==='review'&&st.index===st.rows.length){st.nonce=crypto.randomBytes(8).toString('hex');await receiptBotPrompt_(chat,st);return true;}
 if(parts[1]==='confirm'&&st.index===st.rows.length){await receiptBotConfirm_(chat,login,st);return true;}
 const r=st.rows[st.index];if(!r){await receiptBotSend_(chat,'Используйте кнопку подтверждения или изменения.');return true;}
 if(cb&&(!['full','zero'].includes(parts[1])||Number(parts[3])!==st.index))return true;
 const qty=receiptQty(cb?(parts[1]==='full'?r.issued_qty:'0'):txt);if(Number(qty)>Number(r.issued_qty))receiptError('Количество больше выставленного. Введите другое значение.');
 st.values[st.index]=qty;if(st.editing){st.editing=false;st.index=st.rows.length;st.nonce=crypto.randomBytes(8).toString('hex');}else{st.index++;}await receiptBotPrompt_(chat,st);
 }catch(e){console.error('[RECEIPT BOT]',e.message);await receiptBotSend_(chat,e.status?e.message:'Ошибка приемки. Проверьте статус на сайте или через /receipt.').catch(()=>{});}
 finally{receiptBotLocks_.delete(chat);}return true;
}
setInterval(()=>{for(const [chat,s] of receiptBotSessions_)if(s.expires<Date.now()&&!receiptBotLocks_.has(chat))receiptBotSessions_.delete(chat);},60000).unref();

// Contracts: first stage, authenticated submission and inbox.
async function contractsActor(req, db=pool) {
  const a=await getAuthenticatedFtUser(req,db);
  if(!a) return null;
  const r=await db.query(`SELECT login,role_contracts,concat_ws(' ',last_name,first_name,middle_name) AS full_name FROM public.users WHERE login=$1 AND is_active=true`,[a.login]);
  return r.rows[0] || null;
}
const contractsSubmitRoles=['init','rp','snab','pto','mech','admin'];
const contractsReadAll=['law','admin'];
function contractsRecord(row) {
  return {...row.extra_data,id:row.request_no,init:row.initiator_name,st:({submitted:'ok',in_progress:'work',returned:'ret',rejected:'rej'})[row.status]||'ok',lawyerLogin:row.lawyer_login||'',conId:'',steps:[]};
}
app.get('/contracts/approvers',async(req,res)=>{
 try{const a=await contractsActor(req);if(!a)return res.status(401).json({success:false,message:'Войдите в систему'});
 if(!contractsReadAll.includes(a.role_contracts))return res.status(403).json({success:false,message:'Нет доступа'});
 const rows=await contractsApprovalUsers(pool,a.login);res.set('Cache-Control','no-store').json({success:true,rows:rows.map(({login,name})=>({login,name}))});
 }catch(e){console.error('CONTRACTS APPROVERS',e);res.status(500).json({success:false,message:'Ошибка загрузки сотрудников'});}
});
async function contractsApprovalUsers(db,exclude=''){
 return (await db.query(`SELECT lower(trim(login)) AS login,role_contracts AS role,trim(concat_ws(' ',nullif(trim(last_name),''),nullif(trim(first_name),''),nullif(trim(middle_name),''))) AS name FROM public.users WHERE is_active=true AND nullif(trim(login),'') IS NOT NULL AND lower(trim(login))<>lower(trim($1)) AND role_contracts=ANY($2::text[]) AND nullif(trim(last_name),'') IS NOT NULL ORDER BY last_name,first_name,middle_name,login`,[exclude,['init','law','snab','pto','mech','acc','rp','dirb','dir','fin','admin','obs']])).rows;
}
async function contractsValidateApprovers(db,list,actor){
 if(!Array.isArray(list)||!list.length||list.length>50)throw Object.assign(new Error('Выберите от 1 до 50 согласующих'),{status:400});
 const users=await contractsApprovalUsers(db,actor),seen=new Set();return list.map(x=>{const login=String(x?.login||'').trim().toLowerCase(),u=users.find(y=>y.login===login);if(!u||seen.has(login))throw Object.assign(new Error('Недоступный или повторный согласующий: '+login),{status:400});seen.add(login);return {login:u.login,name:u.name};});
}
app.get('/contracts/requests',async(req,res)=>{
  try {
    const a=await contractsActor(req); if(!a) return res.status(401).json({success:false,message:'Войдите в систему'});
    const role=a.role_contracts;
    if(!contractsReadAll.includes(role)&&!contractsSubmitRoles.includes(role)&&!['acc','dirb','dir','fin','obs'].includes(role)) return res.status(403).json({success:false,message:'Нет доступа к заявкам'});
    const r=await pool.query(`SELECT * FROM contracts.requests WHERE status IN ('submitted','in_progress','returned','rejected') AND ($1::boolean OR initiator_login=$2) ORDER BY id DESC`,[contractsReadAll.includes(role),a.login]);
    const drafts=(await pool.query(`SELECT d.*,r.request_no,r.lawyer_login,(SELECT jsonb_agg(jsonb_build_object('step_no',ap.step_no,'decided_at',ap.decided_at,'started_at',ap.started_at)) FROM contracts.draft_approvals ap WHERE ap.draft_id=d.id AND ap.revision=d.revision) AS approval_times FROM contracts.draft_documents d JOIN contracts.requests r ON r.id=d.request_id WHERE r.status='in_progress' AND (r.lawyer_login=$1 OR r.initiator_login=$1 OR d.data->>'flowStatus' IN ('signed','reg') OR d.data->>'signerLogin'=$1 OR EXISTS (SELECT 1 FROM contracts.draft_approvals ap WHERE ap.draft_id=d.id AND ap.revision=d.revision AND ap.approver_login=$1 AND ap.status IN ('pending','approved','returned','rejected')))`,[a.login])).rows.map(contractsDraftRecord);
    if(['init','obs'].includes(role)){for(const d of drafts){if(!r.rows.some(x=>x.request_no===d.reqId&&x.initiator_login===a.login)){for(const k of ['sum','bank','phone','email','addr','advance','defer','bin','pSigner','pBasis','conds'].concat(["advanceAmount", "branch", "buyerDetails", "buyerName", "buyerSigner", "customerAuthorityDate", "customerAuthorityNo", "customerName", "deliveryAddress", "equipment", "mainContractDate", "mainContractNo", "project", "rate", "sellerBasis", "sellerDetails", "sellerName", "sellerSigner", "specification", "startDate", "vehicleDescription", "vehicleNo", "warrantyWords"]))delete d[k];d.files=(d.files||[]).filter(f=>f.signed);}}}
    if(contractsDraftRoles.includes(role)){for(const d of drafts){if(['work','ret'].includes(d.st))d.routePreview=await contractsRoute(pool,d);}}
    const rows=r.rows.map(contractsRecord);for(const row of rows){const d=drafts.find(x=>x.reqId===row.id);if(d)row.conId=d.id;}
    res.set('Cache-Control','no-store').json({success:true,rows,drafts,user:{name:a.full_name,role,login:a.login}});
  }catch(e){console.error('CONTRACTS LIST',e);res.status(500).json({success:false,message:'Ошибка загрузки заявок'});}
});
app.post('/contracts/requests',async(req,res)=>{
  let db;
  try{
    db=await pool.connect(); const a=await contractsActor(req,db);
    if(!a) return res.status(401).json({success:false,message:'Войдите в систему'});
    if(!contractsSubmitRoles.includes(a.role_contracts)) return res.status(403).json({success:false,message:'Нет права создавать заявки'});
    const secret=String(process.env.CONTRACTS_GAS_SECRET||'');
    if(secret.length<32) return res.status(503).json({success:false,message:'Не настроен CONTRACTS_GAS_SECRET на Render'});
    const raw=req.body?.signedPayload, sig=String(req.get('X-Contracts-Signature')||'');
    if(typeof raw!=='string'||! /^[a-f0-9]{64}$/.test(sig)) return res.status(403).json({success:false,message:'Требуется загрузка через Google Apps Script'});
    const expected=crypto.createHmac('sha256',secret).update(raw,'utf8').digest('hex');
    if(!crypto.timingSafeEqual(Buffer.from(sig,'hex'),Buffer.from(expected,'hex'))) return res.status(403).json({success:false,message:'Неверная подпись загрузки'});
    const b=JSON.parse(raw); if(b.login!==a.login||Math.abs(Date.now()-Number(b.ts))>300000||!Number.isFinite(Number(b.ts)))return res.status(403).json({success:false,message:'Подпись устарела или не соответствует аккаунту'});
    const f=b.record||{}, files=Array.isArray(b.files)?b.files:[];
    const str=(k)=>String(f[k]??'').trim();
    const fail=(message)=>res.status(400).json({success:false,message});
    if(!['sub','subgu','subkaz','sup','goods','services','rent','transport','rentbare','kpt','sale','financehelp','personalcar','agreement','addagreement','nontyp'].includes(str('type'))||!str('obj')||!str('subj')||!str('party')||!Number.isFinite(Number(f.sum))||Number(f.sum)<=0||Number(f.sum)>=1e16||!/^\d{4}-\d{2}-\d{2}$/.test(str('term'))||!Number.isFinite(Date.parse(str('term')))||!['lzk','obj','task','opex','subc','emerg'].includes(str('basis'))||!['kp1','kp3','single'].includes(str('cp'))||!['too','ip'].includes(str('form'))) return fail('Проверьте обязательные поля заявки');
    if(!/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(str('email'))||str('phone').replace(/\D/g,'').length<10) return fail('Проверьте контакты контрагента');
    if(files.length>40) return fail('Не более 40 файлов');
    let total=0; const clean=[];
    for(const x of files){
      if(!/^(basis|cp|rnew|cd:(reg|head|poa|vat|gsl|cert|tp|tpo|enc|own|rek))$/.test(x.key)||! /^[A-Za-z0-9_-]{10,200}$/.test(String(x.driveId||''))||!Number.isSafeInteger(x.size)||x.size<=0)return fail('Некорректный файл');
      total+=x.size; if(total>10*1024*1024)return fail('Общий размер файлов не более 10 МБ');
      const name=String(x.name||'').slice(0,250); if(!name)return fail('Нет имени файла');
      clean.push({key:x.key,name,driveId:x.driveId});
    }
    const count=k=>clean.filter(x=>x.key===k).length;
    if(str('basis')!=='subc'&&!count('basis'))return fail('Прикрепите основание');
    if(str('basis')==='subc'&&(!str('ref')||!str('refNote')))return fail('Укажите договор и пояснение');
    if(str('basis')==='lzk'&&!str('grp'))return fail('Выберите группу ТМЦ');
    if(str('cp')==='kp1'&&(Number(f.sum)>2000000||count('cp')<1)||str('cp')==='kp3'&&count('cp')<3||['frame','single'].includes(str('cp'))&&!str('cpNote'))return fail('Проверьте документы выбора контрагента');
    const required=['reg','head','rek']; const spec={sub:str('form')==='too'?'gsl':null,subgu:str('form')==='too'?'gsl':null,subkaz:str('form')==='too'?'gsl':null,sup:'cert',rent:'tp',transport:'tp',rentbare:'tp',kpt:'tpo',prem:'own'}[str('type')]; if(spec)required.push(spec);
    if(required.some(k=>!count('cd:'+k)))return fail('Не приложены обязательные документы контрагента');
    const day=new Intl.DateTimeFormat('en-CA',{timeZone:'Asia/Almaty',year:'numeric',month:'2-digit',day:'2-digit'}).formatToParts(new Date()); const date=Object.fromEntries(day.map(p=>[p.type,p.value])); const today=date.year+'-'+date.month+'-'+date.day;
    const rec={}; for(const k of ['type','sub','obj','urg','party','bin','phone','email','subj','vat','term','conds','basis','grp','ref','refNote','form','cp','cpNote'])rec[k]=str(k).slice(0,10000);
    Object.assign(rec,{sum:Number(f.sum),paid:f.paid===true&&str('basis')==='opex',d:today,okDate:today,dept:'',demo:false,steps:[],files:[],basisFiles:[],cpFiles:[],cdocs:{},hist:[today+' · '+a.full_name+': заявка подана → передана юристу']});
    await db.query('BEGIN');
    const seq=await db.query("SELECT nextval('contracts.request_no_seq') AS n"); const no='ЗД-'+date.year+'-'+String(seq.rows[0].n).padStart(3,'0');
    const ins=await db.query(`INSERT INTO contracts.requests(request_no,initiator_login,initiator_name,contract_type,contract_subtype,object_code,contractor,contractor_bin,contractor_form,subject,amount,vat,urgency,basis_type,basis_note,conditions,cp_type,cp_note,contractor_email,contractor_phone,deadline,status,submitted_at,extra_data) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,'submitted',now(),$22) RETURNING id`,[no,a.login,a.full_name,rec.type,rec.sub,rec.obj,rec.party,rec.bin,rec.form,rec.subj,rec.sum,rec.vat,rec.urg,rec.basis,rec.refNote,rec.conds,rec.cp,rec.cpNote,rec.email,rec.phone,rec.term,JSON.stringify(rec)]);
    for(const x of clean){const url='https://drive.google.com/file/d/'+x.driveId+'/view'; const fr=await db.query(`INSERT INTO contracts.request_files(request_id,file_type,file_name,file_url,uploaded_by) VALUES($1,$2,$3,$4,$5) RETURNING id`,[ins.rows[0].id,x.key,x.name,url,a.login]); const item={name:x.name,fileId:String(fr.rows[0].id),ver:1,who:a.full_name,date:today}; if(x.key.startsWith('cd:'))(rec.cdocs[x.key.slice(3)]??=[]).push(item); else rec[({basis:'basisFiles',cp:'cpFiles',rnew:'files'})[x.key]].push(item);}
    await db.query('UPDATE contracts.requests SET extra_data=$2 WHERE id=$1',[ins.rows[0].id,JSON.stringify(rec)]); await db.query('COMMIT');
    res.json({success:true,row:contractsRecord({extra_data:rec,request_no:no,initiator_name:a.full_name})});
  }catch(e){if(db)await db.query('ROLLBACK').catch(()=>{});console.error('CONTRACTS CREATE',e);res.status(500).json({success:false,message:'Ошибка записи заявки в PostgreSQL. Проверьте Render Logs'});}finally{if(db)db.release();}
});
// Lawyer decisions: atomic status transition and audit history.
app.post('/contracts/requests/:no/decision', async(req,res)=>{
  let db, tx=false;
  try {
    db=await pool.connect(); const a=await contractsActor(req,db);
    if(!a) return res.status(401).json({success:false,message:'Войдите в систему'});
    if(!contractsReadAll.includes(a.role_contracts)) return res.status(403).json({success:false,message:'Нет права принимать решение'});
    const no=String(req.params.no||'');
    const action=String(req.body?.action||'');
    const comment=String(req.body?.comment||'').trim();
    const transitions={take:['in_progress','взял в работу'],return:['returned','вернул на доработку'],reject:['rejected','отклонил']};
    if(!Object.hasOwn(transitions,action)||comment.length>4000||(action!=='take'&&!comment)||!/^ЗД-\d{4}-\d+$/.test(no))return res.status(400).json({success:false,message:'Проверьте действие и комментарий (до 4000 символов)'});
    await db.query('BEGIN'); tx=true;
    const q=await db.query('SELECT * FROM contracts.requests WHERE request_no=$1 FOR UPDATE',[no]);
    if(!q.rowCount){await db.query('ROLLBACK');tx=false;return res.status(404).json({success:false,message:'Заявка не найдена'});}
    const r=q.rows[0];
    if(r.status!=='submitted'){await db.query('ROLLBACK');tx=false;return res.status(409).json({success:false,message:'Решение по заявке уже принято. Обновите страницу.'});}
    const [status,label]=transitions[action];
    const rec={...r.extra_data}; const when=new Date();
    const stamp=new Intl.DateTimeFormat('ru-RU',{timeZone:'Asia/Almaty',year:'numeric',month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit',hour12:false}).format(when);
    rec.hist=[...(Array.isArray(rec.hist)?rec.hist:[]),stamp+' · '+a.full_name+': '+label+(comment?' — «'+comment+'»':'')];
    rec.retNote=action==='take'?'':comment; rec.lawyer=a.full_name;
    const updated=await db.query('UPDATE contracts.requests SET status=$2, lawyer_login=$3, updated_at=now(), extra_data=$4::jsonb WHERE id=$1 RETURNING *',[r.id,status,a.login,JSON.stringify(rec)]);
    await db.query('INSERT INTO contracts.request_history(request_id,old_status,new_status,action,actor_login,actor_name,comment) VALUES($1,$2,$3,$4,$5,$6,$7)',[r.id,r.status,status,action,a.login,a.full_name,comment]);
    await db.query('COMMIT');tx=false;
    res.set('Cache-Control','no-store').json({success:true,row:contractsRecord(updated.rows[0])});
  }catch(e){if(db&&tx)await db.query('ROLLBACK').catch(()=>{});console.error('CONTRACTS DECISION',e);res.status(500).json({success:false,message:'Не удалось сохранить решение. Проверьте Render Logs'});}finally{if(db)db.release();}
});

app.get('/contracts/request-files/:id',async(req,res)=>{
  try{const a=await contractsActor(req);if(!a)return res.sendStatus(401);if(!/^\d+$/.test(req.params.id))return res.sendStatus(400);
  const r=await pool.query(`SELECT f.file_url FROM contracts.request_files f JOIN contracts.requests r ON r.id=f.request_id LEFT JOIN contracts.draft_documents d ON d.request_id=r.id WHERE f.id=$1 AND ((($2::boolean OR r.initiator_login=$3) AND (f.file_type IS DISTINCT FROM 'contract_version' OR r.lawyer_login=$3 OR r.initiator_login=$3)) OR (d.data->>'signerLogin'=$3 AND f.file_type='contract_version') OR ($4::boolean AND d.data->>'flowStatus' IN ('signed','reg') AND f.file_type='contract_signed') OR EXISTS (SELECT 1 FROM contracts.draft_approvals ap WHERE ap.draft_id=d.id AND ap.revision=d.revision AND ap.approver_login=$3 AND ap.status IN ('pending','approved','returned','rejected')))`,[req.params.id,contractsReadAll.includes(a.role_contracts),a.login,['init','law','snab','pto','mech','acc','rp','dirb','dir','fin','admin','obs'].includes(a.role_contracts)]);
  if(!r.rowCount)return res.sendStatus(404);
  const url=String(r.rows[0].file_url||'');
  res.set('Cache-Control','no-store');
  if(url.startsWith('data:application/octet-stream;base64,'))return res.json({success:true,data:url.split(',')[1],mime:'application/octet-stream'});
  const match=/^https:\/\/drive\.google\.com\/file\/d\/([A-Za-z0-9_-]+)\/view$/.exec(url);
  if(!match)return res.sendStatus(404);
  return res.json({success:true,driveId:match[1]});
  }catch(e){console.error('CONTRACTS FILE',e);res.sendStatus(500);}
});

// Contract drafts: one draft per accepted request, editable by its assigned lawyer.
const contractsDraftRoles=['law','admin'];
function contractsDraftRecord(r){
  return {...r.data,id:'ЧД-'+r.request_no.slice(3),reqId:r.request_no,st:r.data.flowStatus||'work',revision:r.revision,lawyer:r.lawyer_name,lawyerLogin:r.lawyer_login,steps:(r.data.flowSteps||[]).map((step,i)=>{const t=(r.approval_times||[]).find(x=>Number(x.step_no)===i+1);return t?{...step,decidedAt:t.decided_at||step.decidedAt,startedAt:t.started_at||step.startedAt}:step;}),demo:false};
}
function contractsDraftOwner(a,r){return contractsDraftRoles.includes(a.role_contracts)&&a.login===r.lawyer_login;}
function contractsDraftText(v,n=10000){return String(v??'').slice(0,n);}
function contractsDraftClean(input,old){
  const x={...old};
  for(const k of ['city','party','bin','phone','email','addr','bank','pSigner','pBasis','subj','vat','term','baseNo','numCode','conds'].concat(["advanceAmount", "branch", "buyerDetails", "buyerName", "buyerSigner", "customerAuthorityDate", "customerAuthorityNo", "customerName", "deliveryAddress", "equipment", "mainContractDate", "mainContractNo", "project", "rate", "sellerBasis", "sellerDetails", "sellerName", "sellerSigner", "specification", "startDate", "vehicleDescription", "vehicleNo", "warrantyWords"])) if(Object.hasOwn(input,k)) x[k]=contractsDraftText(input[k]);
  for(const k of ['sum','advance','defer','warranty']) if(Object.hasOwn(input,k)){
    const v=input[k];if(v===''){x[k]='';continue;}const n=Number(v);
    if(!Number.isFinite(n)||n<0||n>=1e16||(k==='advance'&&n>100)) throw Object.assign(new Error('Некорректное числовое поле: '+k),{status:400});x[k]=n;
  }
  if(old.num && x.numCode!==old.numCode) throw Object.assign(new Error('Шифр предмета уже закреплен за номером договора'),{status:409});
  if(input.cpChk&&typeof input.cpChk==='object')x.cpChk={reg:input.cpChk.reg===true,tax:input.cpChk.tax===true,fake:input.cpChk.fake===true};
  return x;
}
async function contractsDraftQuery(db,no,lock=false){
  return (await db.query(`SELECT d.*,r.request_no,r.lawyer_login,r.status AS request_status FROM contracts.draft_documents d JOIN contracts.requests r ON r.id=d.request_id WHERE r.request_no=$1 ${lock?'FOR UPDATE OF d,r':''}`,[no])).rows[0];
}
async function contractsDraftSnapshot(db,r,a){
  await db.query('INSERT INTO contracts.draft_document_revisions(draft_id,revision,data,actor_login) VALUES($1,$2,$3::jsonb,$4)',[r.id,r.revision,JSON.stringify(r.data),a.login]);
}
app.post('/contracts/drafts',async(req,res)=>{
  let db,tx=false;
  try{
    db=await pool.connect();const a=await contractsActor(req,db);if(!a)return res.sendStatus(401);
    if(!contractsDraftRoles.includes(a.role_contracts))return res.status(403).json({success:false,message:'Нет доступа'});
    const no=String(req.body?.requestNo||'');if(!/^ЗД-\d{4}-\d+$/.test(no))return res.status(400).json({success:false,message:'Выберите принятую заявку'});
    await db.query('BEGIN');tx=true;
    const r=(await db.query('SELECT * FROM contracts.requests WHERE request_no=$1 FOR UPDATE',[no])).rows[0];
    if(!r||!contractsDraftOwner(a,r)||r.status!=='in_progress')return res.status(403).json({success:false,message:'Заявка не закреплена за вами или не принята в работу'});
    let d=await contractsDraftQuery(db,no);
    if(!d){
      const f=r.extra_data||{},tk=r.contract_type==='sub'?(r.contract_subtype==='kaz'?'subkaz':'subgu'):r.contract_type;
      // Тип договора берётся из заявки; шаблон не требуется.
      const data={type:r.contract_type,sub:r.contract_subtype||'',obj:r.object_code,party:r.contractor,bin:r.contractor_bin,phone:r.contractor_phone,email:r.contractor_email,subj:r.subject,sum:Number(r.amount),vat:r.vat,term:f.term||String(r.deadline||'').slice(0,10),conds:r.conditions||'',city:'г. Астана',addr:'',bank:'',pSigner:'',pBasis:'Устава',advance:'',defer:'',warranty:'',baseNo:'',numCode:'',num:'',date:'',until:'',exec:'',signType:'',signer:'Касенов Ермек Ергазыевич',files:[],devs:[],cpChk:{reg:false,tax:false,fake:false},hist:[],template:tk};
      await db.query('INSERT INTO contracts.draft_documents(request_id,lawyer_name,data) VALUES($1,$2,$3::jsonb)',[r.id,a.full_name,JSON.stringify(data)]);
      d=await contractsDraftQuery(db,no);await contractsDraftSnapshot(db,d,a);
      await db.query('INSERT INTO contracts.request_history(request_id,old_status,new_status,action,actor_login,actor_name,comment) VALUES($1,$2,$2,$3,$4,$5,$6)',[r.id,r.status,'draft_created',a.login,a.full_name,'Создан черновик договора']);
    }
    await db.query('COMMIT');tx=false;res.json({success:true,draft:contractsDraftRecord(d)});
  }catch(e){console.error('CONTRACTS DRAFT CREATE',e);res.status(500).json({success:false,message:'Не удалось создать черновик'});}finally{if(db){if(tx)await db.query('ROLLBACK').catch(()=>{});db.release();}}
});
app.get('/contracts/drafts/:no',async(req,res)=>{
  try{const a=await contractsActor(req);if(!a)return res.sendStatus(401);const d=await contractsDraftQuery(pool,req.params.no);if(!d||!contractsDraftOwner(a,d)||d.request_status!=='in_progress'||!['work','ret','signed','reg'].includes(d.data.flowStatus||'work'))return res.status(404).json({success:false,message:'Черновик недоступен'});res.set('Cache-Control','no-store').json({success:true,draft:contractsDraftRecord(d),user:{login:a.login,role:a.role_contracts}});}catch(e){console.error('CONTRACTS DRAFT READ',e);res.status(500).json({success:false,message:'Ошибка чтения черновика'});}
});
app.post('/contracts/drafts/:no/save',async(req,res)=>{
  let db,tx=false;
  try{
    db=await pool.connect();const a=await contractsActor(req,db);if(!a)return res.sendStatus(401);
    await db.query('BEGIN');tx=true;const d=await contractsDraftQuery(db,req.params.no,true);
    if(!d||!contractsDraftOwner(a,d)||d.request_status!=='in_progress'||!['work','ret','signed','reg'].includes(d.data.flowStatus||'work'))return res.status(403).json({success:false,message:'Черновик недоступен для редактирования'});
    let b=req.body||{},links=[];
    if(b.signedPayload!==undefined){
      const secret=String(process.env.CONTRACTS_GAS_SECRET||''),raw=b.signedPayload,sig=String(req.get('X-Contracts-Signature')||'');
      if(secret.length<32||typeof raw!=='string'||! /^[a-f0-9]{64}$/.test(sig)||!crypto.timingSafeEqual(Buffer.from(sig,'hex'),crypto.createHmac('sha256',secret).update(raw,'utf8').digest()))return res.status(403).json({success:false,message:'Неверная подпись загрузки'});
      b=JSON.parse(raw);if(b.login!==a.login||b.requestNo!==d.request_no||!Number.isFinite(Number(b.ts))||Math.abs(Date.now()-Number(b.ts))>300000)return res.status(403).json({success:false,message:'Подпись устарела'});
      links=b.files;if(!Array.isArray(links)||links.length<1||links.length>20)return res.status(400).json({success:false,message:'Некорректный список файлов'});
      let total=0;for(const f of links){if(!/^[A-Za-z0-9_-]{10,200}$/.test(String(f.driveId||''))||!Number.isSafeInteger(f.size)||f.size<=0||!String(f.name||'').trim()||(total+=f.size)>10*1024*1024)return res.status(400).json({success:false,message:'Некорректный файл или превышен лимит 10 МБ'});}
    }
    if(Number(b.revision)!==d.revision)return res.status(409).json({success:false,message:'Черновик изменился. Обновите страницу перед повторным сохранением.'});
    if(['signed','reg'].includes(d.data.flowStatus)){
      const op=b.data?.signingAction;
      if(!links.length||!['finish','scan'].includes(op)|| (op==='finish'&&d.data.flowStatus!=='signed') || (op==='scan'&&d.data.flowStatus!=='reg'))return res.status(409).json({success:false,message:'Неверный этап загрузки подписанного экземпляра'});
      if(links.some(f=>!String(f.name).toLowerCase().endsWith('.pdf')||f.generated))return res.status(400).json({success:false,message:'Загрузите подписанный PDF'});
      const data={...d.data,files:[...(d.data.files||[])]},when=new Date().toISOString(),day=contractsSigningDay(),place=String(b.data?.origPlace||data.origPlace||'').trim().slice(0,1000);
      if(data.way==='paper'&&!place)return res.status(400).json({success:false,message:'Укажите место хранения оригинала'});
      const ver=1+Math.max(0,...data.files.map(f=>Number(f.ver)||0));let url='';
      for(const f of links){url='https://drive.google.com/file/d/'+f.driveId+'/view';const q=await db.query('INSERT INTO contracts.request_files(request_id,file_type,file_name,file_url,uploaded_by) VALUES($1,$2,$3,$4,$5) RETURNING id',[d.request_id,'contract_signed',contractsDraftText(f.name,250),url,a.login]);data.files.push({name:contractsDraftText(f.name,250),fileId:String(q.rows[0].id),ver,who:a.full_name,date:day,note:'Подписанный всеми сторонами экземпляр',signed:true});}
      data.needScan=false;data.origPlace=place;if(op==='finish')contractsFinishData(data,day);
      data.hist=[...(data.hist||[]),when+' · '+a.full_name+': загружен подписанный экземпляр'+(op==='finish'?' — в реестр':'')];
      await db.query(`UPDATE contracts.draft_documents SET data=$2::jsonb,original_location=$3,signed_file_url=$4,contractor_signed_at=COALESCE(contractor_signed_at,now()),registered_at=COALESCE(registered_at,now()),updated_at=now() WHERE id=$1`,[d.id,JSON.stringify(data),place,url]);
      await db.query('COMMIT');tx=false;return res.json({success:true,draft:contractsDraftRecord({...d,data})});
    }
    const data=contractsDraftClean(b.data||{},d.data);
    if(Object.hasOwn(b.data||{},'num')){const n=String(b.data.num??'').trim();if(!n||n.length>200)throw Object.assign(new Error('Введите номер договора (до 200 символов)'),{status:400});if(n!==data.num){await db.query('SELECT pg_advisory_xact_lock(872602)');if((await db.query("SELECT 1 FROM contracts.draft_documents WHERE id<>$1 AND lower(trim(data->>'num'))=lower($2) LIMIT 1",[d.id,n])).rowCount)throw Object.assign(new Error('Номер договора уже используется'),{status:409});data.num=n;delete data.uploadedRevision;delete data.generatedRevision;data.manualFileId=null;}}
    if(Object.hasOwn(b.data||{},'approvers'))data.approvers=await contractsValidateApprovers(db,b.data.approvers,a.login);
    if(links.length&&(!data.num||links.some(f=>! /\.(docx?|pdf)$/i.test(String(f.name))||f.generated)))throw Object.assign(new Error('Укажите номер и загрузите готовый Word или PDF'),{status:400});
    const when=new Date();const today=new Intl.DateTimeFormat('sv-SE',{timeZone:'Asia/Almaty',year:'numeric',month:'2-digit',day:'2-digit'}).format(when);
    const ver=1+Math.max(0,...(data.files||[]).map(f=>Number(f.ver)||0));
    for(const f of links){const name=contractsDraftText(f.name,250);const q=await db.query('INSERT INTO contracts.request_files(request_id,file_type,file_name,file_url,uploaded_by) VALUES($1,$2,$3,$4,$5) RETURNING id',[d.request_id,'contract_version',name,'https://drive.google.com/file/d/'+f.driveId+'/view',a.login]);data.files.push({name,fileId:String(q.rows[0].id),ver,who:a.full_name,date:today,note:contractsDraftText(b.note,1000),doc:true,gen:f.generated===true});}
    if(links.some(f=>f.generated===true))data.generatedRevision=d.revision+1;
    if(links.length&&data.num){data.uploadedRevision=d.revision+1;data.manualFileId=data.files[data.files.length-1].fileId;}
    data.hist=[...(data.hist||[]),today+' · '+a.full_name+': '+(links.length?'загружена версия файла v'+ver:'сохранены данные черновика')];
    await db.query('UPDATE contracts.draft_documents SET data=$2::jsonb,revision=revision+1,updated_at=now() WHERE id=$1',[d.id,JSON.stringify(data)]);const out=await contractsDraftQuery(db,d.request_no);await contractsDraftSnapshot(db,out,a);
    await db.query('COMMIT');tx=false;res.json({success:true,draft:contractsDraftRecord(out)});
  }catch(e){console.error('CONTRACTS DRAFT SAVE',e);res.status(e.status||500).json({success:false,message:e.status?e.message:'Не удалось сохранить черновик'});}finally{if(db){if(tx)await db.query('ROLLBACK').catch(()=>{});db.release();}}
});


const contractsRoleNames={snab:'Руководитель снабжения',pto:'Руководитель ПТО',mech:'Главный механик',rp:'Руководитель проекта',fin:'Финансы',dirb:'Директор по строительству',acc:'Бухгалтерия'};
const contractsSubjectCodes={sub:'SP',sup:'P',rent:'UT',transport:'UT',rentbare:'AT',kpt:'KP',prem:'AP',srv:'U',nontyp:''};
const contractsObjectCodes={"01-М": "ZG", "02-М": "AGZ", "03-М": "KOK", "04-М": "ALM", "05-М": "ES", "06-Д": "UD", "07-М": "AR", "08-М": "KSAA", "09-М": "KSSH", "10-М": "KOG", "11-М": "KZ", "13-М": "EL", "14-М": "SUR", "18-М": "TBK", "19-М": "AKE", "25-С": "DOS", "30-Д": "BUL", "31-М": "JK", "32-М": "AB", "33-Д": "PAV", "34-Д": "АКК", "35-Д": "UZB", "36-М": "KEL", "37-Д": "MOR", "38-Д": "SHUСH", "39-Д": "OLP", "40-Д": "KAR", "41-Д": "SHID", "46-М": "JET-ALM", "47-М": "JET-KOK", "48-М": "JET-MU5+250", "50-М": "JET-KARG", "51-М": "JET-MOL", "52-М": "JET-KAR", "53-М": "JET-TAS", "54-М": "KON", "55-М": "SAR", "57-Д": "MAT", "59-Д": "ULG", "60-Д": "KAI", "61-Д": "JAL", "62-М": "OLTM", "63-Д": "AST-OR", "64-Д": "JET-HORG", "65-Д": "AST-KRG", "66-Д": "ASHK72", "67-М": "EMBA", "68-М": "ZHUS", "69-М": "ZHAL47", "70-М": "ZHAL48", "71-М": "ZHAL70,05", "72-Д": "SHID", "73-М": "KAIN", "74-М": "TALD", "75-М": "SHILY", "76-М": "SHAT", "77-М": "KZHYR", "78-Д": "URK", "79-М": "ASH", "80-Д": "KOS", "81-М": "TALG", "82-М": "TUR", "83-Д": "Ul-26K", "84-М": "RYS", "85-Д": "123МК", "АБЗ": "ABZ", "Офис": "OF", "72-М": "SHID"};
function contractsWorkflowRoles(data){
 const first={sup:'snab',sub:'pto',rent:'mech',transport:'mech',rentbare:'mech',kpt:'mech',srv:'rp',prem:null,nontyp:null}[data.type];
 if(!Object.hasOwn(contractsSubjectCodes,data.type))throw Object.assign(new Error('Для этого типа договора маршрут не настроен'),{status:400});
 return [...new Set([first,...((Number(data.advance)>0||Number(data.defer)>0)?['fin']:[]),'dirb','acc'].filter(Boolean))];
}
async function contractsRoute(db,data){
 const selected=Array.isArray(data.approvers)?data.approvers:[{login:'k_marat'},{login:'a_zaitova'}];
 const users=await contractsApprovalUsers(db);return selected.map(x=>{const u=users.find(y=>y.login===x.login);return {role:u?.role||'',name:'Согласование',login:u?.login||null,who:u?.name||x.name||x.login};});
}

app.post('/contracts/drafts/:no/number',async(req,res)=>{
 let db,tx=false;
 try{
  db=await pool.connect();const a=await contractsActor(req,db);if(!a)return res.sendStatus(401);
  await db.query('BEGIN');tx=true;const d=await contractsDraftQuery(db,req.params.no,true);
  if(!d||!contractsDraftOwner(a,d)||d.request_status!=='in_progress'||!['work','ret'].includes(d.data.flowStatus||'work'))return res.status(403).json({success:false,message:'Нет доступа к нумерации'});
  if(Number(req.body?.revision)!==d.revision)return res.status(409).json({success:false,message:'Редакция изменилась. Обновите страницу'});
  if(d.data.num){await db.query('COMMIT');tx=false;return res.json({success:true,draft:contractsDraftRecord(d)});}
  const data=contractsDraftClean(req.body?.data||{},d.data),code=data.numCode||contractsSubjectCodes[data.type],idx=contractsObjectCodes[data.obj];
  if(!['SP','P','UT','AT','AO','A','AP','U','Z','KP','OH','M','D','S','ZHD'].includes(code)||!idx)return res.status(400).json({success:false,message:'Выберите шифр предмета; объект должен иметь утвержденный шифр'});
  const day=new Intl.DateTimeFormat('sv-SE',{timeZone:'Asia/Almaty',year:'numeric',month:'2-digit',day:'2-digit'}).format(new Date()),year=Number(day.slice(0,4));
  const n=(await db.query(`INSERT INTO contracts.number_counters(year,subject_code,last_no) VALUES($1,$2,1) ON CONFLICT(year,subject_code) DO UPDATE SET last_no=contracts.number_counters.last_no+1 RETURNING last_no`,[year,code])).rows[0].last_no;
  data.num='SNS'+String(year).slice(2)+'-'+idx+'-'+code+'-'+n;data.numCode=code;
  data.hist=[...(data.hist||[]),day+' · '+a.full_name+': зарезервирован номер '+data.num];
  await db.query('UPDATE contracts.draft_documents SET data=$2::jsonb,revision=revision+1,updated_at=now() WHERE id=$1',[d.id,JSON.stringify(data)]);const updated=await contractsDraftQuery(db,d.request_no);await contractsDraftSnapshot(db,updated,a);
  await db.query('COMMIT');tx=false;res.json({success:true,draft:contractsDraftRecord(updated)});
 }catch(e){console.error('CONTRACTS NUMBER',e);res.status(e.status||500).json({success:false,message:e.status?e.message:'Не удалось присвоить номер договора'});}finally{if(db){if(tx)await db.query('ROLLBACK').catch(()=>{});db.release();}}
});

app.post('/contracts/drafts/:no/workflow',async(req,res)=>{
 let db,tx=false;
 try{
  db=await pool.connect();const a=await contractsActor(req,db);if(!a)return res.status(401).json({success:false,message:'Войдите в систему'});
  const b=req.body||{},action=String(b.action||''),comment=String(b.comment||'').trim();
  if(!['send','approve','return','reject'].includes(action)||comment.length>4000||(['return','reject'].includes(action)&&!comment))return res.status(400).json({success:false,message:'Проверьте действие и комментарий'});
  await db.query('BEGIN');tx=true;const d=await contractsDraftQuery(db,req.params.no,true);
  if(!d||d.request_status!=='in_progress')return res.status(404).json({success:false,message:'Договор недоступен'});
  if(Number(b.revision)!==d.revision)return res.status(409).json({success:false,message:'Редакция изменилась. Обновите страницу'});
  const data={...d.data},state=data.flowStatus||'work',stamp=new Date().toISOString(),day=new Intl.DateTimeFormat('sv-SE',{timeZone:'Asia/Almaty',year:'numeric',month:'2-digit',day:'2-digit'}).format(new Date());
  if(action==='send'){
   if(!contractsDraftOwner(a,d)||!['work','ret'].includes(state))return res.status(403).json({success:false,message:'Нет права отправки'});
   if(!String(data.num||'').trim()||!data.manualFileId||!(data.files||[]).some(f=>f.doc&&String(f.fileId)===String(data.manualFileId)))return res.status(400).json({success:false,message:'Укажите номер и загрузите готовый договор'});
   const selected=await contractsValidateApprovers(db,data.approvers||[{login:'k_marat'},{login:'a_zaitova'}],a.login);
   if(b.data?.approvers){const sent=await contractsValidateApprovers(db,b.data.approvers,a.login);if(JSON.stringify(sent.map(x=>x.login))!==JSON.stringify(selected.map(x=>x.login)))return res.status(409).json({success:false,message:'Сначала сохраните список согласующих'});}
   data.approvers=selected;
   const route=await contractsRoute(db,data),missing=route.filter(x=>!x.login);
   if(missing.length)return res.status(409).json({success:false,message:'Не определены согласующие: '+missing.map(x=>x.name+' ('+x.who+')').join(', ')});
   if(route.some(x=>x.login===a.login))return res.status(409).json({success:false,message:'Юрист не может согласовывать собственный договор на другом этапе'});
   if((await db.query('SELECT 1 FROM contracts.draft_approvals WHERE draft_id=$1 AND revision=$2',[d.id,d.revision])).rowCount)return res.status(409).json({success:false,message:'Для повторной отправки сформируйте новую редакцию'});
   data.flowSteps=[];
   for(let i=0;i<route.length;i++){const {login,role,name,who}=route[i];await db.query('INSERT INTO contracts.draft_approvals(draft_id,revision,step_no,role_code,approver_login,status,started_at) VALUES($1,$2,$3,$4,$5,$6,$7)',[d.id,d.revision,i+1,role,login,i===0?'pending':'waiting',i===0?stamp:null]);data.flowSteps.push({name,who,login,kind:'appr',st:i===0?'cur':'wait',since:i===0?day:'',lim:1,note:''});}
   data.flowStatus='appr';delete data.pilot;
  }else{
   if(state!=='appr')return res.status(409).json({success:false,message:'Договор не на согласовании'});
   const p=(await db.query("SELECT * FROM contracts.draft_approvals WHERE draft_id=$1 AND revision=$2 AND status='pending' FOR UPDATE",[d.id,d.revision])).rows[0];
   if(!p||p.approver_login!==a.login||p.role_code!==a.role_contracts)return res.status(403).json({success:false,message:'Сейчас решение ожидается от другого сотрудника'});
   const st={approve:'approved',return:'returned',reject:'rejected'}[action];
   await db.query('UPDATE contracts.draft_approvals SET status=$2,comment=$3,decided_at=now() WHERE id=$1',[p.id,st,comment]);
   const step=data.flowSteps[p.step_no-1];step.st={approve:'done',return:'ret',reject:'rej'}[action];step.date=day;step.decidedAt=(await db.query('SELECT decided_at FROM contracts.draft_approvals WHERE id=$1',[p.id])).rows[0].decided_at;step.note=comment;
   if(action==='approve'){
    const next=(await db.query("SELECT * FROM contracts.draft_approvals WHERE draft_id=$1 AND revision=$2 AND status='waiting' ORDER BY step_no LIMIT 1",[d.id,d.revision])).rows[0];
    if(next){await db.query("UPDATE contracts.draft_approvals SET status='pending',started_at=now() WHERE id=$1",[next.id]);data.flowSteps[next.step_no-1].st='cur';data.flowSteps[next.step_no-1].since=day;}else {data.flowStatus='agreed';data.stamp={code:crypto.randomBytes(6).toString('hex').toUpperCase(),date:day};}
   }else{data.flowStatus=action==='return'?'ret':'rejected';await db.query("UPDATE contracts.draft_approvals SET status='cancelled' WHERE draft_id=$1 AND revision=$2 AND status='waiting'",[d.id,d.revision]);}
  }
  data.hist=[...(data.hist||[]),stamp+' · '+a.full_name+': '+({send:'отправил на согласование',approve:'согласовал',return:'вернул на доработку',reject:'отклонил'})[action]+(comment?' — '+comment:'')];
  await db.query('UPDATE contracts.draft_documents SET data=$2::jsonb,updated_at=now() WHERE id=$1',[d.id,JSON.stringify(data)]);
  await db.query('COMMIT');tx=false;res.json({success:true,draft:contractsDraftRecord({...d,data})});
 }catch(e){console.error('CONTRACTS WORKFLOW',e);res.status(e.status||500).json({success:false,message:e.status?e.message:'Ошибка согласования. Проверьте Render Logs'});}finally{if(db){if(tx)await db.query('ROLLBACK').catch(()=>{});db.release();}}
});


function contractsSigningDay(){return new Intl.DateTimeFormat('sv-SE',{timeZone:'Asia/Almaty',year:'numeric',month:'2-digit',day:'2-digit'}).format(new Date());}
function contractsFinishData(data,day){data.flowStatus='reg';data.date=data.date||day;data.until=data.until||data.term||'';data.exec='Действует';data.signType=data.way;}
app.post('/contracts/drafts/:no/signing',async(req,res)=>{
 let db,tx=false;
 try{
  db=await pool.connect();const a=await contractsActor(req,db);if(!a)return res.sendStatus(401);
  await db.query('BEGIN');tx=true;const d=await contractsDraftQuery(db,req.params.no,true),b=req.body||{};
  if(!d||d.request_status!=='in_progress')return res.status(404).json({success:false,message:'Договор не найден'});
  if(Number(b.revision)!==d.revision)return res.status(409).json({success:false,message:'Редакция изменилась. Обновите страницу'});
  const data={...d.data},st=data.flowStatus,owner=contractsDraftOwner(a,d),day=contractsSigningDay(),now=new Date().toISOString();let label='';
  if(b.action==='dispatch'){
   if(!owner||st!=='agreed'||!data.stamp?.code||!data.num)return res.status(403).json({success:false,message:'Договор не готов к передаче на подпись'});
   const way=b.way,no=String(b.dlNo||'').trim().slice(0,1000),why=String(b.paperWhy||'').trim().slice(0,1000);
   if(!['doclog','paper'].includes(way)||(way==='doclog'&&!no)||(way==='paper'&&!why))return res.status(400).json({success:false,message:'Укажите номер/ссылку Документолога или причину бумажного подписания'});
   const directors=(await db.query("SELECT login,concat_ws(' ',last_name,first_name,middle_name) AS name FROM public.users WHERE is_active=true AND role_contracts='dir' ORDER BY login")).rows;
   if(directors.length!==1)return res.status(409).json({success:false,message:'Назначьте одного управляющего директора с ролью dir'});
   const dir=directors[0];data.signerLogin=dir.login;data.way=way;data.signType=way;data.dlNo=way==='doclog'?no:'';data.paperWhy=way==='paper'?why:'';data.flowStatus='sign';data.sentForSignatureAt=now;
   data.flowSteps=[...(data.flowSteps||[]).filter(x=>x.kind!=='sign'),{kind:'sign',name:way==='paper'?'Подписание на бумаге — управляющий директор':'Подписание в Документологе — управляющий директор',who:dir.name,login:dir.login,st:'cur',since:day,startedAt:now,lim:3,note:''}];
   label=way==='paper'?'передан директору на бумаге — '+why:'отправлен на подпись в Документологе — '+no;
   await db.query('UPDATE contracts.draft_documents SET signing_method=$2,documentolog_no=$3,paper_reason=$4,sent_for_signature_at=now() WHERE id=$1',[d.id,way,data.dlNo,data.paperWhy]);
  }else if(b.action==='markSigned'){
   if(st!=='sign'||!(owner||(a.role_contracts==='dir'&&a.login===data.signerLogin)))return res.status(403).json({success:false,message:'Нет права подтвердить подпись'});
   const step=(data.flowSteps||[]).find(x=>x.kind==='sign'&&x.st==='cur');if(!step)return res.status(409).json({success:false,message:'Нет активного этапа подписания'});
   step.st='done';step.date=day;step.decidedAt=now;step.note=owner?'Подписание подтверждено юристом':'Подписание подтверждено директором';data.flowStatus='signed';data.directorSignedAt=now;data.directorSignedBy=a.login;
   label=step.note+' — ждём контрагента';await db.query('UPDATE contracts.draft_documents SET director_signed_at=now(),director_signed_by=$2 WHERE id=$1',[d.id,a.login]);
  }else if(b.action==='finish'){
   if(!owner||st!=='signed')return res.status(403).json({success:false,message:'Сначала подтвердите подписание директором'});
   const place=String(b.origPlace||'').trim().slice(0,1000);if(data.way==='paper'&&!place)return res.status(400).json({success:false,message:'Укажите место хранения оригинала'});
   data.origPlace=place;contractsFinishData(data,day);data.needScan=!(data.files||[]).some(f=>f.signed);label='Подписан всеми сторонами — в реестр'+(data.needScan?' (без подписанного файла)':'');
   await db.query('UPDATE contracts.draft_documents SET contractor_signed_at=now(),registered_at=now(),original_location=$2 WHERE id=$1',[d.id,place]);
  }else return res.status(400).json({success:false,message:'Неизвестное действие'});
  data.hist=[...(data.hist||[]),now+' · '+a.full_name+': '+label];await db.query('UPDATE contracts.draft_documents SET data=$2::jsonb,updated_at=now() WHERE id=$1',[d.id,JSON.stringify(data)]);
  await db.query('COMMIT');tx=false;res.json({success:true,draft:contractsDraftRecord({...d,data})});
 }catch(e){console.error('CONTRACTS SIGNING',e);res.status(500).json({success:false,message:'Ошибка подписания. Проверьте Render Logs'});}finally{if(db){if(tx)await db.query('ROLLBACK').catch(()=>{});db.release();}}
});

// HR timesheet SQL: authenticated GAS gateway; no legacy imports.
const hrSqlFail=(m,status=400)=>{const e=new Error(m);e.hrStatus=status;throw e;};
const hrSqlToday=()=>{const x=Object.fromEntries(new Intl.DateTimeFormat('en-CA',{timeZone:'Asia/Almaty',year:'numeric',month:'2-digit',day:'2-digit'}).formatToParts(new Date()).map(x=>[x.type,x.value]));return x.year+'-'+x.month+'-'+x.day;};
const hrSqlNameKey=s=>String(s||'').toLowerCase().replace(/ё/g,'е').replace(/[a-z]/g,c=>({a:'а',b:'в',c:'с',e:'е',h:'н',k:'к',m:'м',o:'о',p:'р',t:'т',x:'х',y:'у'})[c]||c).replace(/[.\s\u00a0\u200b\u200c\u200d-]/g,'');
const hrSqlMonth=m=>{m=String(m||'');if(!/^\d{4}-(0[1-9]|1[0-2])$/.test(m))hrSqlFail('Неверный месяц');return m;};
const hrSqlDate=d=>{d=String(d||'');if(!/^\d{4}-\d{2}-\d{2}$/.test(d)||!Number.isFinite(Date.parse(d))||new Date(d).toISOString().slice(0,10)!==d)hrSqlFail('Неверная дата');return d;};
const hrSqlShift=(d,n)=>{const x=new Date(d+'T12:00:00Z');x.setUTCDate(x.getUTCDate()+n);return x.toISOString().slice(0,10)};
const hrSqlDays=m=>new Date(Date.UTC(+m.slice(0,4),+m.slice(5),0)).getUTCDate();
const hrSqlNorm=s=>String(s||'').trim().toLowerCase();
// Календарь обязательных отметок HR. Все дни доступны для ввода, включая выходные; незаполненные выходные по графику не блокируют отправку.
function hrSapaCompany(value){
 return String(value||'').trim().toLowerCase().replace(/[«»"“”]/g,'').replace(/^тоо\s+/,'').replace(/\s+/g,' ').trim()==='sapa asphalt';
}
function hrSapaSaturdayException(fio){
 const words=String(fio||'').toLowerCase().replace(/ё/g,'е').match(/\p{L}+/gu)||[];
 const excluded=new Map([['касенов','ее'],['ситняковский','оа'],['сулейменов','жм'],['аканов','нб'],['төлеухан','аа']]);
 for(const [surname,initials] of excluded){
  let rest;
  if(words[0]===surname)rest=words.slice(1);
  else if(words.at(-1)===surname)rest=words.slice(0,-1);
  else continue;
  const actual=rest.length===1&&rest[0].length===2?rest[0]:rest.slice(0,2).map(x=>x[0]).join('');
  if(actual===initials)return true;
 }
 return false;
}
function hrSqlIsWorkingDay(t,e,date){
 const day=new Date(date+'T12:00:00Z').getUTCDay();
 const type=hrSqlNorm(e?.td||t?.td_type);
 const group=hrSqlNorm(e?.grp||t?.group_name);
 // Sapa asphalt: суббота обязательна по графику, кроме указанных сотрудников; ввод возможен у всех.
 if(day===6&&hrSapaCompany(e?.org||t?.legal_entity))return !hrSapaSaturdayException(e?.fio);
 if(type==='гпх')return true;
 return day!==0&&(day!==6||group==='производство');
}
function hrSqlEditable(m,today){let out={};if(m==='2026-12'&&today.startsWith(m)){for(let d=1;d<=31;d++)out[m+'-'+String(d).padStart(2,'0')]=true;return out;}for(let i=0;i<3;i++){let d=hrSqlShift(today,-i);if(d.startsWith(m))out[d]=true;}if(+today.slice(-2)<=3){let d=hrSqlShift(today.slice(0,7)+'-01',-1);if(d.startsWith(m))out[d]=true;}return out;}
async function hrSqlTemplates(db){return (await db.query(`SELECT t.*,coalesce((SELECT jsonb_agg(jsonb_build_object('id',e.id,'fio',e.fio,'org',e.legal_entity,'grp',e.group_name,'td',e.td_type) ORDER BY te.sort_order NULLS LAST,e.fio,e.id) FROM hr.template_employees te JOIN hr.employees e ON e.id=te.employee_id WHERE te.template_id=t.id),'[]'::jsonb) people FROM hr.templates t WHERE active IS TRUE ORDER BY name,id`)).rows.map(t=>({...t,id:Number(t.id),employee_count:t.people.length,approvers:t.signers||[]}));}
// Для ТД увольнение — У, для ГПХ расторжение — РД.
function hrSqlTerminationCode(td){
 const type=hrSqlNorm(td);
 return type==='тд'?'У':type==='гпх'?'РД':'';
}
// Состав конкретного месяца отделён от действующего состава шаблона.
function hrSqlRoster(t,d,m=d?.month_key){
 const people=Array.isArray(d?.employee_roster)?d.employee_roster:t.people;
 if(!m)return people;
 return people.flatMap(person=>{
  const {termination_date:_derivedDate,...e}=person;
  const rd=t.terminationDates?.get(String(e.id));
  if(!rd||!hrSqlTerminationCode(e.td))return [e];
  if(rd.slice(0,7)<m)return [];
  return [rd.slice(0,7)===m?{...e,termination_date:rd}:e];
 });
}
// Дата увольнения/расторжения действует только в рамках этого шаблона.
async function hrSqlLoadTerminations(db,templates){
 // Старый код У означал учебный отпуск. Без миграции его нельзя считать увольнением.
 const migrationTable=(await db.query("SELECT to_regclass('hr.timesheet_code_migrations') IS NOT NULL AS present")).rows[0]?.present;
 if(!migrationTable||!(await db.query("SELECT 1 FROM hr.timesheet_code_migrations WHERE migration_key='td_u_educational_leave_to_uo_v1'")).rowCount)
   hrSqlFail('Сначала выполните миграцию прежнего кода У в УО (migrate_TD_U_to_UO.sql).',409);
 const byId=new Map(templates.map(t=>[String(t.id),t]));
 const result=await db.query(`SELECT ts.template_id,td.employee_id,to_char(min(td.work_date),'YYYY-MM-DD') AS rd
 FROM hr.timesheet_days td JOIN hr.timesheets ts ON ts.id=td.timesheet_id
 JOIN hr.employees e ON e.id=td.employee_id
 WHERE (upper(trim(e.td_type))='ТД' AND td.day_code='У')
 OR (upper(trim(e.td_type))='ГПХ' AND td.day_code='РД')
 GROUP BY ts.template_id,td.employee_id`);
 for(const x of result.rows){const t=byId.get(String(x.template_id));if(t)(t.terminationDates??=new Map()).set(String(x.employee_id),x.rd);}
}
// Проверяем конечное состояние отметок до записи. Ранее сохранённые дни и начисления не стираем.
async function hrSqlValidateTerminations(db,t,changes){
 const affected=changes.filter(c=>hrSqlTerminationCode(c.e.td));
 if(!affected.length)return;
 const ids=[...new Set(affected.map(c=>String(c.e.id)))];
 const records=(await db.query(`SELECT td.employee_id,to_char(td.work_date,'YYYY-MM-DD') AS day,td.day_code FROM hr.timesheet_days td
 JOIN hr.timesheets ts ON ts.id=td.timesheet_id WHERE ts.template_id=$1 AND td.employee_id=ANY($2::bigint[])`,[t.id,ids])).rows;
 const byId=new Map(ids.map(id=>[id,new Map()]));
 for(const r of records)byId.get(String(r.employee_id))?.set(r.day,r.day_code);
 for(const c of affected){
  const days=byId.get(String(c.e.id));if(c.clear)days.delete(c.date);else days.set(c.date,c.code);
 }
 for(const [id,days] of byId){
  const employee=affected.find(c=>String(c.e.id)===id).e,marker=hrSqlTerminationCode(employee.td);
  const rd=[...days].filter(([,code])=>code===marker).map(([date])=>date).sort();
  if(rd.length>1)hrSqlFail('У сотрудника может быть только одна отметка '+marker+'.');
  if(!rd.length)continue;
  const termination=rd[0];
  if([...days].some(([date,code])=>date>termination&&String(code||'').trim()))hrSqlFail(employee.fio+': после '+marker+' '+termination+' имеются отметки. Проверьте эти дни; данные не удалены.');
  const pay=await db.query(`SELECT 1 FROM hr.timesheet_payments p JOIN hr.timesheets ts ON ts.id=p.timesheet_id
    WHERE ts.template_id=$1 AND p.employee_id=$2 AND ts.month>=($3::date+interval '1 month') LIMIT 1`,[t.id,id,termination.slice(0,7)+'-01']);
  if(pay.rowCount)hrSqlFail(employee.fio+': после месяца '+marker+' имеются записи начислений. Проверьте их перед сохранением.');
 }
}
function hrSqlMergeCurrentRoster(oldPeople,nextPeople,hasData){
 const next=new Map(nextPeople.map(e=>[String(e.id),e]));
 const people=[];let retained=0,removed=0;
 for(const e of oldPeople){
  const key=String(e.id);
  if(next.has(key)){people.push({...next.get(key),input_locked:false});next.delete(key);}
  else if(hasData.has(key)){people.push({...e,input_locked:true});retained++;}
  else removed++;
 }
 people.push(...next.values());
 return {people,retained,removed};
}
async function hrSqlDocs(db){return (await db.query(`SELECT *,to_char(month,'YYYY-MM') AS month_key FROM hr.timesheets`)).rows;}
async function hrSqlHistory(db,d){if(!d)return [];return (await db.query(`SELECT fio,login,action,comment,to_char(created_at AT TIME ZONE 'Asia/Almaty','DD.MM.YYYY HH24:MI') at FROM hr.approval_history WHERE timesheet_id=$1 AND revision=$2 ORDER BY id`,[d.id,d.revision])).rows;}
async function hrSqlDoc(db,t,m,d,l){let status=d?.status||'Черновик',history=await hrSqlHistory(db,d),signed=new Set(history.filter(x=>['Согласовано','Утверждено','Ответственный отправил','Автосогласование ответственного'].includes(x.action)).map(x=>x.login));let signers=(d?.signers||[]).map(s=>({...s,approved:signed.has(s.login)}));let step=status==='Черновик'?0:status==='Возвращено'?-1:status==='Утверждено'?4:signers.some(s=>s.step===1&&!s.approved)?1:signers.some(s=>s.step===2&&!s.approved)?2:3;let can_act=status==='На согласовании'&&signers.some(s=>s.login===l&&s.step===step&&!s.approved);let kedo=null;if(d?.id&&status==='Утверждено'){kedo=(await db.query('SELECT state,document_id,error,file_url FROM hr.kedo_timesheet_jobs WHERE timesheet_id=$1 AND revision=$2',[d.id,d.revision])).rows[0]||null;}return {kedo,id:t.id,month:m,name:t.name,object:t.object,org:t.legal_entity,group:t.group_name,type:t.td_type,responsible:t.responsible_login,status,step,signers,history,can_act,can_return:can_act,reason:d?.return_reason||'',revision:d?.revision||1,approval_label:step===4?'Утверждено':step===3?'Ожидает утверждения':status};}
const hrSqlOwner=(t,l)=>l==='h_r'||hrSqlNorm(t.responsible_login)===l;
// Дополнительный согласующий видит назначенный табель независимо от статуса.
function hrSqlExtraVisible(t,x,l,logins={}){
  if(!l)return false;
  // После отправки сохраняем доступ участникам зафиксированного маршрута.
  if((x.signers||[]).some(s=>s.step===2&&hrSqlNorm(s.login)===l))return true;
  // До отправки логин определяем по справочнику ТабельЛогиныСогласующих.
  return (t.signers||[]).some(s=>{
    if(s.role!=='Дополнительный согласующий')return false;
    const login=logins?.[hrSqlNameKey(s.fio)]||logins?.[hrSqlNameKey(s.short_name)];
    return !!login&&hrSqlNorm(login)===l;
  });
}
// Общая история комментариев: только текущие участники данного шаблона и HR.
function hrSqlCommentVisible(t,l,logins={}){
  if(!t||!l)return false;
  if(hrSqlOwner(t,l))return true;
  return (t.signers||[]).some(s=>{
    if(!['Ответственное лицо','Дополнительный согласующий'].includes(s.role))return false;
    const login=logins?.[hrSqlNameKey(s.fio)]||logins?.[hrSqlNameKey(s.short_name)];
    return !!login&&hrSqlNorm(login)===l;
  });
}
const hrSqlVisible=(t,x,l,logins)=>hrSqlOwner(t,l)||(l==='k_ermek'&&(x.step===3||x.step===4))||hrSqlExtraVisible(t,x,l,logins);
// Мониторинг заполнения: права только HR, назначенные ответственные и дополнительные согласующие.
function hrSqlMonitorStartMonth(t,ds,cur){
 let created='';
 if(t.created_at){const date=new Date(t.created_at);if(!Number.isNaN(date.getTime())){const v=Object.fromEntries(new Intl.DateTimeFormat('en-CA',{timeZone:'Asia/Almaty',year:'numeric',month:'2-digit'}).formatToParts(date).map(x=>[x.type,x.value]));created=v.year+'-'+v.month;}}
 return [created,...ds.map(d=>d.month_key),cur].filter(x=>/^\d{4}-\d{2}$/.test(x)&&x<=cur).sort()[0]||cur;
}
function hrSqlMonitorMonths(t,ds,cur){
 const start=hrSqlMonitorStartMonth(t,ds,cur),months=[];
 let m=start;
 while(m<=cur){months.push(m);const [y,n]=m.split('-').map(Number);m=n===12?String(y+1)+'-01':String(y)+'-'+String(n+1).padStart(2,'0');}
 return months;
}
function hrSqlMonitorDeadline(m){return m+'-'+String(hrSqlDays(m)).padStart(2,'0');}
async function hrSqlMonitor(db,templates,docs,today,cur,l,logins){
 const permitted=templates.filter(t=>hrSqlOwner(t,l)||hrSqlExtraVisible(t,{signers:[]},l,logins)||
   (t.signers||[]).some(s=>s.role==='Ответственное лицо'&&hrSqlNorm(logins?.[hrSqlNameKey(s.fio)]||logins?.[hrSqlNameKey(s.short_name)])===l));
 const eligible=l==='h_r'||permitted.length>0;
 const yesterday=hrSqlShift(today,-1),ym=yesterday.slice(0,7),alerts=[];
 if(!eligible)return {ok:true,eligible:false,today,yesterday,alerts,count:0};
 const ids=permitted.map(t=>t.id);
 const filled=new Set((ids.length?(await db.query(`SELECT ts.template_id,td.employee_id FROM hr.timesheet_days td
  JOIN hr.timesheets ts ON ts.id=td.timesheet_id WHERE td.work_date=$1::date AND ts.template_id=ANY($2::bigint[])`,[yesterday,ids])).rows:[]).map(x=>String(x.template_id)+'|'+String(x.employee_id)));
 for(const t of permitted){
  const ds=docs.filter(d=>Number(d.template_id)===t.id);
  const base={id:t.id,name:t.name,object:t.object,org:t.legal_entity,type:t.td_type,responsible:t.responsible_login};
  const months=hrSqlMonitorMonths(t,ds,cur);
  if(months.includes(ym)){
   const d=ds.find(x=>x.month_key===ym);
   const missing=hrSqlRoster(t,d,ym).filter(e=>!e.input_locked&&(!e.termination_date||yesterday<=e.termination_date)&&hrSqlIsWorkingDay(t,e,yesterday)&&!filled.has(String(t.id)+'|'+String(e.id))).map(e=>e.fio);
   if(missing.length)alerts.push({...base,kind:'missing',month:ym,date:yesterday,missing_count:missing.length,employees:missing,status:d?.status||'Черновик'});
  }
  for(const m of months){
   const deadline=hrSqlMonitorDeadline(m);if(today<deadline)continue;
   const d=ds.find(x=>x.month_key===m),status=d?.status||'Черновик';
   if(!['Черновик','Возвращено'].includes(status)||!hrSqlRoster(t,d,m).length)continue;
   alerts.push({...base,kind:today>deadline?'overdue':'due',month:m,date:deadline,status,returned:status==='Возвращено'});
  }
 }
 const order={overdue:0,due:1,missing:2};
 alerts.sort((a,b)=>order[a.kind]-order[b.kind]||b.date.localeCompare(a.date)||a.name.localeCompare(b.name,'ru'));
 return {ok:true,eligible,today,yesterday,alerts,count:alerts.length};
}
async function hrSqlPending(db){return (await db.query(`SELECT id,template_id,template_name,object,coalesce(requester_login,requested_by) requester_login,to_char(date_from,'YYYY-MM-DD') date_from,to_char(date_to,'YYYY-MM-DD') date_to,reason,status FROM hr.access_requests WHERE status='Новый' ORDER BY id`)).rows;}
async function hrSqlGrants(db,t,l,m,today){let rows=(await db.query(`SELECT id,to_char(date_from,'YYYY-MM-DD') date_from,to_char(date_to,'YYYY-MM-DD') date_to,to_char(deadline AT TIME ZONE 'Asia/Almaty','DD.MM.YYYY HH24:MI') deadline FROM hr.access_requests WHERE template_id=$1 AND coalesce(requester_login,requested_by)=$2 AND status='Разрешено' AND deadline>=now()`,[t.id,l])).rows;let dates={};for(let i=1;i<=hrSqlDays(m);i++){let d=m+'-'+String(i).padStart(2,'0');if(d<=today&&rows.some(r=>d>=r.date_from&&d<=r.date_to))dates[d]=true;}return {dates,grants:rows};}
async function hrSqlCells(db,d){if(!d)return [];return (await db.query(`SELECT *,to_char(work_date,'YYYY-MM-DD') AS "day" FROM hr.timesheet_days WHERE timesheet_id=$1`,[d.id])).rows;}
function hrSqlCanSubmitCompleteness(l,complete){return l==='h_r'||complete.ok||(complete.filled>0&&complete.duplicate_count===0);}
async function hrSqlCompleteness(db,t,m,d){let cells=await hrSqlCells(db,d),set=new Set(cells.map(x=>x.employee_id+'|'+x.day)),missing=[],total=0;for(const e of hrSqlRoster(t,d,m))for(let i=1;i<=hrSqlDays(m);i++){let date=m+'-'+String(i).padStart(2,'0');if(e.termination_date&&date>e.termination_date)continue;const filled=set.has(e.id+'|'+date);if((!hrSqlIsWorkingDay(t,e,date)||e.input_locked===true)&&!filled)continue;total++;if(!filled)missing.push(e.fio+' — '+date);}return {ok:!missing.length&&total>0,total,filled:total-missing.length,missing_count:missing.length,duplicate_count:0,examples:missing.slice(0,12),duplicate_examples:[]};}
async function hrSqlEnsure(db,t,m,l){return (await db.query(`INSERT INTO hr.timesheets(template_id,month,created_by,status) VALUES($1,$2::date,$3,'Черновик') ON CONFLICT(template_id,month) DO UPDATE SET updated_at=now() RETURNING *`,[t.id,m+'-01',l])).rows[0];}
// Restored legacy timesheet calculation rules (08.12.2026).
function TSR_getHoursByTypeAndLetter_(typeValue, letterValue, digitValue) {
  const type = String(typeValue || '').trim().toUpperCase();
  const letter = String(letterValue || '').trim().toUpperCase();
  if (type === 'ГПХ') return letter === 'Я' ? (Number(digitValue) || 0) : 0;
  const map = {'2':2,'4':4,'5':5,'7':7,'8':8,'11':11,'Н':0,'Б':0,'ПУСТО':0,'А':0,'О':0,'БС':0,'Р':0,'В':0,'К':8,'П':0,'У':0,'УО':0,'ВК':0,'ПК':0,'РВ*1,5':12,'РП*1,5':12,'РВК*1,5':12,'РПК*1,5':12};
  return Object.prototype.hasOwnProperty.call(map,letter) ? map[letter] : 0;
}
function TSR_getDisplayByTypeAndLetter_(typeValue, letterValue, digitValue) {
  const type = String(typeValue || '').trim().toUpperCase();
  const letter = String(letterValue || '').trim().toUpperCase();
  const digit = String(digitValue || '').trim();
  if (!letter) return '';
  if (type === 'ГПХ') {
    if (letter === 'Я') return ['2','4'].includes(digit) ? digit : (digit ? 'Я\n'+digit : 'Я');
    const map = {'РД':'РД','Н':'Н','Б':'0','ПУСТО':'Пусто','А':'0','О':'0','БС':'0','Р':'0','В':'В','8':'0','К':'0','П':'П','У':'0','ВК':'0','ПК':'0','РВ*1,5':'0','РП*1,5':'0','РВК*1,5':'0','РПК*1,5':'0'};
    return Object.prototype.hasOwnProperty.call(map,letter) ? map[letter] : '';
  }
  if (letter === 'ПУСТО') return 'Пусто';
  return ['2','4','5','7','8','11','Н','Б','А','О','БС','Р','В','К','П','У','УО','ВК','ПК','РВ*1,5','РП*1,5','РВК*1,5','РПК*1,5'].includes(letter) ? letter : '';
}
function hrSqlCode(td,c){const g=td==='ГПХ';const allowed=g?['2','4','10','11','Н','РД','В','П']:['Н','Б','У','А','О','БС','Р','В','2','4','5','7','8','11','К','П','УО','ВК','ПК','РВ*1,5','РП*1,5','РВК*1,5','РПК*1,5'];if(!allowed.includes(c))hrSqlFail('Недопустимый код: '+c);return g&&['2','4','10','11'].includes(c)?['Я',c]:[c,c];}
function hrSqlGphPayout(payDog,hours){return Math.round((Number(payDog)||0)*(Number(hours)||0)/248*100)/100;}
function hrSqlPaymentAmount(value){
 const raw=String(value??'').trim();
 if(!/^\d{1,12}(?:[.,]\d{1,2})?$/.test(raw))hrSqlFail('Введите неотрицательную сумму (до двух знаков после запятой)');
 return Number(raw.replace(',','.'));
}
async function hrSqlSyncGphPayouts(db,t,m,d){
 const report=await hrSqlReport(db,t,m,d);
 const roster=hrSqlRoster(t,d,m);
 for(let i=0;i<report.rows.length;i++){
  const r=report.rows[i];
  if(hrSqlNorm(r.type)!=='гпх')continue;
  await db.query('UPDATE hr.timesheet_payments SET payout=$3 WHERE timesheet_id=$1 AND employee_id=$2',[d.id,roster[i].id,hrSqlGphPayout(r.payDog,r.totalHours)]);
 }
}
async function hrSqlReport(db,t,m,d){let cells=await hrSqlCells(db,d),pay=d?(await db.query('SELECT * FROM hr.timesheet_payments WHERE timesheet_id=$1',[d.id])).rows:[];let rows=hrSqlRoster(t,d,m).map(e=>{let p=pay.find(x=>String(x.employee_id)===String(e.id))||{},r={fio:e.fio,input_locked:e.input_locked===true,termination_date:e.termination_date||null,position:e.position||'',org:e.org,group:e.grp,type:e.td,object:t.object,month:m,days:{},totalDays:0,totalHours:0,totalDays1:0,totalDays2:0,totalHours1:0,totalHours2:0,payDog:Number(p.pay_dog)||0,reward:Number(p.reward)||0,payout:Number(p.payout)||0,komandDays:0,vacationDays:0,unpaidDays:0,sickDays:0,progulDays:0};for(const c of cells.filter(x=>String(x.employee_id)===String(e.id))){let n=+c.day.slice(-2),letter=c.letter||c.day_code,digit=c.digit||c.day_code,h=TSR_getHoursByTypeAndLetter_(e.td,letter,digit),worked=e.td==='ГПХ'?letter==='Я'&&h>0:['2','4','5','7','8','11','К','РВ*1,5','РП*1,5','РВК*1,5','РПК*1,5'].includes(letter),half=n<=15?1:2;r.days[n]={letter,digit,type:e.td,code:c.day_code,display:TSR_getDisplayByTypeAndLetter_(e.td,letter,digit)};r.totalHours+=h;r['totalHours'+half]+=h;if(worked){r.totalDays++;r['totalDays'+half]++;}let stat={К:'komandDays',О:'vacationDays',БС:'unpaidDays',Б:'sickDays',П:'progulDays'}[letter];if(stat&&e.td==='ТД')r[stat]++;}if(hrSqlNorm(e.td)==='гпх'&&d?.status!=='Утверждено')r.payout=hrSqlGphPayout(r.payDog,r.totalHours);return r;});return {rows,monthLabel:m,daysInMonth:hrSqlDays(m),object:t.object,org:t.legal_entity,group:t.group_name,type:t.td_type};}
async function hrSqlLog(db,d,s,action,comment){await db.query('INSERT INTO hr.approval_history(timesheet_id,revision,stage,login,fio,action,comment) VALUES($1,$2,$3,$4,$5,$6,$7)',[d.id,d.revision,String(s.step??''),s.login,s.fio,action,comment||'']);}
app.post('/hr/timesheet/v2',async(req,res)=>{let db;try{const key=process.env.HR_API_KEY||'',got=String(req.get('X-HR-API-KEY')||'');if(key.length<24||Buffer.byteLength(got)!==Buffer.byteLength(key)||!crypto.timingSafeEqual(Buffer.from(key),Buffer.from(got)))hrSqlFail('Нет доступа',403);db=await pool.connect();const u=await getAuthenticatedFtUser(req,db);if(!u)hrSqlFail('Войдите заново',401);let l=hrSqlNorm(u.login),{op,p={},refs={}}=req.body||{};if(p.login&&hrSqlNorm(p.login)!==l)hrSqlFail('Другой пользователь',403);if(op==='verifyRefs'){if(['hrSetupInitApproversV4','hrSetupSaveApproversV4','hrSetupUpdateApproversV4'].includes(p.target)&&l!=='h_r')hrSqlFail('Только HR',403);if(p.target==='hrWFSubmitV5'&&l!=='h_r'&&!(await db.query('SELECT 1 FROM hr.templates WHERE id=$1 AND active IS TRUE AND lower(trim(responsible_login))=$2',[Number(p.id)||0,l])).rowCount)hrSqlFail('Нет доступа',403);return res.json({ok:true});}await db.query('BEGIN');await db.query('SELECT pg_advisory_xact_lock(872609)');let templates=await hrSqlTemplates(db),docs=await hrSqlDocs(db),today=hrSqlToday(),cur=today.slice(0,7),t=templates.find(x=>x.id===Number(p.id||p.template_id)),m=p.month?hrSqlMonth(p.month):cur,d=t&&docs.find(x=>Number(x.template_id)===t.id&&x.month_key===m),out;
await hrSqlLoadTerminations(db,templates);
// Должности из СПР: только отображение, без изменения состава/истории табеля.
if(['hrInputLoadTemplate','getTimeSheetData','hrGeneralLoadV1','hrSetupGetApproversV4','hrSetupUpdateApproversV4','hrWFDecisionV5'].includes(op)&&Array.isArray(refs.employees)){
 const employeeKey=e=>JSON.stringify([e.fio,e.org,e.grp,e.td].map(v=>String(v??'').trim()));
 const positions=new Map(), ambiguous=new Set();
 for(const e of refs.employees){const k=employeeKey(e),v=String(e.position??'').trim();if(positions.has(k)&&positions.get(k)!==v)ambiguous.add(k);else positions.set(k,v);}
 for(const template of templates)for(const e of template.people){const k=employeeKey(e);e.position=ambiguous.has(k)?'':(positions.get(k)||'');}
 for(const doc of docs)if(Array.isArray(doc.employee_roster))for(const e of doc.employee_roster){const k=employeeKey(e);if(!e.position&&!ambiguous.has(k)&&positions.has(k))e.position=positions.get(k);}
}
const hr=()=>{if(l!=='h_r')hrSqlFail('Только HR',403)};const owner=()=>{if(!t||!hrSqlOwner(t,l))hrSqlFail('Нет доступа к табелю',403)};const visible=async()=>{if(!t)hrSqlFail('Табель не найден',404);let x=await hrSqlDoc(db,t,m,d,l);if(!hrSqlVisible(t,x,l,refs.logins))hrSqlFail('Нет доступа',403);return x;};const writable=()=>{if(responsibleBlocked)hrSqlFail('Заполнение этого табеля заблокировано отделом кадров',403);if(d&&!['Черновик','Возвращено'].includes(d.status))hrSqlFail('Табель закрыт согласованием');};
// Индивидуальная блокировка шаблона; операции сериализованы advisory lock.
const responsibleBlocked=!!t?.input_blocked&&l!=='h_r';
// Исключение только для декабря 2026: HR может исправлять табель до окончательного утверждения.
const hrMayCorrect=async()=>l==='h_r'&&m==='2026-12'&&d?.status==='На согласовании';
// Суммы ГПХ: HR до своего согласования; дни сохраняют прежние ограничения.
const hrMayEditPayments=async()=>{
 if(l!=='h_r'||!t||hrSqlNorm(t.td_type)!=='гпх'||d?.status==='Утверждено')return false;
 if(!d||['Черновик','Возвращено'].includes(d.status))return true;
 if(d.status!=='На согласовании')return false;
 const x=await hrSqlDoc(db,t,m,d,l);
 return x.step===1&&x.can_act;
};

const pub=x=>({id:x.id,name:x.name,object:x.object,legal_entity:x.legal_entity,group_name:x.group_name,td_type:x.td_type,responsible_login:x.responsible_login,employee_count:x.employee_count,approvers:x.approvers,active:'Да',input_blocked:x.input_blocked===true});
if(op==='hrInputControlGet'){hr();if(!t)hrSqlFail('Шаблон не найден',404);out={ok:true,blocked:t.input_blocked===true};}
else if(op==='hrInputControlSet'){hr();if(!t)hrSqlFail('Шаблон не найден',404);if(typeof p.blocked!=='boolean')hrSqlFail('Некорректный режим');await db.query('UPDATE hr.templates SET input_blocked=$2,updated_at=now() WHERE id=$1',[t.id,p.blocked]);out={ok:true,blocked:p.blocked};}
else if(op==='hrSetupInitApproversV4'){hr();out={ok:true,employees:refs.employees,objects:refs.objects,responsibles:(await db.query('SELECT login FROM public.users WHERE is_active IS TRUE AND login IS NOT NULL ORDER BY login')).rows.map(x=>x.login),templates:templates.map(pub),accessRequests:await hrSqlPending(db)};}
else if(op==='hrSetupGetApproversV4'){hr();if(!t)hrSqlFail('Шаблон не найден');out={ok:true,template:{...pub(t),employees:t.people.map(e=>e.fio),employee_refs:t.people}};}
else if(['hrSetupSaveApproversV4','hrSetupUpdateApproversV4'].includes(op)){
  hr();
  const updating=op==='hrSetupUpdateApproversV4';
  if(updating&&!t)hrSqlFail('Шаблон не найден');
  const name=String(p.name||'').trim(),object=String(p.object||'').trim(),responsible=hrSqlNorm(p.responsible_login);
  if(!Array.isArray(p.employees))hrSqlFail('Некорректный список сотрудников');
  const names=[...new Map(p.employees.map(e=>[typeof e==='string'?e:JSON.stringify([e.fio,e.org,e.grp,e.td]),e])).values()];
  if(!name||!refs.objects.includes(object)||(!updating&&!names.length)||!responsible)hrSqlFail('Заполните название, объект, сотрудников и ответственного');
  if(!(await db.query('SELECT 1 FROM public.users WHERE is_active IS TRUE AND lower(trim(login))=$1',[responsible])).rowCount)hrSqlFail('Ответственный не найден');
  let list=refs.signers;if(!Array.isArray(list))hrSqlFail('Назначьте согласующих');
  if(responsible==='h_r')list=list.filter(s=>s.role!=='Ответственное лицо');
  if(list.filter(s=>s.role==='Ответственное лицо').length!==(responsible==='h_r'?0:1)||list.filter(s=>s.role==='Отдел кадров').length!==1||list.filter(s=>s.role==='Управляющий директор').length!==1)hrSqlFail('Назначьте согласующих');
  const existing=updating?docs.filter(x=>Number(x.template_id)===t.id):[];
  if(existing.length){
    // HR может менять название, состав, ответственного и согласующих действующего шаблона.
    // Маршруты уже отправленных документов остаются в hr.timesheets.signers.
    if(object!==t.object||String(p.legal_entity||'')!==String(t.legal_entity||'')||String(p.group_name||'')!==String(t.group_name||'')||String(p.td_type||'')!==String(t.td_type||''))hrSqlFail('В шаблоне с табелями нельзя менять объект, юрлицо, группу и тип договора.');
  }
  const sameRoster=updating&&names.length===t.people.length&&names.every((item,i)=>{
    const e=t.people[i];
    return typeof item==='string'?(item===e.fio&&t.people.filter(x=>x.fio===item).length===1):['fio','org','grp','td'].every(k=>String(item[k]??'')===String(e[k]??''));
  });
  if(existing.length&&sameRoster){
    // Без изменения состава не переписываем месячные снимки и связи сотрудников.
    await db.query('UPDATE hr.templates SET name=$2,responsible_login=$3,signers=$4::jsonb,updated_at=now() WHERE id=$1',[t.id,name,responsible,JSON.stringify(list)]);
    out={ok:true,id:t.id,employee_count:t.people.length,retained_current_count:0,removed_current_count:0,templates:(await hrSqlTemplates(db)).map(pub)};
  }else{
  const nextPeople=[];
  for(const item of names){
    const n=typeof item==='string'?item:item.fio;
    const matches=e=>e.fio===n&&(!p.legal_entity||e.org===p.legal_entity)&&(!p.group_name||e.grp===p.group_name)&&(!p.td_type||e.td===p.td_type)&&(typeof item==='string'||(e.org===item.org&&e.grp===item.grp&&e.td===item.td));
    let hits=(refs.employees||[]).filter(matches);
    if(updating)hits.push(...t.people.filter(matches));
    hits=[...new Map(hits.map(e=>[JSON.stringify([e.fio,e.org,e.grp,e.td]),e])).values()];
    if(hits.length!==1)hrSqlFail('Уточните сотрудника и организацию в СПР: '+n);
    const e=hits[0];
    const eid=(await db.query(`INSERT INTO hr.employees(fio,legal_entity,group_name,td_type) VALUES($1,$2,$3,$4) ON CONFLICT(fio,legal_entity,group_name,td_type) DO UPDATE SET fio=EXCLUDED.fio RETURNING id`,[n,e.org,e.grp,e.td])).rows[0].id;
    if(!nextPeople.some(x=>String(x.id)===String(eid)))nextPeople.push({id:eid,fio:n,org:e.org,grp:e.grp,td:e.td,position:e.position||''});
  }
  let id,retainedCurrent=0,removedCurrent=0;
  if(updating){
    id=t.id;
    if(existing.length){
      // Месячный снимок хранится на самом табеле; внешние ключи и записи дней сохраняются.
      if(!Object.prototype.hasOwnProperty.call(existing[0],'employee_roster'))await db.query('ALTER TABLE hr.timesheets ADD COLUMN IF NOT EXISTS employee_roster jsonb');
      for(const doc of existing){
        const oldPeople=hrSqlRoster(t,doc);
        const closed=!['Черновик','Возвращено'].includes(doc.status);
        let roster;
        if(doc.month_key<cur||closed){
          // Не меняем состав исторических/согласуемых документов; удалённые строки становятся только для чтения.
          const active=new Set(nextPeople.map(e=>String(e.id)));
          roster=oldPeople.map(e=>({...e,input_locked:e.input_locked===true||!active.has(String(e.id))}));
        }else if(doc.month_key===cur){
          const data=(await db.query(`SELECT employee_id FROM hr.timesheet_days WHERE timesheet_id=$1 UNION SELECT employee_id FROM hr.timesheet_payments WHERE timesheet_id=$1`,[doc.id])).rows;
          const result=hrSqlMergeCurrentRoster(oldPeople,nextPeople,new Set(data.map(e=>String(e.employee_id))));
          roster=result.people;retainedCurrent=result.retained;removedCurrent=result.removed;
        }else{
          // На будущие месяцы действует новый состав.
          roster=nextPeople;
        }
        await db.query('UPDATE hr.timesheets SET employee_roster=$2::jsonb WHERE id=$1',[doc.id,JSON.stringify(roster)]);
      }
    }else{
      await db.query('UPDATE hr.templates SET name=$2,object=$3,legal_entity=$4,group_name=$5,td_type=$6,responsible_login=$7,signers=$8::jsonb,updated_at=now() WHERE id=$1',[id,name,object,p.legal_entity||'',p.group_name||'',p.td_type||'',responsible,JSON.stringify(list)]);
    }
    await db.query('DELETE FROM hr.template_employees WHERE template_id=$1',[id]);
    await db.query('UPDATE hr.templates SET name=$2,responsible_login=$3,signers=$4::jsonb,updated_at=now() WHERE id=$1',[id,name,responsible,JSON.stringify(list)]);
  }else{
    id=(await db.query('INSERT INTO hr.templates(name,object,legal_entity,group_name,td_type,responsible_login,signers,created_by) VALUES($1,$2,$3,$4,$5,$6,$7::jsonb,$8) RETURNING id',[name,object,p.legal_entity||'',p.group_name||'',p.td_type||'',responsible,JSON.stringify(list),l])).rows[0].id;
  }
  for(const [position,e] of nextPeople.entries())await db.query('INSERT INTO hr.template_employees(template_id,employee_id,sort_order) VALUES($1,$2,$3)',[id,e.id,position+1]);
  out={ok:true,id:Number(id),employee_count:nextPeople.length,retained_current_count:retainedCurrent,removed_current_count:removedCurrent,templates:(await hrSqlTemplates(db)).map(pub)};
  }
}
else if(op==='hrSetupDelete'){
  hr();
  if(!t)hrSqlFail('Шаблон не найден',404);
  // Полное удаление выбранного шаблона и его локальных данных в общей транзакции HR.
  // Справочник сотрудников и документы во внешних системах не удаляются.
  const args=[t.id];
  const targetDocs='SELECT id FROM hr.timesheets WHERE template_id=$1';
  const hasKedo=(await db.query("SELECT to_regclass('hr.kedo_timesheet_jobs') IS NOT NULL AS present")).rows[0].present;
  if(hasKedo){
    const jobs=(await db.query('SELECT id,state FROM hr.kedo_timesheet_jobs WHERE timesheet_id IN ('+targetDocs+') FOR UPDATE',args)).rows;
    if(jobs.some(j=>j.state==='SENDING'))hrSqlFail('Табель отправляется в КЭДО. Повторите удаление после завершения отправки.',409);
    await db.query('DELETE FROM hr.kedo_timesheet_jobs WHERE timesheet_id IN ('+targetDocs+')',args);
  }
  await db.query('DELETE FROM hr.access_requests WHERE template_id=$1',args);
  await db.query('DELETE FROM hr.approval_history WHERE timesheet_id IN ('+targetDocs+')',args);
  await db.query('DELETE FROM hr.timesheet_payments WHERE timesheet_id IN ('+targetDocs+')',args);
  await db.query('DELETE FROM hr.timesheet_days WHERE timesheet_id IN ('+targetDocs+')',args);
  const removedDocs=await db.query('DELETE FROM hr.timesheets WHERE template_id=$1',args);
  await db.query('DELETE FROM hr.template_employees WHERE template_id=$1',args);
  const removedTemplate=await db.query('DELETE FROM hr.templates WHERE id=$1',args);
  if(removedTemplate.rowCount!==1)hrSqlFail('Шаблон не найден',404);
  out={ok:true,deleted_timesheets:removedDocs.rowCount,accessRequests:await hrSqlPending(db)};
}
else if(op==='hrInputAssignedInit'){out={ok:true,templates:templates.filter(x=>hrSqlOwner(x,l)).map(pub)};}
else if(op==='hrInputLoadTemplate'||op==='hrWFInputStateV6'){owner();let submitted=!!d&&!['Черновик','Возвращено'].includes(d.status),hrCanCorrect=await hrMayCorrect(),hrCanEditPayments=await hrMayEditPayments(),locked=submitted&&!hrCanCorrect,complete=await hrSqlCompleteness(db,t,m,d);if(op==='hrWFInputStateV6')out={ok:true,status:d?.status||'Черновик',submitted,workflow_locked:locked,hr_can_correct:hrCanCorrect,hr_can_edit_payments:hrCanEditPayments,input_blocked:responsibleBlocked,can_submit:!responsibleBlocked&&!submitted&&hrSqlCanSubmitCompleteness(l,complete),completeness:complete};else{let saved={},people=hrSqlRoster(t,d,m);for(const c of await hrSqlCells(db,d)){let e=people.find(e=>String(e.id)===String(c.employee_id));if(e)(saved[e.fio]??={})[c.day]=c.day_code;}let grants=await hrSqlGrants(db,t,l,m,today);
 const paymentRows=hrSqlNorm(t.td_type)==='гпх'?(await hrSqlReport(db,t,m,d)).rows:[];
 const savedPayments=Object.fromEntries(paymentRows.map((r,i)=>[String(people[i].id),{payDog:r.payDog,reward:r.reward,payout:r.payout,totalHours:r.totalHours}]));
 out={ok:true,template:{...pub(t),employee_count:people.length,employees:people,employee_names:people.map(e=>e.fio),saved_codes:saved,saved_payments:savedPayments},today,editable_dates:hrSqlEditable(m,today),special_access:grants.dates,special_access_grants:grants.grants,input_blocked:responsibleBlocked,workflow_locked:locked,hr_can_correct:hrCanCorrect,hr_can_edit_payments:hrCanEditPayments,workflow_status:d?.status||'Черновик'};}}
else if(op==='hrInputSaveAssigned'){owner();
 const paymentInput=p.payments===undefined?[]:p.payments;
 if(!Array.isArray(paymentInput))hrSqlFail('Некорректные суммы');
 if(paymentInput.length&&!(await hrMayEditPayments()))hrSqlFail('Редактирование сумм доступно только HR до его согласования',403);
 if(!Array.isArray(p.people||[]))hrSqlFail('Некорректные дни');
 if((p.people||[]).length&&!(await hrMayCorrect()))writable();
 const paymentChanges=[],paymentSeen=new Set();
 for(const item of paymentInput){
  const id=String(item?.employee_id??''),e=hrSqlRoster(t,d,m).find(x=>String(x.id)===id);
  if(!e||e.input_locked===true||hrSqlNorm(e.td)!=='гпх'||paymentSeen.has(id))hrSqlFail('Сотрудник ГПХ недоступен или дублируется',403);
  paymentSeen.add(id);
  paymentChanges.push({id:e.id,payDog:hrSqlPaymentAmount(item.payDog),reward:hrSqlPaymentAmount(item.reward)});
 }
 let edit=hrSqlEditable(m,today),grants=await hrSqlGrants(db,t,l,m,today),seen=new Set(),changes=[];for(const person of p.people||[]){const matches=hrSqlRoster(t,d,m).filter(x=>x.fio===person.fio);if(matches.length!==1)hrSqlFail('Сотрудник не найден или ФИО неоднозначно');let e=matches[0];if(e.input_locked===true)hrSqlFail('Сотрудник исключён из состава. Его данные закрыты для изменения',403);for(const cell of person.days||[]){let date=hrSqlDate(cell.date),code=String(cell.code||'');if(!date.startsWith(m)||(date>today&&!edit[date])||(l!=='h_r'&&!edit[date]&&!grants.dates[date]))hrSqlFail('Дата закрыта: '+date);let k=e.id+'|'+date;if(seen.has(k))hrSqlFail('Дубли');seen.add(k);if(cell.clear===true){
  if(cell.code!=='')hrSqlFail('Для очистки нужен пустой код');
  changes.push({e,date,code:'',clear:true});
 }else{
  let [letter,digit]=hrSqlCode(e.td,code);changes.push({e,date,code,letter,digit});
 }}}if(!changes.length&&!paymentChanges.length)hrSqlFail('Нет изменений');if(changes.length)await hrSqlValidateTerminations(db,t,changes);d=await hrSqlEnsure(db,t,m,l);let old=await hrSqlCells(db,d),inserted=0,updated=0,deleted=0,unchanged=0;for(const c of changes){let prior=old.find(x=>String(x.employee_id)===String(c.e.id)&&x.day===c.date);
 if(c.clear){
   if(!prior){unchanged++;continue;}
   const result=await db.query('DELETE FROM hr.timesheet_days WHERE timesheet_id=$1 AND employee_id=$2 AND work_date=$3::date',[d.id,c.e.id,c.date]);
   if(result.rowCount)deleted++;else unchanged++;
   continue;
 }
 if(prior?.day_code===c.code){unchanged++;continue;}await db.query(`INSERT INTO hr.timesheet_days(timesheet_id,employee_id,work_date,day_code,hours,letter,digit,updated_by) VALUES($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT(timesheet_id,employee_id,work_date) DO UPDATE SET day_code=EXCLUDED.day_code,hours=EXCLUDED.hours,letter=EXCLUDED.letter,digit=EXCLUDED.digit,updated_by=EXCLUDED.updated_by,updated_at=now()`,[d.id,c.e.id,c.date,c.code,TSR_getHoursByTypeAndLetter_(c.e.td,c.letter,c.digit),c.letter,c.digit,l]);prior?updated++:inserted++;}
 for(const a of paymentChanges){
  const result=await db.query('UPDATE hr.timesheet_payments SET pay_dog=$3,reward=$4 WHERE timesheet_id=$1 AND employee_id=$2',[d.id,a.id,a.payDog,a.reward]);
  if(!result.rowCount)await db.query('INSERT INTO hr.timesheet_payments(timesheet_id,employee_id,pay_dog,reward,payout) VALUES($1,$2,$3,$4,0)',[d.id,a.id,a.payDog,a.reward]);
 }
 if(hrSqlNorm(t.td_type)==='гпх')await hrSqlSyncGphPayouts(db,t,m,d);
 out={ok:true,inserted,updated,deleted,unchanged,total:changes.length,payments_saved:paymentChanges.length};}
else if(op==='hrWFSubmitV5'){owner();writable();if(m>cur)hrSqlFail('Будущий месяц');let complete=await hrSqlCompleteness(db,t,m,d);if(!hrSqlCanSubmitCompleteness(l,complete))hrSqlFail(complete.duplicate_count>0?'В табеле есть дубли':'Заполните хотя бы одну ячейку табеля');let list=t.signers||[],r=list.find(s=>s.role==='Ответственное лицо'),h=list.find(s=>s.role==='Отдел кадров'),b=list.find(s=>s.role==='Управляющий директор');let hrOwner=hrSqlNorm(t.responsible_login)==='h_r';if((!hrOwner&&!r)||!h||!b)hrSqlFail('Настройте согласующих');let extras=list.filter(s=>!['Ответственное лицо','Отдел кадров','Управляющий директор'].includes(s.role)),ordered=hrOwner?[h,...extras,b]:[r,h,...extras,b],signers=ordered.map(s=>({fio:s.fio,name:s.short_name,login:s===h?'h_r':refs.logins?.[hrSqlNameKey(s.fio)]||refs.logins?.[hrSqlNameKey(s.short_name)]||'',step:s===r?0:s===h?1:s===b?3:2}));if(signers.some(s=>!s.login)||new Set(signers.map(s=>s.login)).size!==signers.length||signers[0].login!==hrSqlNorm(t.responsible_login)||signers.at(-1).login!=='k_ermek')hrSqlFail('Проверьте ТабельЛогиныСогласующих и ответственного');for(const s of signers)if(!(await db.query('SELECT 1 FROM public.users WHERE is_active IS TRUE AND lower(trim(login))=$1',[s.login])).rowCount)hrSqlFail('Неактивный согласующий: '+s.name);let rev=d?.status==='Возвращено'?Number(d.revision)+1:1;d=await hrSqlEnsure(db,t,m,l);d=(await db.query(`UPDATE hr.timesheets SET status='На согласовании',signers=$2::jsonb,revision=$3,submitted_by=$4,submitted_at=now(),return_reason=NULL WHERE id=$1 RETURNING *`,[d.id,JSON.stringify(signers),rev,l])).rows[0];if(l!==signers[0].login)await hrSqlLog(db,d,{login:l,fio:'Жамангарина Рахат Жигеровна'},'HR отправил','');await hrSqlLog(db,d,signers[0],l===signers[0].login?'Ответственный отправил':'Автосогласование ответственного',l===signers[0].login?'Подтверждение при отправке':'Автоматически при отправке HR; личного согласования не было');out={ok:true};}
else if(op==='hrWFDecisionV5'){let x=await visible();if(!x.can_act)hrSqlFail('Не ваш этап согласования',403);let s=x.signers.find(s=>s.login===l),comment=String(p.comment||'').trim();if(p.action==='return'){if(!comment)hrSqlFail('Укажите причину возврата');await hrSqlLog(db,d,s,'Возвращено',comment);await db.query("UPDATE hr.timesheets SET status='Возвращено',return_reason=$2,updated_at=now() WHERE id=$1",[d.id,comment]);}else if(p.action==='approve'){await hrSqlLog(db,d,s,s.step===3?'Утверждено':'Согласовано','');if(s.step===3){if(hrSqlNorm(t.td_type)==='гпх')await hrSqlSyncGphPayouts(db,t,m,d);await db.query("UPDATE hr.timesheets SET status='Утверждено',approved_at=now(),updated_at=now() WHERE id=$1",[d.id]);await hrKedoQueue(db,t,m,d);}else await db.query('UPDATE hr.timesheets SET updated_at=now() WHERE id=$1',[d.id]);}else hrSqlFail('Неверное действие');out={ok:true};}
// История открытия печати отдельно по шаблону и месяцу, без изменения статусов согласования.
else if(op==='hrWFDetailV5'&&p.print_action!==undefined){
  if(!p.id||!p.month||!t)hrSqlFail('Выберите конкретный табель',404);
  if(!d&&m!==cur)hrSqlFail('Табель за выбранный месяц не найден',404);
  await visible();
  if(!['list','add'].includes(p.print_action))hrSqlFail('Неизвестное действие с историей печати');
  if(!(await db.query("SELECT to_regclass('hr.timesheet_print_history') IS NOT NULL AS present")).rows[0]?.present)hrSqlFail('Сначала выполните SQL-скрипт hr_timesheet_print_history.sql.txt',409);
  if(p.print_action==='add'){
    // Автор — только из проверенной сервером сессии; дата и время — с сервера БД.
    const entry=(await db.query(
      `INSERT INTO hr.timesheet_print_history(template_id,month,template_name,printer_login)
       VALUES($1,$2::date,$3,$4) RETURNING id`,[t.id,m+'-01',t.name,l])).rows[0];
    out={ok:true,id:entry.id};
  }else{
    const print_history=(await db.query(`SELECT id,printer_login AS login,
      to_char(created_at AT TIME ZONE 'Asia/Almaty','DD.MM.YYYY') AS date,
      to_char(created_at AT TIME ZONE 'Asia/Almaty','HH24:MI:SS') AS time
      FROM hr.timesheet_print_history WHERE template_id=$1 AND month=$2::date
      ORDER BY created_at DESC,id DESC`,[t.id,m+'-01'])).rows;
    out={ok:true,print_history};
  }
}
// Общая история комментариев по шаблону, независимо от выбранного месяца.
else if(op==='hrWFDetailV5'&&p.comment_action!==undefined){
  if(!p.id||!p.month||!t)hrSqlFail('Выберите конкретный табель',404);
  if(!d&&m!==cur)hrSqlFail('Табель за выбранный месяц не найден',404);
  if(!hrSqlCommentVisible(t,l,refs.logins))hrSqlFail('Нет доступа к комментариям этого табеля',403);
  if(!['list','add'].includes(p.comment_action))hrSqlFail('Неизвестное действие с комментариями');
  if(!(await db.query("SELECT to_regclass('hr.timesheet_comments') IS NOT NULL AS present")).rows[0]?.present)hrSqlFail('Сначала выполните SQL-скрипт hr_timesheet_comments.sql',409);
  if(p.comment_action==='add'){
    const comment=typeof p.comment==='string'?p.comment.trim():'';
    if(!comment||comment.length>2000)hrSqlFail('Введите комментарий от 1 до 2000 символов');
    // Если это виртуальный черновик, сохраняем его, чтобы история комментариев была доступна и в следующих месяцах.
    if(!d)await hrSqlEnsure(db,t,m,l);
    await db.query(`INSERT INTO hr.timesheet_comments(template_id,month,author_login,comment)
      VALUES($1,$2::date,$3,$4)`,[t.id,m+'-01',l,comment]);
  }
  const comments=(await db.query(`SELECT id,author_login AS login,comment,to_char(month,'YYYY-MM') AS month,
    to_char(created_at AT TIME ZONE 'Asia/Almaty','DD.MM.YYYY HH24:MI:SS') AS at
    FROM hr.timesheet_comments WHERE template_id=$1
    ORDER BY created_at,id`,[t.id])).rows;
  out={ok:true,comments};
}
else if(op==='hrWFResolveV5'||op==='hrWFDetailV5'){if(!t){let matches=templates.filter(x=>x.object===p.object&&x.legal_entity===p.org&&x.group_name===p.group&&x.td_type===p.type);if(matches.length===1){t=matches[0];d=docs.find(x=>Number(x.template_id)===t.id&&x.month_key===m);}}out={ok:true,document:await visible()};}
else if(op==='hrWFQueueV5'&&p.monitor===true){out=await hrSqlMonitor(db,templates,docs,today,cur,l,refs.logins);}
else if(op==='hrWFQueueV5'||op==='getTimeSheetInitData'){let documents=[];for(const t of templates){let ds=docs.filter(d=>Number(d.template_id)===t.id);if(!ds.some(d=>d.month_key===cur))ds.push({month_key:cur,status:'Черновик'});for(const d of ds){let x=await hrSqlDoc(db,t,d.month_key,d.id?d:null,l);if(hrSqlVisible(t,x,l,refs.logins))documents.push({...x,employee_count:hrSqlRoster(t,d.id?d:null,d.month_key).length,can_comment:hrSqlCommentVisible(t,l,refs.logins)});}}documents.sort((a,b)=>b.month.localeCompare(a.month)||a.name.localeCompare(b.name,'ru'));if(op==='hrWFQueueV5')out={ok:true,documents,count:documents.filter(x=>x.can_act).length};else{let rows=documents.map(x=>({object:x.object,month:x.month,org:x.org,group:x.group,type:x.type}));let values=k=>[...new Set(rows.map(x=>x[k]).filter(Boolean))].sort();out={rows,objects:values('object'),months:values('month'),orgs:values('org'),groups:values('group'),types:values('type')};}}
else if(op==='getTimeSheetData'){if(!p.id&&!p.template_id){let matches=templates.filter(x=>x.object===p.object&&x.legal_entity===p.org&&x.group_name===p.group&&x.td_type===p.type);if(matches.length!==1)hrSqlFail('Выберите конкретный табель');t=matches[0];d=docs.find(x=>Number(x.template_id)===t.id&&x.month_key===m);}await visible();out=await hrSqlReport(db,t,m,d);}
else if(op==='hrAccessRequestCreate'){owner();if(responsibleBlocked)hrSqlFail('Заполнение этого табеля заблокировано отделом кадров',403);if(hrSqlNorm(t.responsible_login)!==l)hrSqlFail('Только ответственный');let from=hrSqlDate(p.date_from),to=hrSqlDate(p.date_to),reason=String(p.reason||'').trim();if(from>to||to>today||from.slice(0,7)!==to.slice(0,7)||!reason)hrSqlFail('Проверьте даты и причину');let id=(await db.query(`INSERT INTO hr.access_requests(template_id,month,template_name,object,requested_by,requester_login,date_from,date_to,reason,status) VALUES($1,$2,$3,$4,$5,$5,$6,$7,$8,'Новый') RETURNING id`,[t.id,from.slice(0,7)+'-01',t.name,t.object,l,from,to,reason])).rows[0].id;out={ok:true,id};}
else if(['hrAccessRequestApprove','hrAccessRequestReject'].includes(op)){hr();let approve=op==='hrAccessRequestApprove',deadline=approve?new Date(String(p.deadline)+'+05:00'):null;if(approve&&(!Number.isFinite(deadline.getTime())||deadline<=new Date()))hrSqlFail('Укажите будущий дедлайн');let r=await db.query(`UPDATE hr.access_requests SET status=$2,deadline=$3,decided_by=$4,decided_at=now() WHERE id=$1 AND status='Новый'`,[p.id,approve?'Разрешено':'Отклонено',deadline,l]);if(!r.rowCount)hrSqlFail('Запрос уже обработан или не найден');out={ok:true,requests:await hrSqlPending(db)};}
else if(op==='hrGeneralMonthsV1'||op==='hrGeneralLoadV1'){if(!['h_r','k_ermek','v_shevchenko','k_talimzhan','a_symbat','b_erkin'].includes(l)&&!templates.some(t=>hrSqlOwner(t,l)))hrSqlFail('Нет доступа',403);if(op==='hrGeneralMonthsV1')out={ok:true,months:[...new Set([cur,...docs.map(d=>d.month_key)])].sort().reverse()};else{let rows=[];for(const t of templates){let d=docs.find(x=>Number(x.template_id)===t.id&&x.month_key===m);let r=await hrSqlReport(db,t,m,d);for(const x of r.rows)rows.push({...x,template_id:t.id,name:t.name,status:d?.status==='Черновик'||!d?'На заполнении':d.status});}out={ok:true,month:m,daysInMonth:hrSqlDays(m),rows,documents_count:templates.length,warnings:[]};}}
else hrSqlFail('Неизвестная операция');await db.query('COMMIT');res.json(out);
}catch(e){if(db)await db.query('ROLLBACK').catch(()=>{});if(!e.hrStatus)console.error('HR SQL V2',e.message);res.status(e.hrStatus||500).json({ok:false,error:e.hrStatus?e.message:'Ошибка базы табеля'});}finally{if(db)db.release();}});


// HR KEDO: immutable approved snapshot, durable queue, no automatic duplicate POST.
const hrKedoEnabled=()=>process.env.KEDO_TIMESHEET_ENABLED==='true';
let hrKedoBusy=false;
async function hrKedoQueue(db,t,m,d){
 if(!hrKedoEnabled())return;
 const x=await hrSqlDoc(db,t,m,{...d,status:'Утверждено'},'');
 if(!x.signers.length||x.signers.some(s=>!s.approved))throw Error('HR_KEDO_INCOMPLETE_APPROVAL');
 const report=await hrSqlReport(db,t,m,d);
 await db.query(`INSERT INTO hr.kedo_timesheet_jobs(timesheet_id,revision,snapshot) VALUES($1,$2,$3::jsonb) ON CONFLICT(timesheet_id,revision) DO NOTHING`,[d.id,d.revision,JSON.stringify({report,name:t.name,signers:x.signers,history:x.history,month:m,number:'TS-'+d.id+'-'+d.revision,date:hrSqlToday().split('-').reverse().join('.')})]);
}
async function hrKedoPdf(s){
 const PDFDocument=require('pdfkit');
 const fs=require('fs');
 const font=process.env.KEDO_TIMESHEET_FONT||'/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf';
 if(!fs.existsSync(font))throw Error('HR_KEDO_FONT_MISSING');
 const doc=new PDFDocument({size:'A3',layout:'landscape',margin:24,autoFirstPage:false});
 const chunks=[];const finished=new Promise((resolve,reject)=>{doc.on('data',x=>chunks.push(x));doc.on('end',()=>resolve(Buffer.concat(chunks)));doc.on('error',reject);});
 const r=s.report,n=r.daysInMonth,gph=String(r.type).trim().toUpperCase()==='ГПХ';
 const cols=[['№',24],['ФИО',145],['Должность',115]];
 for(let i=1;i<=n;i++){cols.push([String(i),24]);if(i===15)cols.push(['1 пол.',32]);}
 cols.push(['2 пол.',32],['Дни',28],['Часы',32]);if(gph)cols.push(['Оплата',64],['Вознаграждение',74],['К выплате',64]);
 const factor=Math.min(1,(1190-48)/cols.reduce((a,c)=>a+c[1],0));cols.forEach(c=>c[1]*=factor);
 let y=0;const row=(values,header=false)=>{doc.fontSize(header?7:7);let h=Math.max(19,...values.map((v,i)=>doc.heightOfString(String(v??''),{width:cols[i][1]-4,align:(i===1||i===2)?'left':'center'})+6));if(y+h>doc.page.height-30){if(header)throw Error('HR_KEDO_HEADER_TOO_LARGE');page();}let x=24;values.forEach((v,i)=>{const w=cols[i][1];if(header)doc.rect(x,y,w,h).fillAndStroke('#eeeeee','#555555');else doc.rect(x,y,w,h).stroke('#555555');doc.fillColor('#111111').text(String(v??''),x+2,y+3,{width:w-4,align:(i===1||i===2)?'left':'center',lineBreak:true});x+=w;});y+=h;};
 const months=['Январь','Февраль','Март','Апрель','Май','Июнь','Июль','Август','Сентябрь','Октябрь','Ноябрь','Декабрь'];
 const monthKey=String(s.month||r.monthLabel||'');
 const monthMatch=/^(\d{4})-(0[1-9]|1[0-2])$/.exec(monthKey);
 const monthText=monthMatch?months[Number(monthMatch[2])-1]+' '+monthMatch[1]+' г.':monthKey;
 const title=gph?'Реестр предоставляемых работ-услуг по договору возмездного оказания услуг':'Табель учета рабочего времени';
 const page=()=>{
   doc.addPage();doc.font(font).fillColor('#111111');
   const left=24,labelW=90,valueW=180,tableW=cols.reduce((a,c)=>a+c[1],0);
   let top=24;
   const orgKey=String(r.org||'').trim().toLocaleLowerCase('ru').replace(/\s+/g,' ');
   const companies=new Map([
     ['сервис нс',['СЕРВИС НС','Сервис НС']],
     ['ск жилой дом',['СК Жилой дом','СК Жилой дом']],
     ['sapa asphalt',['Sapa asphalt','Sapa asphalt']]
   ]);
   const company=companies.get(orgKey);
   if(company){
     const boldFont=font.replace(/DejaVuSans\.ttf$/,'DejaVuSans-Bold.ttf');
     doc.font(boldFont!==font&&fs.existsSync(boldFont)?boldFont:font).fontSize(15);
     const companyLines=['«'+company[0]+'» Жауапкершілігі Шектеулі Серіктестігі','Товарищество с ограниченной ответственностью «'+company[1]+'»'];
     for(const line of companyLines){
       const h=doc.heightOfString(line,{width:doc.page.width-48,align:'center'});
       doc.text(line,left,top,{width:doc.page.width-48,align:'center'});
       top+=h+5;
     }
     top+=12;
     doc.font(font);
   }
   const titleX=left+labelW+valueW+16,titleW=tableW-labelW-valueW-32;
   doc.fontSize(12);
   const titleH=doc.heightOfString(title,{width:titleW,align:'center'});
   doc.text(title,titleX,top,{width:titleW,align:'center'});
   doc.fontSize(9);
   const info=[['Организация',r.org],['Месяц',monthText],['Участок',r.object]];
   let metaY=top;
   for(const [label,raw] of info){
     const value=String(raw??'');
     const h=Math.max(19,doc.heightOfString(value,{width:valueW-10})+8);
     doc.rect(left,metaY,labelW,h).fillAndStroke('#f2f2f2','#555555');
     doc.rect(left+labelW,metaY,valueW,h).stroke('#555555');
     doc.fillColor('#111111').text(label,left+5,metaY+4,{width:labelW-10});
     doc.text(value,left+labelW+5,metaY+4,{width:valueW-10});
     metaY+=h;
   }
   y=Math.max(metaY,top+titleH)+5;
   row(cols.map(c=>c[0]),true);
 };
 page();for(const [index,a] of r.rows.entries()){const v=[index+1,a.fio,a.position||''];for(let i=1;i<=n;i++){v.push(a.days?.[i]?.display||'');if(i===15)v.push(a.totalDays1+' / '+a.totalHours1);}v.push(a.totalDays2+' / '+a.totalHours2,a.totalDays,a.totalHours);if(gph)v.push(a.payDog,a.reward,a.payout);row(v);}
 y+=18;for(const person of s.signers){if(y>doc.page.height-70){doc.addPage();doc.font(font);y=28;}const action=Number(person.step)===3?'Утверждено':'Согласовано';const h=s.history.filter(x=>x.login===person.login&&[action,'Ответственный отправил','Автосогласование ответственного'].includes(x.action)).at(-1);doc.fontSize(10).text([person.fio||person.name,action,h?.at||''].join(' — '),24,y,{width:doc.page.width-48});y=doc.y+5;}
 doc.end();return finished;
}
function hrKedoConfig(){const root=new URL(KEDO_ROOT_);if(root.protocol!=='https:'||root.username||root.password||root.pathname!=='/'||root.search||root.hash||!KEDO_TOKEN_)throw Error('HR_KEDO_CONFIG');const type=process.env.KEDO_TIMESHEET_TYPE_ID,head=process.env.KEDO_HEAD_EMPLOYEE_ID,workflow=process.env.KEDO_TIMESHEET_WORKFLOW_ID;if(![type,head,workflow].every(x=>KEDO_DRIVE_UUID_RE_.test(x||'')))throw Error('HR_KEDO_IDS');return {url:root.origin+'/api/v1/hr/documents/management/documents',type,head,workflow};}
async function hrKedoGasUpload(documentId,bytes){
  if(!KEDO_DRIVE_UUID_RE_.test(documentId))throw new Error('KEDO_INVALID_DOCUMENT_ID');
  const url=new URL(String(process.env.KEDO_TIMESHEET_GAS_URL||''));
  if(url.origin!=='https://script.google.com'||!/^\/macros\/s\/[A-Za-z0-9_-]+\/exec$/.test(url.pathname)||url.search||url.hash||url.username||url.password)throw new Error('KEDO_TIMESHEET_GAS_URL_INVALID');
  const timestamp=String(Date.now());
  const base64=bytes.toString('base64');
  const digest=crypto.createHash('sha256').update(base64,'utf8').digest('hex');
  const signature=crypto.createHmac('sha256',process.env.KEDO_TIMESHEET_GAS_SECRET).update([timestamp,documentId,String(process.env.KEDO_TIMESHEET_FOLDER_ID||'').trim(),digest].join('\n')).digest('hex');
  const r=await fetch(url,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({timestamp,documentId,folderId:String(process.env.KEDO_TIMESHEET_FOLDER_ID||'').trim(),base64,signature}),redirect:'manual',signal:AbortSignal.timeout(90000)});
  let response=r;
  if([301,302,303].includes(r.status)){
    const next=new URL(r.headers.get('location')||'');
    if(next.origin!=='https://script.googleusercontent.com'||next.username||next.password)throw new Error('KEDO_GAS_REDIRECT_INVALID');
    response=await fetch(next,{redirect:'error',signal:AbortSignal.timeout(30000)});
  }
  if(!response.ok)throw new Error('KEDO_GAS_HTTP_'+response.status);
  const j=await response.json();
  if(!j.ok||! /^[A-Za-z0-9_-]{10,200}$/.test(String(j.fileId||'')))throw new Error('KEDO_GAS_'+String(j.error||'INVALID_RESPONSE').replace(/[^A-Z0-9_]/g,'').slice(0,80));
  return j.fileId;
}
async function hrKedoGetPdf(documentId){
  const origin=new URL(KEDO_ROOT_).origin;
  const files=await kedoDriveRequestJson_('/documents/'+encodeURIComponent(documentId)+'/ext/files');
  const file=files.elements.find(f=>f.key===documentId+'/print_form.pdf' && f.type==='application/pdf') || files.elements.find(f=>f.key===documentId+'/pdf.pdf' && f.type==='application/pdf');
  if(!file)throw new Error('HR_KEDO_PDF_NOT_FOUND');
  let url;
  try{url=new URL(String(file.link||''));}catch(_){throw new Error('ORDER_PDF_LINK_MISSING')}
  const expected='/api/v1/hr/documents/management/documents/'+documentId+'/files';
  if(url.origin!==origin||url.protocol!=='https:'||url.pathname!==expected||
     url.username||url.password||url.hash||url.searchParams.size!==1||
     url.searchParams.getAll('file_key').length!==1||
     url.searchParams.get('file_key')!==file.key)
    throw new Error('ORDER_PDF_LINK_UNEXPECTED');
  const r=await fetch(url,{headers:{Authorization:'User-Token '+KEDO_TOKEN_,Accept:'application/pdf'},
    redirect:'error',signal:AbortSignal.timeout(35000)});
  if(!r.ok)throw new Error('KEDO_PRINT_PDF_HTTP_'+r.status);
  if(Number(r.headers.get('content-length')||0)>8*1024*1024)
    throw new Error('ORDER_PDF_TOO_LARGE');
  const bytes=Buffer.from(await r.arrayBuffer());
  if(bytes.length>8*1024*1024 || bytes.subarray(0,5).toString('latin1')!=='%PDF-')
    throw new Error('ORDER_PDF_INVALID');
  return bytes;
}
async function hrKedoArchive(){
 if(!process.env.KEDO_TIMESHEET_GAS_URL||!process.env.KEDO_TIMESHEET_FOLDER_ID||String(process.env.KEDO_TIMESHEET_GAS_SECRET||'').length<32)return;
 const rows=(await pool.query("SELECT id,document_id FROM hr.kedo_timesheet_jobs WHERE state='COMPLETED' AND document_id IS NOT NULL AND file_id IS NULL ORDER BY checked_at NULLS FIRST,id LIMIT 10")).rows;
 for(const p of rows){try{
  if(!KEDO_DRIVE_UUID_RE_.test(p.document_id))throw Error('HR_KEDO_INVALID_ID');
  const bytes=await hrKedoGetPdf(p.document_id);
  const fileId=await hrKedoGasUpload(p.document_id,bytes);
  const fileUrl='https://drive.google.com/file/d/'+encodeURIComponent(fileId)+'/view';
  await pool.query("UPDATE hr.kedo_timesheet_jobs SET file_id=$2,file_url=$3,archived_at=now(),error=NULL,checked_at=now(),updated_at=now() WHERE id=$1 AND state='COMPLETED'",[p.id,fileId,fileUrl]);
 }catch(e){await pool.query('UPDATE hr.kedo_timesheet_jobs SET checked_at=now(),error=$2 WHERE id=$1',[p.id,String(e.message).slice(0,200)]);}}
}
async function hrKedoTick(){if(!hrKedoEnabled()||hrKedoBusy)return;hrKedoBusy=true;try{
 const cfg=hrKedoConfig();
 // A stale SENDING is uncertain: do not repeat the POST after restart/timeouts.
 await pool.query("UPDATE hr.kedo_timesheet_jobs SET state='UNKNOWN',error='Проверьте наличие документа в КЭДО',updated_at=now() WHERE state='SENDING' AND updated_at<now()-interval '10 minutes'");
 const j=(await pool.query(`UPDATE hr.kedo_timesheet_jobs SET state='SENDING',updated_at=now() WHERE id=(SELECT id FROM hr.kedo_timesheet_jobs WHERE state='QUEUED' ORDER BY id FOR UPDATE SKIP LOCKED LIMIT 1) RETURNING *`)).rows[0];
 if(j){let attempted=false;try{
 const pdf=await hrKedoPdf(j.snapshot);if(pdf.length>32*1024*1024)throw Error('HR_KEDO_PDF_TOO_LARGE');
 const form=new FormData();form.append('file',new Blob([pdf],{type:'application/pdf'}),j.snapshot.number+'.pdf');form.append('json_body',JSON.stringify({document_type_id:cfg.type,employee_id:cfg.head,head_employee_id:cfg.head,workflow_id:cfg.workflow,number:j.snapshot.number,document_date:j.snapshot.date}));
 attempted=true;const response=await fetch(cfg.url,{method:'POST',headers:{Authorization:'User-Token '+KEDO_TOKEN_},body:form,redirect:'error',signal:AbortSignal.timeout(90000)});if(!response.ok){const e=Error('KEDO_HTTP_'+response.status);e.definite=[400,401,403,404].includes(response.status);throw e;}const data=await response.json();if(!KEDO_DRIVE_UUID_RE_.test(data.document_id||''))throw Error('KEDO_DOCUMENT_ID_MISSING');
 await pool.query("UPDATE hr.kedo_timesheet_jobs SET state='SENT',document_id=$2,error=NULL,updated_at=now() WHERE id=$1",[j.id,data.document_id]);console.log('[KEDO TIMESHEET] SENT',j.id,data.document_id);
 }catch(e){await pool.query("UPDATE hr.kedo_timesheet_jobs SET state=$2,error=$3,updated_at=now() WHERE id=$1",[j.id,attempted&&!e.definite?'UNKNOWN':'ERROR',String(e.message).slice(0,200)]);console.error('[KEDO TIMESHEET] ERROR',j.id,e.message);}}
 const pending=(await pool.query("SELECT id,document_id FROM hr.kedo_timesheet_jobs WHERE state IN ('SENT','DRAFT','CONVERTING','IN_PROCESS','ON_SIGN') AND document_id IS NOT NULL ORDER BY checked_at NULLS FIRST,id LIMIT 20")).rows;
 for(const p of pending){try{const response=await fetch(cfg.url+'/'+p.document_id,{headers:{Authorization:'User-Token '+KEDO_TOKEN_},redirect:'error',signal:AbortSignal.timeout(15000)});if(!response.ok)throw Error('KEDO_HTTP_'+response.status);const data=await response.json();if(!['DRAFT','CONVERTING','IN_PROCESS','ON_SIGN','COMPLETED','REJECTED','REVOKED'].includes(data.status))throw Error('KEDO_UNKNOWN_STATUS');await pool.query('UPDATE hr.kedo_timesheet_jobs SET state=$2,checked_at=now(),error=NULL,updated_at=now() WHERE id=$1',[p.id,data.status]);}catch(e){await pool.query('UPDATE hr.kedo_timesheet_jobs SET checked_at=now(),error=$2 WHERE id=$1',[p.id,String(e.message).slice(0,200)]);}}
 await hrKedoArchive();
 }catch(e){console.error('[KEDO TIMESHEET] WORKER',e.message);}finally{hrKedoBusy=false;}}
if(hrKedoEnabled()){setInterval(hrKedoTick,60000).unref();setTimeout(hrKedoTick,10000).unref();}

// Personal supplier table preferences. Identity comes only from the verified session.
app.get('/lzk/supplier-view-settings', async (req,res) => {
  try {
    const u=await getAuthenticatedFtUser(req);
    if(!u) return res.status(401).json({success:false,error:'Войдите заново'});
    const r=await pool.query('SELECT hidden_columns,column_widths FROM public.supplier_view_settings WHERE user_login=$1',[u.login.trim().toLowerCase()]);
    res.set('Cache-Control','no-store').json({success:true,settings:r.rows[0]||null});
  } catch(e){console.error('supplier view GET',e);res.status(500).json({success:false,error:'Не удалось загрузить настройки'});}
});
app.post('/lzk/supplier-view-settings', async (req,res) => {
  try {
    const u=await getAuthenticatedFtUser(req);
    if(!u) return res.status(401).json({success:false,error:'Войдите заново'});
    const {hidden_columns:h,column_widths:w}=req.body||{};
    const validKey=k=>typeof k==='string' && /^[a-zA-Z0-9_]{1,80}$/.test(k) && !['__proto__','constructor','prototype'].includes(k);
    if((h===undefined && w===undefined) ||
       (h!==undefined && (!Array.isArray(h)||h.length>200||!h.every(validKey))) ||
       (w!==undefined && (!w||typeof w!=='object'||Array.isArray(w)||Object.keys(w).length>200||!Object.entries(w).every(([k,v])=>validKey(k)&&Number.isInteger(v)&&v>=60&&v<=5000))))
       return res.status(400).json({success:false,error:'Некорректные настройки'});
    await pool.query(`INSERT INTO public.supplier_view_settings(user_login,hidden_columns,column_widths)
      VALUES($1,COALESCE($2::jsonb,'[]'::jsonb),COALESCE($3::jsonb,'{}'::jsonb))
      ON CONFLICT(user_login) DO UPDATE SET
      hidden_columns=COALESCE($2::jsonb,supplier_view_settings.hidden_columns),
      column_widths=COALESCE($3::jsonb,supplier_view_settings.column_widths),updated_at=now()`,
      [u.login.trim().toLowerCase(),h===undefined?null:JSON.stringify([...new Set(h)]),w===undefined?null:JSON.stringify(w)]);
    res.json({success:true});
  }catch(e){console.error('supplier view POST',e);res.status(500).json({success:false,error:'Не удалось сохранить настройки'});}
});


// =====================================================
// Единая должностная роль. Старые маршруты и проверки доступа сохранены.
// Требуется предварительно выполнить SQL_unified_roles.txt.
// =====================================================
async function unifiedRolesAdmin(req, res, db = pool) {
  const actor = await getAuthenticatedFtUser(req, db);
  if (!actor || String(actor.login).trim().toLowerCase() !== 'admin') {
    res.status(403).json({ success:false, message:'Требуется подтвержденная сессия администратора' });
    return null;
  }
  return actor;
}

app.get('/unified-roles/me', async (req,res) => {
  try {
    const actor = await getAuthenticatedFtUser(req);
    if (!actor) return res.status(401).json({success:false,message:'Войдите заново'});
    const result = await pool.query(`SELECT u.id,u.login,r.id AS role_id,r.code AS role_code,r.title AS role_name,
      ARRAY(SELECT p.code FROM public.app_permissions p
        LEFT JOIN public.app_user_permissions up ON up.user_id=u.id AND up.permission_code=p.code
        WHERE COALESCE(up.allowed, EXISTS(SELECT 1 FROM public.app_role_permissions rp
          WHERE rp.role_id=u.role_id AND rp.permission_code=p.code))
        ORDER BY p.code) AS permissions
      FROM public.users u JOIN public.app_roles r ON r.id=u.role_id
      WHERE lower(trim(u.login))=lower(trim($1)) AND u.is_active=true`,[actor.login]);
    if (!result.rowCount) return res.status(404).json({success:false,message:'Роль не найдена'});
    res.set('Cache-Control','no-store').json({success:true,user:result.rows[0]});
  } catch(e) { console.error('unified role me',e); res.status(500).json({success:false,message:'Ошибка получения роли'}); }
});

app.get('/unified-roles/users', async (req,res) => {
  try {
    if (!await unifiedRolesAdmin(req,res)) return;
    const [u,r] = await Promise.all([
      pool.query(`SELECT u.id,u.login,u.last_name,u.first_name,u.middle_name,u.is_active,u.role_id,
        r.title AS role_name,u.role_ft,u.role_hr,u.role_lzk,u.role_contracts
        FROM public.users u LEFT JOIN public.app_roles r ON r.id=u.role_id ORDER BY u.last_name,u.first_name,u.id`),
      pool.query('SELECT id,code,title FROM public.app_roles ORDER BY title')
    ]);
    res.set('Cache-Control','no-store').json({success:true,rows:u.rows,roles:r.rows});
  } catch(e) {console.error('unified role list',e);res.status(500).json({success:false,message:'Ошибка загрузки ролей. Проверьте миграцию SQL.'});}
});

app.post('/unified-roles/create', async (req,res) => {
  try {
    if (!await unifiedRolesAdmin(req,res)) return;
    const title=String(req.body?.title||'').trim();
    if (!title || title.length>160) return res.status(400).json({success:false,message:'Укажите название должности (до 160 символов)'});
    const existing=await pool.query('SELECT id,code,title FROM public.app_roles WHERE lower(trim(title))=lower($1)',[title]);
    if(existing.rowCount) return res.json({success:true,role:existing.rows[0]});
    const q=await pool.query('INSERT INTO public.app_roles(code,title) VALUES($1,$2) RETURNING id,code,title',
      ['custom_'+crypto.randomBytes(12).toString('hex'),title]);
    res.json({success:true,role:q.rows[0]});
  } catch(e) {console.error('unified role create',e);res.status(e.code==='23505'?409:500).json({success:false,message:'Не удалось создать роль'});}
});

app.post('/unified-roles/assign', async (req,res) => {
  let db;
  try {
    db=await pool.connect();
    const actor=await unifiedRolesAdmin(req,res,db);
    if(!actor) return;
    const userId=String(req.body?.user_id||'');
    const roleId=String(req.body?.role_id||'');
    if(!/^[1-9][0-9]{0,17}$/.test(userId)||!/^[1-9][0-9]{0,17}$/.test(roleId))
      return res.status(400).json({success:false,message:'Выберите пользователя и роль'});
    await db.query('BEGIN');
    const u=(await db.query('SELECT id,login,role_id FROM public.users WHERE id=$1 FOR UPDATE',[userId])).rows[0];
    const r=(await db.query('SELECT id,title FROM public.app_roles WHERE id=$1',[roleId])).rows[0];
    if(!u||!r){await db.query('ROLLBACK');return res.status(404).json({success:false,message:'Пользователь или роль не найдены'});}
    if(String(u.role_id)!==String(r.id)){
      await db.query('UPDATE public.users SET role_id=$1 WHERE id=$2',[r.id,u.id]);
      await db.query(`INSERT INTO public.app_role_history(user_id,user_login,old_role_id,new_role_id,changed_by)
        VALUES($1,$2,$3,$4,$5)`,[u.id,u.login,u.role_id,r.id,actor.login]);
    }
    await db.query('COMMIT');
    res.json({success:true,row:{id:u.id,role_id:r.id,role_name:r.title}});
  } catch(e) {
    if(db)try{await db.query('ROLLBACK');}catch(_){}
    console.error('unified role assign',e);res.status(500).json({success:false,message:'Не удалось сохранить роль'});
  } finally {if(db)db.release();}
});

app.get('/unified-roles/history', async(req,res)=>{
  try {
    if(!await unifiedRolesAdmin(req,res))return;
    const userId=String(req.query.user_id||'');
    if(!/^[1-9][0-9]{0,17}$/.test(userId))return res.status(400).json({success:false,message:'Некорректный пользователь'});
    const q=await pool.query(`SELECT h.changed_at,h.changed_by,o.title AS old_role,n.title AS new_role
      FROM public.app_role_history h LEFT JOIN public.app_roles o ON o.id=h.old_role_id
      JOIN public.app_roles n ON n.id=h.new_role_id
      WHERE h.user_id=$1 ORDER BY h.changed_at DESC,h.id DESC`,[userId]);
    res.set('Cache-Control','no-store').json({success:true,rows:q.rows});
  }catch(e){console.error('unified role history',e);res.status(500).json({success:false,message:'Ошибка истории'});}
});

app.listen(PORT, () => console.log("Server started on port " + PORT));
