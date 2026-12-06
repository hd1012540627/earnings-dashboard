-- 財報季儀表板 — Supabase schema（支援多個指數：sp500 標普 500、tw50 台灣 50）
-- 在 Supabase SQL Editor 執行一次即可（可重複執行）。
-- 寫入只走 service_role / secret key（ETL），網頁用 publishable / anon key 只能讀。

-- 公司基本資料（跨指數共用）
create table if not exists public.companies (
  ticker       text primary key,               -- Yahoo 格式：AAPL、BRK-B、2330.TW
  name         text not null,
  market       text not null default 'US',     -- US / TW
  sector       text,                           -- 原始分類（GICS 英文；台股為證交所產業別）
  sector_zh    text not null,                  -- 板塊中文
  sub_industry text,                           -- GICS 子產業（台股留空）
  cik          text,
  updated_at   timestamptz not null default now()
);

-- 目前成分股（ETL 抓不到成分股來源時的備援）
create table if not exists public.index_members (
  universe   text not null,                    -- sp500 / tw50
  ticker     text not null references public.companies (ticker) on update cascade,
  weight     double precision,                 -- ETF 持股比例 %（0050 用；標普留空）
  is_primary boolean not null default true,    -- 同公司多股權（GOOGL/GOOG）彙總只算一次
  in_index   boolean not null default true,
  updated_at timestamptz not null default now(),
  primary key (universe, ticker)
);

-- 財報季（每個指數各自判斷是否全數公布、定稿）
create table if not exists public.seasons (
  universe     text not null,
  season       text not null,                  -- 2026Q3 = 財季結束月份 2026/08–10
  label        text,
  window_start date,
  window_end   date,
  status       text not null default 'active' check (status in ('active', 'complete')),
  total        int,
  reported     int,
  price_as_of  date,
  completed_at timestamptz,                    -- 定稿時間；之後不再更新
  updated_at   timestamptz not null default now(),
  primary key (universe, season)
);

-- 每家公司每季財報（成分股依當季凍結）
create table if not exists public.earnings (
  universe         text not null,
  season           text not null,
  ticker           text not null references public.companies (ticker) on update cascade,
  is_primary       boolean not null default true,
  weight           double precision,
  status           text not null check (status in ('reported', 'upcoming')),
  period_end       date,
  fiscal_label     text,
  report_at        timestamptz,
  report_timing    text,                       -- BMO 盤前 / AMC 盤後 / DMH 盤中（依該市場交易時間）
  eps_actual       double precision,
  eps_estimate     double precision,           -- 公布時的共識
  eps_surprise_pct double precision,           -- 小數，0.05 = +5%
  eps_result       text check (eps_result in ('beat', 'meet', 'miss')),
  eps_year_ago     double precision,
  rev_actual       double precision,
  rev_estimate     double precision,           -- 公布前最後一次快照的營收共識（公布後凍結）
  rev_surprise_pct double precision,
  rev_result       text check (rev_result in ('beat', 'meet', 'miss')),
  rev_year_ago     double precision,
  shares           double precision,
  market_cap       double precision,
  price_base_date  date,                       -- 公告前最後一個未受影響的收盤
  price_end_date   date,                       -- 消化公告後第 2 個交易日
  price_return     double precision,
  spx_return       double precision,           -- 同期間基準指數報酬（^GSPC / ^TWII）
  excess_return    double precision,
  price_final      boolean not null default false,
  updated_at       timestamptz not null default now(),
  primary key (universe, season, ticker),
  foreign key (universe, season) references public.seasons (universe, season) on delete cascade
);
create index if not exists earnings_ticker_idx on public.earnings (ticker);

-- 台股月營收（證交所開放資料，每月 10 日前公布）
create table if not exists public.monthly_revenue (
  ticker             text not null references public.companies (ticker) on update cascade,
  ym                 date not null,            -- 該月 1 日
  revenue            double precision,         -- 千元
  revenue_prev_month double precision,
  revenue_last_year  double precision,
  mom_pct            double precision,         -- 小數
  yoy_pct            double precision,
  cum_revenue        double precision,
  cum_last_year      double precision,
  cum_yoy_pct        double precision,
  note               text,
  updated_at         timestamptz not null default now(),
  primary key (ticker, ym)
);

create table if not exists public.refresh_log (
  id          bigint generated always as identity primary key,
  universe    text,
  started_at  timestamptz,
  finished_at timestamptz,
  status      text,                            -- ok / partial / error
  seasons     text,
  tickers     int,
  failed      int,
  message     text
);

-- 方便在 SQL Editor / API 直接查
create or replace view public.v_earnings with (security_invoker = true) as
select e.*, c.name, c.market, c.sector, c.sector_zh, c.sub_industry
from public.earnings e
join public.companies c using (ticker);

-- RLS：公開唯讀
do $$
declare t text;
begin
  foreach t in array array['companies', 'index_members', 'seasons', 'earnings', 'monthly_revenue', 'refresh_log'] loop
    execute format('alter table public.%I enable row level security', t);
    execute format('drop policy if exists "public read" on public.%I', t);
    execute format('create policy "public read" on public.%I for select to anon, authenticated using (true)', t);
    execute format('grant select on public.%I to anon, authenticated', t);
  end loop;
end $$;
grant select on public.v_earnings to anon, authenticated;
