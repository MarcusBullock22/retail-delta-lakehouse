CREATE TABLE IF NOT EXISTS public.customers (
  customer_id text PRIMARY KEY,
  region text NOT NULL
);
INSERT INTO public.customers VALUES ('C1','East'), ('C2','West')
ON CONFLICT DO NOTHING;
