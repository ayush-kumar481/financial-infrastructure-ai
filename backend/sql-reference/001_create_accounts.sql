CREATE TABLE accounts(
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  account_number VARCHAR(30) UNIQUE NOT NULL,
  owner_name VARCHAR(100) NOT NULL,
  currency CHAR(3) NOT NULL DEFAULT 'INR',
  status VARCHAR(20) NOT NULL DEFAULT 'active',
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  CONSTRAINT accounts_status_check CHECK(status IN ('active', 'frozen', 'closed'))
);