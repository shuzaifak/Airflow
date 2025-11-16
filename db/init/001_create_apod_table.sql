CREATE TABLE IF NOT EXISTS apod_daily (
    apod_date DATE PRIMARY KEY,
    title TEXT NOT NULL,
    media_type TEXT,
    url TEXT,
    hdurl TEXT,
    explanation TEXT,
    service_version TEXT,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);
