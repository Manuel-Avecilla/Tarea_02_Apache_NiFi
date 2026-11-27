CREATE TABLE IF NOT EXISTS telemetria (
    id BIGSERIAL PRIMARY KEY,
    id_evento INTEGER NOT NULL,
    estacion_id VARCHAR(50) NOT NULL,
    estacion_nombre VARCHAR(150),
    provincia VARCHAR(50),
    temperatura_c DOUBLE PRECISION,
    caudal_m3s DOUBLE PRECISION,
    estado VARCHAR(20),
    timestamp TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_telemetria_estacion
    ON telemetria (estacion_id);

CREATE INDEX IF NOT EXISTS idx_telemetria_timestamp
    ON telemetria (timestamp);