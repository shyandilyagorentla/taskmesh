CREATE TABLE app_users (

    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    email VARCHAR(254) NOT NULL,

    password_hash VARCHAR(255) NOT NULL,

    full_name VARCHAR(150) NOT NULL,

    role VARCHAR(20) NOT NULL DEFAULT 'VIEWER',

    enabled BOOLEAN NOT NULL DEFAULT TRUE,

    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    version BIGINT NOT NULL DEFAULT 0,

    CONSTRAINT uq_app_users_email
        UNIQUE (email),

    CONSTRAINT chk_app_users_email_normalized
        CHECK (email = LOWER(BTRIM(email))),

    CONSTRAINT chk_app_users_email_not_blank
        CHECK (CHAR_LENGTH(BTRIM(email)) > 0),

    CONSTRAINT chk_app_users_password_not_blank
        CHECK (CHAR_LENGTH(BTRIM(password_hash)) > 0),

    CONSTRAINT chk_app_users_full_name_not_blank
        CHECK (CHAR_LENGTH(BTRIM(full_name)) > 0),

    CONSTRAINT chk_app_users_role
        CHECK (
            role IN (
                'ADMIN',
                'OPERATOR',
                'VIEWER'
            )
        ),

    CONSTRAINT chk_app_users_version
        CHECK (version >= 0),

    CONSTRAINT chk_app_users_timestamps
        CHECK (updated_at >= created_at)
);

CREATE INDEX idx_app_users_role_enabled
    ON app_users (role, enabled);

COMMENT ON TABLE app_users IS
    'TaskMesh user accounts and role-based permissions';

COMMENT ON COLUMN app_users.password_hash IS
    'Encoded password hash; plaintext passwords are prohibited';

COMMENT ON COLUMN app_users.version IS
    'Optimistic locking version';

