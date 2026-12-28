CREATE TABLE model_versions (
    model      text        NOT NULL,
    version    text        NOT NULL,
    artifact   text        NOT NULL, -- where the model files are, such as a path, URL or image
    state      text        NOT NULL DEFAULT 'registered',
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (model, version)
);
