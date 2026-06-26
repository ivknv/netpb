package netpb

//go:generate go tool oapi-codegen -config ./api/openapi/common/cfg.yaml ./api/openapi/common/common.yaml
//go:generate go tool oapi-codegen -config ./api/openapi/record/client_cfg.yaml ./api/openapi/record/record.yaml
//go:generate go tool oapi-codegen -config ./api/openapi/record/server_cfg.yaml ./api/openapi/record/record.yaml
//go:generate go tool oapi-codegen -config ./api/openapi/replay/client_cfg.yaml ./api/openapi/replay/replay.yaml
//go:generate go tool oapi-codegen -config ./api/openapi/replay/server_cfg.yaml ./api/openapi/replay/replay.yaml
