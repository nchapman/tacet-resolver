package tacetresolver

import _ "embed"

// OpenAPISpec holds the embedded OpenAPI 3.1 specification (openapi.yaml).
//
//go:embed openapi.yaml
var OpenAPISpec []byte
