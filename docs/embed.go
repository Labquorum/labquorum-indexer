package docs

import _ "embed"

//go:embed openapi.yaml
var OpenAPISpecYAML []byte

//go:embed docs.html
var APIDocsHTML []byte
