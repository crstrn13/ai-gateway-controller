package contract

import (
	"strings"
	"testing"
)

func TestTranslationSchemaOnlyAddsPermission(t *testing.T) {
	base := `{"spec":{"versions":[{"name":"v1alpha1","schema":{"openAPIV3Schema":{"properties":{"spec":{"properties":{"existing":{"type":"string"}}}}}}}]}}`
	addition := `"apiTranslation":{"properties":{"enabled":{"type":"boolean"}}},`
	overlay := strings.Replace(base, `"existing":`, addition+`"existing":`, 1)
	if err := ValidateTranslationSchema([]byte(base), []byte(overlay)); err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []string{base, strings.Replace(overlay, "boolean", "string", 1), strings.Replace(overlay, `"existing":{"type":"string"}`, `"existing":{"type":"number"}`, 1)} {
		if ValidateTranslationSchema([]byte(base), []byte(invalid)) == nil {
			t.Fatal("invalid or unrelated schema change accepted")
		}
	}
}
