package contract

import (
	"fmt"
	"reflect"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/yaml"
)

// ValidateTranslationSchema permits only the legacy apiTranslation schema addition.
func ValidateTranslationSchema(base, overlay []byte) error {
	var before, after map[string]any
	if err := yaml.Unmarshal(base, &before); err != nil {
		return err
	}
	if err := yaml.Unmarshal(overlay, &after); err != nil {
		return err
	}
	versions, found, err := unstructured.NestedSlice(after, "spec", "versions")
	if err != nil || !found {
		return fmt.Errorf("overlay CRD has no versions")
	}
	valid := false
	for _, version := range versions {
		v, ok := version.(map[string]any)
		if !ok {
			return fmt.Errorf("invalid schema version")
		}
		if v["name"] != "v1alpha1" {
			continue
		}
		path := []string{"schema", "openAPIV3Schema", "properties", "spec", "properties", "apiTranslation"}
		typeName, _, _ := unstructured.NestedString(v, append(path, "properties", "enabled", "type")...)
		valid = typeName == "boolean"
		unstructured.RemoveNestedField(v, path...)
	}
	if !valid {
		return fmt.Errorf("apiTranslation.enabled must have boolean type")
	}
	if err := unstructured.SetNestedSlice(after, versions, "spec", "versions"); err != nil {
		return err
	}
	if !reflect.DeepEqual(before, after) {
		return fmt.Errorf("schema overlay differs beyond spec.apiTranslation")
	}
	return nil
}
