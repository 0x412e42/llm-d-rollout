// Package field names the fields of a spec in the errors about them.
package field

import (
	"errors"
	"fmt"
)

// Prefix puts path in front of each of the errors that err joins.
func Prefix(path string, err error) error {
	if err == nil {
		return nil
	}
	joined, ok := err.(interface{ Unwrap() []error })
	if !ok {
		return fmt.Errorf("%s%w", path, err)
	}
	var prefixed []error
	for _, problem := range joined.Unwrap() {
		prefixed = append(prefixed, Prefix(path, problem))
	}
	return errors.Join(prefixed...)
}
