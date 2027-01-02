package field

import (
	"errors"
	"testing"
)

func TestPrefixNamesEveryJoinedError(t *testing.T) {
	inner := Prefix("analyze.", errors.Join(errors.New("timeout is short"), errors.New("check is unknown")))
	err := Prefix("steps[1].", errors.Join(nil, inner, errors.New("pause is long")))
	want := "steps[1].analyze.timeout is short\nsteps[1].analyze.check is unknown\nsteps[1].pause is long"
	if err == nil || err.Error() != want {
		t.Errorf("Prefix() = %v, want %s", err, want)
	}
	if err := Prefix("steps[1].", errors.Join(nil, nil)); err != nil {
		t.Errorf("Prefix() = %v without a problem", err)
	}
}
