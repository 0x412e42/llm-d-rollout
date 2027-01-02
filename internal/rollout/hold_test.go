package rollout

import (
	"reflect"
	"testing"
	"time"
)

func TestPauseShiftsEveryHold(t *testing.T) {
	pausedAt := start.Add(time.Hour)
	now := pausedAt.Add(30 * time.Minute)
	tests := map[string]struct{ since, want time.Time }{
		"off":                    {time.Time{}, time.Time{}},
		"began_before_the_pause": {start, start.Add(30 * time.Minute)},
		"began_during_the_pause": {pausedAt.Add(time.Minute), now},
		"began_as_the_pause_did": {pausedAt, now},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			var holds Holds
			fields := reflect.ValueOf(&holds).Elem()
			for i := range fields.NumField() {
				fields.Field(i).Set(reflect.ValueOf(test.since))
			}
			shifted := reflect.ValueOf(holds.withoutPause(pausedAt, now))
			for i := range shifted.NumField() {
				if got := shifted.Field(i).Interface().(time.Time); !got.Equal(test.want) {
					t.Errorf("%s = %v, want %v", shifted.Type().Field(i).Name, got, test.want)
				}
			}
		})
	}
}

func TestOverdueWarmUpWithoutAHitRateIsSkipped(t *testing.T) {
	hold := canaryWarmUp{Analyze{Check: "Latency", WarmUp: WarmUp{Timeout: time.Minute, MinHitRatePercent: new(80)}}}
	late := &tick{
		spec:  Spec{Checks: testChecks()},
		state: State{Phase: PhaseProgressing, StepStartedAt: start},
		now:   start.Add(time.Hour),
	}
	held, err := late.waitFor(t.Context(), hold)
	if !held || err != nil {
		t.Fatalf("held = %t, error %v; want the warm-up to take the tick", held, err)
	}
	if late.state.Phase != PhaseProgressing || !late.state.WarmedAt.Equal(late.now) {
		t.Errorf("phase = %s, warmed at %v; want the warm-up skipped", late.state.Phase, late.state.WarmedAt)
	}
}
