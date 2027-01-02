package judge

import "fmt"

type Comparison struct {
	Stable Stats
	Canary Stats
	// Drawn counts the requests for which the router chose a version.
	Drawn float64
	// ObservedShare is the canary's fraction of Drawn, before overflow.
	ObservedShare float64
	// OverflowRate is the fraction of canary requests sent to another version
	// because the canary was full.
	OverflowRate float64
}

// Stats holds nil for a hit rate or signal without observations.
type Stats struct {
	Requests float64
	HitRate  *float64
	Signals  map[Signal]*float64
}

// CacheSample holds a nil HitRate when the window has no observations.
type CacheSample struct {
	Requests float64
	HitRate  *float64
}

// Signal names a query of the metrics profile.
type Signal struct {
	Name string
	// Quantile is 0 if the query takes none.
	Quantile float64
}

func (s Signal) String() string {
	if s.Quantile == 0 {
		return s.Name
	}
	return fmt.Sprintf("%s p%.4g", s.Name, 100*s.Quantile)
}
