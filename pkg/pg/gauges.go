package pg

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
)

// Gauges reports the columns of a one-row query as metrics, running it for each
// scrape. Every replica reports the same values, so take their max, not a sum.
type Gauges struct {
	pool  *pgxpool.Pool
	query string
	descs []*prometheus.Desc
}

// NewGauges takes a name and a help text for each column, which must be a
// double precision.
func NewGauges(pool *pgxpool.Pool, query string, namesAndHelp ...[2]string) *Gauges {
	g := &Gauges{pool: pool, query: query}
	for _, n := range namesAndHelp {
		g.descs = append(g.descs, prometheus.NewDesc(n[0], n[1], nil, nil))
	}
	return g
}

func (g *Gauges) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range g.descs {
		ch <- d
	}
}

// Collect leaves the metrics out if the query fails; the rest of the scrape
// still works.
func (g *Gauges) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	values := make([]float64, len(g.descs))
	dest := make([]any, len(values))
	for i := range values {
		dest[i] = &values[i]
	}
	if err := g.pool.QueryRow(ctx, g.query).Scan(dest...); err != nil {
		return
	}
	for i, d := range g.descs {
		ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, values[i])
	}
}
