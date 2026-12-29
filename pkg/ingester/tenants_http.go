// SPDX-License-Identifier: AGPL-3.0-only

package ingester

import (
	"cmp"
	_ "embed"
	"fmt"
	"html/template"
	"math"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/gorilla/mux"

	"github.com/grafana/mimir/pkg/util"
)

type tenantsPageContent struct {
	Now     time.Time
	Tenants []tenantStats
}

type tenantStats struct {
	Tenant  string
	Series  uint64
	MinTime string
	MaxTime string

	// PastGracePeriod defines how far in the past we accept samples.
	// This value includes OutOfOrderTimeWindow.
	PastGracePeriod time.Duration
	// FutureGracePeriod defines how far into the future we accept samples.
	FutureGracePeriod time.Duration

	Warning string
}

//go:embed tenants.gohtml
var tenantsPageHTML string
var tenantsTemplate = template.Must(template.New("webpage").Parse(tenantsPageHTML))

func (i *Ingester) TenantsHandler(w http.ResponseWriter, req *http.Request) {
	tenants := i.getTSDBUsers()

	nowMillis := time.Now().UnixMilli()

	var tss []tenantStats
	for _, t := range tenants {
		db := i.getTSDB(t)
		if db == nil {
			continue
		}

		var warnings []string
		s := tenantStats{}
		s.Tenant = t
		s.Series = db.Head().NumSeries()
		s.PastGracePeriod = i.limits.ForUser(t).PastGracePeriod() + i.limits.ForUser(t).OutOfOrderTimeWindow()
		s.FutureGracePeriod = i.limits.ForUser(t).CreationGracePeriod()

		bounds := db.Head().TimeBounds()
		minMillis := bounds.MinTime
		s.MinTime = formatMillisTime(bounds.MinTime)
		maxMillis := bounds.MaxTime
		s.MaxTime = formatMillisTime(maxMillis)

		if delta := maxMillis - nowMillis; delta > s.FutureGracePeriod.Milliseconds() {
			deltaDuration := time.Duration(delta) * time.Millisecond
			warning := fmt.Sprintf("TSDB Head max timestamp too far in the future: %v", deltaDuration)
			warnings = append(warnings, warning)
		}
		if i.limits.ForUser(t).PastGracePeriod() > 0 && nowMillis-minMillis > (i.limits.ForUser(t).PastGracePeriod()+i.limits.ForUser(t).OutOfOrderTimeWindow()).Milliseconds() {
			warnings = append(warnings, "TSDB Head min timestamp too far in the past")
		}

		s.Warning = strings.Join(warnings, ", ")

		tss = append(tss, s)
	}

	slices.SortFunc(tss, func(a, b tenantStats) int {
		return cmp.Or(cmp.Compare(b.Series, a.Series), strings.Compare(a.Tenant, b.Tenant))
	})

	util.RenderHTTPResponse(w, tenantsPageContent{
		Now:     time.Now(),
		Tenants: tss,
	}, tenantsTemplate, req)
}

func (i *Ingester) TenantTSDBHandler(w http.ResponseWriter, req *http.Request) {
	vars := mux.Vars(req)
	tenant := vars["tenant"]
	if tenant == "" {
		util.WriteTextResponse(w, "Tenant ID can't be empty")
		return
	}

	db := i.getTSDB(tenant)
	if db == nil {
		w.WriteHeader(http.StatusNotFound)
		util.WriteTextResponse(w, "TSDB not found for tenant "+tenant)
		return
	}

	db.engine().RenderDiagnosticsPage(w, req, tenant, i.cfg.LabelChurnEnabled)
}

func formatMillisTime(t int64) string {
	switch t {
	case 0:
		return "0"
	case math.MinInt64:
		return "math.MinInt64"
	case math.MaxInt64:
		return "math.MaxInt64"
	}
	return fmt.Sprintf("%s (%d)", formatTime(time.UnixMilli(t)), t)
}

func formatTime(t time.Time) string {
	return t.UTC().Format(time.RFC3339)
}
