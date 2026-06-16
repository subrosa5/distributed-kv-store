package server

import (
	"embed"
	"fmt"
	"html/template"
	"net/http"

	"github.com/subrosa5/distributed-kv-store/internal/raft"
)

//go:embed templates/*.html
var templateFS embed.FS

var dashboardTmpl = template.Must(
	template.ParseFS(templateFS, "templates/dashboard.html"),
)

func (s *Server) uiDashboard(w http.ResponseWriter, r *http.Request) {
	st := s.node.Status()
	dashboardTmpl.ExecuteTemplate(w, "dashboard.html", map[string]any{
		"NodeID": st.ID,
	})
}

func (s *Server) uiStatus(w http.ResponseWriter, r *http.Request) {
	st := s.node.Status()
	badgeClass := "badge-" + st.State
	fmt.Fprintf(w, `
<div class="row g-3 mb-2">
  <div class="col-6 col-md-3">
    <div class="card text-center py-3">
      <div class="stat-label">State</div>
      <div class="stat-value mt-1">
        <span class="badge %s px-3 py-2" style="font-size:.9rem;">%s</span>
      </div>
    </div>
  </div>
  <div class="col-6 col-md-3">
    <div class="card text-center py-3">
      <div class="stat-label">Term</div>
      <div class="stat-value">%d</div>
    </div>
  </div>
  <div class="col-6 col-md-3">
    <div class="card text-center py-3">
      <div class="stat-label">Commit Index</div>
      <div class="stat-value">%d</div>
    </div>
  </div>
  <div class="col-6 col-md-3">
    <div class="card text-center py-3">
      <div class="stat-label">Keys Stored</div>
      <div class="stat-value">%d</div>
    </div>
  </div>
</div>
<div class="mb-3 small text-secondary">
  Leader: <strong class="text-light">%s</strong> &nbsp;|&nbsp;
  Log: <strong class="text-light">%d</strong> entries &nbsp;|&nbsp;
  Applied: <strong class="text-light">%d</strong> &nbsp;|&nbsp;
  Peers: <strong class="text-light">%d</strong>
</div>`,
		badgeClass, st.State,
		st.Term,
		st.CommitIndex,
		s.store.Len(),
		leaderDisplay(st.LeaderID),
		st.LogLength,
		st.LastApplied,
		len(st.Peers),
	)
}

func (s *Server) uiKeys(w http.ResponseWriter, r *http.Request) {
	keys := s.store.Keys()
	if len(keys) == 0 {
		fmt.Fprint(w, `<div id="kv-table" hx-get="/ui/keys" hx-trigger="every 3s" hx-swap="outerHTML">
		  <p class="text-secondary small">No keys stored yet. Use the form above to add one.</p>
		</div>`)
		return
	}
	fmt.Fprint(w, `<div id="kv-table" hx-get="/ui/keys" hx-trigger="every 3s" hx-swap="outerHTML">
	<table class="table table-dark table-hover table-sm mb-0" style="border-color:#2d3148">
	  <thead><tr>
	    <th style="color:#64748b;font-size:.75rem;">KEY</th>
	    <th style="color:#64748b;font-size:.75rem;">VALUE</th>
	    <th style="width:60px;"></th>
	  </tr></thead>
	  <tbody>`)
	for _, k := range keys {
		v, _ := s.store.Get(k)
		fmt.Fprintf(w, `<tr class="key-row">
		  <td><code style="color:#a5b4fc;">%s</code></td>
		  <td><code style="color:#86efac;">%s</code></td>
		  <td>
		    <button class="btn btn-sm btn-outline-danger btn-sm-icon"
		            hx-delete="/ui/keys/%s"
		            hx-target="#kv-table"
		            hx-swap="outerHTML"
		            hx-confirm="Delete key '%s'?">✕</button>
		  </td>
		</tr>`, template.HTMLEscapeString(k), template.HTMLEscapeString(v),
			template.URLQueryEscaper(k), template.HTMLEscapeString(k))
	}
	fmt.Fprint(w, `</tbody></table></div>`)
}

func (s *Server) uiLog(w http.ResponseWriter, r *http.Request) {
	entries := s.node.GetLog()
	if len(entries) == 0 {
		fmt.Fprint(w, `<p class="text-secondary small">No log entries yet.</p>`)
		return
	}
	// Show last 50 entries, newest first.
	start := 0
	if len(entries) > 50 {
		start = len(entries) - 50
	}
	fmt.Fprint(w, `<div style="font-family:monospace;">`)
	for i := len(entries) - 1; i >= start; i-- {
		e := entries[i]
		opColor := "#86efac"
		if e.Command.Op == "delete" {
			opColor = "#f87171"
		}
		val := e.Command.Value
		if val == "" {
			val = "—"
		}
		fmt.Fprintf(w,
			`<div class="log-entry"><span class="text-secondary">#%d</span> `+
				`<span style="color:#a5b4fc;">t%d</span> `+
				`<span style="color:%s;">%s</span> `+
				`<strong>%s</strong>`+
				`<span class="text-secondary"> = %s</span></div>`,
			e.Index, e.Term,
			opColor, e.Command.Op,
			template.HTMLEscapeString(e.Command.Key),
			template.HTMLEscapeString(val),
		)
	}
	fmt.Fprint(w, `</div>`)
}

func (s *Server) uiSetKey(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	if err := r.ParseForm(); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	value := r.FormValue("value")
	if err := s.node.Submit(raft.Command{Op: "set", Key: key, Value: value}); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	// Return refreshed table fragment.
	s.uiKeys(w, r)
}

func (s *Server) uiDeleteKey(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	if err := s.node.Submit(raft.Command{Op: "delete", Key: key}); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	s.uiKeys(w, r)
}

func leaderDisplay(id string) string {
	if id == "" {
		return "—"
	}
	return id
}
