// Keeps the map's zoom and position when Streamlit redraws it.
// Streamlit builds a brand-new plotly chart whenever the figure changes (every live refresh, every click),
// and plotly then puts the map back to the centre/zoom from the figure. This script runs in the page,
// remembers the last view the *user* chose on each map (.st-key-map_live, .st-key-map_replay) and keeps
// putting it back whenever the map ends up somewhere else.
(function () {
  const W = window.parent, doc = W.document;
  if (W.__keepViewTimer) W.clearInterval(W.__keepViewTimer);
  W.__mapViews = W.__mapViews || {};
  const viewOf = (m) => ({ center: m.getCenter(), zoom: m.getZoom(), bearing: m.getBearing(), pitch: m.getPitch() });
  const differs = (m, v) => Math.abs(m.getZoom() - v.zoom) > 1e-3 ||
    Math.abs(m.getCenter().lng - v.center.lng) > 1e-5 || Math.abs(m.getCenter().lat - v.center.lat) > 1e-5;
  W.__keepViewTimer = W.setInterval(function () {
    for (const key of ["live", "replay"]) {
      const gd = doc.querySelector(".st-key-map_" + key + " .js-plotly-plot");
      const sub = gd && gd._fullLayout && gd._fullLayout.mapbox && gd._fullLayout.mapbox._subplot;
      const map = sub && sub.map;
      if (!map) continue;
      if (!map.__keepView) {
        map.__keepView = true;
        map.on("moveend", function (e) {  // only moves made by the user (drag, wheel, double-click)
          if (e && e.originalEvent) W.__mapViews[key] = viewOf(map);
        });
      }
      const v = W.__mapViews[key];
      if (v && !map.isMoving() && differs(map, v)) map.jumpTo(v);
    }
  }, 100);
})();
