// Shadow comparator summary card, shown under each listener with `shadow.enabled`.
// All strings from the router are set via textContent, never HTML.

import { el, int, setText } from "./util.js";

function cssId(name) {
  return String(name).replace(/[^a-zA-Z0-9_-]/g, "_");
}

export class ShadowSection {
  constructor(listener) {
    this.listener = listener;
    this.title = el("h3.plate-name", { id: `shadow-${cssId(listener)}` });
    setText(this.title, "Shadow comparator");
    this.meta = el("div.plate-meta");
    this.metrics = el("div.shadow-metrics");
    this.divList = el("ol.shadow-divs");
    this.reportLink = el(
      "a.shadow-report-link",
      {
        href: `/api/v1/shadow/${encodeURIComponent(listener)}/report`,
        target: "_blank",
        rel: "noopener",
      },
      "JSON report",
    );
    this.node = el(
      "section.shadow-section",
      { "aria-labelledby": this.title.id, hidden: true },
      el("div.plate.shadow-plate", null, this.title, this.meta, this.reportLink),
      this.metrics,
      this.divList,
    );
  }

  update(shadow) {
    if (!shadow) {
      this.node.hidden = true;
      return;
    }
    this.node.hidden = false;
    this.meta.replaceChildren(
      el(
        `span${shadow.up ? "" : ".is-warn"}`,
        null,
        el("span.lamp", { "data-status": shadow.up ? "up" : "down", "aria-hidden": "true" }),
        el("b", null, shadow.up ? "connected" : "disconnected"),
      ),
      el("span.tag", null, shadow.mode),
      el("span.mono", null, `${shadow.primary_name} → ${shadow.shadow_name} (${shadow.shadow_endpoint})`),
      shadow.sampled_session !== undefined && shadow.sampled_session !== null
        ? el("span", null, "session ", el("b", null, `#${shadow.sampled_session}`))
        : null,
      shadow.last_error ? el("span.is-warn", null, shadow.last_error) : null,
    );

    const divClass = shadow.divergent_blocks > 0 ? ".is-warn" : "";
    const drops = (shadow.dropped_queue_full || 0) + (shadow.dropped_byte_budget || 0);
    const evicts = (shadow.evicted_primary || 0) + (shadow.evicted_shadow || 0);
    const rewinds = (shadow.rewinds_primary || 0) + (shadow.rewinds_shadow || 0);
    this.metrics.replaceChildren(
      el("span", null, "compared ", el("b.mono", null, int(shadow.blocks_compared))),
      el("span", null, "identical ", el("b.mono", null, int(shadow.blocks_identical))),
      el(`span${divClass}`, null, "divergent ", el("b.mono", null, int(shadow.divergent_blocks))),
      el("span", null, "lag ", el("b.mono", null, `${int(shadow.lag_blocks)} blk`)),
      el("span", null, "dropped ", el("b.mono", null, int(drops))),
      el("span", null, "evicted ", el("b.mono", null, int(evicts))),
      el("span", null, "rewinds ", el("b.mono", null, int(rewinds))),
    );

    const recent = shadow.recent_divergences || [];
    if (recent.length === 0) {
      this.divList.hidden = true;
      this.divList.replaceChildren();
    } else {
      this.divList.hidden = false;
      this.divList.replaceChildren(
        ...recent.map((d) => {
          const summary = (d.fields || [])
            .map((f) =>
              f.first_diff_offset !== null && f.first_diff_offset !== undefined
                ? `${f.field}@${f.first_diff_offset} (Δ${f.len_delta})`
                : `${f.field} presence`,
            )
            .join(", ");
          return el(
            "li.mono",
            null,
            el("b", null, `#${d.block_num}`),
            " ",
            summary,
          );
        }),
      );
    }
  }
}
