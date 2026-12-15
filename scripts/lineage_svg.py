"""Draws the flow and lineage pictures of the three documentation sites as inline SVG (one line each, so Markdown keeps it
as one HTML block). Writes every snippet into the three repositories, which sit next to each other:

    python3 scripts/lineage_svg.py write ..        # ../ibmas-openshift-confluent, ../ibmas-confluent-docker-all-in-one, this one

The styles (.ln-*) are in docs/stylesheets/extra.css of the shared theme."""
import pathlib
import sys

W_NODE = 160
H = 44


def node(x, y, title, sub, cls, h=H, w=W_NODE, shape="rect"):
    r = 22 if shape == "pill" else 8
    out = [f'<g class="ln-node {cls}"><rect x="{x}" y="{y}" width="{w}" height="{h}" rx="{r}"/>']
    if sub:
        out.append(f'<text x="{x + w / 2}" y="{y + 19}" class="ln-t">{title}</text>')
        out.append(f'<text x="{x + w / 2}" y="{y + 35}" class="ln-s">{sub}</text>')
    else:
        out.append(f'<text x="{x + w / 2}" y="{y + h / 2 + 5}" class="ln-t">{title}</text>')
    out.append("</g>")
    return "".join(out)


def edge(x1, y1, x2, y2, cls="", label=None, badge=None, bpos=0.55, lpos=0.5, ldy=-7):
    mx = (x1 + x2) / 2
    if abs(y1 - y2) < 1:
        d = f"M{x1},{y1} L{x2},{y2}"
    elif abs(x1 - x2) < 1:
        d = f"M{x1},{y1} L{x2},{y2}"
    else:
        d = f"M{x1},{y1} C{mx},{y1} {mx},{y2} {x2},{y2}"
    out = [f'<path class="ln-e {cls}" d="{d}" marker-end="url(#ln-arrow)"/>']

    def pt(t):  # point on the cubic or the line
        if abs(y1 - y2) < 1 or abs(x1 - x2) < 1:
            return x1 + (x2 - x1) * t, y1 + (y2 - y1) * t
        u = 1 - t
        px = u**3 * x1 + 3 * u * u * t * mx + 3 * u * t * t * mx + t**3 * x2
        py = u**3 * y1 + 3 * u * u * t * y1 + 3 * u * t * t * y2 + t**3 * y2
        return px, py

    if label:
        lx, ly = pt(lpos)
        out.append(f'<text class="ln-l" x="{lx}" y="{ly + ldy}">{label}</text>')
    if badge:
        bx, by = pt(bpos)
        out.append(f'<g class="ln-b"><circle cx="{bx}" cy="{by}" r="11"/><text x="{bx}" y="{by + 4}">{badge}</text></g>')
    return "".join(out)


def header(x, text, w=W_NODE):
    return f'<text class="ln-h" x="{x + w / 2}" y="14">{text}</text>'


DEFS = ('<defs><marker id="ln-arrow" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">'
        '<path d="M0,0 L10,5 L0,10 z" class="ln-arrowhead"/></marker></defs>')


def insurance(n=None, files="flink-sql/", title_suffix=""):
    n = n or {'merge': '20', 'viol': '21', 'pol': '22', 'kpi': '23', 'seg': '24', 'min': '25'}
    S, B, SI, G = 0, 215, 430, 645
    p = []
    p += [header(S, "SOURCES"), header(B, "BRONZE · raw events"), header(SI, "SILVER · clean, checked"), header(G, "GOLD · numbers")]
    # sources
    p.append(node(S, 36, "Insurance generator", "web app, every 10 s", "ln-src", shape="pill"))
    p.append(node(S, 150, "PostgreSQL", "customers, policies", "ln-src", h=110))
    # bronze
    p.append(node(B, 36, "customers_direct", "generator, Avro", "ln-bronze"))
    p.append(node(B, 150, "customers", "Debezium change events", "ln-bronze"))
    p.append(node(B, 216, "policies", "Debezium change events", "ln-bronze"))
    # silver
    p.append(node(SI, 36, "violations", "one row per broken rule", "ln-silver"))
    p.append(node(SI, 120, "customers", "passed all 4 rules", "ln-silver"))
    p.append(node(SI, 216, "policies_enriched", "policy + its customer", "ln-silver"))
    # gold
    p.append(node(G, 36, "customer_kpis", "count per source", "ln-gold"))
    p.append(node(G, 120, "income_by_segment", "average income", "ln-gold"))
    p.append(node(G, 204, "customers_per_minute", "arrivals per minute", "ln-gold"))
    e = []
    e.append(edge(80, 80, 80, 148, label="", ))
    e.append(f'<text class="ln-l" x="86" y="118" style="text-anchor:start">writes rows</text>')
    e.append(edge(160, 58, B - 2, 58, label="sends"))
    e.append(edge(160, 172, B - 2, 172, label="CDC"))
    e.append(edge(160, 238, B - 2, 238, label="CDC"))
    # bronze customers -> silver customers / violations
    e.append(edge(B + 160, 58, SI - 2, 136, badge=n['merge'], bpos=0.72))
    e.append(edge(B + 160, 172, SI - 2, 148, badge=n['merge'], bpos=0.72))
    e.append(edge(B + 160, 52, SI - 2, 52, cls="ln-bad", badge=n['viol'], bpos=0.62))
    e.append(edge(B + 160, 164, SI - 2, 66, cls="ln-bad"))
    # policies -> enriched, customers -> enriched
    e.append(edge(B + 160, 238, SI - 2, 238, badge=n['pol'], bpos=0.5))
    e.append(edge(SI + 80, 164, SI + 80, 214, badge=n['pol'], bpos=0.5))
    # silver customers -> gold
    e.append(edge(SI + 160, 136, G - 2, 58, badge=n['kpi'], bpos=0.62))
    e.append(edge(SI + 160, 142, G - 2, 142, badge=n['seg'], bpos=0.5))
    e.append(edge(SI + 160, 148, G - 2, 226, badge=n['min'], bpos=0.62))
    body = "".join(e) + "".join(p)
    return wrap(805, 272, body, "Lineage of the insurance demo: sources, bronze, silver and gold topics, joined by Flink SQL statements" + title_suffix,
                n['merge'], f"Flink SQL statement: the number of its file in <code>{files}</code>")


def retail():
    S, B, SI, G = 0, 215, 430, 645
    p = [header(S, "SOURCES"), header(B, "BRONZE · raw events"), header(SI, "SILVER"), header(G, "GOLD")]
    p.append(node(S, 36, "Retail generator", "SQL loop in a pod", "ln-src", shape="pill"))
    p.append(node(S, 116, "PostgreSQL", "orders, customers", "ln-src", h=110))
    p.append(node(B, 116, "orders", "Debezium change events", "ln-bronze"))
    p.append(node(B, 182, "customers", "Debezium change events", "ln-bronze"))
    p.append(node(SI, 116, "orders_flat", "one flat row per order", "ln-silver"))
    p.append(node(G, 182, "sales_by_country", "orders and revenue", "ln-gold"))
    e = [edge(80, 80, 80, 114), f'<text class="ln-l" x="86" y="101" style="text-anchor:start">writes rows</text>',
         edge(160, 138, B - 2, 138, label="CDC"), edge(160, 204, B - 2, 204, label="CDC"),
         edge(B + 160, 132, SI - 2, 132, badge="02", bpos=0.5),
         edge(B + 160, 148, G - 2, 196, badge="04", bpos=0.5),
         edge(B + 160, 208, G - 2, 208)]
    return wrap(805, 236, "".join(e) + "".join(p), "Lineage of the retail demo: PostgreSQL, bronze orders and customers, silver orders_flat, gold sales_by_country",
                "02", "Flink SQL statement: the number of its file in <code>flink-sql/statements/</code>", bad=False)


def wrap(w, h, body, title, example, key, bad=True):
    return (f'<figure class="ln-figure"><svg class="ln" viewBox="-2 0 {w + 4} {h}" role="img" aria-label="{title}">'
            f"<title>{title}</title>{DEFS}{body}</svg>"
            f'<figcaption><span class="ln-key"><span class="ln-bk">{example}</span> {key}</span>'
            + ('<span class="ln-key"><span class="ln-dash"></span> rows that break a rule</span>' if bad else '') + '</figcaption></figure>')


def overview(flink_title="Flink SQL", note=""):
    """Simple picture for an overview page: the six stations in one row, Flink SQL as its own box under silver and gold.
    Flink reads bronze, writes silver, reads silver again and writes gold."""
    steps = [("Data generator", "fake customers", "ln-src"), ("PostgreSQL", "the database", "ln-src"),
             ("Debezium", "copies every change", "ln-src"), ("Kafka · bronze", "raw events", "ln-bronze"),
             ("Kafka · silver", "clean, checked", "ln-silver"), ("Kafka · gold", "summaries", "ln-gold")]
    w, gap = 118, 44
    p, e = [], []
    for i, (t, sub, cls) in enumerate(steps):
        x = i * (w + gap)
        p.append(node(x, 30, t, sub, cls, w=w))
        if 0 < i < 4:                                   # generator -> PostgreSQL -> Debezium -> bronze; silver and gold come from Flink
            e.append(edge(x - gap, 52, x - 2, 52))
    # the generator also sends straight to Kafka
    x3 = 3 * (w + gap) + w / 2
    e.append(f'<path class="ln-e" d="M{w / 2},74 L{w / 2},104 L{x3},104 L{x3},76" marker-end="url(#ln-arrow)"/>')
    e.append(f'<text class="ln-l" x="{(w / 2 + x3) / 2}" y="98">also sent straight to Kafka</text>')
    # Flink under silver and gold
    fx, fy, fw = 4 * (w + gap), 126, 2 * w + gap
    xs, xg = fx + w / 2, 5 * (w + gap) + w / 2
    p.append(node(fx, fy, flink_title, "checks and joins → silver, counts → gold", "ln-flink", w=fw))
    xb = 3 * (w + gap) + w - 28                         # out of bronze, down and into Flink
    e.append(f'<path class="ln-e" d="M{xb},74 L{xb},{fy + 22} L{fx - 2},{fy + 22}" marker-end="url(#ln-arrow)"/>')
    e.append(f'<text class="ln-l" x="{xb + 6}" y="{fy + 16}" style="text-anchor:start">reads</text>')
    e.append(f'<path class="ln-e" d="M{xs},{fy - 2} L{xs},76" marker-start="url(#ln-arrow)" marker-end="url(#ln-arrow)"/>')
    e.append(f'<text class="ln-l" x="{xs + 6}" y="{fy - 20}" style="text-anchor:start">writes, reads</text>')
    e.append(f'<path class="ln-e" d="M{xg},{fy - 2} L{xg},76" marker-end="url(#ln-arrow)"/>')
    e.append(f'<text class="ln-l" x="{xg + 6}" y="{fy - 20}" style="text-anchor:start">writes</text>')
    W = 6 * w + 5 * gap
    body = "".join(e) + "".join(p)
    cap = f'<figcaption><span class="ln-key">{note}</span></figcaption>' if note else ""
    return (f'<figure class="ln-figure"><svg class="ln" viewBox="-2 20 {W + 4} {fy + 48 - 20}" role="img" aria-label="The flow: generator, PostgreSQL, Debezium, Kafka bronze; Flink SQL turns bronze into silver and gold">'
            f"<title>The flow from the generator to the gold topics</title>{DEFS}{body}</svg>{cap}</figure>")


def deploy():
    """How the generator runs on OpenShift: who triggers it, where it writes, what happens next."""
    A, Gx, T, N = 0, 215, 430, 645
    p = [header(A, "WHO STARTS A ROUND"), header(Gx, "GENERATOR"), header(T, "WHERE IT WRITES"), header(N, "WHAT HAPPENS NEXT")]
    p.append(node(A, 36, "Web UI and API", "you, in the browser", "ln-src", shape="pill"))
    p.append(node(A, 120, "CronJob", "a round every 10 s", "ln-src", shape="pill"))
    p.append(node(Gx, 78, "Insurance generator", "2 replicas, shared volume", "ln-src", h=44))
    p.append(node(T, 20, "PostgreSQL", "customers, policies", "ln-src"))
    p.append(node(T, 84, "Kafka · bronze", "the _direct topics, Avro", "ln-bronze"))
    p.append(node(T, 148, "Oracle", "optional, off by default", "ln-off"))
    p.append(node(N, 20, "Debezium", "change events → bronze", "ln-bronze"))
    p.append(node(N, 104, "Flink SQL", "silver and gold", "ln-silver"))
    e = [edge(160, 58, Gx - 2, 94), edge(160, 142, Gx - 2, 106),
         edge(Gx + 160, 94, T - 2, 42), edge(Gx + 160, 100, T - 2, 106), edge(Gx + 160, 106, T - 2, 170, cls="ln-dim"),
         edge(T + 160, 42, N - 2, 42, label="CDC"), edge(T + 160, 106, N - 2, 120), edge(N + 80, 64, N + 80, 102, badge="F", bpos=0.5)]
    return (f'<figure class="ln-figure"><svg class="ln" viewBox="-2 0 809 200" role="img" aria-label="The generator on OpenShift: the web UI and a CronJob start rounds; it writes to PostgreSQL, Kafka and optionally Oracle; Debezium and Flink take it from there">'
            f"<title>The insurance generator on OpenShift</title>{DEFS}{''.join(e)}{''.join(p)}</svg>"
            '<figcaption><span class="ln-key"><span class="ln-bk">F</span> Flink SQL statements, see Data lineage</span></figcaption></figure>')


OS_NUMBERS = {'merge': '20', 'viol': '21', 'pol': '22', 'kpi': '23', 'seg': '24', 'min': '25'}
DOCKER_NUMBERS = {'merge': '10', 'viol': '11', 'pol': '12', 'kpi': '20', 'seg': '20', 'min': '20'}


def snippets():
    """Every picture of the three sites: {repository folder: {snippet file: html}}."""
    return {
        "ibmas-openshift-confluent": {
            "overview-flow.html": overview("Flink SQL", "Flink SQL runs in Confluent Manager for Apache Flink (CMF)."),
            "lineage-insurance.html": insurance(OS_NUMBERS, "datagen/insurance/flink-sql/", " 20 to 25"),
            "lineage-retail.html": retail(),
            "generator-deploy.html": deploy()},
        "ibmas-confluent-docker-all-in-one": {
            "overview-flow.html": overview("Flink SQL (optional)", "Flink runs with the profile <code>flink</code>. Without it, the data stops at bronze."),
            "lineage-insurance.html": insurance(DOCKER_NUMBERS, "flink-sql/")},
        "ibmas-datagen-insurance": {
            "lineage-insurance.html": insurance(OS_NUMBERS, "datagen/insurance/flink-sql/ of the OpenShift repository")},
    }


if __name__ == "__main__":
    if len(sys.argv) > 2 and sys.argv[1] == "write":
        base = pathlib.Path(sys.argv[2])
        for repo, files in snippets().items():
            for name, html in files.items():
                out = base / repo / "docs" / "snippets" / name
                if out.parent.is_dir():
                    out.write_text(html + "\n", encoding="utf-8")
                    print("wrote", out)
    else:
        print(__doc__)
