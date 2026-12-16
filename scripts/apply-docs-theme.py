"""Copy the shared documentation theme of this repository (overrides/, docs/stylesheets/extra.css, docs/assets/logo.svg)
into another repository and set its mkdocs.yml theme and extra blocks:
    python3 scripts/apply-docs-theme.py ../ibmas-confluent-openshift "Platform 8.4.1 (CFK 3.4.1)" openshift
    python3 scripts/apply-docs-theme.py ../bublex auto bublex
The last argument names the site, a key of SITES below. It sets the brand in the header and the logo
(overrides/partials/icons/<site>.svg, copied to docs/assets/logo.svg).
- A family site (family: True) shares the row of streaming site tabs and the streaming header links.
- A standalone site (Bublex) has its own tab first, then a spacer and the family, and only its own header links.
To add a site, draw its icon and add one entry to SITES. A version of "auto" leaves the label to a hook of the
repository (Bublex reads it from frontend/package.json)."""
import pathlib, re, shutil, sys
kit = pathlib.Path(__file__).resolve().parent.parent
repo = pathlib.Path(sys.argv[1]); version = sys.argv[2]; product = sys.argv[3]
if repo.resolve() != kit:                      # this repository already holds the theme files
    shutil.copytree(kit / "overrides", repo / "overrides", dirs_exist_ok=True)
    f = "docs/stylesheets/extra.css"
    (repo / f).parent.mkdir(parents=True, exist_ok=True); shutil.copy(kit / f, repo / f)
(repo / "docs/assets").mkdir(parents=True, exist_ok=True)       # every site has its own logo, in the same style
SITES = {
    # name: header brand; sub/url: its tab on standalone sites; releases: add a "Releases" header link
    "openshift": {"name": "Streaming via OpenShift", "family": True},
    "docker": {"name": "Streaming Local", "family": True},
    "datagen": {"name": "Insurance Bublex", "family": True},
    "bublexwall": {"name": "Bublex Wall", "sub": "firewall sign-ins", "url": "https://aseelert.github.io/ibmas-bublex-wall/", "releases": True},
    "bublex": {"name": "Bublex", "sub": "notes for account teams", "url": "https://aseelert.github.io/bublex/", "releases": True},
}
if product not in SITES:
    sys.exit(f"unknown site {product!r}: add it to SITES in {pathlib.Path(__file__).name} and draw overrides/partials/icons/{product}.svg")
site = SITES[product]
brand = site["name"]
shutil.copy(kit / "overrides/partials/icons" / f"{product}.svg", repo / "docs/assets/logo.svg")
p = repo / "mkdocs.yml"; s = p.read_text()
theme = '''theme:
  name: material
  custom_dir: overrides
  language: en
  logo: assets/logo.svg
  favicon: assets/logo.svg
  features:
    - navigation.path
    - navigation.top
    - navigation.footer
    - navigation.indexes
    - toc.follow
    - search.suggest
    - search.highlight
    - content.code.copy
  palette:
    - media: "(prefers-color-scheme: light)"
      scheme: default
      primary: custom
      accent: custom
      toggle: {icon: material/weather-night, name: Dark mode}
    - media: "(prefers-color-scheme: dark)"
      scheme: slate
      primary: custom
      accent: custom
      toggle: {icon: material/weather-sunny, name: Light mode}
  font: {text: Inter, code: JetBrains Mono}
  icon: {repo: fontawesome/brands/github}
'''
def put(block, name, s):
    """Replace the top-level block `name:` of mkdocs.yml, or add it when the file has none (a plain MkDocs site has no extra:)."""
    s, n = re.subn(rf"^{name}:\n(?:  .*\n|    .*\n|      .*\n)+", block, s, count=1, flags=re.M)
    if n == 0:                                    # add it before nav: (or at the end), so nav stays the last block
        m = re.search(r"^nav:", s, flags=re.M)
        s = s[:m.start()] + block + "\n" + s[m.start():] if m else s.rstrip("\n") + "\n\n" + block
    return s

s = put(theme, "theme", s)
m = re.search(r"^repo_url: (\S+)", s, flags=re.M)
repo_url = m.group(1) if m else None                # a repository not on GitHub yet gets no GitHub link
streaming = '''    - name: Streaming via OpenShift
      sub: Confluent for Kubernetes
      id: openshift
      url: https://aseelert.github.io/ibmas-confluent-openshift/
    - name: Streaming Local
      sub: Confluent all-in-one
      id: docker
      url: https://aseelert.github.io/ibmas-confluent-docker-all-in-one/
'''
datagen = '''    - name: Insurance Bublex
      sub: data generator
      id: datagen
      url: https://aseelert.github.io/ibmas-datagen-insurance/
'''
github = f'''    - name: GitHub
      url: {repo_url}
      icon: github
''' if repo_url else ""
if site.get("family"):
    products = streaming + "    - spacer: true\n" + datagen + '''    - name: Docker Hub image
      url: https://hub.docker.com/r/aseelert/insurance-data-generator
      icon: docker
      external: true
'''
    links = github + '''    - name: Docker Hub
      url: https://hub.docker.com/r/aseelert/insurance-data-generator
      icon: docker
    - name: cp-all-in-one
      url: https://github.com/confluentinc/cp-all-in-one
      logo: docker
'''
else:
    products = f'''    - name: {brand}
      sub: {site["sub"]}
      id: {product}
      url: {site["url"]}
    - spacer: true
''' + streaming + datagen
    links = github + (f'''    - name: Releases
      url: {repo_url}/releases
''' if site.get("releases") and repo_url else "")
extra = f'''extra:
  brand: {brand}
  product: {product}
  version: "{version}"
  generator: false
  products:
{products}''' + (f"  header_links:\n{links}" if links else "")
s = put(extra, "extra", s)
s = s.replace("  - toc: {permalink: true}", "  - toc: {permalink: true, title: \"On this page:\"}")
s = s.replace("edit_uri: edit/main/docs/\n", "")
if not re.search(r"^extra_css:", s, re.M):          # the theme lives in this stylesheet; without the line the site is unstyled
    s = s.replace("\nmarkdown_extensions:", "\nextra_css:\n  - stylesheets/extra.css\n\nmarkdown_extensions:", 1)
p.write_text(s)
print("applied to", repo)
