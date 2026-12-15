"""Copy the shared documentation theme of this repository (overrides/, docs/stylesheets/extra.css, docs/assets/logo.svg)
into another repository and set its mkdocs.yml theme and extra blocks:
    python3 scripts/apply-docs-theme.py ../ibmas-confluent-openshift "Platform 8.4.1 (CFK 3.4.1)" openshift
The last argument names the current site in the bar of documentation sites: openshift, docker or datagen."""
import pathlib, re, shutil, sys
kit = pathlib.Path(__file__).resolve().parent.parent
repo = pathlib.Path(sys.argv[1]); version = sys.argv[2]; product = sys.argv[3]
if repo.resolve() != kit:                      # this repository already holds the theme files
    shutil.copytree(kit / "overrides", repo / "overrides", dirs_exist_ok=True)
    for f in ("docs/stylesheets/extra.css", "docs/assets/logo.svg"):
        (repo / f).parent.mkdir(parents=True, exist_ok=True); shutil.copy(kit / f, repo / f)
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
s = re.sub(r"theme:\n(?:  .*\n|    .*\n|      .*\n)+", theme, s, count=1)
repo_url = re.search(r"repo_url: (\S+)", s).group(1)
extra = f'''extra:
  brand: Streaming Demos
  product: {product}
  version: "{version}"
  generator: false
  products:
    - name: Confluent on OpenShift
      id: openshift
      url: https://aseelert.github.io/ibmas-confluent-openshift/
    - name: Confluent on Docker
      id: docker
      url: https://aseelert.github.io/ibmas-confluent-docker-all-in-one/
    - name: Insurance data generator
      id: datagen
      url: https://aseelert.github.io/ibmas-datagen-insurance/
    - name: Docker Hub image
      url: https://hub.docker.com/r/aseelert/insurance-data-generator
      external: true
  header_links:
    - name: GitHub
      url: {repo_url}
    - name: Docker Hub
      url: https://hub.docker.com/r/aseelert/insurance-data-generator
'''
s = re.sub(r"extra:\n(?:  .*\n|    .*\n|      .*\n)+", extra, s, count=1)
s = s.replace("  - toc: {permalink: true}", "  - toc: {permalink: true, title: \"On this page:\"}")
s = s.replace("edit_uri: edit/main/docs/\n", "")
if not re.search(r"^extra_css:", s, re.M):          # the theme lives in this stylesheet; without the line the site is unstyled
    s = s.replace("\nmarkdown_extensions:", "\nextra_css:\n  - stylesheets/extra.css\n\nmarkdown_extensions:", 1)
p.write_text(s)
print("applied to", repo)
