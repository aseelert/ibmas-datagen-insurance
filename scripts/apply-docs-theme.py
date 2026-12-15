"""Apply the shared Confluent-style theme to a repository: python apply.py <repo> "<version label>" <openshift|docker|datagen>."""
import pathlib, re, shutil, sys
kit = pathlib.Path(__file__).parent
repo = pathlib.Path(sys.argv[1]); version = sys.argv[2]; product = sys.argv[3]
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
p.write_text(s)
print("applied to", repo)
