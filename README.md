# The Rwandan web

Launch Jupyter from the repository root and run the five notebooks in order. They use the local public WARC sample when it is available and offer a synthetic practice run on a fresh checkout. They also work with a kernel started in `notebooks/`.

## Set up the notebook kernel

Use Python 3.11 and a Java runtime supported by your PySpark version. Install the Python dependencies in the environment that runs your notebook kernel.

```bash
python -m pip install -r requirements.txt
jupyter notebook
```

Restart the kernel and choose **Run All** for each notebook. The Spark notebooks start a local session by default. Shut down completed Spark kernels to free resources when running on a laptop. Outputs go under `data/real/` or `data/practice/`, depending on the run.

| Stage | Notebook | Main output |
| --- | --- | --- |
| 1 | [Collect](notebooks/stage1-collect.ipynb) | Counting SQL, raw-archive manifest, archive verification, and bronze Parquet |
| 2 | [Scrape](notebooks/stage2-scrape.ipynb) | Parsed silver Parquet and decoding totals |
| 3 | [Analyze](notebooks/stage3-analyze.ipynb) | Language shares and agreement, near-duplicate groups, domain graph, PageRank, and Spark plans |
| 4 | [Report](notebooks/stage4-report.ipynb) | Three figures and their interpretations |
| 5 | [Search](notebooks/stage5-search.ipynb) | TF-IDF index, `search(query, k=10)`, and ten-query manual evaluation |

Stage 5 also has a live Jupyter search panel for the demo. It shows the title, URL, and snippet for each result and uses the same search function as the evaluation.

Reusable [archive](src/crawl_archive.py), [HTML parsing](src/crawl_html.py), [PageRank](src/crawl_graph.py), and [search snippet](src/crawl_snippets.py) code lives in `src/`. [Data acquisition](data/README.md), [assignment handouts](instructions/), and [group contributions](CONTRIBUTIONS.md) each have their own location.

## Working Common Crawl data

We derived our working `.rw` Parquet index from the public November 2026 Common Crawl release, `CC-MAIN-2026-47`. It contains **97,423 successful HTML captures across 865 registered domains**. Kinyarwanda tags appeared on **32,981 captures (33.9%)** across **352 domains (40.7%)**.

The HTML stages ran on **100 archived responses**, one capture per domain and 20 domains from each zone. We confirmed 20 payload digests against Common Crawl's public CDXJ metadata. The sampled link graph has **eight edges**, with `risa.gov.rw` highest by PageRank. Search returned **47 hits** across ten queries awaiting manual relevance judgments. The PageRank and search results describe this archive sample. The full index supplies the capture counts and detected-language shares. See the [data acquisition and rerun guide](data/README.md).

The group owns the 30 parser checks in `data/real/manual/parser_review.csv` and the ten-query relevance judgments in `data/real/search/judgments.csv`. The Stage 5 scoring cell reads the completed labels. Contributions are recorded in [CONTRIBUTIONS.md](CONTRIBUTIONS.md).

The charts and interpretations from Stage 4 are inputs to the 4–6 page report. Add the verified findings, scale evidence, search scores, and each member's contribution before submission. Keep archive files and page text local, and clear notebook outputs that contain real page previews before committing.

## Report and slides

The [project walkthrough and rehearsal guide](report/project-guide.pdf) explains the methods, code, results and demo sequence in more detail.

The [six-page report](report.pdf) and [Beamer slides](report/beamer.pdf) show the public-crawl results and describe the remaining manual review. Their LaTeX sources, figures, Spark screenshots, and build PDFs are in [report/](report/). To rebuild, run each LaTeX command twice from that directory so references and navigation resolve, then copy the report PDF to the repository root.

```bash
pdflatex -halt-on-error report.tex
pdflatex -halt-on-error beamer.tex
cp report.pdf ../report.pdf
```
