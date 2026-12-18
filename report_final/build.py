"""Build current VI/EN PDFs from the canonical Markdown and retained cover assets."""
from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory

HERE = Path(__file__).resolve().parent
REPORTS = HERE.parent / "docs" / "report"
LATEX = REPORTS / "latex"
CHARTS = REPORTS.parent / "figures"
ENV = {**os.environ, "PATH": os.environ.get("PATH", "") + ":/Library/TeX/texbin"}

CONFIG = [
    ("vi", "vietnamese", "Hình", "bao-cao.md", "BaoCao_ShopPulse_IT4931_VI.pdf"),
    ("en", "english", "Figure", "report-en.md", "Report_ShopPulse_IT4043E_EN.pdf"),
]


def build() -> None:
    with TemporaryDirectory(prefix="shoppulse-report-") as scratch:
        work = Path(scratch)
        shutil.copy(LATEX / "preamble.tex", work)
        shutil.copytree(LATEX / "cover", work / "cover")
        shutil.copytree(LATEX / "figures", work / "figures")
        shutil.copytree(CHARTS, work / "experimental-figures", ignore=shutil.ignore_patterns("*.png", "*.py", "*.md"))
        outputs = []
        for lang, language, figure_name, source, destination in CONFIG:
            body = (REPORTS / source).read_text(encoding="utf-8").split("\n", 1)[1]
            proc = subprocess.run(
                ["pandoc", "-f", "markdown+gfm_auto_identifiers", "-t", "latex", "--shift-heading-level-by=-1"],
                input=body, encoding="utf-8", capture_output=True, check=True, env=ENV,
            )
            tex = proc.stdout.replace("{latex/figures/", "{figures/")
            tex = tex.replace("{../figures/", "{experimental-figures/")
            # Markdown lives in docs/report; the resulting PDF opens from report_final.
            tex = tex.replace(r"\href{../../benchmarks/", r"\href{../benchmarks/")
            tex = tex.replace(r"\href{../lessons/", r"\href{../docs/lessons/")
            tex = tex.replace(r"\href{../eda.md}", r"\href{../docs/eda.md}")
            tex = tex.replace(r"\href{../evidence/", r"\href{../docs/evidence/")
            (work / "content.tex").write_text(tex, encoding="utf-8")
            wrapper = (
                r"\documentclass[" + language + r",12pt,a4paper]{article}" + "\n"
                r"\input{preamble}" + "\n"
                r"\begin{document}" + "\n"
                rf"\captionsetup[figure]{{name={figure_name},labelformat=default,labelsep=period}}" + "\n"
                r"\input{cover/report_" + lang + "}\n"
                r"\clearpage\tableofcontents\clearpage" + "\n"
                r"\input{content}" + "\n"
                r"\end{document}" + "\n"
            )
            name = f"report_{lang}"
            (work / f"{name}.tex").write_text(wrapper, encoding="utf-8")
            run = subprocess.run(
                ["latexmk", "-xelatex", "-interaction=nonstopmode", "-halt-on-error", f"{name}.tex"],
                cwd=work, env=ENV, text=True, capture_output=True, check=False,
            )
            if run.returncode:
                raise RuntimeError(run.stdout[-5000:] + run.stderr[-1500:])
            outputs.append((work / f"{name}.pdf", destination))
        for output, destination in outputs:
            shutil.copyfile(output, HERE / destination)
            print(f"Built {destination}", flush=True)


if __name__ == "__main__":
    build()
