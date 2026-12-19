"""Build current VI/EN PDFs from the canonical Markdown and retained cover assets."""
from __future__ import annotations

import os
import re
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


_LONGTABLE_RE = re.compile(
    r"\\begin\{longtable\}\[\]\{@\{\}(.*?)@\{\}\}(.*?)\\end\{longtable\}",
    re.DOTALL,
)
_COLSPEC_RE = re.compile(r">\{[^}]*\}p\{.*?\}(?=\s*(?:>\{|$))", re.DOTALL)


def _format_grid_tables(tex: str) -> str:
    """Convert Pandoc booktabs longtables into full-bordered grid tables."""
    def _convert(match: re.Match[str]) -> str:
        raw_spec, inner = match.group(1), match.group(2)
        cols = [c.strip() for c in _COLSPEC_RE.findall(raw_spec)]
        if not cols:
            return match.group(0)
        n = len(cols)
        # Account for outer \tabcolsep (2 more than Pandoc's @{} spec) and (n+1) vertical rules.
        fixed_cols = []
        for c in cols:
            c = re.sub(
                r"\\linewidth\s*-\s*(\d+)\\tabcolsep",
                lambda m: rf"\linewidth - {int(m.group(1)) + 2}\tabcolsep - {n + 1}\arrayrulewidth",
                c,
            )
            fixed_cols.append(c)
        new_spec = "|\n  " + "|\n  ".join(fixed_cols) + "|"

        if r"\endlastfoot" not in inner:
            return rf"\begin{{longtable}}[]{{{new_spec}}}{inner}\end{{longtable}}"

        head_part, body_part = inner.split(r"\endlastfoot", 1)
        head_part = head_part.replace(r"\toprule\noalign{}", "\\hline\\rowcolor[HTML]{EEF2F7}")
        head_part = head_part.replace(r"\midrule\noalign{}", r"\hline")
        head_part = head_part.replace(r"\bottomrule\noalign{}", "")
        head_part = head_part.replace(
            r"\begin{minipage}[b]{\linewidth}\raggedright",
            r"\begin{minipage}[b]{\linewidth}\raggedright\bfseries",
        )
        # Close intermediate broken pages cleanly with \hline; final row already closes the last page.
        head_part = head_part.replace(r"\endhead", "\\endhead\n\\hline\n\\endfoot")

        body_part = re.sub(r"\\\\\s*(?=\n)", r"\\\\ \\hline", body_part)
        return rf"\begin{{longtable}}[]{{{new_spec}}}{head_part}\endlastfoot{body_part}\end{{longtable}}"

    return _LONGTABLE_RE.sub(_convert, tex)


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
            tex = _format_grid_tables(tex)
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
