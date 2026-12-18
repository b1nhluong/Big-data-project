# Biên dịch các hình TikZ (mỗi hình 2 bản: vi, en) rồi chép PDF ra figures/.
FIGS := fig_architecture fig_datalake fig_exactly_once fig_k8s fig_cluster3
all: $(foreach f,$(FIGS),../$(f)_vi.pdf ../$(f)_en.pdf)
../%_vi.pdf: %.tex figstyle.tex
	xelatex -interaction=nonstopmode -halt-on-error -jobname=$*_vi "\def\figlang{vi}\input{$*.tex}"
	mv $*_vi.pdf $@
../%_en.pdf: %.tex figstyle.tex
	xelatex -interaction=nonstopmode -halt-on-error -jobname=$*_en "\def\figlang{en}\input{$*.tex}"
	mv $*_en.pdf $@
clean:
	rm -f *.aux *.log *.pdf
