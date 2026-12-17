> **Lưu trữ thiết kế:** Main/chapter/PDF cũ trong thư mục này không được dùng để nộp. Bản chuẩn hiện hành được dựng từ Markdown trong thư mục cha sang [report_final](../../../report_final/). Giữ tài nguyên hình và bìa chuẩn để tái dựng.

# Báo cáo ShopPulse — bản LaTeX

| File chính | Tài liệu |
|---|---|
| `main_vi.tex` | Báo cáo tiếng Việt (IT4931) |
| `main_en.tex` | Báo cáo tiếng Anh (IT4043E) |
| `giai_thich.tex` | Tài liệu giải thích nội bộ nhóm |

## Biên dịch

Bắt buộc dùng **XeLaTeX** (tiếng Việt + font hệ thống).

```bash
latexmk main_vi.tex      # .latexmkrc đã chọn XeLaTeX
latexmk main_en.tex
latexmk giai_thich.tex
latexmk -c               # xoá file tạm
```

Trên **Overleaf**: tải cả thư mục lên (zip), vào *Menu → Compiler* chọn **XeLaTeX**, *Main document* chọn `main_vi.tex` hoặc `main_en.tex`. Overleaf không có Times New Roman nên preamble tự chuyển sang TeX Gyre Termes (cùng dáng chữ).

## Cấu trúc

```
preamble.tex            định dạng chung: lề 3/2/2.5/2.5 cm, cỡ 12pt, giãn dòng 1.2, bảng, khối mã
cover/<tên>.tex         trang bìa (logo, tên nhóm, thành viên, giảng viên)
chapters/vi/*.tex       từng phần của báo cáo tiếng Việt
chapters/en/*.tex       từng phần của báo cáo tiếng Anh
chapters/giai_thich_du_an/noi_dung.tex
figures/                hình (PDF vector) và logo Đại học Bách khoa Hà Nội
figures/src/            mã TikZ của 4 hình; sửa ở đây rồi chạy `make` trong thư mục này
```

## Hình

4 hình được vẽ bằng TikZ (`figures/src/*.tex`), mỗi hình hai bản `_vi`, `_en` từ cùng một file nguồn (chữ song ngữ viết bằng `\tr{tiếng Việt}{English}`). Sau khi sửa:

```bash
cd figures/src && make && make clean
```

Trên Overleaf: các file `fig_*.pdf` đã có sẵn, không cần biên dịch lại trừ khi sửa hình.

## Cần điền trước khi nộp

- `cover/report_vi.tex`, `cover/report_en.tex`: số nhóm, họ tên, MSSV, link repo.
- `chapters/*/05_*`: tên thành viên trong bảng phân công.
- Các ô `[Cần đo trên cụm]` / `[To be measured on the cluster]` sau khi chạy trên cụm k3s.

## Quy ước

- Số mục, số bảng, số hình được viết tay trong tiêu đề và chú thích (ví dụ `Bảng 4.2.`), nên khi thêm bảng hoặc hình cần tự đánh số.
- Mỗi `\section` bắt đầu ở trang mới.
- `../build_latex.py` sinh lại toàn bộ thư mục này từ Markdown và **ghi đè** mọi sửa đổi trong `chapters/` và `cover/`. Khi đã sửa trực tiếp file `.tex`, đừng chạy lại script đó.
